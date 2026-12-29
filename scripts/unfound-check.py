#!/usr/bin/env python3
# The client of unfound-check.sh (runs in the test cluster's mon container):
#   unfound-check.py POOL COMMAND ...
# The objects "lost0", ... get one state after another. `old` is what a revert goes
# back to, `new` what only one OSD has.
#   put old|new N    writes N objects in that state. Of `new`: a snapshot of the pool
#                    ("between") is taken before it, so that the writes make clones, and
#                    "lost-new" is made, which `old` does not have
#   fill K           K appends to other objects, one after another: they fill the PG's log
#   see old|new|gone N [WHAT...]
#                    all N objects are in that state, with xattr and omap, and "lost-new" is
#                    there only if it is new; WHAT: "between": so it is at that snapshot;
#                    "without=I": but lost<I> is gone
#   wait old|new|gone I   reads lost<I> and appends to it, while it is unfound, says
#                    "waiting", and ends once both are answered, as that state wants
#   hold I S         reads lost<I>, which is not answered, and goes after S seconds
#   count            objects and bytes, by listing the pool
import atexit, os, sys, time
import rados

pool, cmd, *args = sys.argv[1:]
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
atexit.register(c.shutdown)
c.connect()
io = c.open_ioctx(pool)
SIZE = {"old": 5000, "new": 9000}


def data(state, i):
    return (f"{state}{i}-" * 2000).encode()[: SIZE[state] + i]


def write(state, name, i):
    with rados.WriteOpCtx() as op:
        op.write_full(data(state, i))
        op.set_xattr("x", state.encode())
        io.set_omap(op, ("k",), (state.encode(),))
        io.operate_write_op(op, name)


def check(state, name, i):
    try:
        got = io.read(name, 100000)
    except rados.ObjectNotFound:
        got = None
    if state == "gone":
        assert got is None, f"{name} is there, with {got[:10]}"
        return
    assert got == data(state, i), f"{name}: {got and (got[:10], len(got))}, not {state}"
    assert io.get_xattr(name, "x") == state.encode(), name
    with rados.ReadOpCtx() as op:
        it, _ = io.get_omap_vals(op, "", "", 10)
        io.operate_read_op(op, name)
        assert list(it) == [("k", state.encode())], name


if cmd == "put":
    state, n = args[0], int(args[1])
    if state == "new":
        io.create_snap("between")
    for i in range(n):
        write(state, f"lost{i}", i)
    if state == "new":
        write(state, "lost-new", 0)
elif cmd == "fill":
    for i in range(int(args[0])):
        io.append(f"fill{i % 7}", b"x" * 100)
elif cmd == "see":
    state, n, what = args[0], int(args[1]), args[2:]
    for i in range(n):
        check("gone" if f"without={i}" in what else state, f"lost{i}", i)
    check("new" if state == "new" else "gone", "lost-new", 0)
    if "between" in what:
        io.set_read(io.lookup_snap("between").snap_id)
        for i in range(n):
            check("old", f"lost{i}", i)
        check("gone", "lost-new", 0)
elif cmd == "wait":
    state, i = args[0], int(args[1])
    r = io.aio_read(f"lost{i}", 100000, 0, lambda comp, d: got.append(d))
    got = []
    w = io.aio_append(f"lost{i}", b"+more")
    time.sleep(2)
    assert not r.is_complete() and not w.is_complete(), "answered while the object is unfound"
    print("waiting", flush=True)
    r.wait_for_complete_and_cb()
    w.wait_for_complete()
    assert w.get_return_value() == 0, w.get_return_value()
    want = b"" if state == "gone" else data(state, i)
    if state == "gone":
        assert r.get_return_value() == -2, r.get_return_value()
    else:
        assert got == [want], "the read"
    assert io.read(f"lost{i}", 100000) == want + b"+more", "the append"
    # As it was, for `see`.
    if state == "gone":
        io.remove_object(f"lost{i}")
    else:
        io.trunc(f"lost{i}", len(want))
elif cmd == "hold":
    r = io.aio_read(f"lost{args[0]}", 100000, 0, lambda comp, d: None)
    print("waiting", flush=True)
    time.sleep(float(args[1]))
    os._exit(0)  # (a shutdown would wait for the answer)
elif cmd == "count":
    names = [o.key for o in io.list_objects()]
    print(len(names), sum(io.stat(n)[0] for n in names))
