#!/usr/bin/env python3
"""The S3 client of s3-check.sh: s3-check.py PORT ACCESS SECRET before|after

Checks what it gets back by itself: every object is what was put, listings have every
name once and in order. "before" fills a bucket and leaves it, "after" (once an OSD was
restarted) reads all of it again, deletes it and the bucket. Only the standard library."""
import base64
import concurrent.futures
import hashlib
import hmac
import http.client
import random
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET

PORT, ACCESS, SECRET, PART = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
MiB = 1 << 20
BUCKET = "s3check"


def data(size, seed):
    return random.Random(f"{seed}/{size}").randbytes(size)


def quote(s):
    return urllib.parse.quote(s, safe="-_.~")


def request(method, path, query=None, body=b"", headers=None, secret=SECRET):
    """Signed as AWS's version 4 wants it. Returns status, headers, body."""
    now = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    digest = hashlib.sha256(body).hexdigest()
    h = {"host": f"127.0.0.1:{PORT}", "x-amz-date": now, "x-amz-content-sha256": digest}
    h.update({k.lower(): v for k, v in (headers or {}).items()})
    path = "/".join(quote(p) for p in path.split("/"))
    q = "&".join(f"{quote(k)}={quote(str(v))}" for k, v in sorted((query or {}).items()))
    names = ";".join(sorted(h))
    canon = "\n".join([method, path, q, *(f"{k}:{h[k]}" for k in sorted(h)), "", names, digest])
    scope = f"{now[:8]}/us-east-1/s3/aws4_request"
    key = ("AWS4" + secret).encode()
    for p in scope.split("/"):
        key = hmac.new(key, p.encode(), hashlib.sha256).digest()
    text = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(canon.encode()).hexdigest()])
    sig = hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
    h["authorization"] = f"AWS4-HMAC-SHA256 Credential={ACCESS}/{scope}, SignedHeaders={names}, Signature={sig}"
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
    try:
        c.request(method, path + ("?" + q if q else ""), body, h)
        r = c.getresponse()
        return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
    finally:
        c.close()


def want(status, method, path, *a, **k):
    s, h, b = request(method, path, *a, **k)
    if s != status:
        raise SystemExit(f"FAIL {method} {path[:80]}: {s}, not {status}: {b[:300]!r}")
    return h, b


def check(ok, what):
    if not ok:
        raise SystemExit(f"FAIL {what}")


def ok(what):
    print("ok  ", what, flush=True)


def obj(name):
    return f"/{BUCKET}/{name}"


def md5(b):
    return hashlib.md5(b).hexdigest()


def put(name, body):
    h, _ = want(200, "PUT", obj(name), body=body)
    check(h["etag"].strip('"') == md5(body), f"the etag of {name}")


def same(name, body):
    h, b = want(200, "GET", obj(name))
    check(b == body, f"{name}: {len(b)} bytes, not the {len(body)} that were put")
    return h


def many(f, items):
    with concurrent.futures.ThreadPoolExecutor(8) as ex:
        return list(ex.map(f, items))


def tag(e):
    return e.tag.split("}")[-1]


def texts(xml, name):
    return [e.text for e in ET.fromstring(xml).iter() if tag(e) == name]


def listing(prefix="", step=1000, delimiter=None):
    """Names, sizes and common prefixes, over as many pages as it takes."""
    keys, groups, token, pages = [], [], None, 0
    while True:
        q = {"list-type": 2, "max-keys": step, "prefix": prefix}
        if delimiter:
            q["delimiter"] = delimiter
        if token:
            q["continuation-token"] = token
        _, b = want(200, "GET", f"/{BUCKET}", q)
        pages += 1
        for e in ET.fromstring(b):
            if tag(e) == "Contents":
                f = {tag(x): x.text for x in e}
                keys.append((f["Key"], int(f["Size"])))
            elif tag(e) == "CommonPrefixes":
                groups += [x.text for x in e]
        if texts(b, "IsTruncated") != ["true"]:
            return keys, groups, pages
        token = texts(b, "NextContinuationToken")[0]


# A gateway object is a head of up to 4 MiB and a tail in pieces of that size.
SIZES = [0, 1, 4095, 4096, 4097, 4 * MiB - 1, 4 * MiB, 4 * MiB + 1, 8 * MiB, 21 * MiB + 7]
NAMES = ["a b+c&d=e?f%", "umlaut-\u00e4\u4e2d", "dir//twice", "x" * 1024]
SMALL = [f"many/{i % 7}/{i:04}" for i in range(350)]
PARTS = [data(5 * MiB, "p1"), data(5 * MiB + 1, "p2"), data(1, "p3")]


def contents():
    """What is in the bucket between the two parts."""
    all_ = {f"size/{n}": data(n, "size") for n in SIZES}
    all_.update({n: n.encode() for n in NAMES})
    all_.update({n: n.encode() * 20 for n in SMALL})
    all_["parts"] = b"".join(PARTS)
    all_["again"] = data(100, "last")
    all_["copy"] = data(9 * MiB, "copied")
    return all_


def before():
    want(404, "GET", f"/{BUCKET}")
    want(403, "GET", "/", secret="wrong")
    want(200, "PUT", f"/{BUCKET}")
    want(200, "PUT", f"/{BUCKET}")  # one's own again
    _, b = want(200, "GET", "/")
    check(texts(b, "Name") == [BUCKET], "the user's list of buckets")
    check(listing() == ([], [], 1), "a new bucket is empty")
    ok("a bucket")

    for n in SIZES:
        body = data(n, "size")
        put(f"size/{n}", body)
        h = same(f"size/{n}", body)
        check(int(h["content-length"]) == n, f"the length of {n} bytes")
        h, _ = want(200, "HEAD", obj(f"size/{n}"))
        check(int(h["content-length"]) == n and h["etag"].strip('"') == md5(body), f"HEAD of {n} bytes")
    n = SIZES[-1]
    for first, last in [(0, 0), (4 * MiB - 1, 4 * MiB), (n - 1, n - 1), (4 * MiB, 13 * MiB)]:
        _, b = want(206, "GET", obj(f"size/{n}"), headers={"range": f"bytes={first}-{last}"})
        check(b == data(n, "size")[first : last + 1], f"bytes {first} to {last}")
    want(416, "GET", obj("size/1"), headers={"range": "bytes=5-6"})
    for n in NAMES:
        put(n, n.encode())
        same(n, n.encode())
    want(404, "GET", obj("nothing"))
    ok(f"objects of {', '.join(map(str, SIZES))} bytes, parts of them, and odd names")

    for i, n in enumerate([9 * MiB, 10, 5 * MiB, 0, 100]):
        body = data(n, "last" if n == 100 else i)
        put("again", body)
        same("again", body)
    want(200, "PUT", obj("meta"), body=b"m", headers={"x-amz-meta-colour": "blue", "content-type": "text/x"})
    h = same("meta", b"m")
    check(h.get("x-amz-meta-colour") == "blue" and h["content-type"] == "text/x", "an object's metadata")
    want(204, "DELETE", obj("meta"))
    want(404, "GET", obj("meta"))
    ok("overwrites with less and with more, metadata")

    many(lambda n: put(n, n.encode() * 20), SMALL)
    many(lambda i: put("many/0/0000", f"{i}".encode()), range(40))  # one object, all at once
    keys, _, _ = listing("many/0/0000")
    _, b = want(200, "GET", obj("many/0/0000"))
    check(b in [f"{i}".encode() for i in range(40)] and keys == [("many/0/0000", len(b))],
          "one object put 40 times at once: what it has, and what the listing says")
    put("many/0/0000", SMALL[0].encode() * 20)
    names = [(n, 20 * len(n)) for n in sorted(SMALL)]
    for step in (1, 100, 349, 350, 1000):
        some = "many/3/" if step == 1 else "many/"
        keys, _, pages = listing(some, step)
        there = [k for k in names if k[0].startswith(some)]
        check(keys == there, f"the listing in pages of {step}: {len(keys)} of {len(there)}")
        check(pages >= len(there) / step, f"{pages} pages of {step}")
    _, groups, _ = listing("many/", 3, "/")
    check(groups == [f"many/{i}/" for i in range(7)], f"the listing by directories: {groups}")
    ok(f"{len(SMALL)} objects, 8 at a time, and their listing in pages")

    _, b = want(200, "POST", obj("parts"), {"uploads": ""})
    up = texts(b, "UploadId")[0]
    tags = many(lambda i: want(200, "PUT", obj("parts"), {"partNumber": i + 1, "uploadId": up}, PARTS[i])[0]["etag"],
                [2, 0, 1])
    tags = [tags[1], tags[2], tags[0]]
    _, b = want(200, "GET", obj("parts"), {"uploadId": up})
    check([int(x) for x in texts(b, "Size")] == [len(p) for p in PARTS], "the list of the parts")
    want(404, "GET", obj("parts"))
    # Part 2 once more, with what it had: the first one's data is dropped.
    want(200, "PUT", obj("parts"), {"partNumber": 2, "uploadId": up}, PARTS[1])

    def done(etags):
        parts = "".join(f"<Part><PartNumber>{i + 1}</PartNumber><ETag>{t}</ETag></Part>" for i, t in enumerate(etags))
        return f"<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>".encode()

    want(400, "POST", obj("parts"), {"uploadId": up}, done([tags[0], tags[0], tags[2]]))
    want(200, "POST", obj("parts"), {"uploadId": up}, done(tags))
    h = same("parts", b"".join(PARTS))
    whole = md5(b"".join(hashlib.md5(p).digest() for p in PARTS)) + "-3"
    check(h["etag"].strip('"') == whole, "the etag of an object in parts")
    _, b = want(200, "POST", obj("dropped"), {"uploads": ""})
    up = texts(b, "UploadId")[0]
    want(200, "PUT", obj("dropped"), {"partNumber": 1, "uploadId": up}, PARTS[0])
    want(204, "DELETE", obj("dropped"), {"uploadId": up})
    want(404, "GET", obj("dropped"))
    _, b = want(200, "GET", f"/{BUCKET}", {"uploads": ""})
    check(not texts(b, "UploadId"), "no upload is left")
    ok("an upload in parts, and one that is given up")

    # A copy shares the tail with its source until both are gone.
    put("source", data(9 * MiB, "copied"))
    want(200, "PUT", obj("copy"), headers={"x-amz-copy-source": f"/{BUCKET}/source"})
    want(204, "DELETE", obj("source"))
    want(404, "GET", obj("source"))
    same("copy", data(9 * MiB, "copied"))
    ok("a copy, whose source is deleted")
    everything()


def everything():
    all_ = contents()
    keys, _, _ = listing("", 60)
    check(keys == [(k, len(all_[k])) for k in sorted(all_, key=lambda s: s.encode())],
          f"the whole listing: {len(keys)} of {len(all_)}")
    many(lambda k: same(k, all_[k]), all_)
    ok(f"all {len(all_)} objects are listed, and have their data")
    print("objects", len(all_), sum(map(len, all_.values())))


def after():
    everything()
    want(409, "DELETE", f"/{BUCKET}")  # not empty
    names = sorted(contents())
    want(204, "DELETE", obj("never there"))
    for n in names[:20]:
        want(204, "DELETE", obj(n))
        want(404, "HEAD", obj(n))
    rest = names[20:]
    tidy = lambda n: n.replace("&", "&amp;").replace("<", "&lt;")
    body = "<Delete>" + "".join(f"<Object><Key>{tidy(n)}</Key></Object>" for n in rest) + "</Delete>"
    body = body.encode()
    _, b = want(200, "POST", f"/{BUCKET}", {"delete": ""}, body,
                {"content-md5": base64.b64encode(hashlib.md5(body).digest()).decode()})
    check(sorted(texts(b, "Key")) == rest and not texts(b, "Code"), "many deleted in one request")
    check(listing() == ([], [], 1), "the bucket is empty again")
    want(204, "DELETE", f"/{BUCKET}")
    want(404, "GET", f"/{BUCKET}")
    _, b = want(200, "GET", "/")
    check(not texts(b, "Name"), "the user has no bucket")
    ok("all deleted, and the bucket")


{"before": before, "after": after}[PART]()
