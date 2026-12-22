# Working on nvosd

Rules for anyone, person or agent, who changes this repository.

## Every change covers its edge cases

A change is not done when its usual case works. Before you call it done:

1. List the edge cases of what you changed. Start from the list below.
2. Add a test for each one, in the same pull request. For a bug fix, the test
   must fail without the fix.
3. Name in the pull request the ones you left out, and why.

Cases to go through:

- **Sizes:** nothing, one, just below, at and just above each limit (a 4 KiB
  block, an index page, the room of a log record, the log's end, a full
  device), and one entry larger than the limit.
- **Crashes:** at any point, with any part of the writes on the disk. After a
  replay, what was acked is there, and no commit is there in part.
- **Errors:** a failed read or write, no space, a refused transaction. Those
  running at the same time get the right answer, and nothing leaks.
- **Concurrency:** many at once, two on the same object, order kept; also
  while a checkpoint runs, and while the store or the OSD closes.
- **Clones and snapshots:** shared blocks, and what is left once they go.
- **Formats and upgrades:** stores written by older builds, with log records
  still to replay. Say so in the pull request when there is no way back.
- **Options:** the default, 0, the largest value, a negative one, text, and
  two options that contradict each other.
- **Idle and overload:** nothing to do for a long time, waking up again, and
  more work than there is memory, log or queue for.

Random tests against a model (`...MatchModel` in `tests/store_test.cc`) find
cases nobody listed. Extend one when you add an operation.

## Running the tests

```
ninja -C build/nvosd && ctest --test-dir build/nvosd --output-on-failure
```

For a change to the OSD or the store also run `scripts/m3-check.sh` and
`scripts/m4-check.sh` on a test cluster (`docs/DESIGN.md`). Say in the pull
request what you ran, and what you did not.
