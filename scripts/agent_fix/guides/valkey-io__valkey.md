# Making a change to Valkey

Valkey's own guidelines for code and tests are at the end of this file, as the
default branch has them. Follow them, and the code around what you change.
Helpers and runtest options differ between release lines: use what your
checkout has.

## Limits

- Do not make a test or the harness ignore what it reports, accept an outcome
  it rejected, or skip a test that can run, to make it pass.
- Leave a test's name as it is: code runs the failing test, and finds it in
  the log, by its name.
- Do not change `.github/` unless your policy says a CI change is allowed.
- Do not patch `deps/`: that code is another project's, so say which project
  needs the fix and what the fix is.

## What code checks

Code sends a change back for a fixed `after` sleep it adds to a test, and for
a comment of more than three lines it adds to a Tcl file under `tests/`.

The verification section of your briefing names the exact command the bot
checks your change with, with the job's own build. `--only` in it is an exact
name match (a leading `/` makes it a regexp), and a file with a `run_solo`
block is looped with `--clients 1`. A C unit test is a Google Test in
`src/unit/test_*.cpp`, not a Tcl test.
