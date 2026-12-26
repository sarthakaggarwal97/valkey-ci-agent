# Fixing a failed CI job

Find out why the job failed, then fix the cause where it is: in a test, in
the test harness, or in what is built from `src/`, the server and its
command-line tools. A runner's fault (a port clash, a full disk, a missing
tool) is not a code fix: refuse.

Reproduce what the log shows where you can, and test your account of the
failure before you build a fix on it. A failure that comes and goes needs
many runs to show, with your change and without it.
