# drover

A Postgres job queue for Go. README.md and CONTRIBUTING.md say how to build, test and
regenerate code.

## Shared resources

Worktrees share the machine's Postgres.

- `go test ./...` with `DROVER_TEST_DATABASE_URL` set is safe beside other sessions: every
  test migrates its own randomly named schema and drops it afterwards.
- `DROVER_TEST_PLANS=1` loads a million rows, `DROVER_TEST_SOAK=1` runs a load for minutes
  and holds back vacuum, and benchmarks load the database too. Neither
  corrupts anything, but both slow every other session's tests and skew their timings, so
  run them only when nothing else is, and say that you did.
- Never drop or change a schema your own test did not create.
