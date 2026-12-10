# Contributing

Issues and pull requests are welcome. For anything larger than a fix, open an issue first so
the design can be agreed before the code is written. Report vulnerabilities privately: see
[SECURITY.md](SECURITY.md).

## Before you send a change

The README's [Development](README.md#development) section says how to run the tests and
regenerate code. CI runs, and a change must pass:

```sh
gofmt -l .
go vet ./...
golangci-lint run
go mod tidy -diff
go test -race -shuffle=on ./...
```

- Add a test that fails without your change. Tests that need Postgres each migrate their
  own schema, so they run in parallel against one database.
- A new query must not scan the job table: `DROVER_TEST_PLANS=1 go test -run TestPlans .`
  checks every query's plan at a million rows.
- A schema change is a new file in `migrations/`, never an edit to one that has been
  released.
- A change to the HTTP protocol starts in `droverhttp/openapi.json`, and
  `droverhttptest.TestProtocol` must cover it.
- Add a line to [CHANGELOG.md](CHANGELOG.md) under Unreleased for anything a user would
  notice. Until v1 a breaking change is allowed in a minor version, but say so there.

## Releasing

Move the changelog's Unreleased entries under the new version, merge, then tag:

```sh
git tag v0.x.y && git push origin v0.x.y
```

The tag publishes a GitHub release and asks the Go module proxy to index the version.
