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
- A new query must not scan the job table: `DROVER_TEST_PLANS=1 go test -run TestPlans ./droverpg`
  checks every query's plan at a million rows.
- A schema change is a new pair of files in `migrations/`, `NNN_name.up.sql` and
  `NNN_name.down.sql`, never an edit to one that has been released. The previous release
  must keep working against it (add first, remove in a later release once nothing reads
  it), and CI runs that release against it to check. A migration that some older drovers
  cannot run against, such as one that drops what they still read, opens its up file with
  `-- drover:requires N`, where N is the oldest schema version whose drover can: those
  before it then refuse the schema, and the release notes say so. N names a schema
  version, not a release, so a change that stops reading something must ship with a
  migration of its own, even an empty one, for N to tell the releases apart. CI runs only
  the last release, so it cannot catch an N set too low: check it by hand.
- Hosts that run drover's migrations with their own tool apply each exported file once, so
  `drovermigrate/testdata` pins them byte for byte. A new migration's files are added with
  `DROVER_UPDATE_GOLDEN=1 go test -run TestMigrationFilesStayTheSame ./drovermigrate`; a test failing
  because an existing one changed means the change must not ship as it is.
- A change to the HTTP protocol starts in `droverhttp/openapi.json`, and
  `droverhttptest.TestProtocol` must cover it.
- Title the pull request as a [Conventional Commits](https://www.conventionalcommits.org/)
  header, such as `fix(worker): …`. The title is the release note, so write it for a user.
  Mark a breaking change with `!`, as in `feat!: …`, and start a paragraph of the
  description with `BREAKING CHANGE:` saying what users must change; the release quotes it.
  CI fails a change to the exported API that is not marked. Until v1 a breaking change is
  allowed in a minor version.

## Releasing

Every merge to main is released once CI passes on it. The version comes from the titles of
the pull requests merged since the last release: `feat` makes a minor version, `!` a major
one from v1 and a minor one before, and anything else a patch. The release's notes list
those pull requests and say when the schema changed. To publish a prerelease, push its tag
by hand, such as `v0.3.0-rc.1`.

`droverotel` is a module of its own and is released the same way, tagged
`droverotel/vX.Y.Z`. Each module's version counts only the pull requests that changed its
files, so one that changes only `droverotel` doesn't release the root module. A pull
request that changes both releases both, at the bump its title asks for.
