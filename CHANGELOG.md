# Changelog

Notable changes to drover. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html): until v1, a
minor version may break the API, and a patch version never does.

A change that needs `Client.Migrate` run again says so under **Schema**.

From v0.2.0, every merge to main is released and the changes are in each
[release's notes](https://github.com/shutthegoatup/drover/releases), which open with any
breaking changes and say when the schema changed.

### Added

- `Client.CompleteJob`, which completes a job by id without a lease: for work its sender ended
  up doing itself.

## [0.1.0] - 2026-12-10

The first release.

### Added

- The job queue: `Client`, `Worker`, `Supervisor`, schedules, dead-letter queues, dedupe
  keys and debounce, and queues limited to N running jobs.
- `droverhttp`: the lease protocol over HTTP, as a handler and a client.
- `drovertest`: an in-memory transport, for testing handlers and workers without a database.
- `droverhttptest`: a conformance test for servers of the protocol.
- `WorkerConfig.Hooks` and `SupervisorConfig.OnPass`, for metrics.
- `Client.Migrations`, for applying the schema with your own tooling.

### Schema

- Version 1.

[0.1.0]: https://github.com/shutthegoatup/drover/releases/tag/v0.1.0
