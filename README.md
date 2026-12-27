# drover

[![Go Reference](https://pkg.go.dev/badge/github.com/shutthegoatup/drover.svg)](https://pkg.go.dev/github.com/shutthegoatup/drover)
[![CI](https://github.com/shutthegoatup/drover/actions/workflows/ci.yml/badge.svg)](https://github.com/shutthegoatup/drover/actions/workflows/ci.yml)

A Postgres job queue for Go whose workers lease jobs, and need no database connection to do
so.

- Jobs are rows in one table, sent inside your transaction and settled inside it if you like.
- A worker fetches jobs with a lease (queue, id, attempt), heartbeats while it works and
  settles with the same lease. Once another attempt has claimed the job, the old lease
  cannot settle it, so a job is never finished twice.
- Retries with backoff, dead-letter queues, time limits, dedupe keys and debounce, queues
  limited to N running jobs across the cluster, or N per tenant, cron schedules in any time
  zone, and retention.
- Jobs that wait for other jobs: run after they complete, or after they finish however
  they ended, for pipelines and fan-in.
- Every operation's cost is bounded by what it touches, not by the size of the table.

Status: v0.x. The API may change between minor versions until v1; a release that breaks it
says so at the top of its [release notes](https://github.com/shutthegoatup/drover/releases).

## Install

```sh
go get github.com/shutthegoatup/drover
```

Go 1.27 and Postgres 15 or later. Each package holds one part of the queue:

| Package | What it is |
|---|---|
| `drover` | jobs, send options, leases and the `Worker`; the standard library alone |
| `droverpg` | the queue in Postgres: sending, queues, schedules, the `Supervisor` |
| `drovermigrate` | the schema's migrations |
| `droverhttp` | the lease protocol over HTTP, for workers without a database connection |
| `drovertest` | the queue in memory, for tests |
| `droverotel` | OpenTelemetry traces and metrics; a module of its own |

## Use

```go
mg, err := drovermigrate.New(pool, drovermigrate.Config{})
if err != nil { ... }
if err := mg.Migrate(ctx); err != nil { ... }

c, err := droverpg.New(pool, droverpg.Config{})
if err != nil { ... }
if err := c.DeclareQueue(ctx, "thumbnails", droverpg.QueueConfig{Lease: 30 * time.Second}); err != nil { ... }

sent, err := c.Send(ctx, "thumbnails", Thumbnail{Photo: 42}, drover.UniqueWhileQueued("photo:42"))

jobs, err := c.Fetch(ctx, "thumbnails", 4)
for _, j := range jobs {
	err := c.Complete(ctx, j.Lease(), nil) // errors.Is(err, drover.ErrLeaseLost) if it ran out
}
```

A `Supervisor` must run somewhere: it makes deferred and retrying jobs ready, fails attempts
whose lease ran out, fires schedules and deletes old jobs. A `Worker` on a `*droverpg.Client`
runs one for you. Without one, run it yourself; several on one schema share the work safely.

```go
go droverpg.NewSupervisor(c, droverpg.SupervisorConfig{}).Run(ctx)
```

## Workers

A `Worker` runs handlers for its queues, renews their leases and settles each job by what
its handler returned.

```go
w := drover.NewWorker(c, drover.WorkerConfig{})
drover.Work(w, "thumbnails", func(ctx context.Context, j *drover.Job[Thumbnail]) error {
	return resize(ctx, j.Data)
}, drover.Concurrency(4))
err := w.Run(ctx) // cancelling ctx drains
```

`Concurrency` bounds one queue. `WorkerConfig.Concurrency` bounds the worker's queues
together: a freed slot goes to the waiting queue running the fewest jobs for its `Weight`
(default 1), so a queue with a backlog cannot keep a quieter one waiting behind it.

```go
w := drover.NewWorker(c, drover.WorkerConfig{Concurrency: 8})
drover.Work(w, "thumbnails", thumbnail, drover.Concurrency(8), drover.Weight(3))
drover.Work(w, "emails", email, drover.Concurrency(8)) // a quarter of 8 when both are busy
```

`FetchInfo.Waited`, in `WorkerConfig.Hooks.Fetched`, says how long each queue waited for a
slot.

## Jobs that wait for other jobs

A job sent with `DependsOn` waits, in state `pending`, until every job it names has
completed. If one of them fails for good or is cancelled instead, the waiting job is
cancelled, and so are the jobs waiting for it. `AfterFinished` waits until they have
finished however they ended, which suits the job that reports on a batch.

```go
a, _ := c.Send(ctx, "extract", Source{"a"})
b, _ := c.Send(ctx, "extract", Source{"b"})
c.Send(ctx, "merge", Merge{}, drover.DependsOn(a.ID, b.ID))
c.Send(ctx, "report", Report{}, drover.AfterFinished(a.ID, b.ID))
```

In one `SendMany`, give jobs their ids with `drover.ID` and the others can depend on them.
A job that waits for others cannot hold a dedupe key.

## Limits per tenant

`QueueConfig.MaxRunningPerGroup` bounds how many of a queue's jobs in one group run at once
across the cluster. Name a job's group, such as its tenant, with `drover.Group`; with a
limit of 1 each group's jobs run one at a time.

```go
c.DeclareQueue(ctx, "sync", droverpg.QueueConfig{MaxRunningPerGroup: 1})
c.Send(ctx, "sync", Sync{Account: 42}, drover.Group("account:42"))
```

- Jobs without a group are not bounded by it. `MaxRunning` still bounds the whole queue.
- Within a group, jobs start in the order the queue serves them: by priority, then run
  time. A failed attempt rejoins that order when it is ready to retry, so with a limit of 1
  the group's next job can run while it waits: the limit is on what runs at once, not a
  promise that each job finishes before the next starts. A job that another statement has
  locked as a fetch claims, as `CancelJob` or `SetJobPriority` do, waits for the next fetch
  without giving its place to the job behind it.
- A fetch takes the groups in turn, a group at a time in byte order from where that
  `Client`'s last fetch left off, with the jobs without a group taking their turn as one
  more group. A backlog in one group cannot hold back the others, but priorities are not
  compared between groups.
- A fetch steps from group to group along an index, so its cost grows with the jobs it
  takes and the groups it passes at their limit, which cannot outnumber the queue's running
  jobs, not with how many jobs wait in them. Like `MaxRunning`, fetches from the queue take
  its row lock in turn, so two workers can never start more than the limit between them.
- The limit counts leases: a job whose lease ran out stops counting, though its handler
  may still be running. During a rolling deploy, fetches by a drover from before groups
  ignore the limit, and its supervisor sends a `Schedule`'s jobs without its `Group`.

## Rate limits

`QueueConfig.RateLimit` bounds how many of a queue's jobs start in any `RatePeriod`, across
the cluster, such as to stay within a partner API's quota:

```go
c.DeclareQueue(ctx, "partner", droverpg.QueueConfig{RateLimit: 60, RatePeriod: time.Minute})
```

- The window slides: in no span of time `RatePeriod` long do more than `RateLimit` jobs
  start, wherever it falls, not just in each aligned minute. Starts are kept in slots a
  sixtieth of the period wide, and one counts until its slot ended a period ago, so a busy
  queue starts `RateLimit` jobs in at most a period and a sixtieth, never more.
- Every attempt counts as it starts, retries included, however it ends: an attempt
  released, snoozed or whose lease ran out still counts.
- It combines with `MaxRunning`, `MaxRunningPerGroup` and `PauseQueue`: a fetch takes the
  fewest any of them allows. Fetches from the queue take its row lock in turn and count the
  starts on it, so two workers can never start more than the limit between them, and a
  fetch costs the same however many jobs wait.
- A worker whose fetch finds the queue at its rate waits as for an empty queue,
  `PollInterval` and then up to `PollIntervalMax`, before it tries again.
- During a rolling deploy, fetches by a drover from before rate limits ignore the limit, and
  their starts are not counted.

## Pausing queues and changing jobs in bulk

`PauseQueue` stops every worker, over HTTP too, fetching a queue's jobs until
`ResumeQueue`; jobs already running finish, and sends are still accepted. `CancelJobs` and
`RetryJobs` do what `CancelJob` and `RetryJob` do to each of a queue's jobs that match a
filter, a page at a time:

```go
n, err := c.RetryJobs(ctx, droverpg.JobFilter{Queue: "emails", States: []drover.State{drover.StateFailed}})
```

## Workers without a database connection

`droverhttp` serves the lease protocol over HTTP and is a client of it, so the same worker
can run anywhere that reaches the API:

```go
mux.Handle("/drover/", http.StripPrefix("/drover", droverhttp.NewHandler(c, droverhttp.HandlerConfig{})))

hc, _ := droverhttp.NewClient("https://api.example.com/drover", droverhttp.ClientConfig{})
w := drover.NewWorker(hc, drover.WorkerConfig{})
```

A worker over HTTP runs no supervisor: the host serving the protocol runs one.

Services can send jobs over HTTP too, with the same options as `SendMany`, once the handler
allows it with `HandlerConfig{Send: true}`:

```go
sent, err := hc.Send(ctx, droverhttp.Message{Queue: "emails", Data: email, Delay: time.Minute})
```

The client picks each job's id before the first try, so a send it retries after losing the
answer cannot add a job twice. `HandlerConfig.Authorize` sees each queue a send names, with
`OpSend`, but not the queues of the jobs it depends on.

The protocol is specified in [`droverhttp/openapi.json`](droverhttp/openapi.json), which
also documents the lease lifecycle for clients in other languages. A server that implements
it some other way can prove it conforms with `droverhttptest.TestProtocol`.

## Testing without a database

`drovertest.Memory` is an in-memory transport and sender. Run a worker on it to test
handlers, or pass it where your code sends jobs to see what it sent:

```go
m := drovertest.NewMemory(drovertest.MemoryConfig{})
sent, _ := m.Send(ctx, "emails", email, drover.UniqueWhileQueued(email.To))
job := m.Job(sent.ID) // queue, payload, priority, key, group, dependencies, state
```

It applies `Send` and `SendMany`'s options and refusals, dedupe keys and debounce, and
releases or cancels the jobs that wait for one when it settles. `m.Jobs("emails")` lists a
queue's jobs, optionally in given states, in the order they were sent. It does not
schedule: a job sent to run later, snoozed or waiting to retry stays scheduled. Nor does it
retry unless `MemoryConfig.MaxAttempts` is set; then a failed attempt with attempts left
leaves the job to run again after the failure's `RetryAfter`. `MemoryConfig.MaxRunningPerGroup`
gives every queue that limit, and its fetches take the groups in turn as a `Client`'s do;
`MemoryConfig.RateLimit` and `RatePeriod` give every queue that rate.

`Perform` runs a handler once on a job sent with the given data and options, on a real
worker, so `drover.Logger`, `SetProgress`, `SetOutput` and `Snooze`, `Discard` and
`RetryAfter` all work, and reports how the attempt was settled. `Drain` runs a queue's ready
jobs one at a time, by priority as workers take them, until it has none, including those
that become ready meanwhile; `DrainConfig.Scheduled` runs its scheduled jobs too, as though
their time had come.

```go
p, err := drovertest.Perform(ctx, m, "emails", sendEmail, Email{To: "a@example.com"})
// p.Outcome, p.Output, p.Err, p.Job

d, err := drovertest.Drain(ctx, m, "emails", sendEmail, drovertest.DrainConfig{Scheduled: true})
// d.Completed, d.Failed, d.Released, d.Cancelled, d.Attempts
```

## Observability

- Logs go to the `slog.Logger` in each config. A handler logs through `drover.Logger(ctx)`,
  which tags each line with its job's id, queue and attempt and the worker's `ID` under
  `job`, so your log store can show one job's run, attempt by attempt. Handlers' logs go to
  `WorkerConfig.JobLogger` if set, so they can be routed apart from the worker's own.
- Every job keeps each failed attempt's error (`Job.Errors`) and which worker ran it last
  (`Job.AttemptedBy`). For the whole run, as a CI system shows it, set `QueueConfig.History`:
  `Client.Attempts` then lists each attempt with when it started and ended, how, on which
  worker, its error and its log: what its handler logged through `drover.Logger(ctx)` at Info
  and above, up to `WorkerConfig.MaxLog` (64 KiB). The worker sends the log with its
  heartbeats, so `Client.AttemptLog` shows a running attempt's log as of its last one, and
  the rest just before it settles. It costs a row written as each attempt ends and one each
  heartbeat that carries log, all deleted with the job.
- `WorkerConfig.Middleware` wraps every handler: time it there, and continue the trace that
  `Config.Trace` stored on the job (`Job.Trace`) when it was sent. The job is settled on the
  context the handler received, so the settle joins that trace; end the span in
  `Hooks.Settled`, which gets that context, to cover it.
- `drover.SetProgress` reports a running job's progress. A heartbeat carries it to the server
  within `WorkerConfig.ProgressInterval` (5s), sooner than the lease's renewal would.
- `WorkerConfig.Hooks` reports fetches, heartbeats and how each attempt was settled;
  `SupervisorConfig.OnPass` reports each supervisor pass. Neither brings a metrics library
  with it: feed whichever you use. Each hook's first argument is a context with Run's
  values, for a metrics API that takes one.
- `Client.Depth` measures a queue, and `Client.Health` says when each supervisor pass last
  ran. Alert when a pass has not run for several intervals.

### OpenTelemetry

`droverotel` is a module of its own, so drover does not bring OpenTelemetry to programs
that don't use it:

```sh
go get github.com/shutthegoatup/drover/droverotel
```

```go
otl, err := droverotel.New(droverotel.Config{}) // global providers and propagator
c, err := droverpg.New(pool, droverpg.Config{
	Trace:      otl.Trace,
	Supervisor: otl.Supervisor(droverpg.SupervisorConfig{}),
})
w := drover.NewWorker(c, otl.Worker(drover.WorkerConfig{}))
```

`Trace` stores the sender's trace context with each job. `Worker` installs a middleware
that gives each attempt a consumer span, `process <queue>`. The span starts before every
other middleware and ends after the job is settled, so the settle's queries join it. By
default the span starts a trace of its own linked to the sender's, so a job that waits or
retries for hours doesn't stretch the sender's trace; set `Config.ChildOfSender` to nest
it under the sender instead. `Worker` also measures fetches, slot waits, heartbeats and
attempts (`messaging.process.duration`, by queue and outcome), and `Supervisor` measures
the supervisor's passes. Both call your own hooks as well as their own.

Over HTTP, wrap both ends with `otelhttp`, so each request is traced as well:
`droverhttp.ClientConfig{HTTPClient: &http.Client{Transport: otelhttp.NewTransport(nil)}}`
on the worker, and `otelhttp.NewHandler(droverhttp.NewHandler(...), "drover")` on the server.

## Migrations

`Migrator.Migrate`, in `drovermigrate`, creates or upgrades the schema, committing each step
on its own, and is safe to call from every process at start. `MigrateTo` moves it to a given
version, down as well as up.

To run the DDL with the migration tool you already use instead, write drover's migrations
out in its format and add the directory to your deploy:

```sh
go run github.com/shutthegoatup/drover/cmd/drover-migrations@latest -format goose -out db/drover
```

The formats are `goose`, `golang-migrate` and `tern`; CI applies each with the tool itself
and checks it makes the schema `Migrate` makes. Atlas can import the `golang-migrate` files,
though CI does not run Atlas. Point the tool at
a version table of its own, in a schema other than drover's, since the files number drover's
versions from 1. Run the command again after upgrading drover; it replaces the drover files
it wrote before. `drovermigrate.Files` does the same from Go, and `Migrator.Migrations`
gives each step's up and down SQL for anything else.

Choose one way per database. The files record each version in drover's own table as well,
so `Migrate` would find the tool's work done, but a tool cannot apply a step `Migrate` has
already applied: a host that runs the files should call `Migrator.CheckSchema` at start
instead of `Migrate`, and it returns `ErrSchemaBehind` if the files for this drover have
not run yet. Each file takes `Migrate`'s lock, so a stray `Migrate` waits for the tool
rather than racing it.

Migrations are written so the previous release keeps working against the new schema: during a
rolling deploy, the old version's `Migrate` leaves the newer schema alone and carries on, and
CI runs the last release against every change to prove it. The schema records the oldest
drover each migration still works with, so a version too old for it, however many releases
behind, gets `ErrSchemaVersion` from `Migrate` instead of failing as it runs; the release
notes say when a migration leaves older versions behind, and to stop them first. v0.2.0 and
earlier refuse any newer schema, so the release that brings this guarantee is such a
migration itself.

Some steps alter the `job` table, which waits for every open transaction that has touched
it, and every query on `job` then queues behind the step. Sending jobs inside your own
transactions makes such waits likely, so run `Migrate` on a connection with a
`lock_timeout` (`options=-c lock_timeout=5s` in its URL), or set one before the files run,
and retry when it fails. Steps 4 and 13 also build indexes while they hold that lock, so on
a large table reads wait for the build too; their files say how to build the indexes
concurrently instead.

## What to expect

- Delivery is at least once. A handler may run again after its lease is lost, so make it
  safe to repeat; what drover guarantees is that only one attempt settles the job.
- Workers poll: an idle queue is asked every `PollInterval`, backing off to
  `PollIntervalMax` (1s and 5s by default), so a job sent to an idle queue starts within
  that. There is no LISTEN/NOTIFY, so a worker holds no connection of its own and behaves
  the same over HTTP as over Postgres.
- The database is reached through pgx. A `database/sql` transaction on pgx's stdlib driver,
  such as an ORM opens, can still send and settle jobs: `c.With(droverpg.SQLTx(tx))`.
- A job waiting for others is released as soon as the last of them settles. A settle inside
  a REPEATABLE READ or SERIALIZABLE transaction cannot see a job sent to wait for it after
  the transaction began, and neither can a release older than dependencies, running beside
  a newer one during a deploy. The supervisor releases such jobs instead: each pass reads the
  next `BatchSize` rows of the dependency table, so with many jobs waiting it takes several
  passes to reach one. A release older than dependencies also deletes finished jobs past their
  retention without regard to what waits for them, so a job waiting for one it settled and
  then deleted is cancelled as if that job had not completed.
- Every claim and settle leaves a dead row version behind, which Postgres's default
  autovacuum keeps up with. A transaction left open anywhere in the database, though, keeps
  vacuum from reclaiming any of them, and claims slow as they pile up: in the soak test
  below, at 2,000 jobs a second, a claim's p99 went from 4ms to 20ms over the minute one was
  held, and recovered within seconds of its end. Set `idle_in_transaction_session_timeout`,
  and alert on the age of the oldest `backend_xmin` in `pg_stat_activity`.

## Development

Tests that need Postgres read `DROVER_TEST_DATABASE_URL` and skip without it (in CI they
fail). Each test migrates its own schema and drops it afterwards.

```sh
DROVER_TEST_DATABASE_URL=postgres://postgres:test@localhost:5432/postgres go test -race ./...
```

`droverotel` is a module of its own, built against the drover release its `go.mod` names,
so `./...` above leaves it out: test it with `go -C droverotel test -race ./...`. Each
module is released on its own, the root as `vX.Y.Z` and `droverotel` as
`droverotel/vX.Y.Z`, when a merge changes it.

The suite can run on YugabyteDB too, though CI does not: use `-parallel 1`, since schema
changes conflict there when run at once. It skips the tests that read what YugabyteDB does
not report, such as lock waits.

`DROVER_TEST_PLANS=1` also checks every query's plan at a million rows, which takes a few
minutes. `DROVER_TEST_SOAK=1` runs a steady load for a few minutes and logs claim latency
and dead tuples, holding a transaction open in the middle third as a stuck session would;
its doc comment lists the knobs.

Benchmarks and fuzz tests run the same way:

```sh
go test -run '^$' -bench . ./droverpg
go test -run '^$' -fuzz FuzzHandler -fuzztime 30s ./droverhttp
```

See [CONTRIBUTING.md](CONTRIBUTING.md) before sending a change.

Generated code is committed, and CI fails if it is stale. Queries live in
`internal/dbsqlc/*.sql`; the HTTP types, server and client come from
`droverhttp/openapi.json`. After changing either, regenerate:

```sh
go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1 generate -f internal/dbsqlc/sqlc.yaml
go generate ./droverhttp/...
```

`internal/cron/testdata/cases.json` is generated by `internal/cron/testdata/gen.mjs` from cron-parser, the
oracle the cron tests check against.

## Licence

MIT
