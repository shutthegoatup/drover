// Package drover is a job queue whose workers lease jobs.
//
// It holds what every part of the queue shares: the [Job], the [SendOption]s it is sent
// with, and the [Lease] (queue, id and attempt) a worker holds it by. A [Worker] runs
// handlers for its queues through a [Transport], which leases ready jobs, renews their
// leases and ends each with exactly one of Complete, Fail, Release or Cancel.
//
// Every claim of a job is a new attempt, so a worker whose lease ran out and was reclaimed
// cannot settle the job: it gets [ErrLeaseLost]. Repeating a settle that succeeded succeeds
// again, so a worker may retry one whose answer it never received, until another attempt
// claims the job or it is deleted: the repeat then gets [ErrLeaseLost], though the first
// counted.
//
// The queue itself is elsewhere:
//
//   - droverpg keeps it in Postgres: it sends jobs, inside your transaction if you like, and
//     is a Transport for workers with a database connection.
//   - droverhttp serves it to workers without one, and is their Transport.
//   - drovermigrate creates and upgrades its schema.
//   - drovertest keeps it in memory, for tests.
package drover
