// Package drover is a Postgres job queue whose workers lease jobs.
//
// A [Client] sends jobs to named queues, inside the caller's transaction if it is given
// one with [Client.With]. [Client.Fetch] leases ready jobs; each carries a [Lease] (queue,
// id and attempt) that the worker renews with [Client.Extend] and ends with exactly one of
// [Client.Complete], [Client.Fail], [Client.Release] or [Client.Cancel]. Every claim of a
// job is a new attempt, so a worker whose lease ran out and was reclaimed cannot settle
// the job: it gets [ErrLeaseLost]. Repeating a settle that succeeded succeeds again, so a
// worker may retry one whose answer it never received, until another attempt claims the job
// or retention deletes it: the repeat then gets [ErrLeaseLost], though the first counted.
//
// A [Supervisor] must run somewhere against the same schema. It makes deferred and
// retrying jobs ready, fails attempts whose lease ran out, fires schedules and deletes
// finished jobs past their queue's retention. A [Worker] on a [Client] runs one unless
// [WorkerConfig].NoSupervisor is set; supervisors on one schema share the work safely.
//
// Every statement's cost depends on the rows it touches, not on the size of the job table.
package drover
