package dbsqlc

// JobQueries are the statements on the job table, by name, for tests of their plans.
var JobQueries = map[string]string{
	"CancelJob":       cancelJob,
	"CancelLease":     cancelLease,
	"ClaimJobs":       claimJobs,
	"CompleteJob":     completeJob,
	"CompleteJobByID": completeJobByID,
	"DebounceJob":     debounceJob,
	"DeleteFinished":  deleteFinished,
	"DeleteQueueJobs": deleteQueueJobs,
	"Depth":           depth,
	"ExpiredLeases":   expiredLeases,
	"ExtendLeases":    extendLeases,
	"FailJobs":        failJobs,
	"GetJob":          getJob,
	"InsertJobs":      insertJobs,
	"JobsByKey":       jobsByKey,
	"LeaseOutcome":    leaseOutcome,
	"ListAvailable":   listAvailable,
	"ListFinished":    listFinished,
	"ListRunning":     listRunning,
	"ListScheduled":   listScheduled,
	"PromoteJobs":     promoteJobs,
	"ReleaseJob":      releaseJob,
	"RetryJob":        retryJob,
}
