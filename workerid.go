package drover

import (
	"context"
	"fmt"
	"os"
)

type workerIDKey struct{}

// WithWorkerID returns ctx carrying the id of the worker fetching under it. Fetch records
// it on each job it leases, as Job.AttemptedBy. A Worker sets it from WorkerConfig.ID; a
// Transport that fetches some other way passes it on, as droverhttp's client does.
func WithWorkerID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, workerIDKey{}, id)
}

// WorkerID returns the worker id ctx carries, or "".
func WorkerID(ctx context.Context) string {
	id, _ := ctx.Value(workerIDKey{}).(string)
	return id
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return fmt.Sprintf("%s:%d", host, os.Getpid())
}
