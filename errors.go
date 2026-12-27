package drover

import "errors"

var (
	// ErrQueueNotFound reports a queue that does not exist.
	ErrQueueNotFound = errors.New("drover: queue not found")

	// ErrJobNotFound reports a job that does not exist, or no longer does.
	ErrJobNotFound = errors.New("drover: job not found")

	// ErrLeaseLost reports an attempt that no longer holds its job: its lease expired, the
	// job was cancelled, or another outcome was recorded for it.
	ErrLeaseLost = errors.New("drover: lease lost")

	// ErrDuplicate reports a job that cannot take back its key because a newer job holds it.
	ErrDuplicate = errors.New("drover: a newer job holds the key")

	// ErrJobState reports a job in a state the operation does not apply to.
	ErrJobState = errors.New("drover: job is in the wrong state")

	// ErrShutdown is the cause of a handler's context cancelled because its worker is
	// stopping. The worker gives the job back, unspent.
	ErrShutdown = errors.New("drover: worker shutting down")

	// ErrTimeLimit is the cause of a handler's context cancelled because the attempt ran
	// out of its queue's TimeLimit.
	ErrTimeLimit = errors.New("drover: attempt time limit exceeded")

	// ErrInvalid reports a call that could never succeed as made, such as a job Send or
	// SendMany refuses: the caller's mistake, not the database's.
	ErrInvalid = errors.New("drover: invalid argument")
)
