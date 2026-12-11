package drover

import (
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

var (
	// ErrQueueNotFound reports a queue that does not exist.
	ErrQueueNotFound = errors.New("drover: queue not found")

	// ErrQueueInUse reports a queue that another queue names as its dead-letter queue.
	ErrQueueInUse = errors.New("drover: queue is another queue's dead-letter queue")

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

	// ErrScheduleNotFound reports a schedule that does not exist.
	ErrScheduleNotFound = errors.New("drover: schedule not found")

	// ErrSchemaVersion reports a database schema newer than this version of drover can work
	// with: Migrate returns it when a step it does not know is breaking, MigrateTo whenever
	// the schema is at a version it does not know.
	ErrSchemaVersion = errors.New("drover: the schema is newer than this version of drover")
	// ErrSchemaBehind reports, from CheckSchema, a schema missing steps this drover needs.
	ErrSchemaBehind = errors.New("drover: the schema is older than this version of drover")

	// ErrInvalid reports a call that could never succeed as made, such as a job Send or
	// SendMany refuses: the caller's mistake, not the database's.
	ErrInvalid = errors.New("drover: invalid argument")
)

// invalidError keeps its cause's message and adds ErrInvalid to its chain.
type invalidError struct{ err error }

func (e invalidError) Error() string   { return e.err.Error() }
func (e invalidError) Unwrap() []error { return []error{ErrInvalid, e.err} }

func invalidf(format string, args ...any) error {
	return invalidError{fmt.Errorf(format, args...)}
}

// refused marks as ErrInvalid an error of Postgres refusing the values it was given, such
// as JSON it cannot store or a key too long for its index.
func refused(err error) error {
	if code := pgCode(err); strings.HasPrefix(code, "22") || code == programLimitExceeded {
		return invalidError{err}
	}
	return err
}

func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

const (
	uniqueViolation      = "23505"
	foreignKeyViolation  = "23503"
	undefinedTable       = "42P01"
	invalidSchemaName    = "3F000"
	serializationFailure = "40001"
	deadlockDetected     = "40P01"
	internalError        = "XX000"
	inFailedTransaction  = "25P02"
	programLimitExceeded = "54000"
)

// raced reports a transaction that failed uncommitted because it raced another, so that
// running it again may succeed: a serialization failure, or a deadlock, as a settle that
// locks a job and then its dependents can meet a send needing both. YugabyteDB reports
// some races only at commit, as an internal error.
func raced(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == serializationFailure || pgErr.Code == deadlockDetected ||
		pgErr.Code == internalError && strings.HasPrefix(pgErr.Message, "Commit of transaction that requires restart")
}
