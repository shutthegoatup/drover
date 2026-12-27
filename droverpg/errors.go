package droverpg

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/shutthegoatup/drover/internal/invalid"
)

var (
	// ErrQueueInUse reports a queue that another queue names as its dead-letter queue.
	ErrQueueInUse = errors.New("drover: queue is another queue's dead-letter queue")

	// ErrScheduleNotFound reports a schedule that does not exist.
	ErrScheduleNotFound = errors.New("drover: schedule not found")
)

// refused marks as ErrInvalid an error of Postgres refusing the values it was given, such
// as JSON it cannot store or a key too long for its index.
func refused(err error) error {
	if code := pgCode(err); strings.HasPrefix(code, "22") || code == programLimitExceeded {
		return invalid.Wrap(err)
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
