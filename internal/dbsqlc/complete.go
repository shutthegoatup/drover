package dbsqlc

import (
	"uuid"

	"github.com/jackc/pgx/v5"
)

// QueueComplete adds CompleteJob and then ReleaseDependents for the job to b, so that both
// run in the batch's one transaction and one round trip. Completing a job never cancels
// its dependents, so no further generation needs releasing. Read the results with
// ReadComplete.
func QueueComplete(b *pgx.Batch, rewrite func(string) string, arg CompleteJobParams) {
	b.Queue(rewrite(completeJob), arg.Output, arg.ID, arg.Queue, arg.Attempt, arg.Now)
	b.Queue(rewrite(releaseDependents), arg.Now, []uuid.UUID{arg.ID})
}

// ReadComplete reads the results of the statements QueueComplete added, and returns how
// many rows CompleteJob changed.
func ReadComplete(br pgx.BatchResults) (int64, error) {
	tag, err := br.Exec()
	if err != nil {
		return 0, err
	}
	_, err = br.Exec()
	return tag.RowsAffected(), err
}
