package dbsqlc

import "github.com/jackc/pgx/v5"

// QueueClaim adds GateQueue and then ClaimJobs to b, so that both run in the batch's one
// transaction and one round trip. Read their results with ReadClaim.
func QueueClaim(b *pgx.Batch, rewrite func(string) string, arg ClaimJobsParams) {
	b.Queue(rewrite(gateQueue), arg.Queue)
	b.Queue(rewrite(claimJobs), arg.Worker, arg.Now, arg.Queue, arg.Max, arg.AfterGroup)
}

// ReadClaim reads the results of the statements QueueClaim added.
func ReadClaim(br pgx.BatchResults) (GateQueueRow, []Job, error) {
	var gate GateQueueRow
	if err := br.QueryRow().Scan(&gate.QueueExists, &gate.Limited, &gate.History, &gate.Grouped); err != nil {
		return gate, nil, err
	}
	rows, err := br.Query()
	if err != nil {
		return gate, nil, err
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Job])
	return gate, jobs, err
}
