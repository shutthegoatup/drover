package droverpg

import (
	"log/slog"
	"testing"

	"github.com/shutthegoatup/drover"
)

func benchClient(b *testing.B) *Client {
	c, _ := newClient(b, Config{Logger: slog.New(slog.DiscardHandler)})
	declare(b, c, "q", QueueConfig{})
	return c
}

func BenchmarkSend(b *testing.B) {
	c := benchClient(b)
	ctx := b.Context()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.Send(ctx, "q", 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkSendMany(b *testing.B) {
	const batch = 100
	c := benchClient(b)
	ctx := b.Context()
	msgs := make([]drover.Message, batch)
	for i := range msgs {
		msgs[i] = drover.Message{Queue: "q", Data: i}
	}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.SendMany(ctx, msgs...); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "jobs/s")
}

// BenchmarkFetchComplete leases and completes one job per iteration, from a queue that
// holds them all beforehand.
func BenchmarkFetchComplete(b *testing.B) {
	c := benchClient(b)
	ctx := b.Context()
	msgs := make([]drover.Message, 0, 1000)
	for left := b.N; left > 0; left -= len(msgs) {
		msgs = msgs[:0]
		for i := range min(left, cap(msgs)) {
			msgs = append(msgs, drover.Message{Queue: "q", Data: i})
		}
		if _, err := c.SendMany(ctx, msgs...); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			jobs, err := c.Fetch(ctx, "q", 1)
			if err != nil || len(jobs) != 1 {
				b.Errorf("fetched %d jobs: %v", len(jobs), err)
				return
			}
			if err := c.Complete(ctx, jobs[0].Lease(), nil); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
