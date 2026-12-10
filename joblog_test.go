package drover

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestAttemptLogChunks(t *testing.T) {
	l := attemptLog{unsent: []byte("héllo")}
	c := l.chunk(2)
	if c == nil || c.text != "h" || c.seq != 0 {
		t.Fatalf("first chunk %+v, want the whole runes that fit", c)
	}
	if again := l.chunk(2); again != c {
		t.Fatalf("unacknowledged chunk not resent: %+v", again)
	}
	l.acked(c)
	if c := l.chunk(1); c != nil {
		t.Fatalf("chunk %+v from a budget smaller than the next rune", c)
	}
	c = l.chunk(10)
	if c == nil || c.text != "éllo" || c.seq != 1 {
		t.Fatalf("second chunk %+v", c)
	}
	l.acked(c)
	if c := l.chunk(10); c != nil {
		t.Fatalf("chunk %+v with nothing left", c)
	}
}

func TestAttemptLogIsCapped(t *testing.T) {
	w := &Worker{cfg: WorkerConfig{MaxLog: 5}}
	a := &attempt{}
	for _, s := range []string{"abc", "defg", "more"} {
		if n, err := (logWriter{w, a}).Write([]byte(s)); n != len(s) || err != nil {
			t.Fatalf("Write(%q) = %d, %v", s, n, err)
		}
	}
	if got, want := string(a.log.unsent), "abcde[drover: log cut at WorkerConfig.MaxLog]\n"; got != want {
		t.Fatalf("kept %q, want %q", got, want)
	}
}

// Cleaned as it is written, a chunk taken from the log is never cut afterwards.
func TestAttemptLogIsCleanedAsWritten(t *testing.T) {
	w := &Worker{cfg: WorkerConfig{MaxLog: 1 << 20}}
	a := &attempt{}
	if _, err := (logWriter{w, a}).Write([]byte("a\x00\xff")); err != nil {
		t.Fatal(err)
	}
	if c := a.log.chunk(4); c == nil || c.text != "a�" {
		t.Fatalf("chunk %+v, want whole cleaned runes", c)
	}
}

func TestExtendKeepsEachLogChunkOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{History: true})
	declare(t, c, "plain", QueueConfig{})
	id := send(t, c, "q", 1).ID
	plain := send(t, c, "plain", 1).ID
	j, p := fetchOne(t, c, "q"), fetchOne(t, c, "plain")
	if !j.History || p.History {
		t.Fatalf("History = %v and %v, want true for the queue that keeps it", j.History, p.History)
	}
	stale := j.Lease()
	stale.Attempt++
	for _, hb := range []Heartbeat{
		{Lease: j.Lease(), Log: "a\x00b\xff\n"},
		{Lease: j.Lease(), Log: "a\x00b\xff\n"},
		{Lease: j.Lease(), Log: "c\n", LogSeq: 1},
		{Lease: stale, Log: "stale\n", LogSeq: 2},
		{Lease: p.Lease(), Log: "plain\n"},
	} {
		if _, err := c.Extend(ctx, hb); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := c.AttemptLog(ctx, id, 1); err != nil || got != "a�b�\nc\n" {
		t.Errorf("log %q, %v", got, err)
	}
	if got, err := c.AttemptLog(ctx, plain, 1); err != nil || got != "" {
		t.Errorf("a queue without history logged %q, %v", got, err)
	}
}

func TestWorkerKeepsEachAttemptsLog(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{Now: time.Now})
	declare(t, c, "q", QueueConfig{History: true, MaxAttempts: 2, RetryDelay: -1, Lease: 3 * time.Second})
	declare(t, c, "plain", QueueConfig{})
	id := send(t, c, "q", 1).ID
	plain := send(t, c, "plain", 1).ID

	done := make(chan struct{}, 2)
	w := NewWorker(c, WorkerConfig{
		Logger:       c.logger,
		JobLogger:    slog.New(slog.DiscardHandler),
		PollInterval: 10 * time.Millisecond,
	})
	w.Handle("q", func(ctx context.Context, j *RawJob) error {
		log := Logger(ctx)
		if j.Attempt == 1 {
			log.InfoContext(ctx, "first try", "k", 1)
			log.DebugContext(ctx, "not kept")
			// Logged before the attempt ends, by a heartbeat a third of the way into its lease.
			deadline := time.Now().Add(5 * time.Second)
			for {
				got, err := c.AttemptLog(ctx, j.ID, 1)
				if err != nil {
					return err
				}
				if strings.Contains(got, "first try") {
					break
				}
				if time.Now().After(deadline) {
					t.Error("the running attempt's log never arrived")
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			return errors.New("try again")
		}
		log.With("step", 2).WithGroup("g").InfoContext(ctx, "second", "x", 1)
		done <- struct{}{}
		return nil
	})
	w.Handle("plain", func(ctx context.Context, j *RawJob) error {
		Logger(ctx).InfoContext(ctx, "not kept")
		done <- struct{}{}
		return nil
	})
	ctx, stop := context.WithCancel(t.Context())
	ran := make(chan error, 1)
	go func() { ran <- w.Run(ctx) }()
	<-done
	<-done
	stop()
	if err := <-ran; err != nil {
		t.Fatal(err)
	}

	got, err := c.Attempts(t.Context(), id)
	if err != nil || len(got) != 2 {
		t.Fatalf("attempts %+v, %v", got, err)
	}
	for i, want := range [][]string{{`msg="first try"`, "k=1"}, {"msg=second", "step=2", "g.x=1"}} {
		log := got[i].Log
		for _, s := range want {
			if !strings.Contains(log, s) {
				t.Errorf("attempt %d log %q lacks %q", i+1, log, s)
			}
		}
		if strings.Contains(log, "not kept") || strings.Contains(log, "job.id") {
			t.Errorf("attempt %d log %q keeps a debug line or the job's tags", i+1, log)
		}
	}
	if log, err := c.AttemptLog(t.Context(), plain, 1); err != nil || log != "" {
		t.Errorf("a queue without history logged %q, %v", log, err)
	}
}
