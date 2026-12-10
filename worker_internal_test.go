package drover

import (
	"testing"
	"time"
)

func TestWorkerNamesItself(t *testing.T) {
	if id := NewWorker(nil, WorkerConfig{}).cfg.ID; id == "" {
		t.Error("a worker without an ID has none")
	}
	if id := NewWorker(nil, WorkerConfig{ID: "w"}).cfg.ID; id != "w" {
		t.Errorf("ID = %q, want the one given", id)
	}
}

// Doubling a long PollInterval once overflowed into a negative wait and panicked.
func TestPollDelay(t *testing.T) {
	for _, cfg := range []WorkerConfig{
		{},
		{PollInterval: 5 * time.Second, PollIntervalMax: time.Minute},
		{PollInterval: time.Hour, PollIntervalMax: 24 * time.Hour},
	} {
		w := NewWorker(nil, cfg)
		full := w.cfg.PollInterval
		for n := range 100 {
			if d := w.pollDelay(n); d < full*3/4 || d > full {
				t.Fatalf("%+v: delay %d = %v, want %v less up to a quarter", cfg, n, d, full)
			}
			full = min(2*full, w.cfg.PollIntervalMax)
		}
	}
}
