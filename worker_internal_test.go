package drover

import (
	"context"
	"errors"
	"sync/atomic"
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

// The settle uses the deepest context a middleware passed on, so what an outer middleware
// put there reaches it even when an inner one returns without calling the handler.
func TestCallRecordsDeepestContext(t *testing.T) {
	t.Parallel()
	type key string
	with := func(k key) Middleware {
		return func(next Handler) Handler {
			return func(ctx context.Context, job *RawJob) error {
				return next(context.WithValue(ctx, k, true), job)
			}
		}
	}
	stop := func(Handler) Handler {
		return func(context.Context, *RawJob) error { return errors.New("refused") }
	}
	handler := func(ctx context.Context, _ *RawJob) error { return nil }
	for _, tc := range []struct {
		name       string
		middleware []Middleware
		want, not  []key
	}{
		{"handler reached", []Middleware{with("outer"), with("inner")}, []key{"outer", "inner"}, nil},
		{"short-circuited", []Middleware{with("outer"), stop, with("inner")}, []key{"outer"}, []key{"inner"}},
	} {
		w := &Worker{cfg: WorkerConfig{Middleware: tc.middleware}}
		var seen atomic.Pointer[context.Context]
		_ = w.call(t.Context(), &registration{handler: handler}, &RawJob{}, &seen)
		p := seen.Load()
		if p == nil {
			t.Fatalf("%s: no context recorded", tc.name)
		}
		for _, k := range tc.want {
			if (*p).Value(k) == nil {
				t.Errorf("%s: recorded context lacks %q", tc.name, k)
			}
		}
		for _, k := range tc.not {
			if (*p).Value(k) != nil {
				t.Errorf("%s: recorded context has %q", tc.name, k)
			}
		}
	}
}
