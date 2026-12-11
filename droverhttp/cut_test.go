package droverhttp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp"
	"github.com/shutthegoatup/drover/drovertest"
)

// claimsThenWaits claims jobs, then waits out the request, as a fetch does whose claim
// committed just before the host's request timeout.
type claimsThenWaits struct {
	*drovertest.Memory
	fetches atomic.Int32
}

func (c *claimsThenWaits) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	c.fetches.Add(1)
	if _, err := c.Memory.Fetch(ctx, queue, limit); err != nil {
		return nil, err
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// A fetch that ran out of the host's request time may have claimed jobs, so the client must
// not send it again.
func TestFetchCutShortByTheHostIsNotRetried(t *testing.T) {
	b := &claimsThenWaits{Memory: drovertest.NewMemory(drovertest.MemoryConfig{})}
	b.Add("q", 1)
	b.Add("q", 2)
	h := droverhttp.NewHandler(b, droverhttp.HandlerConfig{})
	timeout := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Millisecond)
		defer cancel()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
	c, err := droverhttp.NewClient("http://drover", droverhttp.ClientConfig{
		HTTPClient: &http.Client{Transport: handlerTransport{timeout}},
		Retry:      []time.Duration{time.Millisecond, time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Fetch(t.Context(), "q", 1); err == nil {
		t.Fatal("a fetch that ran out of time succeeded")
	}
	if n := b.fetches.Load(); n != 1 {
		t.Fatalf("the backend fetched %d times, want 1", n)
	}
}

// expiredBackend answers depth only when the request is done.
type expiredBackend struct{ *drovertest.Memory }

func (expiredBackend) Depth(ctx context.Context, _ string) (drover.Depth, error) {
	<-ctx.Done()
	return drover.Depth{}, ctx.Err()
}

// A request the host cut short, by a timeout or by cancelling it while its client still
// listens, gets an answer that says it failed, not an empty 200, and not overloaded, which
// would have the client send it again.
func TestCutShortRequestIsAnswered(t *testing.T) {
	h := droverhttp.NewHandler(expiredBackend{drovertest.NewMemory(drovertest.MemoryConfig{})}, droverhttp.HandlerConfig{Logger: discardLogger()})
	for name, cut := range map[string]func(context.Context) (context.Context, context.CancelFunc){
		"cancelled": func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(ctx)
			cancel()
			return ctx, cancel
		},
		"deadline": func(ctx context.Context) (context.Context, context.CancelFunc) {
			return context.WithTimeout(ctx, time.Millisecond)
		},
	} {
		ctx, cancel := cut(t.Context())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/queues/q/depth", nil).WithContext(ctx))
		cancel()
		var p struct{ Code string }
		_ = json.Unmarshal(rec.Body.Bytes(), &p)
		if rec.Code != http.StatusServiceUnavailable || p.Code != "internal" {
			t.Errorf("%s: answered %d %q, want 503 internal", name, rec.Code, p.Code)
		}
	}
}
