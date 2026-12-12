package droverhttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp"
	"github.com/shutthegoatup/drover/droverhttp/droverhttptest"
)

func TestProtocolOnPostgres(t *testing.T) {
	url := os.Getenv("DROVER_TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("DROVER_TEST_DATABASE_URL is not set")
		}
		t.Skip("DROVER_TEST_DATABASE_URL is not set")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema := fmt.Sprintf("droverhttp_test_%x", rand.Uint64())
	c, err := drover.New(pool, drover.Config{Schema: schema})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.DeclareQueue(t.Context(), "q", drover.QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	t.Run("a job's dependencies cross the wire", func(t *testing.T) {
		if err := c.DeclareQueue(t.Context(), "deps", drover.QueueConfig{}); err != nil {
			t.Fatal(err)
		}
		parent, err := c.Send(t.Context(), "deps", "parent")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Send(t.Context(), "deps", "child", drover.AfterFinished(parent.ID)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.CancelJob(t.Context(), parent.ID); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger(), Send: true}))
		defer srv.Close()
		hc, err := droverhttp.NewClient(srv.URL, droverhttp.ClientConfig{})
		if err != nil {
			t.Fatal(err)
		}
		jobs, err := hc.Fetch(t.Context(), "deps", 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs) != 1 || !slices.Equal(jobs[0].DependsOn, []uuid.UUID{parent.ID}) {
			t.Fatalf("fetched %+v, want the child depending on %s", jobs, parent.ID)
		}
	})
	t.Run("attempt errors cross the wire", func(t *testing.T) {
		ctx := t.Context()
		if err := c.DeclareQueue(ctx, "dead", drover.QueueConfig{}); err != nil {
			t.Fatal(err)
		}
		if err := c.DeclareQueue(ctx, "flaky", drover.QueueConfig{MaxAttempts: 2, RetryDelay: -1, DeadLetter: "dead"}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Send(ctx, "flaky", 1); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger()}))
		defer srv.Close()
		hc, err := droverhttp.NewClient(srv.URL, droverhttp.ClientConfig{})
		if err != nil {
			t.Fatal(err)
		}
		for n := range 2 {
			jobs, err := hc.Fetch(drover.WithWorkerID(ctx, "remote"), "flaky", 1)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("attempt %d: fetched %d jobs, %v", n+1, len(jobs), err)
			}
			if len(jobs[0].Errors) != n {
				t.Fatalf("attempt %d carries %d errors, want %d", n+1, len(jobs[0].Errors), n)
			}
			if err := hc.Fail(ctx, jobs[0].Lease(), drover.Failure{Error: json.RawMessage(fmt.Sprintf(`{"n": %d}`, n+1))}); err != nil {
				t.Fatal(err)
			}
		}
		dead, err := hc.Fetch(ctx, "dead", 1)
		if err != nil || len(dead) != 1 || dead[0].Origin == nil {
			t.Fatalf("fetched %+v, %v; want the dead letter", dead, err)
		}
		errs := dead[0].Origin.Errors
		if len(errs) != 2 || errs[1].Attempt != 2 || strings.ReplaceAll(string(errs[1].Error), " ", "") != `{"n":2}` || errs[1].At.IsZero() || errs[1].Worker != "remote" {
			t.Fatalf("origin errors = %+v, want both attempts'", errs)
		}
	})
	t.Run("an attempt's log crosses the wire", func(t *testing.T) {
		ctx := t.Context()
		if err := c.DeclareQueue(ctx, "logged", drover.QueueConfig{History: true}); err != nil {
			t.Fatal(err)
		}
		sent, err := c.Send(ctx, "logged", 1)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger(), MaxBodyBytes: 64 << 10}))
		defer srv.Close()
		hc, err := droverhttp.NewClient(srv.URL, droverhttp.ClientConfig{})
		if err != nil {
			t.Fatal(err)
		}
		jobs, err := hc.Fetch(ctx, "logged", 1)
		if err != nil || len(jobs) != 1 || !jobs[0].History {
			t.Fatalf("fetched %+v, %v; want a job that keeps history", jobs, err)
		}
		// The first chunk is resent, as after a lost reply. The last would not fit the body
		// limit if each < were escaped as JSON for HTML.
		tags := strings.Repeat("<", 40<<10)
		for i, chunk := range []string{"one\n", "one\n", "t\x00o\n", tags} {
			if _, err := hc.Extend(ctx, drover.Heartbeat{Lease: jobs[0].Lease(), Log: chunk, LogSeq: max(i-1, 0)}); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := c.AttemptLog(ctx, sent.ID, 1); err != nil || got != "one\nt\uFFFDo\n"+tags {
			t.Fatalf("log %q, %v; want each chunk once", got, err)
		}
	})
	t.Run("a paused queue serves no jobs over the wire", func(t *testing.T) {
		ctx := t.Context()
		if err := c.DeclareQueue(ctx, "paused", drover.QueueConfig{}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Send(ctx, "paused", 1); err != nil {
			t.Fatal(err)
		}
		if err := c.PauseQueue(ctx, "paused"); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger()}))
		defer srv.Close()
		hc, err := droverhttp.NewClient(srv.URL, droverhttp.ClientConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if jobs, err := hc.Fetch(ctx, "paused", 1); err != nil || len(jobs) != 0 {
			t.Fatalf("fetched %+v, %v from a paused queue", jobs, err)
		}
		if err := c.ResumeQueue(ctx, "paused"); err != nil {
			t.Fatal(err)
		}
		if jobs, err := hc.Fetch(ctx, "paused", 1); err != nil || len(jobs) != 1 {
			t.Fatalf("fetched %+v, %v from a resumed queue, want its job", jobs, err)
		}
	})
	t.Run("sends are off by default", func(t *testing.T) {
		h := droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger()})
		req := httptest.NewRequest("POST", "/jobs", strings.NewReader(`{"jobs":[{"queue":"q","id":"`+uuid.NewV7().String()+`"}]}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"unsupported"`) {
			t.Fatalf("send without HandlerConfig.Send: %d %s", rec.Code, rec.Body)
		}
	})
	t.Run("send over the wire", func(t *testing.T) {
		testSend(t, c)
	})
	t.Run("data Postgres refuses is a bad request", func(t *testing.T) {
		h := droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger(), Send: true})
		id := uuid.NewV7().String()
		for _, r := range []struct{ path, body string }{
			{"/jobs", `{"jobs":[{"queue":"q","id":"` + id + `","data":"\u0000"}]}`},
			{"/jobs", `{"jobs":[{"queue":"q\u0000","id":"` + id + `"}]}`},
			{"/jobs", `{"jobs":[{"queue":"q","id":"` + id + `","unique":{"key":"\u0000","scope":"queued"}}]}`},
			{"/jobs", `{"jobs":[{"queue":"q","id":"` + id + `","data":[1e400,"\u0000"]}]}`},
			{"/jobs", `{"jobs":[{"queue":"q","id":"` + id + `","data":"\ud800"}]}`},
			{"/jobs", `{"jobs":[{"queue":"q","id":"` + id + `","data":1e-20000}]}`},
			{"/jobs", `{"jobs":[{"queue":"q","id":"` + id + `","data":"` + "\xff" + `"}]}`},
			{"/jobs", `{"jobs":[{"queue":"q","id":"` + id + `","unique":{"key":"` + randomHex(12000) + `","scope":"queued"}}]}`},
			{"/queues/q%00/fetch", `{"limit":1}`},
			{"/leases/extend", `{"leases":[{"queue":"q\u0000","id":"` + id + `","attempt":1}]}`},
		} {
			req := httptest.NewRequest("POST", r.path, strings.NewReader(r.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("POST %s %s: %d %s", r.path, r.body, rec.Code, rec.Body)
			}
		}
		req := httptest.NewRequest("POST", "/jobs", strings.NewReader(`{"jobs":[{"queue":"send","id":"`+id+`","data":"\\u0000"}]}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("an escaped backslash before u0000: %d %s", rec.Code, rec.Body)
		}
	})
	droverhttptest.TestProtocol(t, droverhttptest.Protocol{
		Sends:        true,
		Handler:      droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger(), Send: true}),
		Queue:        "q",
		MissingQueue: "missing",
		Add: func(t *testing.T, queue string, data any) uuid.UUID {
			sent, err := c.Send(t.Context(), queue, data)
			if err != nil {
				t.Fatal(err)
			}
			return sent.ID
		},
	})
}

func testSend(t *testing.T, c *drover.Client) {
	ctx := t.Context()
	if err := c.DeclareQueue(ctx, "send", drover.QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	// The first send's answer is lost after the server committed it.
	var lost atomic.Bool
	h := droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger(), Send: true})
	flaky := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/jobs" && lost.CompareAndSwap(false, true) {
			h.ServeHTTP(httptest.NewRecorder(), r)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		h.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(flaky)
	defer srv.Close()
	hc, err := droverhttp.NewClient(srv.URL, droverhttp.ClientConfig{Retry: []time.Duration{time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}

	parent := uuid.NewV7()
	runAt := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	sent, err := hc.Send(ctx,
		droverhttp.Message{Queue: "send", ID: parent, Data: map[string]int{"n": 1}, Priority: 7, MaxAttempts: 3, Tags: []string{"x", "y"}, Group: "acme"},
		droverhttp.Message{Queue: "send", Data: json.RawMessage(`"child"`), RunAt: runAt, AfterFinished: []uuid.UUID{parent}},
		droverhttp.Message{Queue: "send", Data: 3, Unique: droverhttp.Unique{Key: "k", Scope: droverhttp.ScopePeriod, Period: time.Hour}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !lost.Load() {
		t.Fatal("no answer was lost")
	}
	for i, s := range sent {
		if s.Duplicate || s.ID == (uuid.UUID{}) {
			t.Fatalf("job %d of a retried send = %+v, want it sent", i, s)
		}
	}
	if sent[0].ID != parent {
		t.Errorf("sent %s, want the chosen id %s", sent[0].ID, parent)
	}
	p, err := c.GetJob(ctx, parent)
	if err != nil {
		t.Fatal(err)
	}
	if string(p.Data) != `{"n": 1}` || p.Priority != 7 || p.MaxAttempts != 3 || !slices.Equal(p.Tags, []string{"x", "y"}) || p.Group != "acme" {
		t.Errorf("parent = %+v", p)
	}
	child, err := c.GetJob(ctx, sent[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if child.State != drover.StatePending || !child.RunAt.Equal(runAt) || !slices.Equal(child.DependsOn, []uuid.UUID{parent}) {
		t.Errorf("child = %+v, want it pending on %s until %v", child, parent, runAt)
	}
	keyed, err := c.GetJob(ctx, sent[2].ID)
	if err != nil {
		t.Fatal(err)
	}
	if keyed.Key != "k" {
		t.Errorf("keyed job holds key %q", keyed.Key)
	}

	again, err := hc.Send(ctx,
		droverhttp.Message{Queue: "send", ID: parent},
		droverhttp.Message{Queue: "send", Unique: droverhttp.Unique{Key: "k", Scope: droverhttp.ScopePeriod, Period: time.Hour}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if want := []drover.Sent{{ID: parent, Duplicate: true}, {ID: keyed.ID, Duplicate: true}}; !slices.Equal(again, want) {
		t.Errorf("sending duplicates = %+v, want %+v", again, want)
	}
	d, err := hc.Send(ctx, droverhttp.Message{Queue: "send", Data: 1, Debounce: "d", Delay: time.Hour, Tags: []string{"old"}})
	if err != nil {
		t.Fatal(err)
	}
	d2, err := hc.Send(ctx, droverhttp.Message{Queue: "send", Data: 2, Debounce: "d", Delay: time.Hour, Tags: []string{"new"}})
	if err != nil {
		t.Fatal(err)
	}
	if d2[0] != (drover.Sent{ID: d[0].ID, Duplicate: true}) {
		t.Errorf("debounce = %+v, want job %s replaced", d2, d[0].ID)
	}
	if j, err := c.GetJob(ctx, d[0].ID); err != nil || !slices.Equal(j.Tags, []string{"new"}) {
		t.Errorf("debounced job's tags = %v, %v; want the newest send's", j.Tags, err)
	}

	if _, err := hc.Send(ctx, droverhttp.Message{Queue: "send", DependsOn: []uuid.UUID{uuid.NewV7()}}); !errors.Is(err, drover.ErrJobNotFound) {
		t.Errorf("depending on a missing job: err = %v, want ErrJobNotFound", err)
	}
	if _, err := hc.Send(ctx, droverhttp.Message{Queue: "missing"}); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Errorf("sending to a missing queue: err = %v, want ErrQueueNotFound", err)
	}
	x := uuid.NewV7()
	if _, err := hc.Send(ctx, droverhttp.Message{Queue: "send", ID: x, DependsOn: []uuid.UUID{x}}); !errors.Is(err, drover.ErrInvalid) {
		t.Errorf("a job depending on itself: err = %v, want ErrInvalid", err)
	}
}

func randomHex(n int) string {
	b := make([]byte, n/2)
	for i := range b {
		b[i] = byte(rand.Uint32())
	}
	return fmt.Sprintf("%x", b)
}
