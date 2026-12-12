package droverhttp_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/getkin/kin-openapi/openapi3"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp"
	"github.com/shutthegoatup/drover/droverhttp/droverhttptest"
	"github.com/shutthegoatup/drover/drovertest"
)

func TestProtocolOnMemory(t *testing.T) {
	// A queue name that needs escaping in a path.
	const queue = "renders/a b?"
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{queue}})
	droverhttptest.TestProtocol(t, droverhttptest.Protocol{
		Handler:      droverhttp.NewHandler(m, droverhttp.HandlerConfig{Send: true}),
		Queue:        queue,
		MissingQueue: "missing",
		Add:          func(_ *testing.T, queue string, data any) uuid.UUID { return m.Add(queue, data) },
		Sends:        true,
	})
}

var _ droverhttp.Sender = (*drovertest.Memory)(nil)

func TestSpecIsValid(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromData(droverhttp.Spec())
	if err != nil {
		t.Fatal(err)
	}
	if err := doc.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestBodyTooLarge(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q"}})
	h := droverhttp.NewHandler(m, droverhttp.HandlerConfig{MaxBodyBytes: 64})
	rec := httptest.NewRecorder()
	body := `{"limit":1,"pad":"` + strings.Repeat("x", 100) + `"}`
	req := httptest.NewRequest("POST", "/queues/q/fetch", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413: %s", rec.Code, rec.Body)
	}
}

// Newer clients send fields an older server does not know, such as a fetch's worker; the
// server must ignore them rather than refuse the request.
func TestUnknownFieldsAreIgnored(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q"}})
	id := m.Add("q", 1)
	h := droverhttp.NewHandler(m, droverhttp.HandlerConfig{})
	post := func(path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest("POST", path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	if rec := post("/queues/q/fetch", `{"limit":1,"from_the_future":{"x":[1]}}`); rec.Code != http.StatusOK {
		t.Fatalf("fetch with an unknown field: %d %s", rec.Code, rec.Body)
	}
	beat := `{"leases":[{"queue":"q","id":"` + id.String() + `","attempt":1,"from_the_future":"x"}],"from_the_future":1}`
	if rec := post("/leases/extend", beat); rec.Code != http.StatusOK {
		t.Fatalf("extend with unknown fields: %d %s", rec.Code, rec.Body)
	}
}

func TestAuthorize(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	var seen []string
	h := droverhttp.NewHandler(m, droverhttp.HandlerConfig{
		Authorize: func(_ *http.Request, queue string, op droverhttp.Op) error {
			seen = append(seen, queue+":"+string(op))
			if queue == "secret" {
				return errors.New("not yours")
			}
			return nil
		},
	})
	srv := httptest.NewServer(h)
	defer srv.Close()
	c, err := droverhttp.NewClient(srv.URL, droverhttp.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Fetch(t.Context(), "open", 1); err != nil {
		t.Fatal(err)
	}
	_, err = c.Fetch(t.Context(), "secret", 1)
	var herr *droverhttp.Error
	if !errors.As(err, &herr) || herr.Status != http.StatusForbidden || !strings.Contains(herr.Detail, "not yours") {
		t.Fatalf("fetch from a forbidden queue: err = %v", err)
	}
	_, err = c.Extend(t.Context(),
		drover.Heartbeat{Lease: drover.Lease{Queue: "open", ID: uuid.NewV7(), Attempt: 1}},
		drover.Heartbeat{Lease: drover.Lease{Queue: "secret", ID: uuid.NewV7(), Attempt: 1}},
	)
	if !errors.As(err, &herr) || herr.Status != http.StatusForbidden {
		t.Fatalf("extend naming a forbidden queue: err = %v", err)
	}
	_, err = c.Send(t.Context(), droverhttp.Message{Queue: "open"}, droverhttp.Message{Queue: "secret"}, droverhttp.Message{Queue: "open"})
	if !errors.As(err, &herr) || herr.Status != http.StatusForbidden {
		t.Fatalf("send naming a forbidden queue: err = %v", err)
	}
	_, err = c.Send(t.Context(), droverhttp.Message{Queue: "open"})
	if !errors.As(err, &herr) || herr.Status != http.StatusNotFound || herr.Code != droverhttp.CodeUnsupported {
		t.Fatalf("send to a backend that cannot: err = %v, want 404 unsupported", err)
	}
	want := "open:fetch,secret:fetch,open:extend,secret:extend,open:send,secret:send,open:send"
	if got := strings.Join(seen, ","); got != want {
		t.Errorf("authorized %s, want %s", got, want)
	}
}

func TestMaxInFlight(t *testing.T) {
	block := make(chan struct{})
	entered := make(chan struct{})
	slow := &blockingBackend{Memory: drovertest.NewMemory(drovertest.MemoryConfig{}), entered: entered, block: block}
	h := droverhttp.NewHandler(slow, droverhttp.HandlerConfig{MaxInFlight: 1})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/queues/q/depth", nil))
	}()
	<-entered
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/queues/q/depth", nil))
	close(block)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("second request: %d, Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
}

type blockingBackend struct {
	*drovertest.Memory
	entered chan struct{}
	block   chan struct{}
}

func (b *blockingBackend) Depth(ctx context.Context, queue string) (drover.Depth, error) {
	close(b.entered)
	<-b.block
	return b.Memory.Depth(ctx, queue)
}

// The client retries settles through 5xx and 429, and never retries a fetch.
func TestClientRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var settles, fetches atomic.Int32
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/fetch") {
				fetches.Add(1)
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			switch settles.Add(1) {
			case 1:
				w.WriteHeader(http.StatusBadGateway)
			case 2:
				w.Header().Set("Retry-After", "3")
				w.WriteHeader(http.StatusTooManyRequests)
			default:
				w.WriteHeader(http.StatusNoContent)
			}
		})
		c, err := droverhttp.NewClient("http://drover.test", droverhttp.ClientConfig{
			HTTPClient: &http.Client{Transport: handlerTransport{h}},
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := c.Complete(t.Context(), drover.Lease{Queue: "q", ID: uuid.NewV7(), Attempt: 1}, nil); err != nil {
			t.Fatal(err)
		}
		if settles.Load() != 3 {
			t.Errorf("%d settle requests, want 3", settles.Load())
		}
		if took := time.Since(start); took < 3*time.Second {
			t.Errorf("retries took %v; Retry-After asked for 3s", took)
		}
		if _, err := c.Fetch(t.Context(), "q", 1); err == nil {
			t.Fatal("fetch succeeded against a failing server")
		}
		if fetches.Load() != 1 {
			t.Errorf("%d fetch requests, want 1", fetches.Load())
		}
	})
}

// handlerTransport serves requests from a handler in-process, so tests need no sockets.
type handlerTransport struct{ h http.Handler }

func (t handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, r)
	return rec.Result(), nil
}

func TestClientErrors(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q", "a b/c%"}})
	c, err := droverhttp.NewClient("http://drover.test/prefix/", droverhttp.ClientConfig{
		HTTPClient: &http.Client{Transport: handlerTransport{http.StripPrefix("/prefix", droverhttp.NewHandler(m, droverhttp.HandlerConfig{}))}},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := m.Add("a b/c%", 1)
	jobs, err := c.Fetch(t.Context(), "a b/c%", 1)
	if err != nil || len(jobs) != 1 || jobs[0].ID != id {
		t.Fatalf("fetch from a queue whose name needs escaping = %v, %v", jobs, err)
	}
	if err := c.Complete(t.Context(), jobs[0].Lease(), nil); err != nil {
		t.Fatalf("complete in that queue: %v", err)
	}
	if _, err := c.Fetch(t.Context(), "missing", 1); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Errorf("fetch from a missing queue: err = %v, want ErrQueueNotFound", err)
	}
	err = c.Complete(t.Context(), drover.Lease{Queue: "q", ID: uuid.NewV7(), Attempt: 1}, nil)
	if !errors.Is(err, drover.ErrLeaseLost) {
		t.Errorf("completing an unknown job: err = %v, want ErrLeaseLost", err)
	}
	if _, err := droverhttp.NewClient("ftp://x", droverhttp.ClientConfig{}); err == nil {
		t.Error("NewClient accepted an ftp URL")
	}
}

// A worker runs over HTTP exactly as over Postgres, with durations counted locally.
func TestWorkerOverHTTP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second, Queues: []string{"q"}})
		h := droverhttp.NewHandler(m, droverhttp.HandlerConfig{})
		c, err := droverhttp.NewClient("http://drover.test", droverhttp.ClientConfig{
			HTTPClient: &http.Client{Transport: handlerTransport{h}},
		})
		if err != nil {
			t.Fatal(err)
		}
		id := m.Add("q", map[string]int{"n": 7})
		w := drover.NewWorker(c, drover.WorkerConfig{Logger: discardLogger()})
		drover.Work(w, "q", func(ctx context.Context, j *drover.Job[map[string]int]) error {
			time.Sleep(55 * time.Second)
			return drover.SetOutput(ctx, j.Data["n"]*6)
		})
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		time.Sleep(2 * time.Minute)
		stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		j := m.Job(id)
		if j.State != drover.StateCompleted || string(j.Output) != "42" {
			t.Fatalf("job = %s, output %s", j.State, j.Output)
		}
		if n := len(m.Extends()); n != 5 {
			t.Errorf("%d heartbeats over a 55s job renewed every 10s, want 5", n)
		}
	})
}

func TestTagsOverHTTP(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q"}})
	h := droverhttp.NewHandler(m, droverhttp.HandlerConfig{Send: true})
	c, err := droverhttp.NewClient("http://drover.test", droverhttp.ClientConfig{
		HTTPClient: &http.Client{Transport: handlerTransport{h}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sent, err := c.Send(t.Context(), droverhttp.Message{Queue: "q", Data: 1, Tags: []string{"b", "a"}})
	if err != nil {
		t.Fatal(err)
	}
	if j := m.Job(sent[0].ID); !slices.Equal(j.Tags, []string{"b", "a"}) {
		t.Errorf("sent tags %v, want b, a", j.Tags)
	}
	jobs, err := c.Fetch(t.Context(), "q", 1)
	if err != nil || len(jobs) != 1 || !slices.Equal(jobs[0].Tags, []string{"b", "a"}) {
		t.Fatalf("fetched %v, %v; want the job with its tags", jobs, err)
	}
	if _, err := c.Send(t.Context(), droverhttp.Message{Queue: "q", Tags: []string{strings.Repeat("é", 100)}}); !errors.Is(err, drover.ErrInvalid) {
		t.Errorf("a tag of 200 bytes: err = %v, want ErrInvalid", err)
	}
}

func TestGroupOverHTTP(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q"}, MaxRunningPerGroup: 1})
	h := droverhttp.NewHandler(m, droverhttp.HandlerConfig{Send: true})
	c, err := droverhttp.NewClient("http://drover.test", droverhttp.ClientConfig{
		HTTPClient: &http.Client{Transport: handlerTransport{h}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sent, err := c.Send(t.Context(),
		droverhttp.Message{Queue: "q", Data: 1, Group: "acme"},
		droverhttp.Message{Queue: "q", Data: 2, Group: "acme"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if j := m.Job(sent[1].ID); j.Group != "acme" {
		t.Errorf("sent group %q, want acme", j.Group)
	}
	jobs, err := c.Fetch(t.Context(), "q", 5)
	if err != nil || len(jobs) != 1 || jobs[0].ID != sent[0].ID || jobs[0].Group != "acme" {
		t.Fatalf("fetched %v, %v; want the group's first job alone, with its group", jobs, err)
	}
}

// A fetch is retried only on a 503 overloaded, and a Retry-After past the longest retry
// wait ends the retries.
func TestClientRetryLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		var status atomic.Int32
		retryAfter := "1"
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/problem+json")
			w.Header().Set("Retry-After", retryAfter)
			w.WriteHeader(int(status.Load()))
			w.Write([]byte(`{"title":"x","status":0,"code":"overloaded"}`))
		})
		c, err := droverhttp.NewClient("http://drover.test", droverhttp.ClientConfig{
			HTTPClient:    &http.Client{Transport: handlerTransport{h}},
			Retry:         []time.Duration{time.Second, 2 * time.Second},
			MaxRetryAfter: 10 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name       string
			status     int
			retryAfter string
			want       int32
		}{
			{"fetch, 503 overloaded", 503, "1", 3},
			{"fetch, 500 overloaded", 500, "1", 1},
			{"fetch, Retry-After past the longest wait", 503, "60", 1},
			{"fetch, Retry-After that overflows a Duration", 503, "9223372036854775807", 1},
		} {
			calls.Store(0)
			status.Store(int32(tc.status))
			retryAfter = tc.retryAfter
			_, err := c.Fetch(t.Context(), "q", 1)
			var herr *droverhttp.Error
			if !errors.As(err, &herr) || herr.Code != droverhttp.CodeOverloaded {
				t.Errorf("%s: err = %v", tc.name, err)
			}
			if n := calls.Load(); n != tc.want {
				t.Errorf("%s: %d requests, want %d", tc.name, n, tc.want)
			}
		}
	})
}

func TestClientRejectsNegativeRetry(t *testing.T) {
	if _, err := droverhttp.NewClient("http://x", droverhttp.ClientConfig{Retry: []time.Duration{-time.Second}}); err == nil {
		t.Fatal("NewClient accepted a negative retry wait")
	}
}

// A success the client cannot decode is a decode error, not a problem with status 200.
func TestClientUndecodableSuccess(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte("<html>proxy</html>"))
	})
	c, err := droverhttp.NewClient("http://drover.test", droverhttp.ClientConfig{HTTPClient: &http.Client{Transport: handlerTransport{h}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Fetch(t.Context(), "q", 1)
	var herr *droverhttp.Error
	if err == nil || errors.As(err, &herr) || !strings.Contains(err.Error(), "text/html") {
		t.Fatalf("err = %v, want a decode error naming the content type", err)
	}
}
