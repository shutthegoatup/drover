package droverhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp/internal/wire"
)

// ClientConfig configures a Client. The zero value is ready to use.
type ClientConfig struct {
	// HTTPClient sends the requests; its Transport adds any authentication. Default
	// http.DefaultClient.
	HTTPClient *http.Client

	// Retry is the wait before each retry of a request that may safely repeat, after a
	// network error, a 5xx or a 429. Every request may but fetch, which is retried only when
	// the server reports it overloaded, before it claimed anything. Each wait is shortened by
	// up to a quarter at random. A Retry-After header waits longer if it says so. Default
	// 100ms, 500ms, 2s. Use an empty non-nil slice to disable retries.
	Retry []time.Duration
}

// Client speaks the lease protocol to a Handler. It is a drover.Transport, so a
// drover.Worker can run on it.
type Client struct {
	base  *url.URL
	http  *http.Client
	retry []time.Duration
}

var _ drover.Transport = (*Client)(nil)

// NewClient returns a Client for the protocol served at baseURL.
func NewClient(baseURL string, cfg ClientConfig) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("droverhttp: base URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("droverhttp: base URL %q is not http or https", baseURL)
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	if cfg.Retry == nil {
		cfg.Retry = []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second}
	}
	return &Client{base: u, http: cfg.HTTPClient, retry: cfg.Retry}, nil
}

// Error is a problem the server reported that has no drover sentinel. errors.Is matches
// drover.ErrQueueNotFound and drover.ErrLeaseLost for those problems.
type Error struct {
	Status int
	Code   string
	Detail string
}

func (e *Error) Error() string {
	if e.Detail == "" {
		return fmt.Sprintf("droverhttp: %d %s", e.Status, e.Code)
	}
	return fmt.Sprintf("droverhttp: %d %s: %s", e.Status, e.Code, e.Detail)
}

// Is matches the drover sentinel for the problem's code.
func (e *Error) Is(target error) bool {
	switch wire.ProblemCode(e.Code) {
	case wire.QueueNotFound:
		return target == drover.ErrQueueNotFound
	case wire.LeaseLost:
		return target == drover.ErrLeaseLost
	}
	return false
}

// Fetch implements drover.Transport. The jobs' lease and deadline count from when the
// request was sent.
func (c *Client) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	sent := time.Now()
	var resp wire.FetchResponse
	if err := c.do(ctx, http.MethodPost, c.queuePath(queue, "fetch"), wire.FetchRequest{Limit: limit}, &resp, false); err != nil {
		return nil, err
	}
	if len(resp.Jobs) > limit {
		return nil, fmt.Errorf("droverhttp: fetch answered %d jobs, asked for %d", len(resp.Jobs), limit)
	}
	jobs := make([]*drover.RawJob, len(resp.Jobs))
	for i, w := range resp.Jobs {
		if w.LeaseMS <= 0 {
			return nil, fmt.Errorf("droverhttp: fetch answered job %s with no lease", w.ID)
		}
		jobs[i] = fromWire(w, sent)
	}
	return jobs, nil
}

// Extend implements drover.Transport. Durations count from when the request was sent.
func (c *Client) Extend(ctx context.Context, beats ...drover.Heartbeat) ([]drover.Extension, error) {
	if len(beats) == 0 {
		return nil, nil
	}
	req := wire.ExtendRequest{Leases: make([]wire.LeaseBeat, len(beats))}
	for i, hb := range beats {
		req.Leases[i] = wire.LeaseBeat{Queue: hb.Lease.Queue, ID: hb.Lease.ID, Attempt: hb.Lease.Attempt, Progress: hb.Progress}
	}
	var resp wire.ExtendResponse
	if err := c.do(ctx, http.MethodPost, "/leases/extend", req, &resp, true); err != nil {
		return nil, err
	}
	if len(resp.Leases) != len(beats) {
		return nil, fmt.Errorf("droverhttp: extend answered %d leases, sent %d", len(resp.Leases), len(beats))
	}
	out := make([]drover.Extension, len(beats))
	for i, e := range resp.Leases {
		if l := beats[i].Lease; e.Queue != l.Queue || e.ID != l.ID || e.Attempt != l.Attempt {
			return nil, fmt.Errorf("droverhttp: extend answer %d is for %s attempt %d, not %s attempt %d", i, e.ID, e.Attempt, l.ID, l.Attempt)
		}
		out[i] = drover.Extension{
			Lease: beats[i].Lease, Held: e.Held,
			LeaseLeft: duration(e.LeaseMS), DeadlineLeft: duration(e.DeadlineMS),
		}
	}
	return out, nil
}

// Complete implements drover.Transport.
func (c *Client) Complete(ctx context.Context, l drover.Lease, output json.RawMessage) error {
	return c.do(ctx, http.MethodPost, c.jobPath(l, "complete"), wire.CompleteRequest{Attempt: l.Attempt, Output: output}, nil, true)
}

// Fail implements drover.Transport.
func (c *Client) Fail(ctx context.Context, l drover.Lease, f drover.Failure) error {
	body := wire.FailRequest{Attempt: l.Attempt, Error: f.Error, RetryAfterMS: millis(f.RetryAfter)}
	return c.do(ctx, http.MethodPost, c.jobPath(l, "fail"), body, nil, true)
}

// Release implements drover.Transport.
func (c *Client) Release(ctx context.Context, l drover.Lease, delay time.Duration) error {
	return c.do(ctx, http.MethodPost, c.jobPath(l, "release"), wire.ReleaseRequest{Attempt: l.Attempt, DelayMS: millis(delay)}, nil, true)
}

// Cancel implements drover.Transport.
func (c *Client) Cancel(ctx context.Context, l drover.Lease, reason json.RawMessage) error {
	return c.do(ctx, http.MethodPost, c.jobPath(l, "cancel"), wire.CancelRequest{Attempt: l.Attempt, Reason: reason}, nil, true)
}

// Depth counts the queue's ready and running jobs.
func (c *Client) Depth(ctx context.Context, queue string) (drover.Depth, error) {
	var resp wire.Depth
	if err := c.do(ctx, http.MethodGet, c.queuePath(queue, "depth"), nil, &resp, true); err != nil {
		return drover.Depth{}, err
	}
	return drover.Depth{Available: resp.Available, Running: resp.Running}, nil
}

func (c *Client) queuePath(queue, action string) string {
	return "/queues/" + url.PathEscape(queue) + "/" + action
}

func (c *Client) jobPath(l drover.Lease, action string) string {
	return "/queues/" + url.PathEscape(l.Queue) + "/jobs/" + l.ID.String() + "/" + action
}

// do sends the request, retrying it if it may repeat, and decodes a 2xx answer into out.
func (c *Client) do(ctx context.Context, method, path string, in, out any, repeatable bool) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	for try := 0; ; try++ {
		wait, err := c.once(ctx, method, path, body, out)
		var herr *Error
		overloaded := errors.As(err, &herr) && wire.ProblemCode(herr.Code) == wire.Overloaded
		if wait < 0 || !(repeatable || overloaded) || try == len(c.retry) {
			return err
		}
		d := c.retry[try]
		d = max(d-rand.N(d/4+1), wait)
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(d):
		}
	}
}

// once sends the request once. It returns a negative wait if the error is final, or how
// long the server asked to wait before a retry.
func (c *Client) once(ctx context.Context, method, path string, body []byte, out any) (time.Duration, error) {
	// path is escaped already; JoinPath would also clean it, which a queue named ".." breaks.
	u := *c.base
	u.RawPath = c.base.EscapedPath() + path
	unescaped, err := url.PathUnescape(u.RawPath)
	if err != nil {
		return -1, err
	}
	u.Path = unescaped
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return -1, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json, application/problem+json")
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return -1, err
		}
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 == 2 {
		if out == nil {
			io.Copy(io.Discard, resp.Body)
			return -1, nil
		}
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return -1, fmt.Errorf("droverhttp: decoding %s %s: %w", method, path, err)
		}
		return -1, nil
	}
	e := &Error{Status: resp.StatusCode}
	var p wire.Problem
	if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&p) == nil {
		e.Code, e.Detail = string(p.Code), p.Detail
	}
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
		secs, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
		return time.Duration(max(secs, 0)) * time.Second, e
	}
	return -1, e
}
