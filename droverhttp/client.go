package droverhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"uuid"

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
	// the server answers 503 overloaded, before it claimed anything. Each wait is shortened
	// by up to a quarter at random. A Retry-After header is honoured, lengthened by up to a
	// quarter at random so that the clients it held back do not return together. Default
	// 100ms, 500ms, 2s. Use an empty non-nil slice to disable retries.
	Retry []time.Duration

	// MaxRetryAfter is the longest Retry-After the client waits out; a longer one ends the
	// retries. Default 30s.
	MaxRetryAfter time.Duration
}

// Client speaks the lease protocol to a Handler. It is a drover.Transport, so a
// drover.Worker can run on it.
type Client struct {
	api *wire.ClientWithResponses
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
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	if cfg.Retry == nil {
		cfg.Retry = []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second}
	}
	if cfg.MaxRetryAfter <= 0 {
		cfg.MaxRetryAfter = 30 * time.Second
	}
	for _, d := range cfg.Retry {
		if d < 0 {
			return nil, fmt.Errorf("droverhttp: negative retry wait %v", d)
		}
	}
	api, err := wire.NewClientWithResponses(baseURL, wire.WithHTTPClient(retrier{cfg.HTTPClient, cfg.Retry, cfg.MaxRetryAfter}))
	if err != nil {
		return nil, fmt.Errorf("droverhttp: %w", err)
	}
	return &Client{api}, nil
}

// Code names a problem the server answered.
type Code string

const (
	CodeBadRequest    Code = Code(wire.BadRequest)
	CodeNotFound      Code = Code(wire.NotFound)
	CodeTooLarge      Code = Code(wire.TooLarge)
	CodeForbidden     Code = Code(wire.Forbidden)
	CodeUnsupported   Code = Code(wire.Unsupported)
	CodeQueueNotFound Code = Code(wire.QueueNotFound)
	CodeJobNotFound   Code = Code(wire.JobNotFound)
	CodeLeaseLost     Code = Code(wire.LeaseLost)
	CodeOverloaded    Code = Code(wire.Overloaded)
	CodeInternal      Code = Code(wire.Internal)
)

// Error is a problem the server answered. errors.Is reports drover.ErrInvalid,
// drover.ErrQueueNotFound, drover.ErrJobNotFound and drover.ErrLeaseLost for their codes.
type Error struct {
	Status int
	Code   Code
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
	switch e.Code {
	case CodeBadRequest:
		return target == drover.ErrInvalid
	case CodeQueueNotFound:
		return target == drover.ErrQueueNotFound
	case CodeJobNotFound:
		return target == drover.ErrJobNotFound
	case CodeLeaseLost:
		return target == drover.ErrLeaseLost
	}
	return false
}

// answerError is the error of an answer the generated client did not decode as a success.
func answerError(resp *http.Response, body []byte) error {
	if resp.StatusCode < 400 {
		return fmt.Errorf("droverhttp: the server answered %d with a %q body the client could not decode",
			resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	e := &Error{Status: resp.StatusCode}
	var p wire.Problem
	if json.Unmarshal(body, &p) == nil {
		e.Code, e.Detail = Code(p.Code), p.Detail
	}
	return e
}

// Fetch implements drover.Transport. The jobs' lease and deadline count from when the
// request was sent.
func (c *Client) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	sent := time.Now()
	resp, err := c.api.FetchJobsWithResponse(context.WithValue(ctx, notRepeatable{}, true), queue, wire.FetchRequest{Limit: limit, Worker: drover.WorkerID(ctx)})
	if err != nil {
		return nil, err
	}
	if resp.JSON200 == nil {
		return nil, answerError(resp.HTTPResponse, resp.Body)
	}
	if len(resp.JSON200.Jobs) > limit {
		return nil, fmt.Errorf("droverhttp: fetch answered %d jobs, asked for %d", len(resp.JSON200.Jobs), limit)
	}
	jobs := make([]*drover.RawJob, len(resp.JSON200.Jobs))
	for i, w := range resp.JSON200.Jobs {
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
		// The handler refuses a NUL anywhere in a body, as Postgres would.
		log := strings.ReplaceAll(hb.Log, "\x00", "\uFFFD")
		req.Leases[i] = wire.LeaseBeat{Queue: hb.Lease.Queue, ID: hb.Lease.ID, Attempt: hb.Lease.Attempt, Progress: hb.Progress, Log: log, LogSeq: hb.LogSeq}
	}
	// HTML escaping would make a log of <, > and & six times its size on the wire.
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(req); err != nil {
		return nil, err
	}
	resp, err := c.api.ExtendLeasesWithBodyWithResponse(ctx, "application/json", &body)
	if err != nil {
		return nil, err
	}
	if resp.JSON200 == nil {
		return nil, answerError(resp.HTTPResponse, resp.Body)
	}
	if len(resp.JSON200.Leases) != len(beats) {
		return nil, fmt.Errorf("droverhttp: extend answered %d leases, sent %d", len(resp.JSON200.Leases), len(beats))
	}
	out := make([]drover.Extension, len(beats))
	for i, e := range resp.JSON200.Leases {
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

// settled is a settle's error: none if the server answered 204.
func settled(resp *http.Response, body []byte) error {
	if resp.StatusCode != http.StatusNoContent {
		return answerError(resp, body)
	}
	return nil
}

// Complete implements drover.Transport.
func (c *Client) Complete(ctx context.Context, l drover.Lease, output json.RawMessage) error {
	resp, err := c.api.CompleteJobWithResponse(ctx, l.Queue, l.ID, wire.CompleteRequest{Attempt: l.Attempt, Output: output})
	if err != nil {
		return err
	}
	return settled(resp.HTTPResponse, resp.Body)
}

// Fail implements drover.Transport.
func (c *Client) Fail(ctx context.Context, l drover.Lease, f drover.Failure) error {
	resp, err := c.api.FailJobWithResponse(ctx, l.Queue, l.ID, wire.FailRequest{Attempt: l.Attempt, Error: f.Error, RetryAfterMS: millis(f.RetryAfter)})
	if err != nil {
		return err
	}
	return settled(resp.HTTPResponse, resp.Body)
}

// Release implements drover.Transport.
func (c *Client) Release(ctx context.Context, l drover.Lease, delay time.Duration) error {
	resp, err := c.api.ReleaseJobWithResponse(ctx, l.Queue, l.ID, wire.ReleaseRequest{Attempt: l.Attempt, DelayMS: millis(delay)})
	if err != nil {
		return err
	}
	return settled(resp.HTTPResponse, resp.Body)
}

// Cancel implements drover.Transport.
func (c *Client) Cancel(ctx context.Context, l drover.Lease, reason json.RawMessage) error {
	resp, err := c.api.CancelJobWithResponse(ctx, l.Queue, l.ID, wire.CancelRequest{Attempt: l.Attempt, Reason: reason})
	if err != nil {
		return err
	}
	return settled(resp.HTTPResponse, resp.Body)
}

// Depth counts the queue's ready and running jobs.
func (c *Client) Depth(ctx context.Context, queue string) (drover.Depth, error) {
	resp, err := c.api.QueueDepthWithResponse(ctx, queue)
	if err != nil {
		return drover.Depth{}, err
	}
	if resp.JSON200 == nil {
		return drover.Depth{}, answerError(resp.HTTPResponse, resp.Body)
	}
	return drover.Depth{Available: resp.JSON200.Available, Running: resp.JSON200.Running}, nil
}

// Message is one job for Client.Send, with the options drover's SendOptions of the same
// names set.
type Message struct {
	Queue string
	// ID is the job's id. By default the client picks a new UUIDv7, before the first try,
	// so that a retried send cannot add the job twice.
	ID uuid.UUID
	// Data is encoded as JSON, unless it is a json.RawMessage.
	Data any
	// RunAt makes the job ready at that time; Delay makes it ready that long after the server
	// takes the send. Set one at most.
	RunAt       time.Time
	Delay       time.Duration
	Priority    int
	MaxAttempts int
	// Unique, if its Key is set, makes the job a duplicate of another holding the key.
	Unique Unique
	// Debounce, if set, is the key of drover.Debounce. Only in a send of one message.
	Debounce      string
	DependsOn     []uuid.UUID
	AfterFinished []uuid.UUID
	// Tags are drover.Tags. A server older than tags ignores them.
	Tags []string
	// Group, if set, is drover.Group. A server older than groups ignores it.
	Group string
}

// Unique makes a job a duplicate of another holding Key, in the Scope of drover.UniqueFor
// (with Period), drover.UniqueWhileQueued or drover.UniqueWhileUnfinished.
type Unique struct {
	Key    string
	Scope  Scope
	Period time.Duration
}

// Scope says which other jobs holding a key make a job a duplicate.
type Scope string

const (
	ScopePeriod     Scope = Scope(wire.Period)
	ScopeQueued     Scope = Scope(wire.Queued)
	ScopeUnfinished Scope = Scope(wire.Unfinished)
)

// Send sends the jobs as drover.Client.SendMany does: all of them, or none, each duplicate
// reporting the job that took its place. Once the client has retried the request, though,
// it cannot tell a duplicate of a job that already had the id sent from one its own
// earlier try made, and reports it sent. A debounce is retried only when the server
// refused it unseen, as a fetch is. A server older than sending answers 404 with
// CodeNotFound; one that does not accept sends, with CodeUnsupported.
func (c *Client) Send(ctx context.Context, msgs ...Message) ([]drover.Sent, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	req := wire.SendRequest{Jobs: make([]wire.SendJob, len(msgs))}
	for i, m := range msgs {
		data, ok := m.Data.(json.RawMessage)
		if !ok {
			var err error
			if data, err = json.Marshal(m.Data); err != nil {
				return nil, fmt.Errorf("droverhttp: encoding data for %q: %w", m.Queue, err)
			}
		}
		id := m.ID
		if id == (uuid.UUID{}) {
			id = uuid.NewV7()
		}
		req.Jobs[i] = wire.SendJob{
			Queue: m.Queue, ID: id, Data: data, RunAt: m.RunAt, DelayMS: millis(m.Delay),
			Priority: m.Priority, MaxAttempts: m.MaxAttempts, Debounce: m.Debounce,
			Unique:    wire.Unique{Key: m.Unique.Key, Scope: wire.UniqueScope(m.Unique.Scope), PeriodMS: millis(m.Unique.Period)},
			DependsOn: m.DependsOn, AfterFinished: m.AfterFinished, Tags: m.Tags, Group: m.Group,
		}
	}
	var tries int
	ctx = context.WithValue(ctx, triesKey{}, &tries)
	for _, m := range msgs {
		if m.Debounce != "" {
			// A repeated debounce could find its first try's job claimed, and add another.
			ctx = context.WithValue(ctx, notRepeatable{}, true)
		}
	}
	resp, err := c.api.SendJobsWithResponse(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.JSON200 == nil {
		return nil, answerError(resp.HTTPResponse, resp.Body)
	}
	if len(resp.JSON200.Jobs) != len(msgs) {
		return nil, fmt.Errorf("droverhttp: send answered %d jobs, sent %d", len(resp.JSON200.Jobs), len(msgs))
	}
	sent := make([]drover.Sent, len(msgs))
	for i, r := range resp.JSON200.Jobs {
		sent[i] = drover.Sent{ID: r.ID, Duplicate: r.Duplicate}
		if tries > 1 && r.Duplicate && r.ID == req.Jobs[i].ID {
			sent[i].Duplicate = false
		}
	}
	return sent, nil
}

// notRepeatable marks the context of a request that must not be sent twice.
type notRepeatable struct{}

// triesKey keys a *int in a request's context that counts the times it was sent.
type triesKey struct{}

// retrier sends requests, retrying them after a network error, a 5xx or a 429.
type retrier struct {
	http     *http.Client
	waits    []time.Duration
	maxAfter time.Duration
}

func (r retrier) Do(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	once := ctx.Value(notRepeatable{}) != nil
	tries, _ := ctx.Value(triesKey{}).(*int)
	for try := 0; ; try++ {
		if tries != nil {
			*tries++
		}
		if try > 0 && req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return nil, err
			}
			req.Body = body
		}
		resp, err := r.http.Do(req)
		wait, again := retryable(resp, err, once)
		if !again || try == len(r.waits) || wait > r.maxAfter || ctx.Err() != nil {
			return resp, err
		}
		if resp != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			resp.Body.Close()
		}
		d := r.waits[try] - rand.N(r.waits[try]/4+1)
		if wait > 0 {
			d = max(d, wait+rand.N(wait/4+1))
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(d):
		}
	}
}

// retryable reports whether to try again, and the least wait the server asked for. A
// request that must not repeat is retried only when the server refused it unseen.
func retryable(resp *http.Response, err error, once bool) (time.Duration, bool) {
	if err != nil {
		return 0, !once
	}
	if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
		return 0, false
	}
	secs, _ := strconv.ParseInt(resp.Header.Get("Retry-After"), 10, 64)
	wait := time.Duration(min(max(secs, 0), math.MaxInt64/int64(time.Second))) * time.Second
	if !once {
		return wait, true
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		return 0, false
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(body))
	var p wire.Problem
	return wait, json.Unmarshal(body, &p) == nil && p.Code == wire.Overloaded
}
