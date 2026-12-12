package droverhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"uuid"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp/internal/wire"
)

// Backend is what a Handler serves: a *drover.Client, or a *drovertest.Memory in tests.
type Backend interface {
	drover.Transport
	Depth(ctx context.Context, queue string) (drover.Depth, error)
}

// Sender is what a Backend also implements to accept sends, as a *drover.Client does. Unless
// HandlerConfig.Send is set and the Backend is a Sender, the Handler answers a send 404,
// with code unsupported.
type Sender interface {
	Send(ctx context.Context, queue string, data any, opts ...drover.SendOption) (drover.Sent, error)
	SendMany(ctx context.Context, msgs ...drover.Message) ([]drover.Sent, error)
	GetJob(ctx context.Context, id uuid.UUID) (*drover.RawJob, error)
}

// Op names an operation, for Authorize.
type Op string

const (
	OpFetch    Op = "fetch"
	OpExtend   Op = "extend"
	OpComplete Op = "complete"
	OpFail     Op = "fail"
	OpRelease  Op = "release"
	OpCancel   Op = "cancel"
	OpDepth    Op = "depth"
	OpSend     Op = "send"
)

var ops = map[string]Op{
	"FetchJobs":    OpFetch,
	"ExtendLeases": OpExtend,
	"CompleteJob":  OpComplete,
	"FailJob":      OpFail,
	"ReleaseJob":   OpRelease,
	"CancelJob":    OpCancel,
	"QueueDepth":   OpDepth,
	"SendJobs":     OpSend,
}

// HandlerConfig configures a Handler. The zero value is ready to use, and authorizes every
// request: authenticate in middleware or Authorize.
type HandlerConfig struct {
	// Authorize, if set, decides whether the request may do op on the queue. An error
	// answers 403 with its message.
	Authorize func(r *http.Request, queue string, op Op) error

	// MaxInFlight bounds the requests served at once; past it, requests are answered 503
	// with Retry-After. Default no bound.
	MaxInFlight int

	// MaxFetch bounds a fetch's limit. Default 1,000.
	MaxFetch int

	// MaxLeases bounds the leases in one extend. Default 10,000.
	MaxLeases int

	// Send makes the Handler accept sends, if its Backend is a Sender. Authorize then sees
	// OpSend, for each queue a send names.
	Send bool

	// MaxSend bounds the jobs in one send. Default 1,000.
	MaxSend int

	// MaxBodyBytes bounds a request body. Default 16 MiB.
	MaxBodyBytes int64

	// Logger receives errors the backend returned. Default slog.Default().
	Logger *slog.Logger
}

type handler struct {
	b        Backend
	cfg      HandlerConfig
	inFlight chan struct{}
	mux      *http.ServeMux
}

// NewHandler returns the protocol's http.Handler over b. Mount it under any prefix with
// http.StripPrefix.
func NewHandler(b Backend, cfg HandlerConfig) http.Handler {
	if cfg.MaxFetch <= 0 {
		cfg.MaxFetch = 1000
	}
	if cfg.MaxLeases <= 0 {
		cfg.MaxLeases = 10000
	}
	if cfg.MaxSend <= 0 {
		cfg.MaxSend = 1000
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 16 << 20
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	h := &handler{b: b, cfg: cfg, mux: http.NewServeMux()}
	if cfg.MaxInFlight > 0 {
		h.inFlight = make(chan struct{}, cfg.MaxInFlight)
	}
	strict := wire.NewStrictHandlerWithOptions(server{h}, []wire.StrictMiddlewareFunc{h.authorize},
		wire.StrictHTTPServerOptions{
			RequestErrorHandlerFunc:  badRequest,
			ResponseErrorHandlerFunc: h.writeError,
		})
	wire.HandlerWithOptions(strict, wire.StdHTTPServerOptions{
		BaseRouter:       validatingMux{h.mux},
		ErrorHandlerFunc: badRequest,
	})
	h.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeProblem(w, http.StatusNotFound, wire.NotFound, r.Method+" "+r.URL.Path+" is not part of the protocol")
	})
	return h
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.inFlight != nil {
		select {
		case h.inFlight <- struct{}{}:
			defer func() { <-h.inFlight }()
		default:
			w.Header().Set("Retry-After", "1")
			writeProblem(w, http.StatusServiceUnavailable, wire.Overloaded, "too many requests in flight")
			return
		}
	}
	r.Body = http.MaxBytesReader(w, r.Body, h.cfg.MaxBodyBytes)
	h.mux.ServeHTTP(w, r)
}

// problem is an error answered as an RFC 9457 problem.
type problem struct {
	status int
	code   wire.ProblemCode
	detail string
}

func (p *problem) Error() string { return p.detail }

func (h *handler) authorize(next wire.StrictHandlerFunc, operationID string) wire.StrictHandlerFunc {
	op := ops[operationID]
	return func(ctx context.Context, w http.ResponseWriter, r *http.Request, req any) (any, error) {
		if h.cfg.Authorize == nil {
			return next(ctx, w, r, req)
		}
		for _, q := range queuesOf(r, req) {
			if err := h.cfg.Authorize(r, q, op); err != nil {
				return nil, &problem{http.StatusForbidden, wire.Forbidden, err.Error()}
			}
		}
		return next(ctx, w, r, req)
	}
}

// queuesOf returns the distinct queues a request acts on.
func queuesOf(r *http.Request, req any) []string {
	var named []string
	switch req := req.(type) {
	case wire.ExtendLeasesRequestObject:
		for _, l := range req.Body.Leases {
			named = append(named, l.Queue)
		}
	case wire.SendJobsRequestObject:
		for _, j := range req.Body.Jobs {
			named = append(named, j.Queue)
		}
	default:
		return []string{r.PathValue("queue")}
	}
	seen := map[string]bool{}
	var queues []string
	for _, q := range named {
		if !seen[q] {
			seen[q] = true
			queues = append(queues, q)
		}
	}
	return queues
}

func (h *handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var p *problem
	switch {
	case r.Context().Err() != nil:
		// Not overloaded, which tells a client the request was refused unseen: the backend may
		// have acted on it, as a fetch that claimed jobs, so it must not be sent again blindly.
		// A client gone by now reads nothing; one the host cut off still learns it failed.
		writeProblem(w, http.StatusServiceUnavailable, wire.Internal, "the request was cut short: "+r.Context().Err().Error())
	case errors.As(err, &p):
		writeProblem(w, p.status, p.code, p.detail)
	case errors.Is(err, drover.ErrInvalid):
		writeProblem(w, http.StatusBadRequest, wire.BadRequest, err.Error())
	case errors.Is(err, drover.ErrQueueNotFound):
		writeProblem(w, http.StatusNotFound, wire.QueueNotFound, err.Error())
	case errors.Is(err, drover.ErrJobNotFound):
		writeProblem(w, http.StatusNotFound, wire.JobNotFound, err.Error())
	case errors.Is(err, drover.ErrLeaseLost):
		writeProblem(w, http.StatusConflict, wire.LeaseLost, err.Error())
	default:
		h.cfg.Logger.ErrorContext(r.Context(), "droverhttp: request failed", "path", r.URL.Path, "error", err)
		writeProblem(w, http.StatusInternalServerError, wire.Internal, "")
	}
}

func badRequest(w http.ResponseWriter, _ *http.Request, err error) {
	writeProblem(w, http.StatusBadRequest, wire.BadRequest, err.Error())
}

func writeProblem(w http.ResponseWriter, status int, code wire.ProblemCode, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(wire.Problem{Title: http.StatusText(status), Status: status, Detail: detail, Code: code})
}

// validatingMux registers each generated route behind a check of the request against the
// spec's operation.
type validatingMux struct{ *http.ServeMux }

func (m validatingMux) HandleFunc(pattern string, next func(http.ResponseWriter, *http.Request)) {
	rt, ok := specRoutes()[pattern]
	if !ok {
		panic("droverhttp: no operation in the spec for " + pattern)
	}
	m.ServeMux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		if err := validate(r, rt); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeProblem(w, http.StatusRequestEntityTooLarge, wire.TooLarge, err.Error())
			} else {
				badRequest(w, r, err)
			}
			return
		}
		next(w, r)
	})
}

type specRoute struct {
	route      *routers.Route
	pathParams []string
}

var validationOptions = &openapi3filter.Options{
	AuthenticationFunc:      openapi3filter.NoopAuthenticationFunc,
	SchemaValidationOptions: []openapi3.SchemaValidationOption{openapi3.WithJSONSchema2020Cache(&openapi3.JSONSchema2020Cache{})},
}

// specRoutes are the spec's operations by ServeMux pattern, whose path syntax OpenAPI shares.
var specRoutes = sync.OnceValue(func() map[string]specRoute {
	doc, err := openapi3.NewLoader().LoadFromData(spec)
	if err != nil {
		panic("droverhttp: loading Spec: " + err.Error())
	}
	routes := map[string]specRoute{}
	for path, item := range doc.Paths.Map() {
		for method, op := range item.Operations() {
			rt := specRoute{route: &routers.Route{Spec: doc, Path: path, PathItem: item, Method: method, Operation: op}}
			for _, p := range append(item.Parameters, op.Parameters...) {
				if p.Value.In == openapi3.ParameterInPath {
					rt.pathParams = append(rt.pathParams, p.Value.Name)
				}
			}
			routes[method+" "+path] = rt
		}
	}
	return routes
})

func validate(r *http.Request, rt specRoute) error {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	if len(body) > 0 && !json.Valid(body) {
		return errors.New("the body is not one JSON value")
	}
	if hasNUL(body) {
		return errNUL
	}
	params := make(map[string]string, len(rt.pathParams))
	for _, name := range rt.pathParams {
		params[name] = r.PathValue(name)
		if strings.IndexByte(params[name], 0) >= 0 {
			return errNUL
		}
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	err = openapi3filter.ValidateRequest(r.Context(), &openapi3filter.RequestValidationInput{
		Request: r, PathParams: params, Route: rt.route, Options: validationOptions,
	})
	r.Body = io.NopCloser(bytes.NewReader(body))
	var se *openapi3.SchemaError
	if errors.As(err, &se) {
		return fmt.Errorf("/%s: %s", strings.Join(se.JSONPointer(), "/"), se.Reason)
	}
	return err
}

var errNUL = errors.New("a string holds U+0000, which Postgres cannot store")

// hasNUL reports whether a string in the JSON value holds U+0000.
func hasNUL(body []byte) bool {
	if !bytes.Contains(body, []byte(`\u0000`)) {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	for {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		if s, ok := tok.(string); ok && strings.IndexByte(s, 0) >= 0 {
			return true
		}
	}
}

// server implements the generated strict server over the backend.
type server struct{ h *handler }

func (s server) FetchJobs(ctx context.Context, req wire.FetchJobsRequestObject) (wire.FetchJobsResponseObject, error) {
	if req.Body.Limit > s.h.cfg.MaxFetch {
		return nil, &problem{http.StatusBadRequest, wire.BadRequest, fmt.Sprintf("limit must be at most %d", s.h.cfg.MaxFetch)}
	}
	if req.Body.Worker != "" {
		ctx = drover.WithWorkerID(ctx, req.Body.Worker)
	}
	jobs, err := s.h.b.Fetch(ctx, req.Queue, req.Body.Limit)
	if err != nil {
		return nil, err
	}
	resp := wire.FetchJobs200JSONResponse{Jobs: make([]wire.Job, len(jobs))}
	for i, j := range jobs {
		resp.Jobs[i] = toWire(j)
	}
	return resp, nil
}

func (s server) ExtendLeases(ctx context.Context, req wire.ExtendLeasesRequestObject) (wire.ExtendLeasesResponseObject, error) {
	if len(req.Body.Leases) > s.h.cfg.MaxLeases {
		return nil, &problem{http.StatusBadRequest, wire.BadRequest, fmt.Sprintf("at most %d leases", s.h.cfg.MaxLeases)}
	}
	beats := make([]drover.Heartbeat, len(req.Body.Leases))
	for i, l := range req.Body.Leases {
		beats[i] = drover.Heartbeat{
			Lease:    drover.Lease{Queue: l.Queue, ID: l.ID, Attempt: l.Attempt},
			Progress: l.Progress,
			Log:      l.Log,
			LogSeq:   l.LogSeq,
		}
	}
	ext, err := s.h.b.Extend(ctx, beats...)
	if err != nil {
		return nil, err
	}
	resp := wire.ExtendLeases200JSONResponse{Leases: make([]wire.Extension, len(ext))}
	for i, e := range ext {
		resp.Leases[i] = wire.Extension{
			Queue: e.Lease.Queue, ID: e.Lease.ID, Attempt: e.Lease.Attempt, Held: e.Held,
			LeaseMS: millis(e.LeaseLeft),
		}
		if e.DeadlineLeft > 0 {
			resp.Leases[i].DeadlineMS = max(millis(e.DeadlineLeft), 1)
		}
	}
	return resp, nil
}

func (s server) CompleteJob(ctx context.Context, req wire.CompleteJobRequestObject) (wire.CompleteJobResponseObject, error) {
	l := drover.Lease{Queue: req.Queue, ID: req.ID, Attempt: req.Body.Attempt}
	if err := s.h.b.Complete(ctx, l, req.Body.Output); err != nil {
		return nil, err
	}
	return wire.CompleteJob204Response{}, nil
}

func (s server) FailJob(ctx context.Context, req wire.FailJobRequestObject) (wire.FailJobResponseObject, error) {
	l := drover.Lease{Queue: req.Queue, ID: req.ID, Attempt: req.Body.Attempt}
	f := drover.Failure{Error: req.Body.Error, RetryAfter: duration(req.Body.RetryAfterMS)}
	if err := s.h.b.Fail(ctx, l, f); err != nil {
		return nil, err
	}
	return wire.FailJob204Response{}, nil
}

func (s server) ReleaseJob(ctx context.Context, req wire.ReleaseJobRequestObject) (wire.ReleaseJobResponseObject, error) {
	l := drover.Lease{Queue: req.Queue, ID: req.ID, Attempt: req.Body.Attempt}
	if err := s.h.b.Release(ctx, l, duration(req.Body.DelayMS)); err != nil {
		return nil, err
	}
	return wire.ReleaseJob204Response{}, nil
}

func (s server) CancelJob(ctx context.Context, req wire.CancelJobRequestObject) (wire.CancelJobResponseObject, error) {
	l := drover.Lease{Queue: req.Queue, ID: req.ID, Attempt: req.Body.Attempt}
	if err := s.h.b.Cancel(ctx, l, req.Body.Reason); err != nil {
		return nil, err
	}
	return wire.CancelJob204Response{}, nil
}

func (s server) QueueDepth(ctx context.Context, req wire.QueueDepthRequestObject) (wire.QueueDepthResponseObject, error) {
	d, err := s.h.b.Depth(ctx, req.Queue)
	if err != nil {
		return nil, err
	}
	return wire.QueueDepth200JSONResponse{Available: d.Available, Running: d.Running}, nil
}

func (s server) SendJobs(ctx context.Context, req wire.SendJobsRequestObject) (wire.SendJobsResponseObject, error) {
	snd, ok := s.h.b.(Sender)
	if !ok || !s.h.cfg.Send {
		return nil, &problem{http.StatusNotFound, wire.Unsupported, "this server does not accept sends"}
	}
	jobs := req.Body.Jobs
	if len(jobs) > s.h.cfg.MaxSend {
		return nil, &problem{http.StatusBadRequest, wire.BadRequest, fmt.Sprintf("at most %d jobs", s.h.cfg.MaxSend)}
	}
	msgs := make([]drover.Message, len(jobs))
	for i, j := range jobs {
		opts, err := sendOptions(j)
		if err != nil {
			return nil, &problem{http.StatusBadRequest, wire.BadRequest, fmt.Sprintf("/jobs/%d: %v", i, err)}
		}
		msgs[i] = drover.Message{Queue: j.Queue, Data: j.Data, Options: opts}
	}
	var sent []drover.Sent
	if len(msgs) == 1 {
		one, err := snd.Send(ctx, msgs[0].Queue, msgs[0].Data, msgs[0].Options...)
		if err != nil {
			return nil, err
		}
		sent = []drover.Sent{one}
	} else {
		var err error
		if sent, err = snd.SendMany(ctx, msgs...); err != nil {
			return nil, err
		}
	}
	resp := wire.SendJobs200JSONResponse{Jobs: make([]wire.Sent, len(sent))}
	for i, r := range sent {
		id := r.ID
		if r.Duplicate && id == (uuid.UUID{}) {
			// The job holding the id may be this send's own, made by a try whose answer the
			// client lost.
			j, err := snd.GetJob(ctx, jobs[i].ID)
			switch {
			case err == nil && j.Queue == jobs[i].Queue:
				id = j.ID
			case err != nil && !errors.Is(err, drover.ErrJobNotFound):
				return nil, err
			}
		}
		resp.Jobs[i] = wire.Sent{ID: id, Duplicate: r.Duplicate}
	}
	return resp, nil
}

func sendOptions(j wire.SendJob) ([]drover.SendOption, error) {
	if j.ID == (uuid.UUID{}) {
		return nil, errors.New("the id is the nil UUID")
	}
	opts := []drover.SendOption{drover.ID(j.ID), drover.Priority(j.Priority)}
	switch {
	case !j.RunAt.IsZero() && j.DelayMS > 0:
		return nil, errors.New("run_at and delay_ms exclude each other")
	case !j.RunAt.IsZero():
		opts = append(opts, drover.At(j.RunAt))
	case j.DelayMS > 0:
		opts = append(opts, drover.After(duration(j.DelayMS)))
	}
	if j.MaxAttempts > 0 {
		opts = append(opts, drover.MaxAttempts(j.MaxAttempts))
	}
	if u := j.Unique; u.Key != "" {
		if j.Debounce != "" {
			return nil, errors.New("unique and debounce exclude each other")
		}
		if u.Scope != wire.Period && u.PeriodMS > 0 {
			return nil, fmt.Errorf("period_ms is only for scope %s", wire.Period)
		}
		switch u.Scope {
		case wire.Period:
			opts = append(opts, drover.UniqueFor(u.Key, duration(u.PeriodMS)))
		case wire.Queued:
			opts = append(opts, drover.UniqueWhileQueued(u.Key))
		case wire.Unfinished:
			opts = append(opts, drover.UniqueWhileUnfinished(u.Key))
		}
	}
	if j.Debounce != "" {
		opts = append(opts, drover.Debounce(j.Debounce))
	}
	if len(j.DependsOn) > 0 {
		opts = append(opts, drover.DependsOn(j.DependsOn...))
	}
	if len(j.AfterFinished) > 0 {
		opts = append(opts, drover.AfterFinished(j.AfterFinished...))
	}
	if len(j.Tags) > 0 {
		opts = append(opts, drover.Tags(j.Tags...))
	}
	if j.Group != "" {
		opts = append(opts, drover.Group(j.Group))
	}
	return opts, nil
}
