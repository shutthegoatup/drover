package droverhttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp/internal/wire"
)

// Backend is what a Handler serves: *drover.Client, or drovertest.Memory in tests.
type Backend interface {
	drover.Transport
	Depth(ctx context.Context, queue string) (drover.Depth, error)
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
)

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
		cfg.MaxLeases = 10_000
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
	ops := map[string]http.HandlerFunc{
		"fetchJobs":    h.fetch,
		"extendLeases": h.extend,
		"completeJob":  h.complete,
		"failJob":      h.fail,
		"releaseJob":   h.release,
		"cancelJob":    h.cancel,
		"queueDepth":   h.depth,
	}
	for _, rt := range specRoutes() {
		op, ok := ops[rt.operation]
		if !ok {
			panic("droverhttp: no handler for operation " + rt.operation)
		}
		h.mux.HandleFunc(rt.pattern, op)
		delete(ops, rt.operation)
	}
	if len(ops) > 0 {
		panic(fmt.Sprintf("droverhttp: handlers for operations not in the spec: %v", slices.Sorted(maps.Keys(ops))))
	}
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

// errHandled reports that the response was already written.
var errHandled = errors.New("handled")

func (h *handler) authorize(w http.ResponseWriter, r *http.Request, queue string, op Op) error {
	if h.cfg.Authorize == nil {
		return nil
	}
	if err := h.cfg.Authorize(r, queue, op); err != nil {
		writeProblem(w, http.StatusForbidden, wire.Forbidden, err.Error())
		return errHandled
	}
	return nil
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	err := json.NewDecoder(r.Body).Decode(v)
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		writeProblem(w, http.StatusRequestEntityTooLarge, wire.TooLarge, err.Error())
		return errHandled
	case err != nil:
		writeProblem(w, http.StatusBadRequest, wire.BadRequest, "invalid body: "+err.Error())
		return errHandled
	}
	return nil
}

func (h *handler) fetch(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	if h.authorize(w, r, queue, OpFetch) != nil {
		return
	}
	var req wire.FetchRequest
	if decode(w, r, &req) != nil {
		return
	}
	if req.Limit < 1 || req.Limit > h.cfg.MaxFetch {
		writeProblem(w, http.StatusBadRequest, wire.BadRequest, fmt.Sprintf("limit must be 1 to %d", h.cfg.MaxFetch))
		return
	}
	jobs, err := h.b.Fetch(r.Context(), queue, req.Limit)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	resp := wire.FetchResponse{Jobs: make([]wire.Job, len(jobs))}
	for i, j := range jobs {
		resp.Jobs[i] = toWire(j)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *handler) extend(w http.ResponseWriter, r *http.Request) {
	var req wire.ExtendRequest
	if decode(w, r, &req) != nil {
		return
	}
	if len(req.Leases) > h.cfg.MaxLeases {
		writeProblem(w, http.StatusBadRequest, wire.BadRequest, fmt.Sprintf("at most %d leases", h.cfg.MaxLeases))
		return
	}
	beats := make([]drover.Heartbeat, len(req.Leases))
	authorized := map[string]bool{}
	for i, l := range req.Leases {
		if l.Attempt < 1 {
			writeProblem(w, http.StatusBadRequest, wire.BadRequest, "attempt must be at least 1")
			return
		}
		if !authorized[l.Queue] {
			if h.authorize(w, r, l.Queue, OpExtend) != nil {
				return
			}
			authorized[l.Queue] = true
		}
		beats[i] = drover.Heartbeat{
			Lease:    drover.Lease{Queue: l.Queue, ID: l.ID, Attempt: l.Attempt},
			Progress: l.Progress,
		}
	}
	ext, err := h.b.Extend(r.Context(), beats...)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	resp := wire.ExtendResponse{Leases: make([]wire.Extension, len(ext))}
	for i, e := range ext {
		resp.Leases[i] = wire.Extension{
			Queue: e.Lease.Queue, ID: e.Lease.ID, Attempt: e.Lease.Attempt, Held: e.Held,
			LeaseMS: millis(e.LeaseLeft),
		}
		if e.DeadlineLeft > 0 {
			resp.Leases[i].DeadlineMS = max(millis(e.DeadlineLeft), 1)
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

// settle decodes a settle's body and calls do with the lease it names.
func (h *handler) settle(w http.ResponseWriter, r *http.Request, op Op, body any, attempt *int, do func(drover.Lease) error) {
	queue := r.PathValue("queue")
	if h.authorize(w, r, queue, op) != nil {
		return
	}
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeProblem(w, http.StatusBadRequest, wire.BadRequest, "invalid job id")
		return
	}
	if decode(w, r, body) != nil {
		return
	}
	if *attempt < 1 {
		writeProblem(w, http.StatusBadRequest, wire.BadRequest, "attempt must be at least 1")
		return
	}
	if err := do(drover.Lease{Queue: queue, ID: id, Attempt: *attempt}); err != nil {
		h.writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) complete(w http.ResponseWriter, r *http.Request) {
	var req wire.CompleteRequest
	h.settle(w, r, OpComplete, &req, &req.Attempt, func(l drover.Lease) error {
		return h.b.Complete(r.Context(), l, req.Output)
	})
}

func (h *handler) fail(w http.ResponseWriter, r *http.Request) {
	var req wire.FailRequest
	h.settle(w, r, OpFail, &req, &req.Attempt, func(l drover.Lease) error {
		return h.b.Fail(r.Context(), l, drover.Failure{Error: req.Error, RetryAfter: duration(req.RetryAfterMS)})
	})
}

func (h *handler) release(w http.ResponseWriter, r *http.Request) {
	var req wire.ReleaseRequest
	h.settle(w, r, OpRelease, &req, &req.Attempt, func(l drover.Lease) error {
		return h.b.Release(r.Context(), l, duration(req.DelayMS))
	})
}

func (h *handler) cancel(w http.ResponseWriter, r *http.Request) {
	var req wire.CancelRequest
	h.settle(w, r, OpCancel, &req, &req.Attempt, func(l drover.Lease) error {
		return h.b.Cancel(r.Context(), l, req.Reason)
	})
}

func (h *handler) depth(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	if h.authorize(w, r, queue, OpDepth) != nil {
		return
	}
	d, err := h.b.Depth(r.Context(), queue)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, wire.Depth{Available: d.Available, Running: d.Running})
}

func (h *handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, drover.ErrQueueNotFound):
		writeProblem(w, http.StatusNotFound, wire.QueueNotFound, err.Error())
	case errors.Is(err, drover.ErrLeaseLost):
		writeProblem(w, http.StatusConflict, wire.LeaseLost, err.Error())
	default:
		h.cfg.Logger.ErrorContext(r.Context(), "droverhttp: request failed", "path", r.URL.Path, "error", err)
		writeProblem(w, http.StatusInternalServerError, wire.Internal, "")
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeProblem(w http.ResponseWriter, status int, code wire.ProblemCode, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(wire.Problem{Title: http.StatusText(status), Status: status, Detail: detail, Code: code})
}

type route struct{ pattern, operation string }

// specRoutes are the spec's operations as ServeMux patterns, whose path syntax OpenAPI shares.
var specRoutes = sync.OnceValue(func() []route {
	var spec struct {
		Paths map[string]map[string]struct {
			OperationID string `json:"operationId"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(Spec, &spec); err != nil {
		panic("droverhttp: parsing Spec: " + err.Error())
	}
	var routes []route
	for path, item := range spec.Paths {
		for method, op := range item {
			routes = append(routes, route{strings.ToUpper(method) + " " + path, op.OperationID})
		}
	}
	return routes
})
