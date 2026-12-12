// Package droverotel instruments drover with OpenTelemetry.
//
// A sender stores its trace context with each job through drover.Config.Trace. Each
// attempt to work the job gets a consumer span, which starts before the handler and ends
// after the job is settled, so the settle's own calls join it. The worker's fetches,
// heartbeats, attempts and supervisor passes are measured too:
//
//	otl, err := droverotel.New(droverotel.Config{})
//	client, err := drover.New(pool, drover.Config{Trace: otl.Trace})
//	worker := drover.NewWorker(client, otl.Worker(drover.WorkerConfig{}))
//
// Spans and metrics follow OpenTelemetry's messaging conventions, with messaging.system.name
// "drover" and each queue as a destination.
package droverotel

import (
	"context"
	"encoding/json"
	"slices"
	"sync"

	"github.com/shutthegoatup/drover"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/semconv/v1.45.0/messagingconv"
	"go.opentelemetry.io/otel/trace"
	"uuid"
)

const (
	scope  = "github.com/shutthegoatup/drover/droverotel"
	system = messagingconv.SystemNameAttr("drover")
)

// Config configures the instrumentation. The zero value uses OpenTelemetry's global
// providers and propagator, or, while no global propagator is set, W3C trace context and
// baggage.
type Config struct {
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator

	// ChildOfSender makes each attempt's span a child of the span that sent its job. By
	// default it starts a trace of its own that links to the sender's, as the messaging
	// conventions advise: a job retried for hours, or sent long before it runs, would
	// otherwise stretch the sender's trace with it.
	ChildOfSender bool
}

// Instrumentation holds the instruments and the spans of attempts in progress. One may
// serve several workers.
type Instrumentation struct {
	cfg    Config
	tracer trace.Tracer

	process   messagingconv.ProcessDuration
	consumed  messagingconv.ClientConsumedMessages
	fetches   metric.Float64Histogram
	slotWaits metric.Float64Histogram
	beats     metric.Float64Histogram
	passes    metric.Float64Histogram
	passRows  metric.Int64Counter

	mu    sync.Mutex
	spans map[attempt]trace.Span
}

type attempt struct {
	job uuid.UUID
	n   int
}

// durations are the buckets of every duration histogram, in seconds: from a quick fetch to
// a long job.
var durations = metric.WithExplicitBucketBoundaries(
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600)

// New returns instrumentation for cfg. It fails only if a meter provider refuses an
// instrument.
func New(cfg Config) (*Instrumentation, error) {
	if cfg.TracerProvider == nil {
		cfg.TracerProvider = otel.GetTracerProvider()
	}
	if cfg.MeterProvider == nil {
		cfg.MeterProvider = otel.GetMeterProvider()
	}
	i := &Instrumentation{
		cfg:    cfg,
		tracer: cfg.TracerProvider.Tracer(scope),
		spans:  map[attempt]trace.Span{},
	}
	m := cfg.MeterProvider.Meter(scope)
	var err error
	seconds := func(name, desc string) metric.Float64Histogram {
		if err != nil {
			return nil
		}
		var h metric.Float64Histogram
		h, err = m.Float64Histogram(name, metric.WithUnit("s"), metric.WithDescription(desc), durations)
		return h
	}
	i.fetches = seconds("drover.worker.fetch.duration", "Duration of a worker's fetch.")
	i.slotWaits = seconds("drover.worker.slot.wait.duration",
		"How long a queue waited for a slot of WorkerConfig.Concurrency before a fetch.")
	i.beats = seconds("drover.worker.heartbeat.duration", "Duration of a worker's lease renewal.")
	i.passes = seconds("drover.supervisor.pass.duration", "Duration of a supervisor pass.")
	if err != nil {
		return nil, err
	}
	if i.passRows, err = m.Int64Counter("drover.supervisor.pass.rows",
		metric.WithUnit("{row}"), metric.WithDescription("Rows a supervisor pass changed.")); err != nil {
		return nil, err
	}
	if i.process, err = messagingconv.NewProcessDuration(m, durations); err != nil {
		return nil, err
	}
	if i.consumed, err = messagingconv.NewClientConsumedMessages(m); err != nil {
		return nil, err
	}
	return i, nil
}

// fallback propagates while the program sets no global propagator, whose default propagates
// nothing: jobs would otherwise lose their senders without a word.
var fallback = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})

// propagator is read at each use, so that a global propagator set after New is used.
func (i *Instrumentation) propagator() propagation.TextMapPropagator {
	if i.cfg.Propagator != nil {
		return i.cfg.Propagator
	}
	if p := otel.GetTextMapPropagator(); len(p.Fields()) > 0 {
		return p
	}
	return fallback
}

// Trace returns the trace context of ctx to store with a job, for drover.Config.Trace.
func (i *Instrumentation) Trace(ctx context.Context) json.RawMessage {
	carrier := propagation.MapCarrier{}
	i.propagator().Inject(ctx, carrier)
	if len(carrier) == 0 {
		return nil
	}
	raw, err := json.Marshal(carrier)
	if err != nil {
		return nil
	}
	return raw
}

// Worker returns cfg with the instrumentation installed: its middleware outermost, so that
// its span covers every other middleware's, and its hooks around cfg's own, which still run.
// With a supervisor, the supervisor's passes are measured too. Set hooks before calling
// Worker, not on what it returns: replacing its Settled hook leaves each attempt's span
// open for good.
func (i *Instrumentation) Worker(cfg drover.WorkerConfig) drover.WorkerConfig {
	limited := cfg.Concurrency > 0
	cfg.Middleware = append([]drover.Middleware{i.middleware}, slices.Clone(cfg.Middleware)...)
	fetched, beat, settled := cfg.Hooks.Fetched, cfg.Hooks.Heartbeat, cfg.Hooks.Settled
	cfg.Hooks.Fetched = func(ctx context.Context, f drover.FetchInfo) {
		ctx, first := i.mark(ctx)
		if first {
			i.fetched(ctx, f, limited)
		}
		if fetched != nil {
			fetched(ctx, f)
		}
	}
	cfg.Hooks.Heartbeat = func(ctx context.Context, h drover.HeartbeatInfo) {
		ctx, first := i.mark(ctx)
		if first {
			i.beats.Record(ctx, h.Took.Seconds(), metric.WithAttributes(errorType(h.Err)...))
		}
		if beat != nil {
			beat(ctx, h)
		}
	}
	// The span ends after cfg's own hook, which may end spans inside it.
	cfg.Hooks.Settled = func(ctx context.Context, s drover.SettleInfo) {
		if settled != nil {
			settled(ctx, s)
		}
		i.settled(ctx, s)
	}
	cfg.Supervisor = i.Supervisor(cfg.Supervisor)
	return cfg
}

// Supervisor returns cfg with the supervisor's passes measured, for a supervisor run on its
// own. Worker does this for a worker's supervisor.
func (i *Instrumentation) Supervisor(cfg drover.SupervisorConfig) drover.SupervisorConfig {
	onPass := cfg.OnPass
	cfg.OnPass = func(ctx context.Context, p drover.PassInfo) {
		ctx, first := i.mark(ctx)
		if first {
			attrs := metric.WithAttributes(append(errorType(p.Err), attribute.String("drover.pass", string(p.Pass)))...)
			i.passes.Record(ctx, p.Took.Seconds(), attrs)
			i.passRows.Add(ctx, int64(p.Rows), attrs)
		}
		if onPass != nil {
			onPass(ctx, p)
		}
	}
	return cfg
}

// installed marks a handler's context as inside the instrumentation's middleware.
type installed struct{ *Instrumentation }

// hooked marks a context as inside one of the instrumentation's hooks. It is not installed,
// so that a worker run from inside a handler still records its own fetches and passes.
type hooked struct{ *Instrumentation }

// mark reports whether ctx is not yet inside one of i's hooks, and returns it marked as
// inside one. Worker applied twice wraps i's hooks in i's hooks, which must record once.
func (i *Instrumentation) mark(ctx context.Context) (context.Context, bool) {
	if ctx.Value(hooked{i}) != nil {
		return ctx, false
	}
	return context.WithValue(ctx, hooked{i}, true), true
}

func (i *Instrumentation) middleware(next drover.Handler) drover.Handler {
	return func(ctx context.Context, job *drover.RawJob) error {
		// Worker applied twice would start a second span for the attempt.
		if ctx.Value(installed{i}) != nil {
			return next(ctx, job)
		}
		ctx = context.WithValue(ctx, installed{i}, true)
		ctx, sender := i.extract(ctx, job.Trace)
		opts := []trace.SpanStartOption{
			trace.WithSpanKind(trace.SpanKindConsumer),
			trace.WithAttributes(
				semconv.MessagingSystemNameKey.String(string(system)),
				semconv.MessagingDestinationName(job.Queue),
				semconv.MessagingOperationName("process"),
				semconv.MessagingOperationTypeProcess,
				semconv.MessagingMessageID(job.ID.String()),
				attribute.Int("drover.attempt", job.Attempt),
			),
		}
		if job.AttemptedBy != "" {
			opts = append(opts, trace.WithAttributes(attribute.String("drover.worker", job.AttemptedBy)))
		}
		// Without a sender to descend from, a span already on ctx, such as one around the
		// worker's Run, must not become the parent of every job.
		if !i.cfg.ChildOfSender || !sender.IsValid() {
			opts = append(opts, trace.WithNewRoot())
			if sender.IsValid() {
				opts = append(opts, trace.WithLinks(trace.Link{SpanContext: sender}))
			}
		}
		ctx, span := i.tracer.Start(ctx, "process "+job.Queue, opts...)
		i.mu.Lock()
		i.spans[attempt{job.ID, job.Attempt}] = span
		i.mu.Unlock()
		return next(ctx, job)
	}
}

// extract returns ctx with what the job's sender propagated, such as baggage and, when the
// sender is to be the parent, its span context, and the sender's span context.
func (i *Instrumentation) extract(ctx context.Context, raw json.RawMessage) (context.Context, trace.SpanContext) {
	carrier := propagation.MapCarrier{}
	if len(raw) == 0 || json.Unmarshal(raw, &carrier) != nil {
		return ctx, trace.SpanContext{}
	}
	p := i.propagator()
	sender := trace.SpanContextFromContext(p.Extract(context.Background(), carrier))
	return p.Extract(ctx, carrier), sender
}

func (i *Instrumentation) fetched(ctx context.Context, f drover.FetchInfo, limited bool) {
	queue := semconv.MessagingDestinationName(f.Queue)
	i.fetches.Record(ctx, f.Took.Seconds(), metric.WithAttributes(append(errorType(f.Err), queue)...))
	if limited {
		i.slotWaits.Record(ctx, f.Waited.Seconds(), metric.WithAttributes(queue))
	}
	if f.Jobs > 0 {
		i.consumed.Add(ctx, int64(f.Jobs), "fetch", system, queue)
	}
}

func (i *Instrumentation) settled(ctx context.Context, s drover.SettleInfo) {
	key := attempt{s.Job.ID, s.Job.Attempt}
	i.mu.Lock()
	span, ok := i.spans[key]
	delete(i.spans, key)
	i.mu.Unlock()
	// No span means another hook of Worker applied twice settles it, or the job was given
	// back at shutdown without running, which is not an attempt to measure.
	if !ok {
		return
	}

	failed := s.Outcome == drover.OutcomeFailed || s.Outcome == drover.OutcomeCancelled ||
		s.Outcome == drover.OutcomeLeaseLost
	attrs := []attribute.KeyValue{
		semconv.MessagingDestinationName(s.Job.Queue),
		attribute.String("drover.outcome", string(s.Outcome)),
	}
	switch {
	case s.Err != nil:
		attrs = append(attrs, semconv.ErrorType(s.Err))
	case failed && s.HandlerErr != nil:
		attrs = append(attrs, semconv.ErrorType(s.HandlerErr))
	case failed:
		attrs = append(attrs, semconv.ErrorTypeOther)
	}
	i.process.Record(ctx, s.Ran.Seconds(), "process", system, attrs...)

	// The span takes the metric's outcome and error.type; its destination it already has.
	span.SetAttributes(attrs[1:]...)
	if failed && s.HandlerErr != nil {
		span.RecordError(s.HandlerErr)
	}
	if s.Err != nil {
		span.RecordError(s.Err)
	}
	switch {
	case s.Err != nil:
		span.SetStatus(codes.Error, "settling the job: "+s.Err.Error())
	case failed && s.HandlerErr != nil:
		span.SetStatus(codes.Error, s.HandlerErr.Error())
	case failed:
		span.SetStatus(codes.Error, string(s.Outcome))
	}
	span.End()
}

func errorType(err error) []attribute.KeyValue {
	if err == nil {
		return nil
	}
	return []attribute.KeyValue{semconv.ErrorType(err)}
}
