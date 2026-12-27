package droverotel

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverpg"
	"github.com/shutthegoatup/drover/drovertest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type setup struct {
	otl     *Instrumentation
	spans   *tracetest.SpanRecorder
	metrics *sdkmetric.ManualReader
	tracer  trace.Tracer
}

func newSetup(t *testing.T, cfg Config) *setup {
	t.Helper()
	s := &setup{spans: tracetest.NewSpanRecorder(), metrics: sdkmetric.NewManualReader()}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(s.spans))
	cfg.TracerProvider = tp
	cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(s.metrics))
	cfg.Propagator = propagation.TraceContext{}
	otl, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.otl, s.tracer = otl, tp.Tracer("test")
	return s
}

// traced is a transport that stores the sender's trace context on each job, as a Client
// with Config.Trace does, and records the span each settle is made under.
type traced struct {
	*drovertest.Memory
	trace json.RawMessage

	mu      sync.Mutex
	settles []trace.SpanContext
}

func (tr *traced) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	jobs, err := tr.Memory.Fetch(ctx, queue, limit)
	for _, j := range jobs {
		j.Trace = tr.trace
	}
	return jobs, err
}

func (tr *traced) Complete(ctx context.Context, l drover.Lease, output json.RawMessage) error {
	tr.record(ctx)
	return tr.Memory.Complete(ctx, l, output)
}

func (tr *traced) Fail(ctx context.Context, l drover.Lease, f drover.Failure) error {
	tr.record(ctx)
	return tr.Memory.Fail(ctx, l, f)
}

func (tr *traced) record(ctx context.Context) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.settles = append(tr.settles, trace.SpanContextFromContext(ctx))
}

// work runs one job through a worker configured by otl.Worker(cfg) on a context carrying a
// span of its own, and returns the sender's span context and the Run span's.
func (s *setup) work(t *testing.T, cfg drover.WorkerConfig, handler drover.Handler) (tr *traced, sender, run trace.SpanContext) {
	t.Helper()
	sendCtx, send := s.tracer.Start(context.Background(), "send")
	tr = &traced{Memory: drovertest.NewMemory(drovertest.MemoryConfig{}), trace: s.otl.Trace(sendCtx)}
	send.End()
	tr.Add("q", 1)

	cfg.Logger = discard()
	cfg.NoSupervisor = true
	var once sync.Once
	settled := cfg.Hooks.Settled
	runCtx, runSpan := s.tracer.Start(t.Context(), "run")
	ctx, stop := context.WithCancel(runCtx)
	cfg.Hooks.Settled = func(ctx context.Context, si drover.SettleInfo) {
		if settled != nil {
			settled(ctx, si)
		}
		once.Do(stop)
	}
	w := drover.NewWorker(tr, s.otl.Worker(cfg))
	w.Handle("q", handler)
	if err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	runSpan.End()
	return tr, send.SpanContext(), runSpan.SpanContext()
}

func (s *setup) processSpan(t *testing.T) sdktrace.ReadOnlySpan {
	t.Helper()
	var found []sdktrace.ReadOnlySpan
	for _, sp := range s.spans.Ended() {
		if sp.Name() == "process q" {
			found = append(found, sp)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d process spans ended, want 1", len(found))
	}
	return found[0]
}

func TestAttemptSpanLinksToTheSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{})
		tr, sender, run := s.work(t, drover.WorkerConfig{}, func(context.Context, *drover.RawJob) error { return nil })
		sp := s.processSpan(t)
		if sp.SpanKind() != trace.SpanKindConsumer {
			t.Errorf("span kind %v, want consumer", sp.SpanKind())
		}
		if sp.Parent().IsValid() {
			t.Errorf("span has parent %v, want a root: neither the sender nor Run's span", sp.Parent().SpanID())
		}
		if sp.SpanContext().TraceID() == sender.TraceID() || sp.SpanContext().TraceID() == run.TraceID() {
			t.Error("span joined another trace, want one of its own")
		}
		if links := sp.Links(); len(links) != 1 || links[0].SpanContext.SpanID() != sender.SpanID() {
			t.Errorf("links %v, want one to the sender %v", links, sender.SpanID())
		}
		attrs := attribute.NewSet(sp.Attributes()...)
		for k, want := range map[attribute.Key]string{
			"messaging.system.name":      "drover",
			"messaging.destination.name": "q",
			"messaging.operation.type":   "process",
			"drover.outcome":             "completed",
		} {
			if v, _ := attrs.Value(k); v.AsString() != want {
				t.Errorf("%s = %q, want %q", k, v.AsString(), want)
			}
		}
		if v, _ := attrs.Value("drover.attempt"); v.AsInt64() != 1 {
			t.Errorf("drover.attempt = %v, want 1", v.AsInt64())
		}
		if len(tr.settles) != 1 || tr.settles[0].SpanID() != sp.SpanContext().SpanID() {
			t.Errorf("settled under %v, want the attempt's span %v", tr.settles, sp.SpanContext().SpanID())
		}
		if len(s.otl.spans) != 0 {
			t.Errorf("%d spans still held after the attempt settled", len(s.otl.spans))
		}
	})
}

func TestAttemptSpanCanBeTheSendersChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{ChildOfSender: true})
		_, sender, _ := s.work(t, drover.WorkerConfig{}, func(context.Context, *drover.RawJob) error { return nil })
		sp := s.processSpan(t)
		if sp.Parent().SpanID() != sender.SpanID() || sp.SpanContext().TraceID() != sender.TraceID() {
			t.Errorf("parent %v, want the sender %v", sp.Parent().SpanID(), sender.SpanID())
		}
	})
}

func TestAttemptWithoutASenderIsARoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{ChildOfSender: true})
		s.otl.cfg.Propagator = propagation.NewCompositeTextMapPropagator()
		s.work(t, drover.WorkerConfig{}, func(context.Context, *drover.RawJob) error { return nil })
		if sp := s.processSpan(t); sp.Parent().IsValid() || len(sp.Links()) != 0 {
			t.Errorf("parent %v, links %v: want a root with no links", sp.Parent(), sp.Links())
		}
	})
}

func TestFailedAttemptIsAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{})
		s.work(t, drover.WorkerConfig{}, func(context.Context, *drover.RawJob) error { return errors.New("boom") })
		sp := s.processSpan(t)
		if sp.Status().Code != codes.Error || sp.Status().Description != "boom" {
			t.Errorf("status %v, want error boom", sp.Status())
		}
		if len(sp.Events()) != 1 || sp.Events()[0].Name != "exception" {
			t.Errorf("events %v, want the handler's error", sp.Events())
		}
		dp := histogram(t, s.metrics, "messaging.process.duration")
		if len(dp) != 1 {
			t.Fatalf("%d process duration series, want 1", len(dp))
		}
		attrs := dp[0].Attributes
		if v, _ := attrs.Value("drover.outcome"); v.AsString() != "failed" {
			t.Errorf("drover.outcome = %q, want failed", v.AsString())
		}
		if v, _ := attrs.Value("error.type"); v.AsString() != "*errors.errorString" {
			t.Errorf("error.type = %q, want the handler error's type", v.AsString())
		}
		if v, _ := attrs.Value("messaging.system.name"); v.AsString() != "drover" {
			t.Errorf("messaging.system.name = %q", v.AsString())
		}
	})
}

type ctxKey struct{}

func TestWorkerKeepsItsOwnMiddlewareAndHooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{})
		var (
			inner   trace.SpanContext
			fetched int
			hooked  context.Context
		)
		cfg := drover.WorkerConfig{
			Middleware: []drover.Middleware{func(next drover.Handler) drover.Handler {
				return func(ctx context.Context, j *drover.RawJob) error {
					ctx, span := s.tracer.Start(ctx, "inner")
					inner = span.SpanContext()
					defer span.End()
					return next(context.WithValue(ctx, ctxKey{}, "inner"), j)
				}
			}},
			Hooks: drover.WorkerHooks{
				Fetched: func(_ context.Context, f drover.FetchInfo) { fetched += f.Jobs },
				Settled: func(ctx context.Context, _ drover.SettleInfo) { hooked = ctx },
			},
		}
		s.work(t, cfg, func(context.Context, *drover.RawJob) error { return nil })
		sp := s.processSpan(t)
		if fetched != 1 {
			t.Errorf("own Fetched hook counted %d jobs, want 1", fetched)
		}
		if hooked == nil || hooked.Value(ctxKey{}) != "inner" {
			t.Error("own Settled hook did not get the handler's context")
		}
		var parent trace.SpanContext
		for _, e := range s.spans.Ended() {
			if e.SpanContext().SpanID() == inner.SpanID() {
				parent = e.Parent()
			}
		}
		if parent.SpanID() != sp.SpanContext().SpanID() {
			t.Errorf("inner middleware's span has parent %v, want the attempt's span", parent.SpanID())
		}
		if n := sum(t, s.metrics, "messaging.client.consumed.messages"); n != 1 {
			t.Errorf("consumed messages %d, want 1", n)
		}
		if len(histogram(t, s.metrics, "drover.worker.fetch.duration")) == 0 {
			t.Error("no fetch durations recorded")
		}
	})
}

func TestSupervisorPassesAreMeasured(t *testing.T) {
	s := newSetup(t, Config{})
	own := 0
	// Applied twice, as Worker does to a worker's supervisor config that was already measured.
	cfg := s.otl.Supervisor(s.otl.Supervisor(droverpg.SupervisorConfig{OnPass: func(context.Context, droverpg.PassInfo) { own++ }}))
	cfg.OnPass(t.Context(), droverpg.PassInfo{Pass: droverpg.PassExpire, Rows: 3, Took: time.Second})
	if own != 1 {
		t.Errorf("own OnPass called %d times, want 1", own)
	}
	if n := sum(t, s.metrics, "drover.supervisor.pass.rows"); n != 3 {
		t.Errorf("pass rows %d, want 3", n)
	}
	dp := histogram(t, s.metrics, "drover.supervisor.pass.duration")
	if len(dp) != 1 || dp[0].Sum != 1 {
		t.Fatalf("pass durations %v, want one of 1s", dp)
	}
	if v, _ := dp[0].Attributes.Value("drover.pass"); v.AsString() != string(droverpg.PassExpire) {
		t.Errorf("drover.pass = %q", v.AsString())
	}
}

func TestWorkerAppliedTwiceTracesEachAttemptOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{})
		cfg := s.otl.Worker(drover.WorkerConfig{})
		s.work(t, cfg, func(context.Context, *drover.RawJob) error { return nil })
		s.processSpan(t)
		started := 0
		for _, sp := range s.spans.Started() {
			if sp.Name() == "process q" {
				started++
			}
		}
		if started != 1 {
			t.Errorf("%d process spans started, want 1", started)
		}
		if len(s.otl.spans) != 0 {
			t.Errorf("%d spans still held", len(s.otl.spans))
		}
		dp := histogram(t, s.metrics, "messaging.process.duration")
		if len(dp) != 1 || dp[0].Count != 1 {
			t.Errorf("process durations %v, want one", dp)
		}
		if n := sum(t, s.metrics, "messaging.client.consumed.messages"); n != 1 {
			t.Errorf("consumed messages %d, want 1", n)
		}
	})
}

func TestFailedSpanHasAnErrorType(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{})
		s.work(t, drover.WorkerConfig{}, func(context.Context, *drover.RawJob) error { return errors.New("boom") })
		attrs := attribute.NewSet(s.processSpan(t).Attributes()...)
		if v, _ := attrs.Value("error.type"); v.AsString() != "*errors.errorString" {
			t.Errorf("error.type = %q, want the handler error's type", v.AsString())
		}
	})
}

func TestSlotWaitsOnlyUnderASharedLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{})
		s.work(t, drover.WorkerConfig{}, func(context.Context, *drover.RawJob) error { return nil })
		if dp := histogram(t, s.metrics, "drover.worker.slot.wait.duration"); len(dp) != 0 {
			t.Errorf("slot waits recorded without WorkerConfig.Concurrency: %v", dp)
		}
		s.work(t, drover.WorkerConfig{Concurrency: 2}, func(context.Context, *drover.RawJob) error { return nil })
		if dp := histogram(t, s.metrics, "drover.worker.slot.wait.duration"); len(dp) == 0 {
			t.Error("no slot waits recorded under WorkerConfig.Concurrency")
		}
	})
}

func TestTracePropagatesWithoutAGlobalPropagator(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	otl, err := New(Config{TracerProvider: tp})
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := tp.Tracer("test").Start(context.Background(), "send")
	defer span.End()
	raw := otl.Trace(ctx)
	_, sender := otl.extract(context.Background(), raw)
	if sender.SpanID() != span.SpanContext().SpanID() {
		t.Errorf("Trace = %s, which carries %v, want the sender %v", raw, sender.SpanID(), span.SpanContext().SpanID())
	}
}

func TestTraceIsEmptyWithoutASpan(t *testing.T) {
	s := newSetup(t, Config{})
	if raw := s.otl.Trace(context.Background()); raw != nil {
		t.Errorf("Trace = %s, want nothing to store", raw)
	}
}

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

func collect(t *testing.T, r *sdkmetric.ManualReader, name string) metricdata.Aggregation {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m.Data
			}
		}
	}
	return nil
}

func histogram(t *testing.T, r *sdkmetric.ManualReader, name string) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	h, _ := collect(t, r, name).(metricdata.Histogram[float64])
	return h.DataPoints
}

func sum(t *testing.T, r *sdkmetric.ManualReader, name string) int64 {
	t.Helper()
	s, _ := collect(t, r, name).(metricdata.Sum[int64])
	var n int64
	for _, dp := range s.DataPoints {
		n += dp.Value
	}
	return n
}

// A worker run from inside a handler of the same instrumentation still records its own
// fetches and passes.
func TestHooksRecordUnderAHandlersContext(t *testing.T) {
	s := newSetup(t, Config{})
	cfg := s.otl.Worker(drover.WorkerConfig{})
	var handlerCtx context.Context
	h := cfg.Middleware[0](func(ctx context.Context, _ *drover.RawJob) error {
		handlerCtx = ctx
		return nil
	})
	job := &drover.RawJob{Queue: "q"}
	if err := h(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	cfg.Hooks.Settled(handlerCtx, drover.SettleInfo{Job: job, Outcome: drover.OutcomeCompleted})
	cfg.Hooks.Fetched(handlerCtx, drover.FetchInfo{Queue: "q", Jobs: 2})
	s.otl.Supervisor(droverpg.SupervisorConfig{}).OnPass(handlerCtx, droverpg.PassInfo{Pass: droverpg.PassExpire, Rows: 3})
	if n := sum(t, s.metrics, "messaging.client.consumed.messages"); n != 2 {
		t.Errorf("consumed messages %d, want 2", n)
	}
	if n := sum(t, s.metrics, "drover.supervisor.pass.rows"); n != 3 {
		t.Errorf("pass rows %d, want 3", n)
	}
}

// A middleware that refuses the job without calling next still has it settled in the
// attempt's span, not the span around Run.
func TestSettleJoinsTheSpanWhenAMiddlewareShortCircuits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSetup(t, Config{})
		cfg := drover.WorkerConfig{Middleware: []drover.Middleware{func(drover.Handler) drover.Handler {
			return func(context.Context, *drover.RawJob) error { return errors.New("refused") }
		}}}
		tr, _, run := s.work(t, cfg, func(context.Context, *drover.RawJob) error { return nil })
		sp := s.processSpan(t)
		if len(tr.settles) != 1 {
			t.Fatalf("%d settles, want 1", len(tr.settles))
		}
		if got := tr.settles[0].SpanID(); got != sp.SpanContext().SpanID() {
			t.Errorf("settled in span %v, want the attempt's %v (Run's is %v)", got, sp.SpanContext().SpanID(), run.SpanID())
		}
	})
}
