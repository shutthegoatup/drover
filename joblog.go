package drover

import (
	"context"
	"errors"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/shutthegoatup/drover/internal/pgtext"
)

// logPerBeat bounds the log one heartbeat request carries, whatever the number of leases,
// so that it stays well inside a server's body limit even escaped as JSON. The rest waits
// for the next.
const logPerBeat = 256 << 10

// flushTimeout bounds sending the rest of an attempt's log before it is settled.
const flushTimeout = 5 * time.Second

// attemptLog is what an attempt logged that is not yet stored. Guarded by Worker.mu.
type attemptLog struct {
	unsent []byte
	size   int
	cut    bool
	next   int
	// pending was sent and not yet acknowledged; it is resent with its seq until it is.
	pending *logChunk
}

type logChunk struct {
	seq  int
	text string
}

// chunk returns the chunk to send next, of at most budget bytes, or nil.
func (l *attemptLog) chunk(budget int) *logChunk {
	if l.pending == nil && len(l.unsent) > 0 {
		n := min(len(l.unsent), budget)
		for n > 0 && n < len(l.unsent) && !utf8.RuneStart(l.unsent[n]) {
			n--
		}
		if n == 0 {
			return nil
		}
		l.pending = &logChunk{l.next, string(l.unsent[:n])}
		l.next++
		l.unsent = l.unsent[n:]
	}
	if l.pending == nil || len(l.pending.text) > budget {
		return nil
	}
	return l.pending
}

func (l *attemptLog) acked(c *logChunk) {
	if l.pending == c {
		l.pending = nil
	}
}

// logWriter takes an attempt's formatted log lines, up to WorkerConfig.MaxLog bytes.
type logWriter struct {
	w *Worker
	a *attempt
}

func (lw logWriter) Write(p []byte) (int, error) {
	lw.w.mu.Lock()
	defer lw.w.mu.Unlock()
	l := &lw.a.log
	if l.cut {
		return len(p), nil
	}
	s := pgtext.Storable(string(p))
	if room := lw.w.cfg.MaxLog - l.size; len(s) > room {
		l.unsent = append(l.unsent, pgtext.Cut(s, room)...)
		l.unsent = append(l.unsent, "[drover: log cut at WorkerConfig.MaxLog]\n"...)
		l.size, l.cut = lw.w.cfg.MaxLog, true
		return len(p), nil
	}
	l.unsent = append(l.unsent, s...)
	l.size += len(s)
	return len(p), nil
}

// teeHandler sends each record to both handlers, so far as each is enabled for it.
type teeHandler struct{ a, b slog.Handler }

func (t teeHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return t.a.Enabled(ctx, level) || t.b.Enabled(ctx, level)
}

func (t teeHandler) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	for _, h := range []slog.Handler{t.a, t.b} {
		if h.Enabled(ctx, r.Level) {
			errs = append(errs, h.Handle(ctx, r.Clone()))
		}
	}
	return errors.Join(errs...)
}

func (t teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return teeHandler{t.a.WithAttrs(attrs), t.b.WithAttrs(attrs)}
}

func (t teeHandler) WithGroup(name string) slog.Handler {
	return teeHandler{t.a.WithGroup(name), t.b.WithGroup(name)}
}

// jobLogger is the logger Logger(ctx) returns in the attempt's handler.
func (w *Worker) jobLogger(a *attempt) *slog.Logger {
	job := a.job
	h := w.cfg.JobLogger.Handler().WithAttrs([]slog.Attr{slog.Group("job",
		slog.String("id", job.ID.String()), slog.String("queue", job.Queue),
		slog.Int("attempt", job.Attempt), slog.String("worker", w.cfg.ID))})
	if job.History && w.cfg.MaxLog > 0 {
		// Kept beneath the job's tags, which the stored log needs no copy of.
		h = teeHandler{h, slog.NewTextHandler(logWriter{w, a}, nil)}
	}
	return slog.New(h)
}

// flushLog sends what the attempt logged since its last heartbeat, so that the log is whole
// when the attempt is settled. It never holds up the settle for long, nor fails it.
func (w *Worker) flushLog(ctx context.Context, a *attempt) {
	ctx, cancel := context.WithTimeout(ctx, flushTimeout)
	defer cancel()
	for {
		w.mu.Lock()
		c := a.log.chunk(MaxLogChunk)
		w.mu.Unlock()
		if c == nil {
			return
		}
		_, err := w.t.Extend(ctx, Heartbeat{Lease: a.job.Lease(), Log: c.text, LogSeq: c.seq})
		if err != nil {
			w.cfg.Logger.WarnContext(ctx, "drover: sending the job's log", "queue", a.job.Queue, "job", a.job.ID, "error", err)
			return
		}
		w.mu.Lock()
		a.log.acked(c)
		w.mu.Unlock()
	}
}
