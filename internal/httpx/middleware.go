package httpx

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"
)

// RequestIDHeader carries the correlation id between components.
const RequestIDHeader = "X-Request-ID"

type ctxKey int

const (
	requestIDKey ctxKey = iota
	loggerKey
)

// NewRequestID returns a random UUID version 4, as Python's uuid.uuid4().
func NewRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// RequestID is the correlation id of the request being handled, or "".
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

// Logger is the base logger with the current request id attached.
func Logger(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerKey).(*slog.Logger); ok {
		return l
	}
	return slog.Default()
}

// WithRequestID attaches a request id and a logger that carries it to ctx,
// for work that runs outside a request but should be traced like one.
func WithRequestID(ctx context.Context, base *slog.Logger, id string) context.Context {
	ctx = context.WithValue(ctx, requestIDKey, id)
	return context.WithValue(ctx, loggerKey, base.With("request_id", id))
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(status int) {
	if s.status == 0 {
		s.status = status
	}
	s.ResponseWriter.WriteHeader(status)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// Observer is told about an answered request. route is the pattern that
// matched, or "" if none did.
type Observer func(method, route string, status int, took time.Duration)

// Wrap adds what every route needs: the request id (taken from the header or
// generated, and echoed on the response), a log line per request (DEBUG for
// the paths in quiet, INFO otherwise), and a JSON 500 for a panic. observe,
// if not nil, is told about every request except those in quiet.
//
// A handler runs to the end even if its caller hangs up: net/http would cancel
// the request's context, and with it every call made on the request's behalf.
// The coordinator would then take healthy nodes for failed ones, and could
// leave a write on the primary only. Those calls have their own timeouts.
func Wrap(h http.Handler, base *slog.Logger, quiet map[string]bool, observe Observer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		id := r.Header.Get(RequestIDHeader)
		if id == "" {
			id = NewRequestID()
		}
		w.Header().Set(RequestIDHeader, id)
		ctx := WithRequestID(context.WithoutCancel(r.Context()), base, id)
		r = r.WithContext(ctx)
		rec := &statusRecorder{ResponseWriter: w}
		defer func() {
			if p := recover(); p != nil {
				if p == http.ErrAbortHandler {
					panic(p)
				}
				Logger(ctx).Error("unhandled error", "panic", fmt.Sprint(p), "exc", string(debug.Stack()))
				if rec.status == 0 {
					WriteError(rec, Internal())
				}
			}
			level := slog.LevelInfo
			if quiet[r.URL.Path] {
				level = slog.LevelDebug
			} else if observe != nil {
				observe(r.Method, r.Pattern, rec.status, time.Since(started))
			}
			Logger(ctx).Log(ctx, level, fmt.Sprintf("%s %s -> %d", r.Method, r.URL.Path, rec.status))
		}()
		h.ServeHTTP(rec, r)
	})
}
