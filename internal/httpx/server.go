package httpx

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// IdleTimeout keeps idle keep-alive connections open longer than any client
// reuses them: nodes heartbeat on pooled connections and ingress-nginx reuses
// upstream connections for up to 60 s. A server that closes first can drop
// a request sent on the connection at that moment.
const IdleTimeout = 75 * time.Second

// ShutdownGrace is how long in-flight requests get after SIGTERM.
const ShutdownGrace = 10 * time.Second

// Serve listens on addr until ctx is done, then shuts down gracefully. There
// is no write timeout: a sync pass or a write queued behind a shard lock may
// legitimately take many seconds.
func Serve(ctx context.Context, addr string, h http.Handler, logger *slog.Logger) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       IdleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	logger.Info("listening on " + ln.Addr().String())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), ShutdownGrace)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	if serveErr := <-done; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	return err
}
