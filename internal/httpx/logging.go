package httpx

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
)

// ParseLevel accepts Python's level names, so LOG_LEVEL means the same in
// either implementation.
func ParseLevel(name string) (slog.Level, error) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "", "INFO":
		return slog.LevelInfo, nil
	case "DEBUG":
		return slog.LevelDebug, nil
	case "WARNING", "WARN":
		return slog.LevelWarn, nil
	case "ERROR", "CRITICAL":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("LOG_LEVEL must be DEBUG, INFO, WARNING or ERROR, got %q", name)
}

// NewLogger writes one JSON object per line: ts, level, msg and the static
// fields given (service, node id ...), like the Python components.
func NewLogger(out io.Writer, level slog.Level, static ...any) *slog.Logger {
	handler := slog.NewJSONHandler(out, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case slog.TimeKey:
				return slog.String("ts", contract.FormatTime(a.Value.Any().(time.Time)))
			case slog.LevelKey:
				name := strings.ToLower(a.Value.Any().(slog.Level).String())
				if name == "warn" {
					name = "warning"
				}
				return slog.String("level", name)
			}
			return a
		},
	})
	return slog.New(handler).With(static...)
}
