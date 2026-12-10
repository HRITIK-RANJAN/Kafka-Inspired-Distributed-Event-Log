// Package logging builds the structured (JSON by default) loggers used by
// every process, and adapts them to the Printf-style hooks inside packages.
package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
)

// New returns a logger that tags every line with the component and node id.
// format is "json" (default) or "text".
func New(component string, id int, format string, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stderr
	}
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	var h slog.Handler = slog.NewJSONHandler(w, opts)
	if format == "text" {
		h = slog.NewTextHandler(w, opts)
	}
	return slog.New(h).With("component", component, "id", id)
}

// Printf adapts l to a Printf-style function; a nil logger discards.
func Printf(l *slog.Logger) func(string, ...any) {
	if l == nil {
		return func(string, ...any) {}
	}
	return func(format string, args ...any) { l.Info(fmt.Sprintf(format, args...)) }
}
