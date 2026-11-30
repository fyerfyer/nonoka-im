// Package logging centralizes the process log level so high-fanout services do
// not pay for debug formatting and I/O in production.
package logging

import (
	"os"
	"strings"

	"github.com/go-kratos/kratos/v2/log"
)

// WithLevel wraps logger with a filter selected by LOG_LEVEL. The default is
// info; debug/info/warn/error are accepted case-insensitively. An invalid value
// keeps the safe default instead of failing process startup.
func WithLevel(logger log.Logger) log.Logger {
	level := log.LevelInfo
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOG_LEVEL"))) {
	case "debug":
		level = log.LevelDebug
	case "warn", "warning":
		level = log.LevelWarn
	case "error":
		level = log.LevelError
	case "", "info":
		level = log.LevelInfo
	}
	return log.NewFilter(logger, log.FilterLevel(level))
}
