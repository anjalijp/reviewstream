// Package logging sets up structured JSON logs so they can be shipped to a
// log aggregator and filtered by field instead of grepped.
package logging

import (
	"log/slog"
	"os"
)

func New(service, level string) *slog.Logger {
	var lvl slog.Level
	_ = lvl.UnmarshalText([]byte(level)) // config already validated the value
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
	return slog.New(h).With("service", service)
}
