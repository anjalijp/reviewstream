// Package logging sets up structured JSON logs.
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
