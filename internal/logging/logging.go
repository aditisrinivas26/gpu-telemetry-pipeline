// Package logging centralizes how every binary in this repo configures
// log/slog, so --log-level means the same thing for cmd/streamer,
// cmd/collector (both roles) and cmd/api.
//
// Level policy, applied consistently across the codebase:
//
//   - ERROR: the process is about to exit, or a request/operation failed in
//     a way an operator must act on (e.g. "serve failed").
//   - WARN: a recoverable failure that is being retried or skipped (a lost
//     broker connection, a store write that will be Nacked, a malformed row
//     that is dropped).
//   - INFO: lifecycle events (start, listening, consuming partitions N..M,
//     shard index/count, shutting down, drain complete), periodic progress
//     summaries on a fixed time interval (never per message), WAL replay and
//     compaction, and public API requests.
//   - DEBUG: per-row / per-message / per-internal-request diagnostics - each
//     published row (key, partition, offset), each consumed message, each
//     ingest POST and probe request. These scale with traffic volume, which
//     is exactly why they are off at the default INFO level: at even a modest
//     10k msg/s, per-message INFO logging would be 10k JSON lines/s per pod.
//
// The JSON handler (not slog's default text handler) is used everywhere:
// structured fields (collector_id, partition, err, ...) are what make logs
// queryable by field at scale rather than grepped by substring.
package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// FlagUsage is the shared help text for every binary's --log-level flag.
const FlagUsage = "minimum log level: debug, info, warn or error (debug adds per-row/per-message/per-request diagnostics; keep info in production)"

// ParseLevel maps a --log-level flag value to a slog.Level. Matching is
// case-insensitive and surrounding whitespace is ignored; "warning" is
// accepted as an alias for "warn". An empty string means info.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug, nil
	case "", "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid log level %q (want debug, info, warn or error)", s)
	}
}

// New returns a JSON slog.Logger writing to w at the given minimum level.
func New(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}

// Setup parses level, installs a JSON logger on stdout as slog's default,
// and returns the parsed level. On an invalid level it still installs an
// INFO logger (so the caller can log the error in the same format as
// everything else) and returns the error.
func Setup(level string) (slog.Level, error) {
	lvl, err := ParseLevel(level)
	slog.SetDefault(New(os.Stdout, lvl))
	return lvl, err
}
