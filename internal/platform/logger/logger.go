package logger

import (
	"log/slog"
	"os"
	"strings"
)

// New constructs a structured JSON logger with automatic redaction of sensitive keys.
func New(levelStr, instanceID string) *slog.Logger {
	level := slog.LevelInfo
	switch strings.ToLower(levelStr) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}

	opts := &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			k := strings.ToLower(a.Key)
			if k == "authorization" || k == "token" || k == "password" || k == "secret" ||
				k == "jwt_secret" || k == "webhook_secret" || k == "api_key" || k == "x-signature" ||
				k == "raw_body" || k == "password_hash" {
				return slog.String(a.Key, "[REDACTED]")
			}
			return a
		},
	}

	h := slog.NewJSONHandler(os.Stdout, opts)
	return slog.New(h).With("instance_id", instanceID)
}
