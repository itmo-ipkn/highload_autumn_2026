package kafkalog

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

type logger struct {
	log   *slog.Logger
	level kgo.LogLevel
}

func ParseLevel(s string) (kgo.LogLevel, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "warn":
		return kgo.LogLevelWarn, nil
	case "none":
		return kgo.LogLevelNone, nil
	case "error":
		return kgo.LogLevelError, nil
	case "info":
		return kgo.LogLevelInfo, nil
	case "debug":
		return kgo.LogLevelDebug, nil
	}
	return kgo.LogLevelNone, fmt.Errorf("KAFKA_CLIENT_LOG_LEVEL: want none|error|warn|info|debug, got %q", s)
}

func New(log *slog.Logger, level kgo.LogLevel) kgo.Logger {
	return &logger{log: log.With("component", "kafka-client"), level: level}
}

func (l *logger) Level() kgo.LogLevel { return l.level }

func (l *logger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	var sl slog.Level
	switch level {
	case kgo.LogLevelError:
		sl = slog.LevelError
	case kgo.LogLevelWarn:
		sl = slog.LevelWarn
	case kgo.LogLevelInfo:
		sl = slog.LevelInfo
	default:
		sl = slog.LevelDebug
	}
	l.log.Log(context.Background(), sl, msg, keyvals...)
}
