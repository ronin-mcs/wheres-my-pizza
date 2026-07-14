package logging

import (
	"log/slog"
	"os"
	"runtime/debug"
)

type Logger struct {
	base      *slog.Logger
	requestID string
}

func (l *Logger) WithRequestID(requestID string) *Logger {
	return &Logger{
		base:      l.base,
		requestID: requestID,
	}
}

func (l *Logger) Debug(action, message string, args ...any) {
	l.base.Debug(message, fieldsWithDefaults(action, l.requestID, args...)...)
}

func (l *Logger) Info(action, message string, args ...any) {
	l.base.Info(message, fieldsWithDefaults(action, l.requestID, args...)...)
}

func (l *Logger) Error(action, message string, err error, args ...any) {
	errorMessage := ""
	if err != nil {
		errorMessage = err.Error()
	}

	fields := fieldsWithDefaults(
		action,
		l.requestID,
		"error", map[string]string{
			"msg":   errorMessage,
			"stack": string(debug.Stack()),
		},
	)

	fields = append(fields, args...)
	l.base.Error(message, fields...)
}

func fieldsWithDefaults(action, requestID string, args ...any) []any {
	if action == "" && requestID == "" {
		return args
	}

	fields := make([]any, 0, len(args)+4)
	if action != "" {
		fields = append(fields, "action", action)
	}
	if requestID != "" {
		fields = append(fields, "request_id", requestID)
	}
	fields = append(fields, args...)

	return fields
}

func Setup(service string) *Logger {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}

	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
		ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
			switch attr.Key {
			case slog.TimeKey:
				attr.Key = "timestamp"
			case slog.MessageKey:
				attr.Key = "message"
			}

			return attr
		},
	})

	base := slog.New(handler).With(
		"service", service,
		"hostname", hostname,
	)

	return &Logger{base: base}
}
