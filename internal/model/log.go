package model

import (
	"strings"
	"time"
)

// LogEntry represents a single structured log record.
type LogEntry struct {
	ID        uint64            `json:"id"`
	Timestamp time.Time         `json:"timestamp"`
	Level     string            `json:"level"`
	Service   string            `json:"service"`
	Message   string            `json:"message"`
	Fields    map[string]string `json:"fields,omitempty"`
}

// Normalize fills default fields and canonicalizes level/service casing.
func (e *LogEntry) Normalize() {
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now().UTC()
	} else {
		e.Timestamp = e.Timestamp.UTC()
	}
	if e.Level == "" {
		e.Level = "info"
	} else {
		e.Level = strings.ToLower(strings.TrimSpace(e.Level))
	}
	if e.Service == "" {
		e.Service = "default"
	} else {
		e.Service = strings.ToLower(strings.TrimSpace(e.Service))
	}
}
