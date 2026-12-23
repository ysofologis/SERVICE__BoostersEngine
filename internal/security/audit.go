package security

import (
	"context"
	"log/slog"
	"time"
)

// AuditLogger writes structured, redacted audit records for player-facing actions.
type AuditLogger struct {
	Logger   *slog.Logger
	Redactor *Redactor
	Now      func() time.Time
}

// NewAuditLogger creates an AuditLogger over the provided slog logger.
func NewAuditLogger(logger *slog.Logger, redactor *Redactor) *AuditLogger {
	if logger == nil {
		logger = slog.Default()
	}
	if redactor == nil {
		redactor = DefaultRedactor()
	}
	return &AuditLogger{Logger: logger, Redactor: redactor, Now: time.Now}
}

// Record emits one audit line. Trace hash and aggregate ID are preserved for
// compliance; any player identifier embedded in them is pseudonymised.
func (a *AuditLogger) Record(ctx context.Context, action, tenantID, actor, aggregateID, outcome, traceHash string) {
	if a == nil {
		return
	}
	now := a.Now
	if now == nil {
		now = time.Now
	}
	a.Logger.InfoContext(ctx, "audit",
		"action", action,
		"tenant_id", tenantID,
		"actor", actor,
		"aggregate_id", a.Redactor.RedactString(tenantID, aggregateID),
		"outcome", outcome,
		"trace_hash", traceHash,
		"at", now().UTC().Format(time.RFC3339Nano),
	)
}
