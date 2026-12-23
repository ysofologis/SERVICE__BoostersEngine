// Package outbox defines the event envelope written in the same database
// transaction as every ledger mutation (invariant I8).
package outbox

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

const CurrentSchemaVersion = 1

var ErrInvalidEvent = errors.New("invalid outbox event")

// Event is the versioned envelope persisted in the outbox and published to JetStream.
type Event struct {
	EventID       string          `json:"event_id"`
	TenantID      string          `json:"tenant_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	SchemaVersion int             `json:"schema_version"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
}

// New builds an event with a random UUIDv4-compatible identifier and JSON payload.
func New(tenantID, eventType, aggregateType, aggregateID string, payload any, now time.Time) (Event, error) {
	if tenantID == "" || eventType == "" || aggregateType == "" || aggregateID == "" {
		return Event{}, ErrInvalidEvent
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Event{}, err
	}
	id, err := newID()
	if err != nil {
		return Event{}, err
	}
	return Event{
		EventID:       id,
		TenantID:      tenantID,
		OccurredAt:    now.UTC(),
		SchemaVersion: CurrentSchemaVersion,
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		EventType:     eventType,
		Payload:       raw,
	}, nil
}

// Validate checks that all envelope fields and the schema version are present.
func (e Event) Validate() error {
	if e.EventID == "" || e.TenantID == "" || e.EventType == "" ||
		e.AggregateType == "" || e.AggregateID == "" || len(e.Payload) == 0 {
		return ErrInvalidEvent
	}
	if e.SchemaVersion != CurrentSchemaVersion {
		return ErrInvalidEvent
	}
	return nil
}

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 1
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32], nil
}
