// Package relay publishes committed outbox events to NATS JetStream.
// Events are published only after the settlement transaction committed, and
// JetStream MsgId deduplication makes crash-recovery replay safe.
package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

// Publisher emits a committed outbox event to a broker.
type Publisher interface {
	Publish(ctx context.Context, ev outbox.Event) error
}

// JetStreamPublisher publishes on subject boosters.v1.<tenant>.<event_type>,
// keyed on event_id for broker-level deduplication.
// JetStreamPublisher publishes events on tenant-scoped subjects with event_id dedupe.
type JetStreamPublisher struct {
	JS jetstream.JetStream
}

// NewJetStreamPublisher connects to NATS and constructs a JetStream publisher.
func NewJetStreamPublisher(natsURL string) (*JetStreamPublisher, *nats.Conn, error) {
	nc, err := nats.Connect(natsURL)
	if err != nil {
		return nil, nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return &JetStreamPublisher{JS: js}, nc, nil
}

// Publish sends the event payload with WithMsgID(event.EventID) for broker deduplication.
func (p *JetStreamPublisher) Publish(ctx context.Context, ev outbox.Event) error {
	subject := fmt.Sprintf("boosters.v1.%s.%s", ev.TenantID, ev.EventType)
	envelope, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = p.JS.Publish(ctx, subject, envelope, jetstream.WithMsgID(ev.EventID))
	return err
}

// Relay polls unpublished outbox events, publishes them and marks them published.
type Relay struct {
	Store     storage.Store
	Publisher Publisher
	BatchSize int
	Now       func() time.Time
}

// New creates a Relay with a default batch size of 100.
func New(store storage.Store, publisher Publisher) *Relay {
	return &Relay{Store: store, Publisher: publisher, BatchSize: 100, Now: time.Now}
}

func (r *Relay) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

// RunOnce publishes at most BatchSize unpublished events and marks each as
// published. A crash between publish and mark republishes with the same MsgID.
// RunOnce publishes at most BatchSize pending events; replay after a crash is safe.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	limit := r.BatchSize
	if limit <= 0 {
		limit = 100
	}
	var pending []outbox.Event
	err := r.Store.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		pending, err = tx.ListUnpublishedOutbox(ctx, limit)
		return err
	})
	if err != nil {
		return 0, err
	}
	published := 0
	for _, ev := range pending {
		if err := r.Publisher.Publish(ctx, ev); err != nil {
			return published, fmt.Errorf("publish %s: %w", ev.EventID, err)
		}
		markErr := r.Store.WithTx(ctx, func(tx storage.Tx) error {
			return tx.MarkOutboxPublished(ctx, ev.EventID, r.now())
		})
		if markErr != nil {
			return published, fmt.Errorf("mark %s: %w", ev.EventID, markErr)
		}
		published++
	}
	return published, nil
}

// Run polls RunOnce on a ticker until the context is cancelled.
func (r *Relay) Run(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		// Transient broker errors must not stop the relay permanently; retry
		// on the next tick while the process is running.
		_, _ = r.RunOnce(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
