package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/outbox"
)

const timeLayout = "2006-01-02 15:04:05.000"

// Service converts outbox events into ClickHouse rows with event_id deduplication.
type Service struct {
	Writer Writer
	mu     sync.Mutex
	seen   map[string]struct{}
}

// New creates a projection Service over a ClickHouse Writer.
func New(writer Writer) *Service {
	return &Service{Writer: writer, seen: make(map[string]struct{})}
}

type roundSettledPayload struct {
	TransactionID        string `json:"transaction_id"`
	RoundID              string `json:"round_id"`
	PlayerID             string `json:"player_id"`
	GameID               string `json:"game_id"`
	Currency             string `json:"currency"`
	WalletClass          string `json:"wallet_class"`
	StakeMinor           int64  `json:"stake_minor"`
	PayoutMinor          int64  `json:"payout_minor"`
	TotalAdjustmentMinor int64  `json:"total_adjustment_minor"`
	TraceHash            string `json:"trace_hash"`
	CatalogVersion       string `json:"catalog_version"`
}

type boosterAppliedPayload struct {
	GrantID         string `json:"grant_id"`
	RoundID         string `json:"round_id"`
	DefinitionID    string `json:"definition_id"`
	CampaignID      string `json:"campaign_id"`
	WalletClass     string `json:"wallet_class"`
	AdjustmentMinor int64  `json:"adjustment_minor"`
}

// HandleBatch groups events by target table and writes them in sorted table order.
// Duplicate event_ids are ignored; ClickHouse ReplacingMergeTree is the durable backstop.
func (s *Service) HandleBatch(ctx context.Context, events []outbox.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	batches := make(map[string][]map[string]any)
	batchSeen := make(map[string]bool, len(events))
	for _, ev := range events {
		if batchSeen[ev.EventID] {
			continue
		}
		if _, ok := s.seen[ev.EventID]; ok {
			continue
		}
		batchSeen[ev.EventID] = true
		row, table, err := project(ev)
		if err != nil {
			return fmt.Errorf("project %s (%s): %w", ev.EventID, ev.EventType, err)
		}
		if table == "" {
			continue
		}
		batches[table] = append(batches[table], row)
	}
	tables := make([]string, 0, len(batches))
	for t := range batches {
		tables = append(tables, t)
	}
	sort.Strings(tables)
	for _, table := range tables {
		if err := s.Writer.InsertRows(ctx, table, batches[table]); err != nil {
			return err
		}
	}
	for _, table := range tables {
		for _, row := range batches[table] {
			s.seen[row["event_id"].(string)] = struct{}{}
		}
	}
	if len(s.seen) > 100000 {
		s.seen = make(map[string]struct{})
	}
	return nil
}

// Consume creates the BOOSTERS stream and CLICKHOUSE_SINK durable consumer and
// projects events until the context is cancelled. Messages are acked only after
// a successful ClickHouse write (at-least-once delivery).
func (s *Service) Consume(ctx context.Context, js jetstream.JetStream) error {
	stream, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "BOOSTERS", Subjects: []string{"boosters.v1.>"},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
	})
	if err != nil {
		return err
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "CLICKHOUSE_SINK", AckPolicy: jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return err
	}
	for {
		batch, err := cons.Fetch(100, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		var events []outbox.Event
		var msgs []jetstream.Msg
		for msg := range batch.Messages() {
			var ev outbox.Event
			if err := json.Unmarshal(msg.Data(), &ev); err != nil {
				_ = msg.Ack() // poison envelope: not retryable
				continue
			}
			events = append(events, ev)
			msgs = append(msgs, msg)
		}
		if len(events) == 0 {
			continue
		}
		if err := s.HandleBatch(ctx, events); err != nil {
			return err // leave messages unacked for redelivery
		}
		for _, msg := range msgs {
			_ = msg.Ack()
		}
	}
}

func project(ev outbox.Event) (map[string]any, string, error) {
	ts := ev.OccurredAt.UTC().Format(timeLayout)
	base := map[string]any{"event_id": ev.EventID, "tenant_id": ev.TenantID, "occurred_at": ts}
	switch ev.EventType {
	case "round.settled":
		var p roundSettledPayload
		if err := json.Unmarshal(ev.Payload, &p); err != nil {
			return nil, "", err
		}
		base["transaction_id"] = p.TransactionID
		base["round_id"] = p.RoundID
		base["player_id"] = p.PlayerID
		base["game_id"] = p.GameID
		base["currency"] = p.Currency
		base["wallet_class"] = p.WalletClass
		base["stake_minor"] = p.StakeMinor
		base["payout_minor"] = p.PayoutMinor
		base["booster_adjustment_minor"] = p.TotalAdjustmentMinor
		base["trace_hash"] = p.TraceHash
		base["catalog_version"] = p.CatalogVersion
		return base, "round_settlements", nil
	case "booster.applied":
		var p boosterAppliedPayload
		if err := json.Unmarshal(ev.Payload, &p); err != nil {
			return nil, "", err
		}
		base["grant_id"] = p.GrantID
		base["round_id"] = p.RoundID
		base["definition_id"] = p.DefinitionID
		base["campaign_id"] = p.CampaignID
		base["wallet_class"] = p.WalletClass
		base["adjustment_minor"] = p.AdjustmentMinor
		return base, "booster_applications", nil
	case "booster.granted":
		var g domain.BoosterGrant
		if err := json.Unmarshal(ev.Payload, &g); err != nil {
			return nil, "", err
		}
		base["grant_id"] = g.ID
		base["player_id"] = g.PlayerID
		base["campaign_id"] = g.CampaignID
		base["definition_id"] = g.DefinitionID
		base["cap_minor"] = g.CapMinor
		base["rounds"] = g.RemainingRounds
		return base, "grants_issued", nil
	case "decision.trace":
		var t eval.DecisionTrace
		if err := json.Unmarshal(ev.Payload, &t); err != nil {
			return nil, "", err
		}
		reasons := make([]string, 0, len(t.Skipped))
		for _, sk := range t.Skipped {
			reasons = append(reasons, string(sk.Reason))
		}
		base["round_id"] = t.RoundID
		base["trace_hash"] = t.TraceHash
		base["applied_count"] = len(t.Applied)
		base["skipped_reasons"] = reasons
		return base, "decision_events", nil
	default:
		return nil, "", nil // lifecycle events without analytical projection
	}
}
