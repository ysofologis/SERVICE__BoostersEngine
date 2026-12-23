package relay_test

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/relay"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

type recordingPublisher struct {
	mu     sync.Mutex
	events []outbox.Event
	err    error
}

func (p *recordingPublisher) Publish(_ context.Context, ev outbox.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, ev)
	return nil
}

func seedOutbox(t *testing.T, s *memory.Store, tenant string, n int) {
	t.Helper()
	err := s.WithTx(context.Background(), func(tx storage.Tx) error {
		for i := 0; i < n; i++ {
			ev, err := outbox.New(tenant, "round.settled", "round", "r",
				map[string]int{"i": i}, time.Now().UTC())
			if err != nil {
				return err
			}
			if err := tx.InsertOutboxEvent(context.Background(), ev); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRelayPublishesOnceAndRecovers(t *testing.T) {
	s := memory.New()
	seedOutbox(t, s, "t1", 3)
	pub := &recordingPublisher{}
	r := relay.New(s, pub)

	n, err := r.RunOnce(context.Background())
	if err != nil || n != 3 || len(pub.events) != 3 {
		t.Fatalf("first RunOnce: n=%d events=%d err=%v", n, len(pub.events), err)
	}
	// Crash-recovery replay: no event should be republished.
	n, err = r.RunOnce(context.Background())
	if err != nil || n != 0 || len(pub.events) != 3 {
		t.Fatalf("replay: n=%d events=%d err=%v", n, len(pub.events), err)
	}
	// A failed publish leaves events unpublished for retry.
	pub.err = errors.New("broker down")
	seedOutbox(t, s, "t1", 1)
	if _, err := r.RunOnce(context.Background()); err == nil {
		t.Fatal("expected publish error")
	}
	pub.err = nil
	n, err = r.RunOnce(context.Background())
	if err != nil || n != 1 || len(pub.events) != 4 {
		t.Fatalf("retry: n=%d events=%d err=%v", n, len(pub.events), err)
	}
}

func TestJetStreamPublisherDedupesByEventID(t *testing.T) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		t.Skip("NATS_URL not set")
	}
	pub, nc, err := relay.NewJetStreamPublisher(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	// Use (or create) the production BOOSTERS stream without deleting live state.
	if _, err := js.Stream(context.Background(), "BOOSTERS"); err != nil {
		if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
			Name: "BOOSTERS", Subjects: []string{"boosters.v1.>"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	tenant := "dedupe_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	ev, err := outbox.New(tenant, "round.settled", "round", "r-dedupe",
		map[string]string{"k": "v"}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.Publish(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if err := pub.Publish(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	cons, err := js.CreateConsumer(context.Background(), "BOOSTERS", jetstream.ConsumerConfig{
		FilterSubject: "boosters.v1." + tenant + ".>",
		AckPolicy:     jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := cons.Fetch(10, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for msg := range batch.Messages() {
		count++
		_ = msg.Ack()
	}
	if count != 1 {
		t.Fatalf("JetStream delivered %d messages for one event_id, want 1", count)
	}
}
