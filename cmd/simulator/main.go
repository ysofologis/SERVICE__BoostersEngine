// Command simulator emits synthetic game rounds to the REST adapter,
// deliberately injecting duplicate callbacks to demonstrate exactly-once
// settlement. Play-money only; no real-money endpoint.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	boostersv1 "github.com/ysofologis/web3_boosters/gen/boosters/v1"
)

func main() {
	addr := flag.String("addr", "http://127.0.0.1:8080", "REST base URL")
	tenant := flag.String("tenant", "demo", "tenant id")
	player := flag.String("player", "p1", "player id")
	rounds := flag.Int("rounds", 10, "number of rounds")
	token := flag.String("token", "", "optional bearer JWT for authenticated tenants")
	flag.Parse()

	client := &http.Client{Timeout: 5 * time.Second}
	var post func(string, any) (*boostersv1.SettleRoundResponse, error)
	post = func(path string, body any) (*boostersv1.SettleRoundResponse, error) {
		return postWithToken(client, *addr+path, body, *tenant, *token)
	}
	ok, replayed, failed := 0, 0, 0
	// Fixed timestamp makes repeated demo runs deterministic and idempotent.
	now := "2026-12-23T12:00:00Z"
	for i := 0; i < *rounds; i++ {
		req := &boostersv1.SettleRoundRequest{
			TenantId: *tenant, GameId: "slots-A",
			RoundId:  fmt.Sprintf("sim-%s-%d", *tenant, i),
			PlayerId: *player, VipTier: 2,
			StakeMinor: 1000, PayoutMinor: int64((i % 3) * 500),
			WalletClass: "REAL", OccurredAt: now, Currency: "EUR",
			TransactionId:  fmt.Sprintf("sim-tx-%s-%d", *tenant, i),
			IdempotencyKey: fmt.Sprintf("sim-k-%s-%d", *tenant, i),
		}
		first, err := post("/v1/settle-round", req)
		if err != nil {
			log.Printf("round %d: %v", i, err)
			failed++
			continue
		}
		// Identical duplicate callback (same idempotency key and transaction ID).
		second, err := post("/v1/settle-round", req)
		if err != nil {
			log.Printf("duplicate round %d: %v", i, err)
			failed++
			continue
		}
		if !second.Replayed || second.TraceHash != first.TraceHash ||
			second.TotalAdjustmentMinor != first.TotalAdjustmentMinor {
			log.Printf("duplicate round %d diverged: %+v vs %+v", i, first, second)
			failed++
			continue
		}
		ok++
		replayed++
		fmt.Printf("round=%s adj=%d trace=%s duplicate_replayed=true\n",
			req.RoundId, first.TotalAdjustmentMinor, first.TraceHash[:12])
	}
	fmt.Fprintf(os.Stdout, "summary rounds=%d verified_duplicates=%d failed=%d\n", ok, replayed, failed)
	if failed > 0 {
		os.Exit(1)
	}
}

func postWithToken(client *http.Client, url string, body any, tenant, token string) (*boostersv1.SettleRoundResponse, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Tenant-ID", tenant)
	if token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e map[string]string
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return nil, fmt.Errorf("http %d: %v", resp.StatusCode, e)
	}
	var out boostersv1.SettleRoundResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}
