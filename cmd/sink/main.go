// Command sink projects outbox events from JetStream into ClickHouse and
// reconciles ClickHouse projections against PostgreSQL, exposing drift gauges.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/ysofologis/web3_boosters/internal/ledger/postgres"
	"github.com/ysofologis/web3_boosters/internal/reconcile"
	"github.com/ysofologis/web3_boosters/internal/sink"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	natsURL := env("NATS_URL", "nats://127.0.0.1:4222")
	chURL := env("CLICKHOUSE_URL", "http://127.0.0.1:8123")
	chDB := env("CLICKHOUSE_DB", "boosters")
	chUser := env("CLICKHOUSE_USER", "boosters")
	chPass := env("CLICKHOUSE_PASSWORD", "boosters_dev_only")
	metricsAddr := env("METRICS_ADDR", ":8081")

	writer := sink.NewHTTPWriter(chURL, chDB, chUser, chPass)
	projector := sink.New(writer)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, err := natsConnect(natsURL)
	if err != nil {
		logger.Error("nats connect", "error", err)
		os.Exit(1)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		logger.Error("jetstream", "error", err)
		os.Exit(1)
	}
	go func() {
		logger.Info("clickhouse sink started", "nats", natsURL, "clickhouse", chURL)
		if err := projector.Consume(ctx, js); err != nil && ctx.Err() == nil {
			logger.Error("sink", "error", err)
			stop()
		}
	}()

	var recon *reconcile.Service
	if dbURL := os.Getenv("DATABASE_URL"); dbURL != "" {
		pg, err := postgres.New(ctx, dbURL)
		if err != nil {
			logger.Error("postgres connect", "error", err)
			os.Exit(1)
		}
		defer pg.Close()
		recon = reconcile.New(&reconcile.PostgresSource{Pool: pg.Pool}, writer)
		interval := 2 * time.Second
		if v := os.Getenv("RECONCILE_INTERVAL"); v != "" {
			if d, err := time.ParseDuration(v); err == nil {
				interval = d
			}
		}
		go func() {
			logger.Info("reconciler started", "interval", interval.String())
			if err := recon.Run(ctx, interval); err != nil && ctx.Err() == nil {
				logger.Error("reconciler", "error", err)
				stop()
			}
		}()
	} else {
		logger.Warn("DATABASE_URL unset: reconciliation disabled")
	}

	mux := http.NewServeMux()
	if recon != nil {
		mux.Handle("GET /metrics", recon.Metrics.Handler())
	} else {
		mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	srv := &http.Server{Addr: metricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Info("metrics listening", "addr", metricsAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server", "error", err)
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func natsConnect(url string) (*nats.Conn, error) {
	return nats.Connect(url)
}
