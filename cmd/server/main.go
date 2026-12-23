// Command server exposes the gRPC services, REST JSON adapter, health
// endpoints and (when NATS_URL is set) the outbox relay.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	boostersv1 "github.com/ysofologis/web3_boosters/gen/boosters/v1"
	"github.com/ysofologis/web3_boosters/internal/api"
	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
	"github.com/ysofologis/web3_boosters/internal/ledger/postgres"
	"github.com/ysofologis/web3_boosters/internal/observability"
	"github.com/ysofologis/web3_boosters/internal/relay"
	"github.com/ysofologis/web3_boosters/internal/security"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/storage"
	"google.golang.org/grpc"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	httpAddr := env("LISTEN_ADDR", ":8080")
	grpcAddr := env("GRPC_ADDR", ":9090")

	var store storage.Store
	var pg *postgres.Store
	if dbURL := os.Getenv("DATABASE_URL"); dbURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var err error
		pg, err = postgres.New(ctx, dbURL)
		cancel()
		if err != nil {
			logger.Error("postgres unavailable", "error", err)
			os.Exit(1)
		}
		store = pg
		defer pg.Close()
		logger.Info("storage=postgres")
	} else {
		store = memory.New()
		logger.Info("storage=memory (ephemeral demo)")
	}

	svc := &api.Server{
		Settlement: settlement.NewService(store),
		Catalog:    catalog.NewService(store),
		Campaign:   campaign.NewService(store),
		Grant:      grant.NewService(store),
		Auth:       security.NewAuthenticator([]byte(os.Getenv("AUTH_HMAC_KEY"))),
		Limiter:    security.NewLimiter(envInt("RATE_LIMIT_PER_SEC", 200), envInt("RATE_LIMIT_BURST", 400)),
		Audit:      security.NewAuditLogger(logger, security.DefaultRedactor()),
		Metrics:    observability.NewMetrics(),
		Tracer:     observability.NewTracer(logger),
	}

	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(svc.AuthInterceptor()))
	boostersv1.RegisterSettlementServiceServer(grpcServer, svc)
	boostersv1.RegisterCatalogServiceServer(grpcServer, svc)
	boostersv1.RegisterCampaignServiceServer(grpcServer, svc)
	boostersv1.RegisterGrantServiceServer(grpcServer, svc)
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Error("grpc listen", "error", err)
		os.Exit(1)
	}
	go func() {
		logger.Info("grpc listening", "addr", grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			logger.Error("grpc server", "error", err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/v1/", svc.RESTMiddleware(svc.RESTHandler()))
	mux.Handle("GET /metrics", svc.Metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if pg != nil {
			if err := pg.Pool.Ping(r.Context()); err != nil {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "db_unavailable"})
				return
			}
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	httpServer := &http.Server{Addr: httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Info("http listening", "addr", httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server", "error", err)
			os.Exit(1)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if natsURL := os.Getenv("NATS_URL"); natsURL != "" {
		pub, nc, err := relay.NewJetStreamPublisher(natsURL)
		if err != nil {
			logger.Error("nats connect", "error", err)
			os.Exit(1)
		}
		defer nc.Close()
		go func() {
			interval := 200 * time.Millisecond
			if v := os.Getenv("RELAY_INTERVAL"); v != "" {
				if d, err := time.ParseDuration(v); err == nil {
					interval = d
				}
			}
			logger.Info("outbox relay started", "interval", interval.String())
			if err := relay.New(store, pub).Run(ctx, interval); err != nil && ctx.Err() == nil {
				logger.Error("outbox relay", "error", err)
			}
		}()
	}

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	grpcServer.GracefulStop()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown", "error", err)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}
