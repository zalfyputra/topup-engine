// Command api serves the orders HTTP API.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/zalfyputra/topup-engine/internal/db"
	"github.com/zalfyputra/topup-engine/internal/order"
	"github.com/zalfyputra/topup-engine/internal/payment"
	"github.com/zalfyputra/topup-engine/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("api exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	shutdownTelemetry, metrics, logger, err := telemetry.Setup(ctx, "api")
	if err != nil {
		return err
	}
	slog.SetDefault(logger)
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTelemetry(sctx); err != nil {
			slog.Error("telemetry shutdown", "err", err)
		}
	}()

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	secret := os.Getenv("PROCESSOR_WEBHOOK_SECRET")
	if secret == "" {
		return errors.New("PROCESSOR_WEBHOOK_SECRET is required")
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	pool, err := db.Open(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()

	mux := http.NewServeMux()
	order.NewAPI(pool).Register(mux)
	mux.Handle("POST /webhooks/payment", payment.NewWebhook(pool, []byte(secret), time.Now))
	mux.Handle("GET /metrics", metrics)
	srv := &http.Server{
		Addr: ":" + port,
		// Spans only (otelhttp metrics would add series beyond the documented set); scrapes are not traced.
		Handler: otelhttp.NewHandler(telemetry.RedactQuery(mux), "api",
			otelhttp.WithMeterProvider(noop.NewMeterProvider()),
			otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/metrics" })),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	slog.Info("api listening", "addr", srv.Addr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	slog.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
