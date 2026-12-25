// Command worker relays outbox events to their handlers.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/zalfyputra/topup-engine/internal/db"
	"github.com/zalfyputra/topup-engine/internal/egress"
	"github.com/zalfyputra/topup-engine/internal/fulfillment"
	"github.com/zalfyputra/topup-engine/internal/outbox"
	"github.com/zalfyputra/topup-engine/internal/payment"
	"github.com/zalfyputra/topup-engine/internal/supplier"
	"github.com/zalfyputra/topup-engine/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	shutdownTelemetry, metrics, logger, err := telemetry.Setup(ctx, "worker")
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

	env := map[string]string{}
	for _, k := range []string{"DATABASE_URL", "PROCESSOR_URL", "SUPPLIER_URL"} {
		if env[k] = os.Getenv(k); env[k] == "" {
			return fmt.Errorf("%s is required", k)
		}
	}
	metricsPort := os.Getenv("METRICS_PORT")
	if metricsPort == "" {
		metricsPort = "9091"
	}

	relayCfg, err := relayConfig()
	if err != nil {
		return err
	}

	pool, err := db.Open(ctx, env["DATABASE_URL"])
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := outbox.RegisterMetrics(pool); err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics)
	msrv := &http.Server{Addr: ":" + metricsPort, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := msrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			slog.Error("metrics server", "err", err)
		}
	}()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		msrv.Shutdown(sctx)
	}()

	proc := payment.NewClient(env["PROCESSOR_URL"], egress.New(egress.Defaults("processor"), logger))
	sup := supplier.NewClient(env["SUPPLIER_URL"], egress.New(egress.Defaults("supplier"), logger))
	handlers := map[string]outbox.Handler{
		"order.created":          payment.OrderCreatedHandler(pool, proc),
		"order.paid":             fulfillment.PaidHandler(pool, sup),
		"order.refund_requested": payment.RefundRequestedHandler(pool, proc),
		"order.payment_failed":   noop,
		"order.delivered":        noop,
		"order.refunded":         noop,
	}

	slog.Info("worker started", "metrics_port", metricsPort)
	err = outbox.NewRelay(pool, relayCfg, handlers).Run(ctx)
	if errors.Is(err, context.Canceled) {
		slog.Info("worker stopped")
		return nil
	}
	return err
}

// relayConfig is outbox.DefaultConfig with OUTBOX_MAX_ATTEMPTS and
// OUTBOX_BASE_BACKOFF applied when set.
func relayConfig() (outbox.Config, error) {
	cfg := outbox.DefaultConfig
	if s := os.Getenv("OUTBOX_MAX_ATTEMPTS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return cfg, fmt.Errorf("OUTBOX_MAX_ATTEMPTS must be a positive integer, got %q", s)
		}
		cfg.MaxAttempts = n
	}
	if s := os.Getenv("OUTBOX_BASE_BACKOFF"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			return cfg, fmt.Errorf("OUTBOX_BASE_BACKOFF must be a positive duration, got %q", s)
		}
		cfg.BaseBackoff = d
	}
	return cfg, nil
}

// noop acknowledges events nobody consumes yet; they exist for future consumers.
func noop(ctx context.Context, e outbox.Event) error {
	slog.DebugContext(ctx, "event ignored", "type", e.Type, "id", e.ID, "aggregate_id", e.AggregateID)
	return nil
}
