// Command worker relays outbox events to their handlers.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/zalfyputra/outpost/internal/db"
	"github.com/zalfyputra/outpost/internal/egress"
	"github.com/zalfyputra/outpost/internal/fulfillment"
	"github.com/zalfyputra/outpost/internal/outbox"
	"github.com/zalfyputra/outpost/internal/payment"
	"github.com/zalfyputra/outpost/internal/supplier"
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

	env := map[string]string{}
	for _, k := range []string{"DATABASE_URL", "PROCESSOR_URL", "SUPPLIER_URL"} {
		if env[k] = os.Getenv(k); env[k] == "" {
			return fmt.Errorf("%s is required", k)
		}
	}
	// Task 10 serves /metrics on this port.
	metricsPort := os.Getenv("METRICS_PORT")
	if metricsPort == "" {
		metricsPort = "9091"
	}

	pool, err := db.Open(ctx, env["DATABASE_URL"])
	if err != nil {
		return err
	}
	defer pool.Close()

	logger := slog.Default()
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
	err = outbox.NewRelay(pool, outbox.DefaultConfig, handlers).Run(ctx)
	if errors.Is(err, context.Canceled) {
		slog.Info("worker stopped")
		return nil
	}
	return err
}

// noop acknowledges events nobody consumes yet; they exist for future consumers.
func noop(ctx context.Context, e outbox.Event) error {
	slog.DebugContext(ctx, "event ignored", "type", e.Type, "id", e.ID, "aggregate_id", e.AggregateID)
	return nil
}
