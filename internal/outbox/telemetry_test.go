package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
	"github.com/zalfyputra/topup-engine/internal/outbox"
	"github.com/zalfyputra/topup-engine/internal/telemetry"
)

func setupTelemetry(t *testing.T) http.Handler {
	t.Helper()
	shutdown, metrics, _, err := telemetry.Setup(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdown(context.Background()) })
	return metrics
}

func scrape(h http.Handler) string {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}

func TestTraceparentPropagatesThroughOutbox(t *testing.T) {
	setupTelemetry(t)
	pool := dbtest.New(t)
	ctx, span := otel.Tracer("test").Start(context.Background(), "api")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := outbox.Write(ctx, tx, aggID, "order.created", map[string]string{"order_id": aggID}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	span.End()

	var got trace.SpanContext
	var payload struct {
		OrderID string `json:"order_id"`
	}
	r := outbox.NewRelay(pool, outbox.DefaultConfig, map[string]outbox.Handler{
		"order.created": func(ctx context.Context, e outbox.Event) error {
			got = trace.SpanContextFromContext(ctx)
			return json.Unmarshal(e.Payload, &payload)
		},
	})
	tick(t, r)
	if got.TraceID() != span.SpanContext().TraceID() {
		t.Fatalf("handler trace %s, want %s", got.TraceID(), span.SpanContext().TraceID())
	}
	if got.SpanID() == span.SpanContext().SpanID() {
		t.Fatal("handler should run in its own child span")
	}
	if payload.OrderID != aggID {
		t.Fatalf("order_id = %q", payload.OrderID)
	}
}

func TestWriteWithoutSpanStartsRootSpan(t *testing.T) {
	setupTelemetry(t)
	pool := dbtest.New(t)
	write(t, pool, 1) // background ctx: no _trace
	var got trace.SpanContext
	var e0 outbox.Event
	r := outbox.NewRelay(pool, outbox.DefaultConfig, map[string]outbox.Handler{
		"order.created": func(ctx context.Context, e outbox.Event) error {
			got, e0 = trace.SpanContextFromContext(ctx), e
			return nil
		},
	})
	tick(t, r)
	if !got.IsValid() || strings.Contains(string(e0.Payload), "_trace") {
		t.Fatalf("span %v payload %s", got, e0.Payload)
	}
}

func TestOutboxMetrics(t *testing.T) {
	metrics := setupTelemetry(t)
	pool := dbtest.New(t)
	if err := outbox.RegisterMetrics(pool); err != nil {
		t.Fatal(err)
	}
	write(t, pool, 2)
	cfg := outbox.DefaultConfig
	cfg.MaxAttempts, cfg.BatchSize = 1, 1
	r := outbox.NewRelay(pool, cfg, map[string]outbox.Handler{
		"order.created": func(context.Context, outbox.Event) error { return errors.New("boom") },
	})
	tick(t, r)

	out := scrape(metrics)
	for _, want := range []string{"outbox_pending 1\n", "outbox_dead_total 1\n", "outbox_oldest_pending_age_seconds "} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestOutboxGaugesTimeOutOnStalledDB(t *testing.T) {
	metrics := setupTelemetry(t)
	pool := dbtest.New(t)
	if err := outbox.RegisterMetrics(pool); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(context.Background(), `LOCK TABLE outbox IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { scrape(metrics); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scrape blocked on a stalled outbox query")
	}
}
