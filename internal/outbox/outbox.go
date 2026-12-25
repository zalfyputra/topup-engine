// Package outbox stores events in the caller's transaction and relays them
// to handlers with at-least-once delivery.
package outbox

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const scopeName = "github.com/zalfyputra/topup-engine/internal/outbox"

type Event struct {
	ID          int64
	AggregateID string
	Type        string
	Payload     json.RawMessage
	Attempts    int  // this attempt's number, starting at 1
	Final       bool // Attempts >= MaxAttempts: last try, take the fallback path
}

// Write inserts an event in tx, so it commits or rolls back with the caller's changes.
// When ctx carries a span, its traceparent is stored in the payload under
// "_trace" so the relay continues the same trace.
func Write(ctx context.Context, tx pgx.Tx, aggregateID, eventType string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if trace.SpanContextFromContext(ctx).IsValid() {
		carrier := propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(ctx, carrier)
		var obj map[string]json.RawMessage
		// Only JSON objects can carry the field; anything else is stored as is.
		if tp := carrier.Get("traceparent"); tp != "" && json.Unmarshal(b, &obj) == nil && obj != nil {
			obj["_trace"], _ = json.Marshal(tp)
			if b, err = json.Marshal(obj); err != nil {
				return err
			}
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (aggregate_id, type, payload) VALUES ($1, $2, $3)`,
		aggregateID, eventType, b)
	return err
}

// RegisterMetrics registers the outbox_pending and
// outbox_oldest_pending_age_seconds gauges, observed from pool at scrape time.
// Call it once per process.
func RegisterMetrics(pool *pgxpool.Pool) error {
	meter := otel.Meter(scopeName)
	pending, err := meter.Int64ObservableGauge("outbox_pending")
	if err != nil {
		return err
	}
	age, err := meter.Float64ObservableGauge("outbox_oldest_pending_age_seconds", metric.WithUnit("s"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		// The exporter collects with context.TODO(); bound the query so a stalled
		// DB cannot park scrapes on connections the relay needs.
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		var n int64
		var oldest float64
		err := pool.QueryRow(ctx, `SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
			FROM outbox WHERE processed_at IS NULL AND dead_at IS NULL`).Scan(&n, &oldest)
		if err != nil {
			return err
		}
		o.ObserveInt64(pending, n)
		o.ObserveFloat64(age, oldest)
		return nil
	}, pending, age)
	return err
}
