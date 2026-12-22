package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type Handler func(ctx context.Context, e Event) error

type Config struct {
	BatchSize                                    int
	PollInterval, Lease, BaseBackoff, MaxBackoff time.Duration
	MaxAttempts                                  int
}

var DefaultConfig = Config{
	BatchSize:    10,
	PollInterval: 500 * time.Millisecond,
	Lease:        30 * time.Second,
	BaseBackoff:  time.Second,
	MaxBackoff:   5 * time.Minute,
	MaxAttempts:  8,
}

type Relay struct {
	pool     *pgxpool.Pool
	cfg      Config
	handlers map[string]Handler
	dead     metric.Int64Counter
}

func NewRelay(pool *pgxpool.Pool, cfg Config, handlers map[string]Handler) *Relay {
	dead, _ := otel.Meter(scopeName).Int64Counter("outbox_dead_total")
	return &Relay{pool: pool, cfg: cfg, handlers: handlers, dead: dead}
}

// Run ticks until ctx is done, polling only when the last batch was not full.
// A cancel lets the in-flight batch finish (each handler is still bounded by
// handlerTimeout), then Run returns ctx.Err().
func (r *Relay) Run(ctx context.Context) error {
	for {
		n, err := r.Tick(context.WithoutCancel(ctx))
		if err != nil {
			slog.ErrorContext(ctx, "outbox tick failed", "err", err)
		}
		if n < r.cfg.BatchSize {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(r.cfg.PollInterval):
			}
		} else if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// Tick claims one batch (the claim commits on its own, leasing the rows),
// then renews each event's lease, handles and finalizes it. Returns the number handled.
func (r *Relay) Tick(ctx context.Context) (int, error) {
	rows, _ := r.pool.Query(ctx, `
		UPDATE outbox SET locked_until = now() + $1::bigint * interval '1 microsecond', attempts = attempts + 1
		WHERE id IN (
			SELECT id FROM outbox
			WHERE processed_at IS NULL AND dead_at IS NULL
				AND next_attempt_at <= now()
				AND (locked_until IS NULL OR locked_until < now())
			ORDER BY id LIMIT $2
			FOR UPDATE SKIP LOCKED)
		RETURNING id, aggregate_id::text, type, payload, attempts`,
		r.cfg.Lease.Microseconds(), r.cfg.BatchSize)
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var e Event
		err := row.Scan(&e.ID, &e.AggregateID, &e.Type, &e.Payload, &e.Attempts)
		e.Final = e.Attempts >= r.cfg.MaxAttempts
		return e, err
	})
	if err != nil {
		return 0, err
	}
	for i, e := range events {
		// Only when Tick is called directly with a cancellable ctx (tests); Run passes
		// a non-cancellable one so the batch finishes. Leave the rest to wait out their lease.
		if ctx.Err() != nil {
			return i, ctx.Err()
		}
		// The claim leased the whole batch at once; renew so earlier slow events can't
		// let this one's lease expire and another relay run it concurrently.
		tag, err := r.pool.Exec(ctx, `UPDATE outbox SET locked_until = now() + $3::bigint * interval '1 microsecond'
			WHERE id = $1 AND attempts = $2 AND processed_at IS NULL AND dead_at IS NULL`,
			e.ID, e.Attempts, r.cfg.Lease.Microseconds())
		if err != nil {
			return i, err
		}
		if tag.RowsAffected() == 0 {
			slog.WarnContext(ctx, "outbox lease lost, skipping", "type", e.Type, "id", e.ID, "attempts", e.Attempts)
			continue
		}
		if err := r.dispatch(ctx, e); err != nil {
			return i, err
		}
	}
	return len(events), nil
}

// dispatch runs one event in its own span, a child of the trace stored in
// the payload's "_trace" (or a root span when there is none).
func (r *Relay) dispatch(ctx context.Context, e Event) error {
	var meta struct {
		Trace string `json:"_trace"`
	}
	_ = json.Unmarshal(e.Payload, &meta) // not an object or no _trace: root span
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{"traceparent": meta.Trace})
	ctx, span := otel.Tracer(scopeName).Start(ctx, "outbox "+e.Type, trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()

	herr := r.handle(ctx, e)
	if herr != nil {
		span.SetStatus(codes.Error, herr.Error())
	}
	if herr != nil && ctx.Err() != nil {
		// Shutdown, not a handler failure: keep the attempt unrecorded. Only reachable
		// when Tick is called directly with a cancellable ctx (tests), not from Run.
		return ctx.Err()
	}
	// Record the outcome even if ctx was cancelled after the handler succeeded, to avoid a needless redelivery.
	fctx := context.WithoutCancel(ctx)
	// Every finalize matches attempts: if our lease expired and another relay reclaimed the row, we change nothing.
	var err error
	switch {
	case herr == nil:
		_, err = r.pool.Exec(fctx, `UPDATE outbox SET processed_at = now(), locked_until = NULL
			WHERE id = $1 AND attempts = $2`, e.ID, e.Attempts)
	case e.Final:
		var tag pgconn.CommandTag
		tag, err = r.pool.Exec(fctx, `UPDATE outbox SET dead_at = now(), locked_until = NULL, last_error = $3
			WHERE id = $1 AND attempts = $2`, e.ID, e.Attempts, herr.Error())
		if tag.RowsAffected() == 1 {
			r.dead.Add(fctx, 1)
		}
		slog.ErrorContext(ctx, "outbox event dead", "type", e.Type, "id", e.ID, "attempts", e.Attempts, "err", herr)
	default:
		_, err = r.pool.Exec(fctx, `UPDATE outbox SET next_attempt_at = now() + $3::bigint * interval '1 microsecond',
			locked_until = NULL, last_error = $4 WHERE id = $1 AND attempts = $2`,
			e.ID, e.Attempts, r.backoff(e.Attempts).Microseconds(), herr.Error())
	}
	return err
}

// handlerTimeout is shorter than the lease just renewed, leaving time to
// finalize before another relay could reclaim the event.
func (r *Relay) handlerTimeout() time.Duration { return r.cfg.Lease * 5 / 6 }

// handle runs the handler within its lease and turns a panic into an error,
// so a poison event dead-letters instead of crashing every replica.
func (r *Relay) handle(ctx context.Context, e Event) (herr error) {
	h, ok := r.handlers[e.Type]
	if !ok {
		slog.WarnContext(ctx, "outbox: no handler, marking processed", "type", e.Type, "id", e.ID)
		return nil
	}
	defer func() {
		if p := recover(); p != nil {
			herr = fmt.Errorf("panic: %v", p)
		}
	}()
	hctx, cancel := context.WithTimeout(ctx, r.handlerTimeout())
	defer cancel()
	return h(hctx, e)
}

// backoff is min(BaseBackoff*2^(attempts-1), MaxBackoff), overflow-safe.
func (r *Relay) backoff(attempts int) time.Duration {
	d := r.cfg.BaseBackoff
	for i := 1; i < attempts && d < r.cfg.MaxBackoff; i++ {
		d *= 2
	}
	return min(d, r.cfg.MaxBackoff)
}
