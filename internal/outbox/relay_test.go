package outbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
	"github.com/zalfyputra/topup-engine/internal/outbox"
)

const aggID = "00000000-0000-0000-0000-000000000001"

func write(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for i := 0; i < n; i++ {
		if err := outbox.Write(ctx, tx, aggID, "order.created", map[string]int{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func tick(t *testing.T, r *outbox.Relay) int {
	t.Helper()
	n, err := r.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestWriteRolledBackWithTx(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := outbox.Write(ctx, tx, aggID, "order.created", map[string]string{"a": "b"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("outbox count = %d, want 0", n)
	}
}

func TestTickDispatchesAndMarksProcessed(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 1)
	var got []outbox.Event
	r := outbox.NewRelay(pool, outbox.DefaultConfig, map[string]outbox.Handler{
		"order.created": func(_ context.Context, e outbox.Event) error { got = append(got, e); return nil },
	})
	if n := tick(t, r); n != 1 {
		t.Fatalf("Tick = %d, want 1", n)
	}
	if len(got) != 1 || got[0].Type != "order.created" || got[0].Attempts != 1 || got[0].AggregateID != aggID ||
		got[0].Final || string(got[0].Payload) != `{"i": 0}` {
		t.Fatalf("got %+v", got)
	}
	var processed bool
	if err := pool.QueryRow(context.Background(), `SELECT processed_at IS NOT NULL FROM outbox`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if !processed {
		t.Fatal("processed_at not set")
	}
	if n := tick(t, r); n != 0 {
		t.Fatalf("second Tick = %d, want 0", n)
	}
}

func TestFailedEventBacksOff(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 1)
	r := outbox.NewRelay(pool, outbox.DefaultConfig, map[string]outbox.Handler{
		"order.created": func(context.Context, outbox.Event) error { return errors.New("boom") },
	})
	if n := tick(t, r); n != 1 {
		t.Fatalf("Tick = %d, want 1", n)
	}
	var attempts int
	var delayMs float64
	var lastErr *string
	var locked, dead bool
	err := pool.QueryRow(context.Background(), `SELECT attempts,
		extract(epoch FROM next_attempt_at - clock_timestamp()) * 1000, last_error,
		locked_until IS NOT NULL, dead_at IS NOT NULL FROM outbox`).Scan(&attempts, &delayMs, &lastErr, &locked, &dead)
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || delayMs < 500 || delayMs > 1100 || lastErr == nil || *lastErr != "boom" || locked || dead {
		t.Fatalf("attempts=%d delayMs=%.0f lastErr=%v locked=%v dead=%v", attempts, delayMs, lastErr, locked, dead)
	}
	if n := tick(t, r); n != 0 {
		t.Fatalf("immediate second Tick = %d, want 0", n)
	}
}

func TestEventDeadAfterMaxAttempts(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 1)
	cfg := outbox.DefaultConfig
	cfg.MaxAttempts, cfg.BaseBackoff = 2, 0
	var finals []bool
	r := outbox.NewRelay(pool, cfg, map[string]outbox.Handler{
		"order.created": func(_ context.Context, e outbox.Event) error {
			finals = append(finals, e.Final)
			return errors.New("boom")
		},
	})
	tick(t, r)
	tick(t, r)
	if len(finals) != 2 || finals[0] || !finals[1] {
		t.Fatalf("finals = %v, want [false true]", finals)
	}
	var dead bool
	if err := pool.QueryRow(context.Background(), `SELECT dead_at IS NOT NULL FROM outbox`).Scan(&dead); err != nil {
		t.Fatal(err)
	}
	if !dead {
		t.Fatal("dead_at not set")
	}
	if n := tick(t, r); n != 0 {
		t.Fatalf("Tick after dead = %d, want 0", n)
	}
}

func TestConcurrentRelaysNoDoubleDispatch(t *testing.T) {
	pool := dbtest.New(t)
	const total = 100
	write(t, pool, total)
	var mu sync.Mutex
	seen := map[int64]int{}
	handlers := map[string]outbox.Handler{
		"order.created": func(_ context.Context, e outbox.Event) error {
			mu.Lock()
			seen[e.ID]++
			mu.Unlock()
			return nil
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		r := outbox.NewRelay(pool, outbox.DefaultConfig, handlers)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				if _, err := r.Tick(ctx); err != nil {
					errs <- err
					return
				}
				mu.Lock()
				done := len(seen) == total
				mu.Unlock()
				if done {
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(seen) != total {
		t.Fatalf("handled %d distinct events, want %d", len(seen), total)
	}
	for id, c := range seen {
		if c != 1 {
			t.Errorf("event %d handled %d times", id, c)
		}
	}
	var unprocessed int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE processed_at IS NULL`).Scan(&unprocessed); err != nil {
		t.Fatal(err)
	}
	if unprocessed != 0 {
		t.Fatalf("unprocessed = %d, want 0", unprocessed)
	}
}

func TestExpiredLeaseIsReclaimed(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 1)
	ctx := context.Background()
	var attempts []int
	r := outbox.NewRelay(pool, outbox.DefaultConfig, map[string]outbox.Handler{
		"order.created": func(_ context.Context, e outbox.Event) error { attempts = append(attempts, e.Attempts); return nil },
	})
	// A worker claimed the row and crashed: lease still live, then expired.
	if _, err := pool.Exec(ctx, `UPDATE outbox SET attempts = 1, locked_until = now() + interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	if n := tick(t, r); n != 0 {
		t.Fatalf("Tick with live lease = %d, want 0", n)
	}
	if _, err := pool.Exec(ctx, `UPDATE outbox SET locked_until = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if n := tick(t, r); n != 1 {
		t.Fatalf("Tick with expired lease = %d, want 1", n)
	}
	if len(attempts) != 1 || attempts[0] != 2 {
		t.Fatalf("attempts = %v, want [2]", attempts)
	}
}

func TestStaleFinalizeIgnoredAfterReclaim(t *testing.T) {
	for _, herr := range []error{nil, errors.New("boom")} {
		pool := dbtest.New(t)
		write(t, pool, 1)
		r := outbox.NewRelay(pool, outbox.DefaultConfig, map[string]outbox.Handler{
			"order.created": func(ctx context.Context, e outbox.Event) error {
				// This relay overran its lease; another relay reclaimed the row.
				if _, err := pool.Exec(ctx, `UPDATE outbox SET attempts = 2, locked_until = now() + interval '1 hour'`); err != nil {
					t.Fatal(err)
				}
				return herr
			},
		})
		tick(t, r)
		var leased, processed, dead bool
		var lastErr *string
		err := pool.QueryRow(context.Background(), `SELECT locked_until IS NOT NULL, processed_at IS NOT NULL,
			dead_at IS NOT NULL, last_error FROM outbox`).Scan(&leased, &processed, &dead, &lastErr)
		if err != nil {
			t.Fatal(err)
		}
		if !leased || processed || dead || lastErr != nil {
			t.Fatalf("herr=%v: stale finalize applied: leased=%v processed=%v dead=%v lastErr=%v",
				herr, leased, processed, dead, lastErr)
		}
	}
}

func TestCancelledCtxStopsBatchWithoutRecordingFailure(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 2)
	cfg := outbox.DefaultConfig
	cfg.MaxAttempts = 1 // a recorded failure would dead-letter
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	r := outbox.NewRelay(pool, cfg, map[string]outbox.Handler{
		"order.created": func(ctx context.Context, e outbox.Event) error {
			calls++
			cancel() // shutdown mid-handler
			return ctx.Err()
		},
	})
	if _, err := r.Tick(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Tick err = %v, want context.Canceled", err)
	}
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1", calls)
	}
	var failed int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE dead_at IS NOT NULL OR last_error IS NOT NULL OR locked_until IS NULL`).Scan(&failed); err != nil {
		t.Fatal(err)
	}
	if failed != 0 {
		t.Fatalf("%d rows recorded a failure or lost their lease, want 0", failed)
	}
}

func TestPanickingHandlerRecovered(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 1)
	cfg := outbox.DefaultConfig
	cfg.MaxAttempts = 1
	r := outbox.NewRelay(pool, cfg, map[string]outbox.Handler{
		"order.created": func(context.Context, outbox.Event) error { panic("poison") },
	})
	if n := tick(t, r); n != 1 {
		t.Fatalf("Tick = %d, want 1", n)
	}
	var dead bool
	var lastErr string
	if err := pool.QueryRow(context.Background(), `SELECT dead_at IS NOT NULL, last_error FROM outbox`).Scan(&dead, &lastErr); err != nil {
		t.Fatal(err)
	}
	if !dead || lastErr != "panic: poison" {
		t.Fatalf("dead=%v lastErr=%q", dead, lastErr)
	}
}

func TestRunFinishesInFlightBatchOnCancel(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 1)
	cfg := outbox.DefaultConfig
	cfg.PollInterval = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	r := outbox.NewRelay(pool, cfg, map[string]outbox.Handler{
		"order.created": func(hctx context.Context, e outbox.Event) error {
			close(started)
			<-ctx.Done() // shutdown arrives mid-handler
			time.Sleep(20 * time.Millisecond)
			return hctx.Err() // the handler's own ctx is not cancelled by shutdown
		},
	})
	errc := make(chan error, 1)
	go func() { errc <- r.Run(ctx) }()
	<-started
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run err = %v, want context.Canceled", err)
	}
	var processed bool
	if err := pool.QueryRow(context.Background(), `SELECT processed_at IS NOT NULL FROM outbox`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if !processed {
		t.Fatal("in-flight event not marked processed")
	}
}

// A slow first event must not let the second event's lease (taken at claim
// time) expire while the second is being handled.
func TestSlowEventDoesNotExpireLaterLeaseInBatch(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 2)
	cfg := outbox.DefaultConfig
	cfg.Lease = time.Second
	other := outbox.NewRelay(pool, cfg, map[string]outbox.Handler{
		"order.created": func(context.Context, outbox.Event) error { t.Error("second relay handled an event"); return nil },
	})
	calls, stolen := 0, -1
	var budget time.Duration
	r := outbox.NewRelay(pool, cfg, map[string]outbox.Handler{
		"order.created": func(ctx context.Context, e outbox.Event) error {
			calls++
			if calls == 1 {
				time.Sleep(1500 * time.Millisecond) // past the batch's original lease
				return nil
			}
			dl, _ := ctx.Deadline()
			budget = time.Until(dl)
			stolen = tick(t, other) // the second replica polls mid-handler
			return nil
		},
	})
	if n := tick(t, r); n != 2 {
		t.Fatalf("Tick = %d, want 2", n)
	}
	if calls != 2 || stolen != 0 {
		t.Fatalf("calls=%d, second relay claimed %d, want 0", calls, stolen)
	}
	if budget <= 0 || budget >= cfg.Lease {
		t.Fatalf("handler budget %v, want under the %v lease", budget, cfg.Lease)
	}
}

// If another relay reclaimed a later event while an earlier one ran, the later one is skipped.
func TestLostLeaseSkipsEvent(t *testing.T) {
	pool := dbtest.New(t)
	write(t, pool, 2)
	var handled []int64
	r := outbox.NewRelay(pool, outbox.DefaultConfig, map[string]outbox.Handler{
		"order.created": func(ctx context.Context, e outbox.Event) error {
			handled = append(handled, e.ID)
			if len(handled) == 1 {
				// Another relay reclaims the second row after its lease expired.
				if _, err := pool.Exec(ctx, `UPDATE outbox SET attempts = attempts + 1 WHERE id <> $1`, e.ID); err != nil {
					t.Fatal(err)
				}
			}
			return nil
		},
	})
	tick(t, r)
	if len(handled) != 1 {
		t.Fatalf("handled %v, want only the first event", handled)
	}
	var processed int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE processed_at IS NOT NULL`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed != 1 {
		t.Fatalf("processed = %d, want 1", processed)
	}
}
