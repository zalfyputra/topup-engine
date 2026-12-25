package idempotency

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
)

// doTx runs Do in its own transaction and commits unless Do errors.
func doTx(t *testing.T, pool *pgxpool.Pool, key, hash string, fn func() (Response, error)) (Response, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Error(err)
		return Response{}, err
	}
	defer tx.Rollback(ctx)
	resp, err := Do(ctx, tx, key, hash, fn)
	if err != nil {
		return resp, err
	}
	return resp, tx.Commit(ctx)
}

func TestFirstCallRunsFn(t *testing.T) {
	pool := dbtest.New(t)
	calls := 0
	resp, err := doTx(t, pool, "k1", "h1", func() (Response, error) {
		calls++
		return Response{Status: 201, Body: []byte(`{"id":"a"}`)}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || resp.Replayed || resp.Status != 201 || string(resp.Body) != `{"id":"a"}` {
		t.Fatalf("calls=%d resp=%+v", calls, resp)
	}
}

func TestSecondCallReplays(t *testing.T) {
	pool := dbtest.New(t)
	first, err := doTx(t, pool, "k1", "h1", func() (Response, error) {
		return Response{Status: 201, Body: []byte(`{"id":"a"}`)}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	second, err := doTx(t, pool, "k1", "h1", func() (Response, error) {
		called = true
		return Response{Status: 500}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if called || !second.Replayed || second.Status != first.Status || !bytes.Equal(second.Body, first.Body) {
		t.Fatalf("called=%v first=%+v second=%+v", called, first, second)
	}
}

func TestDifferentHashRejected(t *testing.T) {
	pool := dbtest.New(t)
	if _, err := doTx(t, pool, "k1", "h1", func() (Response, error) {
		return Response{Status: 201, Body: []byte(`{}`)}, nil
	}); err != nil {
		t.Fatal(err)
	}
	called := false
	_, err := doTx(t, pool, "k1", "h2", func() (Response, error) {
		called = true
		return Response{Status: 201}, nil
	})
	if !errors.Is(err, ErrKeyReused) || called {
		t.Fatalf("err=%v called=%v, want ErrKeyReused and fn not called", err, called)
	}
}

func TestRolledBackKeyIsFree(t *testing.T) {
	pool := dbtest.New(t)
	boom := errors.New("boom")
	if _, err := doTx(t, pool, "k1", "h1", func() (Response, error) {
		return Response{}, boom
	}); !errors.Is(err, boom) {
		t.Fatalf("err=%v, want boom", err)
	}
	calls := 0
	resp, err := doTx(t, pool, "k1", "h1", func() (Response, error) {
		calls++
		return Response{Status: 201, Body: []byte(`ok`)}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || resp.Replayed {
		t.Fatalf("calls=%d resp=%+v", calls, resp)
	}
}

func TestConcurrentSameKeyRunsFnOnce(t *testing.T) {
	pool := dbtest.New(t)
	var calls atomic.Int32
	var wg sync.WaitGroup
	bodies := make([][]byte, 10)
	for i := range bodies {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := doTx(t, pool, "k1", "h1", func() (Response, error) {
				n := calls.Add(1)
				time.Sleep(50 * time.Millisecond) // hold the row lock so the others pile up on it
				return Response{Status: 201, Body: []byte{byte('0' + n)}}, nil
			})
			if err != nil {
				t.Error(err)
				return
			}
			bodies[i] = resp.Body
		}()
	}
	wg.Wait()
	if n := calls.Load(); n != 1 {
		t.Fatalf("fn called %d times, want 1", n)
	}
	for i, b := range bodies {
		if !bytes.Equal(b, bodies[0]) || len(b) == 0 {
			t.Fatalf("body[%d]=%q, body[0]=%q", i, b, bodies[0])
		}
	}
}

func TestHash(t *testing.T) {
	a := Hash("POST", "/orders", []byte(`{}`))
	if len(a) != 64 || a == Hash("POST", "/orders", []byte(`{"x":1}`)) || a != Hash("POST", "/orders", []byte(`{}`)) {
		t.Fatalf("bad hash %q", a)
	}
}
