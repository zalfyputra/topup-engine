package db_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
)

func insertOrder(t *testing.T, pool *pgxpool.Pool, status string) string {
	t.Helper()
	var id string
	err := pool.QueryRow(context.Background(),
		`INSERT INTO orders (product_id, player_id, amount, currency, status)
		 VALUES ('starlight-60-gems', 'p1', 15000, 'IDR', $1) RETURNING id`, status).Scan(&id)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	return id
}

func TestAllowedTransitionSucceeds(t *testing.T) {
	pool := dbtest.New(t)
	id := insertOrder(t, pool, "pending")
	if _, err := pool.Exec(context.Background(), `UPDATE orders SET status='paid' WHERE id=$1`, id); err != nil {
		t.Fatalf("pending->paid: %v", err)
	}
}

func TestIllegalTransitionRejected(t *testing.T) {
	pool := dbtest.New(t)
	id := insertOrder(t, pool, "pending")
	_, err := pool.Exec(context.Background(), `UPDATE orders SET status='delivered' WHERE id=$1`, id)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("want PgError, got %v", err)
	}
	if pgErr.Code != "P0001" || !strings.Contains(pgErr.Message, "illegal transition pending -> delivered") {
		t.Fatalf("got %s %q", pgErr.Code, pgErr.Message)
	}
}

func TestUnknownStatusRejected(t *testing.T) {
	pool := dbtest.New(t)
	_, err := pool.Exec(context.Background(),
		`INSERT INTO orders (product_id, player_id, amount, currency, status)
		 VALUES ('starlight-60-gems', 'p1', 15000, 'IDR', 'shipped')`)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatalf("want 23514, got %v", err)
	}
}

func TestSeedProductsPresent(t *testing.T) {
	pool := dbtest.New(t)
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM products`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("products = %d, want 3", n)
	}
}
