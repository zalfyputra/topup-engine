// Package dbtest provides throwaway migrated databases for tests.
package dbtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/db"
)

const defaultURL = "postgres://topup:topup@localhost:5432/postgres?sslmode=disable"

// New creates test_<random>, migrates it, and drops it on cleanup.
// Admin URL comes from TEST_DATABASE_URL, else the compose default.
func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	adminURL := os.Getenv("TEST_DATABASE_URL")
	if adminURL == "" {
		adminURL = defaultURL
	}
	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatalf("dbtest: connect admin: %v", err)
	}
	defer admin.Close(ctx)

	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("dbtest: random name: %v", err)
	}
	name := "test_" + hex.EncodeToString(b)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("dbtest: create db: %v", err)
	}

	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("dbtest: parse url: %v", err)
	}
	u.Path = "/" + name
	var pool *pgxpool.Pool
	// Registered before Open so a failed migration still drops the database.
	t.Cleanup(func() {
		if pool != nil {
			pool.Close()
		}
		c, err := pgx.Connect(ctx, adminURL)
		if err != nil {
			t.Errorf("dbtest: cleanup connect: %v", err)
			return
		}
		defer c.Close(ctx)
		if _, err := c.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("dbtest: drop db: %v", err)
		}
	})
	pool, err = db.Open(ctx, u.String())
	if err != nil {
		t.Fatalf("dbtest: open: %v", err)
	}
	return pool
}
