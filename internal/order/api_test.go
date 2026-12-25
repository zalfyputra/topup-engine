package order

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
)

const validBody = `{"product_id":"starlight-60-gems","player_id":"p1"}`

func newServer(t *testing.T) (*pgxpool.Pool, *httptest.Server) {
	t.Helper()
	pool := dbtest.New(t)
	mux := http.NewServeMux()
	NewAPI(pool).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return pool, srv
}

type result struct {
	status int
	header http.Header
	body   []byte
}

func post(t *testing.T, srv *httptest.Server, key, body string) result {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/orders", strings.NewReader(body))
	if err != nil {
		t.Error(err)
		return result{}
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	return do(t, req)
}

func do(t *testing.T, req *http.Request) result {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Error(err)
		return result{}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Error(err)
	}
	return result{resp.StatusCode, resp.Header, body}
}

func count(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func errCode(t *testing.T, r result) string {
	t.Helper()
	var e struct{ Error, Message string }
	if err := json.Unmarshal(r.body, &e); err != nil || e.Message == "" {
		t.Fatalf("bad error body %q: %v", r.body, err)
	}
	return e.Error
}

func TestCreateOrder201(t *testing.T) {
	pool, srv := newServer(t)
	r := post(t, srv, "k1", validBody)
	if r.status != http.StatusCreated {
		t.Fatalf("status = %d, body %s", r.status, r.body)
	}
	var o Order
	if err := json.Unmarshal(r.body, &o); err != nil {
		t.Fatal(err)
	}
	if o.Status != Pending || o.Amount != 15000 {
		t.Fatalf("order = %+v", o)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox WHERE aggregate_id = $1 AND type = 'order.created'`, o.ID); n != 1 {
		t.Fatalf("outbox count = %d", n)
	}
}

func TestCreateOrderReplay(t *testing.T) {
	pool, srv := newServer(t)
	first := post(t, srv, "k1", validBody)
	second := post(t, srv, "k1", validBody)
	if first.status != 201 || second.status != 201 || string(first.body) != string(second.body) {
		t.Fatalf("first %d %s, second %d %s", first.status, first.body, second.status, second.body)
	}
	if first.header.Get("Idempotent-Replayed") != "" || second.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replayed headers: %q, %q", first.header.Get("Idempotent-Replayed"), second.header.Get("Idempotent-Replayed"))
	}
	if n := count(t, pool, `SELECT count(*) FROM orders`); n != 1 {
		t.Fatalf("orders = %d", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox`); n != 1 {
		t.Fatalf("outbox = %d", n)
	}
}

func TestCreateOrderConcurrentDoubleClick(t *testing.T) {
	pool, srv := newServer(t)
	results := make([]result, 10)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = post(t, srv, "dbl", validBody)
		}()
	}
	wg.Wait()
	for i, r := range results {
		if r.status != 201 || string(r.body) != string(results[0].body) {
			t.Fatalf("result %d: %d %s, want 201 %s", i, r.status, r.body, results[0].body)
		}
	}
	replayed := 0
	for _, r := range results {
		if r.header.Get("Idempotent-Replayed") == "true" {
			replayed++
		}
	}
	if replayed != 9 {
		t.Fatalf("replayed = %d, want 9", replayed)
	}
	if n := count(t, pool, `SELECT count(*) FROM orders`); n != 1 {
		t.Fatalf("orders = %d", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox`); n != 1 {
		t.Fatalf("outbox = %d", n)
	}
}

func TestCreateOrderKeyReused(t *testing.T) {
	pool, srv := newServer(t)
	post(t, srv, "k1", validBody)
	r := post(t, srv, "k1", `{"product_id":"starlight-60-gems","player_id":"p2"}`)
	if r.status != 422 || errCode(t, r) != "idempotency_key_reused" {
		t.Fatalf("got %d %s", r.status, r.body)
	}
	if n := count(t, pool, `SELECT count(*) FROM orders`); n != 1 {
		t.Fatalf("orders = %d", n)
	}
}

func TestCreateOrderMissingKey(t *testing.T) {
	_, srv := newServer(t)
	r := post(t, srv, "", validBody)
	if r.status != 400 || errCode(t, r) != "missing_idempotency_key" {
		t.Fatalf("got %d %s", r.status, r.body)
	}
}

func TestCreateOrderInvalidPlayer(t *testing.T) {
	_, srv := newServer(t)
	r := post(t, srv, "k1", `{"product_id":"starlight-60-gems","player_id":"a b"}`)
	if r.status != 422 || errCode(t, r) != "invalid_player_id" {
		t.Fatalf("got %d %s", r.status, r.body)
	}
}

func TestCreateOrderUnknownProductNotStored(t *testing.T) {
	pool, srv := newServer(t)
	r := post(t, srv, "k1", `{"product_id":"nope","player_id":"p1"}`)
	if r.status != 422 || errCode(t, r) != "unknown_product" {
		t.Fatalf("got %d %s", r.status, r.body)
	}
	if n := count(t, pool, `SELECT count(*) FROM idempotency_keys`); n != 0 {
		t.Fatalf("idempotency_keys = %d, want 0", n)
	}
}

func TestGetOrderNotFound(t *testing.T) {
	_, srv := newServer(t)
	for _, id := range []string{"not-a-uuid", "6f1c7a52-3d5e-4b8f-9a10-2c4d6e8f0a1b"} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/orders/"+id, nil)
		r := do(t, req)
		if r.status != 404 || errCode(t, r) != "not_found" {
			t.Fatalf("%s: got %d %s", id, r.status, r.body)
		}
	}
}

func TestCreateOrderBadRequestNotStored(t *testing.T) {
	for name, tc := range map[string]struct{ key, body, code string }{
		"key too long":   {strings.Repeat("k", 256), validBody, "invalid_idempotency_key"},
		"malformed json": {"k1", `{"product_id":`, "invalid_json"},
		"body over 4KiB": {"k1", `{"product_id":"starlight-60-gems","player_id":"p1","pad":"` + strings.Repeat("x", 4<<10) + `"}`, "invalid_json"},
	} {
		t.Run(name, func(t *testing.T) {
			pool, srv := newServer(t)
			r := post(t, srv, tc.key, tc.body)
			if r.status != 400 || errCode(t, r) != tc.code {
				t.Fatalf("got %d %s", r.status, r.body)
			}
			if n := count(t, pool, `SELECT (SELECT count(*) FROM orders) + (SELECT count(*) FROM idempotency_keys)`); n != 0 {
				t.Fatalf("rows written = %d, want 0", n)
			}
		})
	}
}

func TestGetOrder200(t *testing.T) {
	_, srv := newServer(t)
	created := post(t, srv, "k1", validBody)
	var o Order
	if err := json.Unmarshal(created.body, &o); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/orders/"+o.ID, nil)
	r := do(t, req)
	if r.status != 200 || string(r.body) != string(created.body) {
		t.Fatalf("got %d %s, want 200 %s", r.status, r.body, created.body)
	}
}
