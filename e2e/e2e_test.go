//go:build e2e

// Package e2e drives the running compose stack (`make e2e`). Tests run
// serially and share the fakes, so each sets faults first and restores the
// previous values in t.Cleanup.
package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	apiURL       = env("E2E_API_URL", "http://localhost:8080")
	supplierURL  = env("E2E_SUPPLIER_URL", "http://localhost:9002")
	processorURL = env("E2E_PROCESSOR_URL", "http://localhost:9001")
	databaseURL  = env("E2E_DATABASE_URL", "postgres://topup:topup@localhost:5432/topup?sslmode=disable")

	client = &http.Client{Timeout: 10 * time.Second}
)

const product = `{"product_id":"starlight-60-gems","player_id":"player42"}`

type order struct {
	ID          string `json:"id"`
	Status      string `json:"status"`
	VoucherCode string `json:"voucher_code"`
}

func TestHappyPathDelivers(t *testing.T) {
	healthy(t)
	o := createOrder(t, rand.Text(), product)
	got := waitStatus(t, o.ID, "delivered", 30*time.Second)
	if got.VoucherCode == "" {
		t.Fatalf("delivered order %s has no voucher_code", o.ID)
	}
}

func TestDoubleSubmitOneOrder(t *testing.T) {
	healthy(t)
	key := rand.Text()
	a := createOrder(t, key, product)
	b := createOrder(t, key, product)
	if a.ID == "" || a.ID != b.ID {
		t.Fatalf("same key gave ids %q and %q", a.ID, b.ID)
	}
}

func TestDuplicateWebhooksSingleDelivery(t *testing.T) {
	healthy(t)
	setFaults(t, processorURL, `{"duplicate_rate":1}`)
	o := createOrder(t, rand.Text(), product)
	got := waitStatus(t, o.ID, "delivered", 30*time.Second)
	if got.VoucherCode == "" {
		t.Fatalf("delivered order %s has no voucher_code", o.ID)
	}
	// Not asserted here: no existing surface ties a received duplicate to this order; TestProcessorAdminSetsOutcomes proves duplicate_rate 1 sends twice.
	// Each duplicate webhook would emit its own order.paid, and each extra
	// fulfillment its own order.delivered.
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, typ := range []string{"order.paid", "order.delivered"} {
		var n int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE aggregate_id = $1 AND type = $2`, o.ID, typ).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Errorf("%s events = %d, want 1", typ, n)
		}
	}
}

// Last in the file on purpose: the outage opens the supplier breaker, which
// would fail fast for the next 15s and refund the next test's order.
func TestSupplierDownRefunds(t *testing.T) {
	t.Cleanup(func() { time.Sleep(16 * time.Second) }) // runs last: let the breaker half-open
	healthy(t)
	setFaults(t, supplierURL, `{"error_rate":1}`)
	o := createOrder(t, rand.Text(), product)
	waitStatus(t, o.ID, "refunded", 60*time.Second)
}

// healthy turns off every random fault: payments succeed, no duplicates,
// no errors or slow calls.
func healthy(t *testing.T) {
	setFaults(t, processorURL, `{"error_rate":0,"slow_rate":0,"latency_ms":0,"success_rate":1,"duplicate_rate":0}`)
	setFaults(t, supplierURL, `{"error_rate":0,"slow_rate":0,"latency_ms":0}`)
}

// setFaults merges body into baseURL's faults and restores the previous
// values when the test ends.
func setFaults(t *testing.T, baseURL, body string) {
	t.Helper()
	prev := postAdmin(t, baseURL, "") // empty body reads current values
	postAdmin(t, baseURL, body)
	t.Cleanup(func() { postAdmin(t, baseURL, prev) })
}

func postAdmin(t *testing.T, baseURL, body string) string {
	t.Helper()
	resp, err := client.Post(baseURL+"/admin/faults", "application/json", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s/admin/faults %s: %d %s", baseURL, body, resp.StatusCode, b)
	}
	return string(b)
}

func createOrder(t *testing.T, key, body string) order {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, apiURL+"/orders", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var o order
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST /orders: %d %s", resp.StatusCode, b)
	}
	if err := json.NewDecoder(resp.Body).Decode(&o); err != nil {
		t.Fatal(err)
	}
	return o
}

func getOrder(t *testing.T, id string) order {
	t.Helper()
	resp, err := client.Get(apiURL + "/orders/" + id)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var o order
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /orders/%s: %d", id, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&o); err != nil {
		t.Fatal(err)
	}
	return o
}

// terminal statuses never change again; reaching the wrong one fails fast.
var terminal = map[string]bool{"delivered": true, "refunded": true, "payment_failed": true}

func waitStatus(t *testing.T, id, want string, timeout time.Duration) order {
	t.Helper()
	start := time.Now()
	for {
		o := getOrder(t, id)
		switch {
		case o.Status == want:
			t.Logf("order %s reached %s in %v", id, want, time.Since(start).Round(time.Millisecond))
			return o
		case terminal[o.Status]:
			t.Fatalf("order %s ended %q, want %q", id, o.Status, want)
		case time.Since(start) > timeout:
			t.Fatalf("order %s still %q after %v, want %q", id, o.Status, timeout, want)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
