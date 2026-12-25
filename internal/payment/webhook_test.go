package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
	"github.com/zalfyputra/topup-engine/internal/fakes"
	"github.com/zalfyputra/topup-engine/internal/order"
)

var (
	testSecret = []byte("whsec_test")
	testNow    = time.Unix(1_800_000_000, 0)
)

func newOrder(t *testing.T, pool *pgxpool.Pool) order.Order {
	t.Helper()
	o, err := order.Create(context.Background(), pool, "starlight-60-gems", "p1")
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func status(t *testing.T, pool *pgxpool.Pool, id string) order.Status {
	t.Helper()
	o, err := order.Get(context.Background(), pool, id)
	if err != nil {
		t.Fatal(err)
	}
	return o.Status
}

func countRows(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func outboxCount(t *testing.T, pool *pgxpool.Pool, typ string) int {
	return countRows(t, pool, `SELECT count(*) FROM outbox WHERE type = $1`, typ)
}

// send posts a webhook signed with secret at ts and returns the recorder.
func send(t *testing.T, h http.Handler, secret []byte, ts time.Time, evtID, typ, orderID string) *httptest.ResponseRecorder {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"id": evtID, "type": typ, "payment_id": "pay_1", "order_id": orderID})
	tsStr := strconv.FormatInt(ts.Unix(), 10)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/payment", bytes.NewReader(body))
	req.Header.Set("X-Timestamp", tsStr)
	req.Header.Set("X-Signature", fakes.Sign(secret, tsStr, body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func newHook(pool *pgxpool.Pool) http.Handler {
	return NewWebhook(pool, testSecret, func() time.Time { return testNow })
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var b struct{ Error string }
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatalf("body %q: %v", rec.Body.String(), err)
	}
	return b.Error
}

func TestWebhookSucceededMarksPaid(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	rec := send(t, newHook(pool), testSecret, testNow, "evt_1", "payment.succeeded", o.ID)
	if rec.Code != 200 {
		t.Fatalf("code %d: %s", rec.Code, rec.Body)
	}
	if s := status(t, pool, o.ID); s != order.Paid {
		t.Fatalf("status %s", s)
	}
	if n := outboxCount(t, pool, "order.paid"); n != 1 {
		t.Fatalf("order.paid rows %d", n)
	}
}

func TestWebhookDuplicateIsNoop(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	h := newHook(pool)
	for i := 0; i < 2; i++ {
		if rec := send(t, h, testSecret, testNow, "evt_1", "payment.succeeded", o.ID); rec.Code != 200 {
			t.Fatalf("delivery %d: code %d", i, rec.Code)
		}
	}
	if n := outboxCount(t, pool, "order.paid"); n != 1 {
		t.Fatalf("order.paid rows %d", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM processed_webhooks`); n != 1 {
		t.Fatalf("processed_webhooks rows %d", n)
	}
	if s := status(t, pool, o.ID); s != order.Paid {
		t.Fatalf("status %s", s)
	}
}

func TestWebhookFailedAfterSucceededIsNoop(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	h := newHook(pool)
	send(t, h, testSecret, testNow, "evt_1", "payment.succeeded", o.ID)
	if rec := send(t, h, testSecret, testNow, "evt_2", "payment.failed", o.ID); rec.Code != 200 {
		t.Fatalf("code %d", rec.Code)
	}
	if s := status(t, pool, o.ID); s != order.Paid {
		t.Fatalf("status %s", s)
	}
	if n := outboxCount(t, pool, "order.payment_failed"); n != 0 {
		t.Fatalf("order.payment_failed rows %d", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM processed_webhooks`); n != 2 {
		t.Fatalf("processed_webhooks rows %d", n)
	}
}

func TestWebhookBadSignature401(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	rec := send(t, newHook(pool), []byte("wrong"), testNow, "evt_1", "payment.succeeded", o.ID)
	if rec.Code != 401 || errorCode(t, rec) != "invalid_signature" {
		t.Fatalf("code %d body %s", rec.Code, rec.Body)
	}
	if s := status(t, pool, o.ID); s != order.Pending {
		t.Fatalf("status %s", s)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM processed_webhooks`); n != 0 {
		t.Fatalf("processed_webhooks rows %d", n)
	}
}

func TestWebhookStaleTimestamp401(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	rec := send(t, newHook(pool), testSecret, testNow.Add(-6*time.Minute), "evt_1", "payment.succeeded", o.ID)
	if rec.Code != 401 || errorCode(t, rec) != "invalid_signature" {
		t.Fatalf("code %d body %s", rec.Code, rec.Body)
	}
	if s := status(t, pool, o.ID); s != order.Pending {
		t.Fatalf("status %s", s)
	}
}

func TestWebhookUnknownOrder200(t *testing.T) {
	pool := dbtest.New(t)
	h := newHook(pool)
	for i, id := range []string{"00000000-0000-0000-0000-000000000000", "not-a-uuid"} {
		if rec := send(t, h, testSecret, testNow, "evt_"+strconv.Itoa(i), "payment.succeeded", id); rec.Code != 200 {
			t.Fatalf("%s: code %d", id, rec.Code)
		}
	}
	if n := countRows(t, pool, `SELECT count(*) FROM processed_webhooks`); n != 2 {
		t.Fatalf("processed_webhooks rows %d", n)
	}
}

func TestWebhookMalformedJSON400(t *testing.T) {
	pool := dbtest.New(t)
	body := []byte(`{"id":"evt_1"}`)
	ts := strconv.FormatInt(testNow.Unix(), 10)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/payment", bytes.NewReader(body))
	req.Header.Set("X-Timestamp", ts)
	req.Header.Set("X-Signature", fakes.Sign(testSecret, ts, body))
	rec := httptest.NewRecorder()
	newHook(pool).ServeHTTP(rec, req)
	if rec.Code != 400 || errorCode(t, rec) != "invalid_json" {
		t.Fatalf("code %d body %s", rec.Code, rec.Body)
	}
}

func TestWebhookBodyTooLarge413(t *testing.T) {
	pool := dbtest.New(t)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/payment", bytes.NewReader(make([]byte, 64<<10+1)))
	rec := httptest.NewRecorder()
	newHook(pool).ServeHTTP(rec, req)
	if rec.Code != 413 || errorCode(t, rec) != "body_too_large" {
		t.Fatalf("code %d body %s", rec.Code, rec.Body)
	}
}

func TestWebhookUnknownType200(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	if rec := send(t, newHook(pool), testSecret, testNow, "evt_1", "payment.disputed", o.ID); rec.Code != 200 {
		t.Fatalf("code %d", rec.Code)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM processed_webhooks WHERE event_id = 'evt_1'`); n != 1 {
		t.Fatalf("processed_webhooks rows %d", n)
	}
	if s := status(t, pool, o.ID); s != order.Pending {
		t.Fatalf("status %s", s)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM outbox WHERE type <> 'order.created'`); n != 0 {
		t.Fatalf("unexpected outbox rows %d", n)
	}
}
