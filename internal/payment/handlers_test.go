package payment

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
	"github.com/zalfyputra/topup-engine/internal/egress"
	"github.com/zalfyputra/topup-engine/internal/order"
	"github.com/zalfyputra/topup-engine/internal/outbox"
)

// stub is a fake processor that answers every request with status/body and
// records the Idempotency-Key it saw.
type stub struct {
	mu     sync.Mutex
	keys   []string
	status int
	body   string
}

func (s *stub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.keys = append(s.keys, r.Header.Get("Idempotency-Key"))
	s.mu.Unlock()
	w.WriteHeader(s.status)
	io.WriteString(w, s.body)
}

func newClient(t *testing.T, s *stub) *Client {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	cfg := egress.Defaults("processor")
	cfg.BaseBackoff = time.Millisecond
	return NewClient(srv.URL, egress.New(cfg, slog.New(slog.DiscardHandler)))
}

func event(id string, final bool) outbox.Event {
	p, _ := json.Marshal(map[string]string{"order_id": id})
	return outbox.Event{AggregateID: id, Payload: p, Attempts: 1, Final: final}
}

func getOrder(t *testing.T, pool *pgxpool.Pool, id string) order.Order {
	t.Helper()
	o, err := order.Get(context.Background(), pool, id)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestOrderCreatedSetsPayment(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	s := &stub{status: 201, body: `{"payment_id":"pay_1","checkout_url":"http://p/checkout/pay_1"}`}
	if err := OrderCreatedHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	got := getOrder(t, pool, o.ID)
	if got.PaymentID == nil || *got.PaymentID != "pay_1" || got.PaymentURL == nil || *got.PaymentURL != "http://p/checkout/pay_1" {
		t.Fatalf("payment not set: %+v", got)
	}
	if len(s.keys) != 1 || s.keys[0] != "order:"+o.ID+":payment" {
		t.Fatalf("keys %v", s.keys)
	}
}

func TestOrderCreatedPermanentFails(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	s := &stub{status: 400, body: `{"error":"bad"}`}
	if err := OrderCreatedHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.PaymentFailed {
		t.Fatalf("status %s", st)
	}
	if n := outboxCount(t, pool, "order.payment_failed"); n != 1 {
		t.Fatalf("order.payment_failed rows %d", n)
	}
}

func TestOrderCreatedTransientReturnsError(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	s := &stub{status: 503}
	if err := OrderCreatedHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err == nil {
		t.Fatal("want error")
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Pending {
		t.Fatalf("status %s", st)
	}
}

func TestOrderCreatedFinalAttemptFails(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	s := &stub{status: 503}
	if err := OrderCreatedHandler(pool, newClient(t, s))(context.Background(), event(o.ID, true)); err != nil {
		t.Fatal(err)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.PaymentFailed {
		t.Fatalf("status %s", st)
	}
}

func TestOrderCreatedNotPendingIsNoop(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	if err := order.Transition(context.Background(), pool, o.ID, order.Pending, order.PaymentFailed); err != nil {
		t.Fatal(err)
	}
	s := &stub{status: 500}
	if err := OrderCreatedHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	if len(s.keys) != 0 {
		t.Fatalf("processor called: %v", s.keys)
	}
}

// refundingOrder walks a new order to refunding with payment pay_1.
func refundingOrder(t *testing.T, pool *pgxpool.Pool) order.Order {
	t.Helper()
	ctx := context.Background()
	o := newOrder(t, pool)
	if err := order.SetPayment(ctx, pool, o.ID, "pay_1", "http://p/checkout/pay_1"); err != nil {
		t.Fatal(err)
	}
	for _, step := range [][2]order.Status{{order.Pending, order.Paid}, {order.Paid, order.Fulfilling}, {order.Fulfilling, order.Refunding}} {
		if err := order.Transition(ctx, pool, o.ID, step[0], step[1]); err != nil {
			t.Fatal(err)
		}
	}
	return o
}

func TestRefundRequestedRefunds(t *testing.T) {
	pool := dbtest.New(t)
	o := refundingOrder(t, pool)
	s := &stub{status: 200, body: `{"refund_id":"ref_1","status":"succeeded"}`}
	h := RefundRequestedHandler(pool, newClient(t, s))
	if err := h(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Refunded {
		t.Fatalf("status %s", st)
	}
	if n := outboxCount(t, pool, "order.refunded"); n != 1 {
		t.Fatalf("order.refunded rows %d", n)
	}
	if len(s.keys) != 1 || s.keys[0] != "order:"+o.ID+":refund" {
		t.Fatalf("keys %v", s.keys)
	}
	// Redelivery after success is a no-op.
	if err := h(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	if n := outboxCount(t, pool, "order.refunded"); n != 1 {
		t.Fatalf("order.refunded rows after redelivery %d", n)
	}
}

func TestRefundRequestedErrorReturned(t *testing.T) {
	pool := dbtest.New(t)
	o := refundingOrder(t, pool)
	s := &stub{status: 404, body: `{"error":"payment_not_found"}`}
	if err := RefundRequestedHandler(pool, newClient(t, s))(context.Background(), event(o.ID, true)); err == nil {
		t.Fatal("want error")
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Refunding {
		t.Fatalf("status %s", st)
	}
}

func TestOrderCreated429IsTransient(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	s := &stub{status: 429}
	c := newClient(t, s)
	if _, _, err := c.CreatePayment(context.Background(), o.ID, o.Amount, o.Currency); err == nil || errors.Is(err, ErrPermanent) {
		t.Fatalf("want non-permanent error, got %v", err)
	}
	if err := OrderCreatedHandler(pool, c)(context.Background(), event(o.ID, false)); err == nil || errors.Is(err, ErrPermanent) {
		t.Fatalf("want non-permanent error, got %v", err)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Pending {
		t.Fatalf("status %s", st)
	}
}

func TestCreatePaymentEmptyPaymentIDErrors(t *testing.T) {
	s := &stub{status: 201, body: `{"payment_id":"","checkout_url":"http://p/checkout/x"}`}
	if _, _, err := newClient(t, s).CreatePayment(context.Background(), "o1", 100, "IDR"); err == nil {
		t.Fatal("want error")
	}
}

func TestRefundRequestedNoPaymentIDErrors(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	o := newOrder(t, pool)
	for _, step := range [][2]order.Status{{order.Pending, order.Paid}, {order.Paid, order.Fulfilling}, {order.Fulfilling, order.Refunding}} {
		if err := order.Transition(ctx, pool, o.ID, step[0], step[1]); err != nil {
			t.Fatal(err)
		}
	}
	s := &stub{status: 200, body: `{}`}
	// An error makes the relay retry, then dead-letter (outbox_dead_total) instead of marking it processed.
	if err := RefundRequestedHandler(pool, newClient(t, s))(ctx, event(o.ID, false)); err == nil {
		t.Fatal("want error")
	}
	if len(s.keys) != 0 {
		t.Fatalf("processor called: %v", s.keys)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Refunding {
		t.Fatalf("status %s", st)
	}
}

// failSetPayment makes every payment_id write fail until the returned func is called.
func failSetPayment(t *testing.T, pool *pgxpool.Pool) func() {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
		CREATE FUNCTION fail_set_payment() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected SetPayment failure'; END $$;
		CREATE TRIGGER fail_set_payment BEFORE UPDATE OF payment_id ON orders
		FOR EACH ROW EXECUTE FUNCTION fail_set_payment();`); err != nil {
		t.Fatal(err)
	}
	return func() {
		if _, err := pool.Exec(ctx, `DROP TRIGGER fail_set_payment ON orders`); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSetPaymentFailedThenWebhookStoresPaymentID(t *testing.T) {
	pool := dbtest.New(t)
	o := newOrder(t, pool)
	s := &stub{status: 201, body: `{"payment_id":"pay_1","checkout_url":"http://p/checkout/pay_1"}`}
	restore := failSetPayment(t, pool)
	if err := OrderCreatedHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err == nil {
		t.Fatal("want SetPayment error")
	}
	restore()
	if rec := send(t, newHook(pool), testSecret, testNow, "evt_1", "payment.succeeded", o.ID); rec.Code != http.StatusOK {
		t.Fatalf("webhook code %d", rec.Code)
	}
	got := getOrder(t, pool, o.ID)
	if got.Status != order.Paid || got.PaymentID == nil || *got.PaymentID != "pay_1" {
		t.Fatalf("order %+v", got)
	}
}

func TestOrderCreatedRedeliveryOnPaidOrderSetsPayment(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	o := newOrder(t, pool)
	s := &stub{status: 201, body: `{"payment_id":"pay_1","checkout_url":"http://p/checkout/pay_1"}`}
	h := OrderCreatedHandler(pool, newClient(t, s))
	restore := failSetPayment(t, pool)
	if err := h(ctx, event(o.ID, false)); err == nil {
		t.Fatal("want SetPayment error")
	}
	restore()
	// The webhook moved the order without a payment ID (e.g. an older processor payload).
	if err := order.Transition(ctx, pool, o.ID, order.Pending, order.Paid); err != nil {
		t.Fatal(err)
	}
	if err := h(ctx, event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	got := getOrder(t, pool, o.ID)
	if got.Status != order.Paid || got.PaymentID == nil || *got.PaymentID != "pay_1" {
		t.Fatalf("order %+v", got)
	}
	// Same idempotency key both times: the processor returns the first payment, no second one.
	key := "order:" + o.ID + ":payment"
	if len(s.keys) != 2 || s.keys[0] != key || s.keys[1] != key {
		t.Fatalf("keys %v", s.keys)
	}
	// A further redelivery is a no-op.
	if err := h(ctx, event(o.ID, false)); err != nil || len(s.keys) != 2 {
		t.Fatalf("err=%v keys=%v", err, s.keys)
	}
}
