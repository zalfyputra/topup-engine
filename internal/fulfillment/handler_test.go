package fulfillment

import (
	"context"
	"encoding/json"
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
	"github.com/zalfyputra/topup-engine/internal/supplier"
)

// stub is a fake supplier that answers every request with status/body and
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

func newClient(t *testing.T, s *stub) *supplier.Client {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	cfg := egress.Defaults("supplier")
	cfg.BaseBackoff = time.Millisecond
	return supplier.NewClient(srv.URL, egress.New(cfg, slog.New(slog.DiscardHandler)))
}

func event(id string, final bool) outbox.Event {
	p, _ := json.Marshal(map[string]string{"order_id": id})
	return outbox.Event{AggregateID: id, Type: "order.paid", Payload: p, Attempts: 1, Final: final}
}

// orderAt creates an order and walks it through the given statuses.
func orderAt(t *testing.T, pool *pgxpool.Pool, path ...order.Status) order.Order {
	t.Helper()
	ctx := context.Background()
	o, err := order.Create(ctx, pool, "starlight-60-gems", "p1")
	if err != nil {
		t.Fatal(err)
	}
	from := order.Pending
	for _, to := range path {
		if err := order.Transition(ctx, pool, o.ID, from, to); err != nil {
			t.Fatal(err)
		}
		from = to
	}
	return o
}

func getOrder(t *testing.T, pool *pgxpool.Pool, id string) order.Order {
	t.Helper()
	o, err := order.Get(context.Background(), pool, id)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func outboxCount(t *testing.T, pool *pgxpool.Pool, typ string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE type = $1`, typ).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestPaidDelivers(t *testing.T) {
	pool := dbtest.New(t)
	o := orderAt(t, pool, order.Paid)
	s := &stub{status: 201, body: `{"voucher_code":"VC-1"}`}
	if err := PaidHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	got := getOrder(t, pool, o.ID)
	if got.Status != order.Delivered || got.VoucherCode == nil || *got.VoucherCode != "VC-1" {
		t.Fatalf("got status %s voucher %v", got.Status, got.VoucherCode)
	}
	if n := outboxCount(t, pool, "order.delivered"); n != 1 {
		t.Fatalf("order.delivered rows %d", n)
	}
	if len(s.keys) != 1 || s.keys[0] != "order:"+o.ID+":voucher" {
		t.Fatalf("keys %v", s.keys)
	}
}

func TestPaidOutOfStockRefunds(t *testing.T) {
	pool := dbtest.New(t)
	o := orderAt(t, pool, order.Paid)
	s := &stub{status: 409, body: `{"error":"out_of_stock"}`}
	if err := PaidHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Refunding {
		t.Fatalf("status %s", st)
	}
	if n := outboxCount(t, pool, "order.refund_requested"); n != 1 {
		t.Fatalf("order.refund_requested rows %d", n)
	}
}

func TestPaidPermanentRefunds(t *testing.T) {
	pool := dbtest.New(t)
	o := orderAt(t, pool, order.Paid)
	s := &stub{status: 400, body: `{"error":"bad"}`}
	if err := PaidHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Refunding {
		t.Fatalf("status %s", st)
	}
}

func TestPaidTransientRetries(t *testing.T) {
	pool := dbtest.New(t)
	o := orderAt(t, pool, order.Paid)
	s := &stub{status: 503}
	if err := PaidHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err == nil {
		t.Fatal("want error")
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Fulfilling {
		t.Fatalf("status %s", st)
	}
	if n := outboxCount(t, pool, "order.refund_requested"); n != 0 {
		t.Fatalf("order.refund_requested rows %d", n)
	}
}

func TestPaidFinalAttemptRefunds(t *testing.T) {
	pool := dbtest.New(t)
	o := orderAt(t, pool, order.Paid)
	s := &stub{status: 503}
	if err := PaidHandler(pool, newClient(t, s))(context.Background(), event(o.ID, true)); err != nil {
		t.Fatal(err)
	}
	if st := getOrder(t, pool, o.ID).Status; st != order.Refunding {
		t.Fatalf("status %s", st)
	}
	if n := outboxCount(t, pool, "order.refund_requested"); n != 1 {
		t.Fatalf("order.refund_requested rows %d", n)
	}
}

func TestCrashAfterVoucherIssuedResumes(t *testing.T) {
	pool := dbtest.New(t)
	o := orderAt(t, pool, order.Paid)
	s := &stub{status: 201, body: `{"voucher_code":"VC-SAME"}`}
	c := newClient(t, s)
	// First attempt: step 1 committed and the supplier issued the voucher, then the worker died before step 3.
	if err := order.Transition(context.Background(), pool, o.ID, order.Paid, order.Fulfilling); err != nil {
		t.Fatal(err)
	}
	if _, err := c.IssueVoucher(context.Background(), o.ID, o.ProductID); err != nil {
		t.Fatal(err)
	}
	// Redelivery resumes from fulfilling.
	if err := PaidHandler(pool, c)(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	got := getOrder(t, pool, o.ID)
	if got.Status != order.Delivered || got.VoucherCode == nil || *got.VoucherCode != "VC-SAME" {
		t.Fatalf("got status %s voucher %v", got.Status, got.VoucherCode)
	}
	want := "order:" + o.ID + ":voucher"
	if len(s.keys) != 2 || s.keys[0] != want || s.keys[1] != want {
		t.Fatalf("keys %v", s.keys)
	}
	if n := outboxCount(t, pool, "order.delivered"); n != 1 {
		t.Fatalf("order.delivered rows %d", n)
	}
}

func TestPaidOnDeliveredIsNoop(t *testing.T) {
	pool := dbtest.New(t)
	o := orderAt(t, pool, order.Paid, order.Fulfilling, order.Delivered)
	s := &stub{status: 201, body: `{"voucher_code":"VC-1"}`}
	if err := PaidHandler(pool, newClient(t, s))(context.Background(), event(o.ID, false)); err != nil {
		t.Fatal(err)
	}
	if len(s.keys) != 0 {
		t.Fatalf("supplier called: %v", s.keys)
	}
	if n := outboxCount(t, pool, "order.delivered"); n != 0 {
		t.Fatalf("order.delivered rows %d", n)
	}
}

func TestIssueVoucherEmptyCodeErrors(t *testing.T) {
	s := &stub{status: 201, body: `{}`}
	if _, err := newClient(t, s).IssueVoucher(context.Background(), "o1", "p1"); err == nil {
		t.Fatal("want error")
	}
}
