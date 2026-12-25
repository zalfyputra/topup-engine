package order

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zalfyputra/topup-engine/internal/db/dbtest"
	"github.com/zalfyputra/topup-engine/internal/telemetry"
)

func TestCreateCopiesPriceFromProduct(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.New(t)
	o, err := Create(ctx, pool, "starlight-60-gems", "p1")
	if err != nil {
		t.Fatal(err)
	}
	if o.Amount != 15000 || o.Currency != "IDR" || o.Status != Pending || o.PlayerID != "p1" || o.ID == "" {
		t.Fatalf("unexpected order: %+v", o)
	}
	got, err := Get(ctx, pool, o.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != o.ID || got.ProductID != "starlight-60-gems" {
		t.Fatalf("Get = %+v", got)
	}
}

func TestCreateUnknownProduct(t *testing.T) {
	_, err := Create(context.Background(), dbtest.New(t), "no-such-product", "p1")
	if !errors.Is(err, ErrUnknownProduct) {
		t.Fatalf("err = %v, want ErrUnknownProduct", err)
	}
}

func TestTransitionStaleFromStatus(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.New(t)
	o, err := Create(ctx, pool, "starlight-60-gems", "p1")
	if err != nil {
		t.Fatal(err)
	}
	if err := Transition(ctx, pool, o.ID, Paid, Fulfilling); !errors.Is(err, ErrStaleTransition) {
		t.Fatalf("err = %v, want ErrStaleTransition", err)
	}
	got, err := Get(ctx, pool, o.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != Pending {
		t.Fatalf("status = %s, want pending", got.Status)
	}
}

func TestTransitionIllegalRejectedByDB(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.New(t)
	o, err := Create(ctx, pool, "starlight-60-gems", "p1")
	if err != nil {
		t.Fatal(err)
	}
	err = Transition(ctx, pool, o.ID, Pending, Delivered)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" {
		t.Fatalf("err = %v, want PgError P0001", err)
	}
	got, err := Get(ctx, pool, o.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != Pending {
		t.Fatalf("status = %s, want pending", got.Status)
	}
}

func TestGetMissing(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.New(t)
	for _, id := range []string{"00000000-0000-4000-8000-000000000000", "not-a-uuid"} {
		if _, err := Get(ctx, pool, id); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(%q) err = %v, want ErrNotFound", id, err)
		}
	}
}

func TestPaymentVoucherAndJSON(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.New(t)
	o, err := Create(ctx, pool, "starlight-60-gems", "p1")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetPayment(ctx, pool, o.ID, "pay_1", "https://pay/1"); err != nil {
		t.Fatal(err)
	}
	for _, s := range [][2]Status{{Pending, Paid}, {Paid, Fulfilling}} {
		if err := Transition(ctx, pool, o.ID, s[0], s[1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := SetVoucher(ctx, pool, o.ID, "CODE-1"); err != nil {
		t.Fatal(err)
	}
	got, err := Get(ctx, pool, o.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.PaymentID == nil || got.PaymentURL == nil || got.VoucherCode == nil {
		t.Fatalf("nil field: %+v", got)
	}
	if *got.PaymentID != "pay_1" || *got.PaymentURL != "https://pay/1" || *got.VoucherCode != "CODE-1" {
		t.Fatalf("got %+v", got)
	}
	b, _ := json.Marshal(got)
	if strings.Contains(string(b), "voucher_code") || !strings.Contains(string(b), `"payment_url":"https://pay/1"`) {
		t.Fatalf("fulfilling JSON = %s", b)
	}
	got.Status = Delivered
	b, _ = json.Marshal(got)
	if !strings.Contains(string(b), `"voucher_code":"CODE-1"`) {
		t.Fatalf("delivered JSON = %s", b)
	}
	if err := SetVoucher(ctx, pool, "00000000-0000-4000-8000-000000000000", "X"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("SetVoucher missing err = %v", err)
	}
}

func TestMalformedIDKeepsTxUsable(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.New(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := GetForUpdate(ctx, tx, "not-a-uuid"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetForUpdate err = %v, want ErrNotFound", err)
	}
	for name, err := range map[string]error{
		"Transition": Transition(ctx, tx, "not-a-uuid", Pending, Paid),
		"SetPayment": SetPayment(ctx, tx, "not-a-uuid", "p", "u"),
		"SetVoucher": SetVoucher(ctx, tx, "not-a-uuid", "c"),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s err = %v, want ErrNotFound", name, err)
		}
	}
	if _, err := Create(ctx, tx, "starlight-60-gems", "p1"); err != nil {
		t.Fatalf("tx unusable after malformed id: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOrderMetrics(t *testing.T) {
	shutdown, metrics, _, err := telemetry.Setup(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown(context.Background())
	ctx := context.Background()
	pool := dbtest.New(t)
	o, err := Create(ctx, pool, "starlight-60-gems", "p1")
	if err != nil {
		t.Fatal(err)
	}
	if err := Transition(ctx, pool, o.ID, Pending, Paid); err != nil {
		t.Fatal(err)
	}
	Transition(ctx, pool, o.ID, Pending, Paid) // stale: not counted

	rec := httptest.NewRecorder()
	metrics.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{"orders_created_total 1\n", `order_transitions_total{from="pending",to="paid"} 1` + "\n"} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("missing %q in:\n%s", want, rec.Body.String())
		}
	}
}
