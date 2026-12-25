// Package order holds the order model and its Postgres repository.
package order

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// meter is looked up per call so instruments bind to the provider installed by telemetry.Setup.
func meter() metric.Meter { return otel.Meter("github.com/zalfyputra/topup-engine/internal/order") }

type Status string

const (
	Pending       Status = "pending"
	Paid          Status = "paid"
	PaymentFailed Status = "payment_failed"
	Fulfilling    Status = "fulfilling"
	Delivered     Status = "delivered"
	Refunding     Status = "refunding"
	Refunded      Status = "refunded"
)

type Order struct {
	ID          string    `json:"id"`
	ProductID   string    `json:"product_id"`
	PlayerID    string    `json:"player_id"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
	Status      Status    `json:"status"`
	PaymentID   *string   `json:"payment_id"`
	PaymentURL  *string   `json:"payment_url"`
	VoucherCode *string   `json:"voucher_code,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// MarshalJSON hides the voucher code until the order is delivered.
func (o Order) MarshalJSON() ([]byte, error) {
	type plain Order
	if o.Status != Delivered {
		o.VoucherCode = nil
	}
	return json.Marshal(plain(o))
}

var (
	ErrNotFound        = errors.New("order not found")
	ErrUnknownProduct  = errors.New("unknown product")
	ErrStaleTransition = errors.New("order not in expected status")
)

// DBTX is satisfied by pgx.Tx and *pgxpool.Pool.
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const columns = `id::text, product_id, player_id, amount, currency, status,
	payment_id, payment_url, voucher_code, created_at, updated_at`

func scan(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.ProductID, &o.PlayerID, &o.Amount, &o.Currency, &o.Status,
		&o.PaymentID, &o.PaymentURL, &o.VoucherCode, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	return o, err
}

// Create inserts a pending order priced from the product catalog.
func Create(ctx context.Context, q DBTX, productID, playerID string) (Order, error) {
	o, err := scan(q.QueryRow(ctx, `
		INSERT INTO orders (product_id, player_id, amount, currency, status)
		SELECT id, $2, amount, currency, 'pending' FROM products WHERE id = $1
		RETURNING `+columns, productID, playerID))
	if errors.Is(err, ErrNotFound) {
		return Order{}, ErrUnknownProduct
	}
	if err == nil {
		// Counted even if the caller's tx later rolls back; acceptable for a rate metric.
		c, _ := meter().Int64Counter("orders_created_total")
		c.Add(ctx, 1)
	}
	return o, err
}

// parseID validates id in Go: a malformed UUID sent to Postgres raises 22P02,
// which would abort the caller's surrounding transaction.
func parseID(id string) (pgtype.UUID, error) {
	var u pgtype.UUID
	if u.Scan(id) != nil {
		return u, ErrNotFound
	}
	return u, nil
}

func Get(ctx context.Context, q DBTX, id string) (Order, error) {
	u, err := parseID(id)
	if err != nil {
		return Order{}, err
	}
	return scan(q.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE id = $1`, u))
}

// GetForUpdate locks the order row until tx ends.
func GetForUpdate(ctx context.Context, tx pgx.Tx, id string) (Order, error) {
	u, err := parseID(id)
	if err != nil {
		return Order{}, err
	}
	return scan(tx.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE id = $1 FOR UPDATE`, u))
}

// Transition moves the order from -> to. ErrStaleTransition if it is not in
// from; the DB trigger rejects pairs outside order_transitions.
func Transition(ctx context.Context, q DBTX, id string, from, to Status) error {
	u, err := parseID(id)
	if err != nil {
		return err
	}
	tag, err := q.Exec(ctx, `UPDATE orders SET status = $3 WHERE id = $1 AND status = $2`, u, from, to)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleTransition
	}
	// Counted even if the caller's tx later rolls back; acceptable for a rate metric.
	c, _ := meter().Int64Counter("order_transitions_total")
	c.Add(ctx, 1, metric.WithAttributes(attribute.String("from", string(from)), attribute.String("to", string(to))))
	return nil
}

func SetPayment(ctx context.Context, q DBTX, id, paymentID, paymentURL string) error {
	return update(ctx, q, `UPDATE orders SET payment_id = $2, payment_url = $3, updated_at = now() WHERE id = $1`, id, paymentID, paymentURL)
}

func SetVoucher(ctx context.Context, q DBTX, id, code string) error {
	return update(ctx, q, `UPDATE orders SET voucher_code = $2, updated_at = now() WHERE id = $1`, id, code)
}

func update(ctx context.Context, q DBTX, sql, id string, args ...any) error {
	u, err := parseID(id)
	if err != nil {
		return err
	}
	tag, err := q.Exec(ctx, sql, append([]any{u}, args...)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
