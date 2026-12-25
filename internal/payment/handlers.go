package payment

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/order"
	"github.com/zalfyputra/topup-engine/internal/outbox"
)

// OrderCreatedHandler opens a payment for a pending order, or for a paid order
// whose payment ID was never saved. A permanent provider error, or any error
// on the final attempt, fails a pending order.
func OrderCreatedHandler(pool *pgxpool.Pool, c *Client) outbox.Handler {
	return func(ctx context.Context, e outbox.Event) error {
		o, err := order.Get(ctx, pool, e.AggregateID)
		if err != nil {
			return err
		}
		if o.PaymentID != nil || o.Status != order.Pending && o.Status != order.Paid {
			return nil
		}
		// Provider call outside any tx; the idempotency key makes a retry after a crash safe.
		payID, url, err := c.CreatePayment(ctx, o.ID, o.Amount, o.Currency)
		if err == nil {
			return order.SetPayment(ctx, pool, o.ID, payID, url)
		}
		if !errors.Is(err, ErrPermanent) && !e.Final {
			return err
		}
		slog.WarnContext(ctx, "payment creation failed, failing order", "order_id", o.ID, "final", e.Final, "err", err)
		return transition(ctx, pool, o.ID, order.Pending, order.PaymentFailed, "order.payment_failed")
	}
}

// RefundRequestedHandler refunds a refunding order's payment.
func RefundRequestedHandler(pool *pgxpool.Pool, c *Client) outbox.Handler {
	return func(ctx context.Context, e outbox.Event) error {
		o, err := order.Get(ctx, pool, e.AggregateID)
		if err != nil {
			return err
		}
		if o.Status != order.Refunding {
			return nil
		}
		if o.PaymentID == nil {
			// Retry, then dead-letter so outbox_dead_total alerts; never mark a stuck refund processed.
			return errors.New("refunding order has no payment_id")
		}
		if err := c.Refund(ctx, o.ID, *o.PaymentID); err != nil {
			if e.Final {
				// The event goes dead; a stuck refund needs a human (see IMPROVEMENTS).
				slog.ErrorContext(ctx, "refund failed on final attempt", "order_id", o.ID, "err", err)
			}
			return err
		}
		return transition(ctx, pool, o.ID, order.Refunding, order.Refunded, "order.refunded")
	}
}

// transition moves the order and writes the event in one short tx.
func transition(ctx context.Context, pool *pgxpool.Pool, id string, from, to order.Status, event string) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return transitionTx(ctx, tx, id, from, to, event)
	})
}

// transitionTx moves the order and writes the event in tx. A concurrent
// writer having moved the order already is a no-op success.
func transitionTx(ctx context.Context, tx pgx.Tx, id string, from, to order.Status, event string) error {
	err := order.Transition(ctx, tx, id, from, to)
	if errors.Is(err, order.ErrStaleTransition) {
		slog.InfoContext(ctx, "order already moved, skipping", "order_id", id, "from", from, "to", to)
		return nil
	}
	if err != nil {
		return err
	}
	return outbox.Write(ctx, tx, id, event, map[string]string{"order_id": id})
}
