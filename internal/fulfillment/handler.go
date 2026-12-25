// Package fulfillment issues vouchers for paid orders.
package fulfillment

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/order"
	"github.com/zalfyputra/topup-engine/internal/outbox"
	"github.com/zalfyputra/topup-engine/internal/supplier"
)

// PaidHandler moves a paid order to fulfilling, issues its voucher and
// delivers it. Out of stock, a permanent supplier error, or any error on the
// final attempt requests a refund instead.
func PaidHandler(pool *pgxpool.Pool, s *supplier.Client) outbox.Handler {
	return func(ctx context.Context, e outbox.Event) error {
		o, err := order.Get(ctx, pool, e.AggregateID)
		if err != nil {
			return err
		}
		switch o.Status {
		case order.Paid:
			err := order.Transition(ctx, pool, o.ID, order.Paid, order.Fulfilling)
			if errors.Is(err, order.ErrStaleTransition) {
				slog.InfoContext(ctx, "order already moved, skipping", "order_id", o.ID, "from", order.Paid, "to", order.Fulfilling)
				return nil
			}
			if err != nil {
				return err
			}
		case order.Fulfilling:
			// A previous attempt crashed after step 1; the idempotency key returns any code already issued.
		default:
			return nil
		}

		// Supplier call outside any tx.
		code, err := s.IssueVoucher(ctx, o.ID, o.ProductID)
		if err == nil {
			return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				ok, err := transitionTx(ctx, tx, o.ID, order.Fulfilling, order.Delivered, "order.delivered")
				if !ok || err != nil {
					return err
				}
				return order.SetVoucher(ctx, tx, o.ID, code)
			})
		}
		if !errors.Is(err, supplier.ErrOutOfStock) && !errors.Is(err, supplier.ErrPermanent) && !e.Final {
			return err
		}
		slog.WarnContext(ctx, "voucher issue failed, requesting refund", "order_id", o.ID, "final", e.Final, "err", err)
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			_, err := transitionTx(ctx, tx, o.ID, order.Fulfilling, order.Refunding, "order.refund_requested")
			return err
		})
	}
}

// transitionTx moves the order and writes the event in tx. ok is false when a
// concurrent worker moved the order already: a no-op success.
func transitionTx(ctx context.Context, tx pgx.Tx, id string, from, to order.Status, event string) (ok bool, err error) {
	err = order.Transition(ctx, tx, id, from, to)
	if errors.Is(err, order.ErrStaleTransition) {
		slog.InfoContext(ctx, "order already moved, skipping", "order_id", id, "from", from, "to", to)
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, outbox.Write(ctx, tx, id, event, map[string]string{"order_id": id})
}
