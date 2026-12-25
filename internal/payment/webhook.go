package payment

import (
	"crypto/hmac"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/fakes"
	"github.com/zalfyputra/topup-engine/internal/order"
)

const (
	maxWebhookBody = 64 << 10
	maxClockSkew   = 5 * time.Minute
)

type webhook struct {
	pool   *pgxpool.Pool
	secret []byte
	now    func() time.Time
}

// NewWebhook verifies, de-duplicates by event id and applies processor
// webhooks. Mount at POST /webhooks/payment.
func NewWebhook(pool *pgxpool.Pool, secret []byte, now func() time.Time) http.Handler {
	return &webhook{pool: pool, secret: secret, now: now}
}

func (h *webhook) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWebhookBody))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "body must be at most 64 KiB")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "could not read body")
		return
	}
	ts := r.Header.Get("X-Timestamp")
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || h.now().Sub(time.Unix(sec, 0)).Abs() > maxClockSkew ||
		!hmac.Equal([]byte(fakes.Sign(h.secret, ts, body)), []byte(r.Header.Get("X-Signature"))) {
		writeError(w, http.StatusUnauthorized, "invalid_signature", "missing, invalid or stale signature")
		return
	}
	var evt struct {
		ID        string `json:"id"`
		Type      string `json:"type"`
		OrderID   string `json:"order_id"`
		PaymentID string `json:"payment_id"`
	}
	if err := json.Unmarshal(body, &evt); err != nil || evt.ID == "" || evt.Type == "" || evt.OrderID == "" {
		writeError(w, http.StatusBadRequest, "invalid_json", "body must be JSON with id, type and order_id")
		return
	}

	ctx := r.Context()
	log := slog.With("event_id", evt.ID, "type", evt.Type, "order_id", evt.OrderID)
	err = pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO processed_webhooks (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, evt.ID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			log.InfoContext(ctx, "duplicate webhook ignored")
			return nil
		}
		var to order.Status
		var event string
		switch evt.Type {
		case "payment.succeeded":
			to, event = order.Paid, "order.paid"
		case "payment.failed":
			to, event = order.PaymentFailed, "order.payment_failed"
		default:
			log.WarnContext(ctx, "unknown webhook type ignored")
			return nil
		}
		// Lock first so an unknown order is told apart from a stale transition.
		if _, err := order.GetForUpdate(ctx, tx, evt.OrderID); errors.Is(err, order.ErrNotFound) {
			log.WarnContext(ctx, "webhook for unknown order ignored")
			return nil
		} else if err != nil {
			return err
		}
		if err := transitionTx(ctx, tx, evt.OrderID, order.Pending, to, event); err != nil {
			return err
		}
		if to != order.Paid || evt.PaymentID == "" {
			return nil
		}
		// Recovers a payment ID lost when the worker failed between CreatePayment and SetPayment.
		_, err = tx.Exec(ctx, `UPDATE orders SET payment_id = $2, updated_at = now()
			WHERE id = $1 AND status = 'paid' AND payment_id IS NULL`, evt.OrderID, evt.PaymentID)
		return err
	})
	if err != nil {
		log.ErrorContext(ctx, "webhook failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	w.WriteHeader(http.StatusOK)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": code, "message": message})
}
