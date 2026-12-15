// Package outbox stores events in the caller's transaction and relays them
// to handlers with at-least-once delivery.
package outbox

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

type Event struct {
	ID          int64
	AggregateID string
	Type        string
	Payload     json.RawMessage
	Attempts    int  // this attempt's number, starting at 1
	Final       bool // Attempts >= MaxAttempts: last try, take the fallback path
}

// Write inserts an event in tx, so it commits or rolls back with the caller's changes.
func Write(ctx context.Context, tx pgx.Tx, aggregateID, eventType string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (aggregate_id, type, payload) VALUES ($1, $2, $3)`,
		aggregateID, eventType, b)
	return err
}
