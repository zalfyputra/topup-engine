// Package idempotency stores a request's response under its Idempotency-Key in
// the caller's transaction, so retries replay it instead of redoing the work.
package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/jackc/pgx/v5"
)

var ErrKeyReused = errors.New("idempotency key reused with different request")

type Response struct {
	Status   int
	Body     []byte
	Replayed bool
}

// Do runs fn once per key. The key row is inserted in tx, so a concurrent Do
// with the same key blocks on it until tx ends, then replays the stored
// response (commit) or runs fn itself (rollback). If fn errors, nothing is
// stored and the caller must roll back to free the key.
func Do(ctx context.Context, tx pgx.Tx, key string, requestHash string, fn func() (Response, error)) (Response, error) {
	var inserted string
	err := tx.QueryRow(ctx, `INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2)
		ON CONFLICT DO NOTHING RETURNING key`, key, requestHash).Scan(&inserted)
	switch {
	case err == nil:
		resp, err := fn()
		if err != nil {
			return Response{}, err
		}
		_, err = tx.Exec(ctx, `UPDATE idempotency_keys SET status_code = $2, response_body = $3 WHERE key = $1`,
			key, resp.Status, resp.Body)
		if err != nil {
			return Response{}, err
		}
		resp.Replayed = false
		return resp, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return Response{}, err
	}

	// Conflict: the holder has committed (the insert waited on its row lock),
	// and this new statement's READ COMMITTED snapshot sees its row.
	var hash string
	resp := Response{Replayed: true}
	err = tx.QueryRow(ctx, `SELECT request_hash, status_code, response_body FROM idempotency_keys WHERE key = $1`,
		key).Scan(&hash, &resp.Status, &resp.Body)
	if err != nil {
		return Response{}, err
	}
	if hash != requestHash {
		return Response{}, ErrKeyReused
	}
	return resp, nil
}

// Hash fingerprints a request as hex SHA-256 of method, path and body.
func Hash(method, path string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(method + "\n" + path + "\n"))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}
