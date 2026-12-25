package order

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zalfyputra/topup-engine/internal/idempotency"
	"github.com/zalfyputra/topup-engine/internal/outbox"
)

var playerIDPattern = regexp.MustCompile(`^[A-Za-z0-9]{1,64}$`)

type API struct {
	pool *pgxpool.Pool
}

func NewAPI(pool *pgxpool.Pool) *API {
	return &API{pool: pool}
}

func (a *API) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /orders", a.create)
	mux.HandleFunc("GET /orders/{id}", a.get)
}

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "missing_idempotency_key", "Idempotency-Key header is required")
		return
	}
	if len(key) > 255 {
		writeError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key must be at most 255 bytes")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<10))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "body must be JSON of at most 4 KiB")
		return
	}
	var req struct {
		ProductID string `json:"product_id"`
		PlayerID  string `json:"player_id"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "body must be valid JSON")
		return
	}
	if !playerIDPattern.MatchString(req.PlayerID) {
		writeError(w, http.StatusUnprocessableEntity, "invalid_player_id", "player_id must be 1-64 letters or digits")
		return
	}

	ctx := r.Context()
	tx, err := a.pool.Begin(ctx)
	if err != nil {
		internalError(w, r, err)
		return
	}
	// Rolls back on every error path: a committed key row without a response breaks replays.
	defer tx.Rollback(ctx)
	resp, err := idempotency.Do(ctx, tx, key, idempotency.Hash(r.Method, r.URL.Path, body), func() (idempotency.Response, error) {
		o, err := Create(ctx, tx, req.ProductID, req.PlayerID)
		if err != nil {
			return idempotency.Response{}, err
		}
		if err := outbox.Write(ctx, tx, o.ID, "order.created", map[string]string{"order_id": o.ID}); err != nil {
			return idempotency.Response{}, err
		}
		b, err := json.Marshal(o)
		return idempotency.Response{Status: http.StatusCreated, Body: b}, err
	})
	switch {
	case errors.Is(err, ErrUnknownProduct):
		writeError(w, http.StatusUnprocessableEntity, "unknown_product", "product_id does not exist")
		return
	case errors.Is(err, idempotency.ErrKeyReused):
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reused", "Idempotency-Key was used with a different request")
		return
	case err != nil:
		internalError(w, r, err)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		internalError(w, r, err)
		return
	}
	if resp.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.Status)
	w.Write(resp.Body)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	o, err := Get(r.Context(), a.pool, r.PathValue("id"))
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "order not found")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	b, err := json.Marshal(o)
	if err != nil {
		internalError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func internalError(w http.ResponseWriter, r *http.Request, err error) {
	slog.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, http.StatusInternalServerError, "internal", "internal error")
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": code, "message": message})
}
