// Command fakesupplier is a fake voucher supplier with tunable faults.
package main

import (
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/zalfyputra/topup-engine/internal/fakes"
)

type config struct {
	ErrorRate, SlowRate float64
	SlowMs              int
	OutOfStock          []string // product IDs answered with 409
}

func main() {
	if err := run(); err != nil {
		slog.Error("fakesupplier exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	errRate, e1 := fakes.Env("ERROR_RATE", 0.2, fakes.ParseFloat)
	slowRate, e2 := fakes.Env("SLOW_RATE", 0.05, fakes.ParseFloat)
	slowMs, e3 := fakes.Env("SLOW_MS", 10000, strconv.Atoi)
	if err := errors.Join(e1, e2, e3); err != nil {
		return err
	}
	var oos []string
	for s := range strings.SplitSeq(os.Getenv("OUT_OF_STOCK_SKUS"), ",") {
		if s = strings.TrimSpace(s); s != "" {
			oos = append(oos, s)
		}
	}
	cfg := config{ErrorRate: errRate, SlowRate: slowRate, SlowMs: slowMs, OutOfStock: oos}
	return fakes.Serve("fakesupplier", "9002", newServer(cfg))
}

type supplier struct {
	cfg   config
	mu    sync.Mutex
	codes map[string]string // Idempotency-Key -> voucher code
}

func newServer(cfg config) http.Handler {
	s := &supplier{cfg: cfg, codes: map[string]string{}}
	faults := &fakes.Faults{ErrorRate: cfg.ErrorRate, SlowRate: cfg.SlowRate, SlowMs: cfg.SlowMs}

	api := http.NewServeMux()
	api.HandleFunc("POST /vouchers", s.vouchers)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /admin/faults", faults.HandleAdmin) // outside faults so heal always works
	mux.Handle("/", faults.Middleware(api))
	return mux
}

func (s *supplier) vouchers(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		fakes.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_idempotency_key"})
		return
	}
	var req struct {
		OrderID   string `json:"order_id"`
		ProductID string `json:"product_id"`
	}
	if err := fakes.ReadJSON(w, r, &req); err != nil || req.OrderID == "" || req.ProductID == "" {
		fakes.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "order_id and product_id are required"})
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	code, ok := s.codes[key]
	if !ok {
		if slices.Contains(s.cfg.OutOfStock, req.ProductID) {
			fakes.WriteJSON(w, http.StatusConflict, map[string]string{"error": "out_of_stock"})
			return
		}
		code = newCode()
		s.codes[key] = code
	}
	fakes.WriteJSON(w, http.StatusCreated, map[string]string{"voucher_code": code})
}

// newCode returns XXXX-XXXX-XXXX; rand.Text is uppercase base32 (A-Z, 2-7).
func newCode() string {
	t := rand.Text()
	return t[0:4] + "-" + t[4:8] + "-" + t[8:12]
}
