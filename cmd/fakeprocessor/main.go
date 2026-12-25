// Command fakeprocessor is a fake payment processor that confirms payments
// by signed webhook, with tunable faults and duplicate deliveries.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/zalfyputra/topup-engine/internal/fakes"
)

type config struct {
	WebhookURL    string
	WebhookSecret []byte
	PayDelay      time.Duration // wait before sending the outcome webhook
	SuccessRate   float64       // probability of payment.succeeded
	DuplicateRate float64       // probability of sending the webhook twice
	ErrorRate     float64       // probability of a 503 from the API
}

const (
	webhookRetries = 3
	webhookBackoff = 200 * time.Millisecond // multiplied by attempt number
)

func main() {
	if err := run(); err != nil {
		slog.Error("fakeprocessor exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	delay, e1 := fakes.Env("PAY_DELAY", 2*time.Second, time.ParseDuration)
	success, e2 := fakes.Env("SUCCESS_RATE", 0.9, fakes.ParseFloat)
	dup, e3 := fakes.Env("DUPLICATE_RATE", 0.2, fakes.ParseFloat)
	errRate, e4 := fakes.Env("ERROR_RATE", 0.1, fakes.ParseFloat)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		return err
	}
	cfg := config{
		WebhookURL:    os.Getenv("WEBHOOK_URL"),
		WebhookSecret: []byte(os.Getenv("WEBHOOK_SECRET")),
		PayDelay:      delay,
		SuccessRate:   success,
		DuplicateRate: dup,
		ErrorRate:     errRate,
	}
	if cfg.WebhookURL == "" || len(cfg.WebhookSecret) == 0 {
		return errors.New("WEBHOOK_URL and WEBHOOK_SECRET are required")
	}
	return fakes.Serve("fakeprocessor", "9001", newServer(cfg))
}

type payment struct {
	PaymentID   string `json:"payment_id"`
	CheckoutURL string `json:"checkout_url"`
	orderID     string
}

type refund struct {
	RefundID string `json:"refund_id"`
	Status   string `json:"status"`
}

type processor struct {
	cfg    config
	client *http.Client
	faults *fakes.Faults // SuccessRate/DuplicateRate live here so admin can change them

	mu       sync.Mutex
	payments map[string]payment // by Idempotency-Key
	byID     map[string]payment // by payment_id
	refunds  map[string]refund  // by Idempotency-Key
}

func newServer(cfg config) http.Handler {
	faults := &fakes.Faults{ErrorRate: cfg.ErrorRate, SuccessRate: cfg.SuccessRate, DuplicateRate: cfg.DuplicateRate}
	p := &processor{
		cfg:      cfg,
		faults:   faults,
		client:   &http.Client{Timeout: 5 * time.Second},
		payments: map[string]payment{},
		byID:     map[string]payment{},
		refunds:  map[string]refund{},
	}

	api := http.NewServeMux()
	api.HandleFunc("POST /payments", p.createPayment)
	api.HandleFunc("POST /refunds", p.createRefund)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /admin/faults", faults.HandleAdmin) // outside faults so heal always works
	mux.Handle("/", faults.Middleware(api))
	return mux
}

func (p *processor) createPayment(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		fakes.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_idempotency_key"})
		return
	}
	var req struct {
		OrderID  string `json:"order_id"`
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
	}
	if err := fakes.ReadJSON(w, r, &req); err != nil || req.OrderID == "" || req.Amount <= 0 || req.Currency == "" {
		fakes.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "order_id, positive amount and currency are required"})
		return
	}

	p.mu.Lock()
	pay, ok := p.payments[key]
	if !ok {
		id := "pay_" + rand.Text()
		pay = payment{PaymentID: id, CheckoutURL: "http://" + r.Host + "/checkout/" + id, orderID: req.OrderID}
		p.payments[key] = pay
		p.byID[id] = pay
	}
	p.mu.Unlock()

	if !ok { // only a new payment gets a webhook; replays do not
		go p.settle(pay)
	}
	fakes.WriteJSON(w, http.StatusCreated, pay)
}

func (p *processor) createRefund(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		fakes.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_idempotency_key"})
		return
	}
	var req struct {
		PaymentID string `json:"payment_id"`
	}
	if err := fakes.ReadJSON(w, r, &req); err != nil || req.PaymentID == "" {
		fakes.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "payment_id is required"})
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	ref, ok := p.refunds[key]
	if !ok {
		if _, found := p.byID[req.PaymentID]; !found {
			fakes.WriteJSON(w, http.StatusNotFound, map[string]string{"error": "payment_not_found"})
			return
		}
		ref = refund{RefundID: "ref_" + rand.Text(), Status: "succeeded"}
		p.refunds[key] = ref
	}
	fakes.WriteJSON(w, http.StatusOK, ref)
}

// settle waits PayDelay, then sends the outcome webhook (twice with
// probability DuplicateRate, byte-identical including id and signature).
func (p *processor) settle(pay payment) {
	time.Sleep(p.cfg.PayDelay)
	success, duplicate := p.faults.Outcomes()
	typ := "payment.failed"
	if mrand.Float64() < success {
		typ = "payment.succeeded"
	}
	body, _ := json.Marshal(map[string]string{
		"id": "evt_" + rand.Text(), "type": typ, "payment_id": pay.PaymentID, "order_id": pay.orderID,
	})
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	sig := fakes.Sign(p.cfg.WebhookSecret, ts, body)

	p.deliver(pay.PaymentID, ts, sig, body)
	if mrand.Float64() < duplicate {
		p.deliver(pay.PaymentID, ts, sig, body)
	}
}

func (p *processor) deliver(paymentID, ts, sig string, body []byte) {
	for attempt := 0; attempt <= webhookRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * webhookBackoff)
		}
		status, err := p.post(ts, sig, body)
		if err == nil && status/100 == 2 {
			slog.Info("webhook delivered", "payment_id", paymentID, "attempt", attempt+1)
			return
		}
		slog.Warn("webhook delivery failed", "payment_id", paymentID, "attempt", attempt+1, "status", status, "err", err)
	}
	slog.Error("webhook delivery gave up", "payment_id", paymentID)
}

func (p *processor) post(ts, sig string, body []byte) (int, error) {
	req, err := http.NewRequest(http.MethodPost, p.cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Timestamp", ts)
	req.Header.Set("X-Signature", sig)
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}
