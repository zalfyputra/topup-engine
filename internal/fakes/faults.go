// Package fakes holds code shared by the fake payment processor and fake
// voucher supplier: fault injection, webhook signing and server plumbing.
package fakes

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

// Faults is a mutex-guarded fault-injection config. Set fields only before
// the server starts; afterwards change them through HandleAdmin.
type Faults struct {
	mu        sync.Mutex
	ErrorRate float64 // probability of answering 503
	SlowRate  float64 // probability of adding SlowMs
	LatencyMs int     // added to every request
	SlowMs    int

	// Payment outcomes; only the fake processor reads them.
	SuccessRate   float64 // probability of payment.succeeded
	DuplicateRate float64 // probability of sending the webhook twice
}

type faultValues struct {
	ErrorRate float64 `json:"error_rate"`
	SlowRate  float64 `json:"slow_rate"`
	LatencyMs int     `json:"latency_ms"`
	SlowMs    int     `json:"slow_ms"`

	SuccessRate   float64 `json:"success_rate"`
	DuplicateRate float64 `json:"duplicate_rate"`
}

func (f *Faults) values() faultValues {
	return faultValues{f.ErrorRate, f.SlowRate, f.LatencyMs, f.SlowMs, f.SuccessRate, f.DuplicateRate}
}

// Outcomes returns SuccessRate and DuplicateRate, safe to call while serving.
func (f *Faults) Outcomes() (success, duplicate float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.SuccessRate, f.DuplicateRate
}

// Middleware answers 503 with probability ErrorRate; otherwise it sleeps
// LatencyMs (plus SlowMs with probability SlowRate) and calls next.
func (f *Faults) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		v := f.values()
		f.mu.Unlock()

		if rand.Float64() < v.ErrorRate {
			WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "injected_fault"})
			return
		}
		d := time.Duration(v.LatencyMs) * time.Millisecond
		if rand.Float64() < v.SlowRate {
			d += time.Duration(v.SlowMs) * time.Millisecond
		}
		if d > 0 {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-t.C:
			case <-r.Context().Done():
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// HandleAdmin serves POST /admin/faults. The JSON body is decoded onto the
// current values, so omitted fields keep theirs; it returns the full values.
func (f *Faults) HandleAdmin(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "bad_body"})
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	v := f.values()
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &v); err != nil {
			WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "bad_json"})
			return
		}
		if err := v.validate(); err != nil {
			WriteJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		f.ErrorRate, f.SlowRate, f.LatencyMs, f.SlowMs = v.ErrorRate, v.SlowRate, v.LatencyMs, v.SlowMs
		f.SuccessRate, f.DuplicateRate = v.SuccessRate, v.DuplicateRate
	}
	WriteJSON(w, http.StatusOK, v)
}

func (v faultValues) validate() error {
	for _, r := range []float64{v.ErrorRate, v.SlowRate, v.SuccessRate, v.DuplicateRate} {
		if r < 0 || r > 1 {
			return errors.New("rates must be within [0,1]")
		}
	}
	if v.LatencyMs < 0 || v.SlowMs < 0 {
		return errors.New("durations must not be negative")
	}
	return nil
}
