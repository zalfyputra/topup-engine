package fakes

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var ok = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })

func TestFaultsErrorRateOne(t *testing.T) {
	for _, tc := range []struct {
		rate float64
		want int
	}{{1, http.StatusServiceUnavailable}, {0, http.StatusOK}} {
		f := &Faults{ErrorRate: tc.rate}
		rec := httptest.NewRecorder()
		f.Middleware(ok).ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
		if rec.Code != tc.want {
			t.Errorf("ErrorRate %v: status %d, want %d", tc.rate, rec.Code, tc.want)
		}
	}
}

func TestFaultsSleepHonoursCancel(t *testing.T) {
	f := &Faults{SlowRate: 1, SlowMs: 60_000}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true })
	start := time.Now()
	f.Middleware(next).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil).WithContext(ctx))
	if time.Since(start) > time.Second || called {
		t.Fatalf("cancelled request slept %v, next called=%v", time.Since(start), called)
	}
}

func TestFaultsLatency(t *testing.T) {
	f := &Faults{LatencyMs: 30}
	start := time.Now()
	rec := httptest.NewRecorder()
	f.Middleware(ok).ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if d := time.Since(start); d < 30*time.Millisecond || rec.Code != http.StatusOK {
		t.Fatalf("took %v status %d", d, rec.Code)
	}
}

func postAdmin(f *Faults, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	f.HandleAdmin(rec, httptest.NewRequest("POST", "/admin/faults", strings.NewReader(body)))
	return rec
}

func TestAdminFaultsUpdates(t *testing.T) {
	f := &Faults{ErrorRate: 0.1, LatencyMs: 7, SuccessRate: 0.9}
	rec := postAdmin(f, `{"error_rate":0.5,"duplicate_rate":1}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var got map[string]float64
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"error_rate": 0.5, "slow_rate": 0, "latency_ms": 7, "slow_ms": 0, "success_rate": 0.9, "duplicate_rate": 1}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v (body %s)", k, got[k], v, rec.Body)
		}
	}
	if s, d := f.Outcomes(); s != 0.9 || d != 1 {
		t.Errorf("Outcomes() = %v, %v, want 0.9, 1", s, d)
	}
	// Empty body reads current values.
	if rec := postAdmin(f, ""); !strings.Contains(rec.Body.String(), `"error_rate":0.5`) {
		t.Errorf("empty body: %d %s", rec.Code, rec.Body)
	}
}

func TestAdminFaultsRejectsInvalid(t *testing.T) {
	f := &Faults{ErrorRate: 0.1}
	for _, body := range []string{`{"error_rate":1.5}`, `{"slow_rate":-0.1}`, `{"latency_ms":-1}`, `{"slow_ms":-1}`, `{"success_rate":2}`, `{"duplicate_rate":-1}`, `{bad`} {
		if rec := postAdmin(f, body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", body, rec.Code)
		}
	}
	if f.ErrorRate != 0.1 {
		t.Errorf("invalid update changed ErrorRate to %v", f.ErrorRate)
	}
}
