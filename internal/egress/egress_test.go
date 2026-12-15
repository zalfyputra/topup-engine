package egress

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig() Config {
	cfg := Defaults("test")
	cfg.BaseBackoff = time.Millisecond
	cfg.RPS = 1000
	cfg.Burst = 100
	return cfg
}

func newClient(cfg Config) *Client {
	return New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func post(t *testing.T, url, body, key string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	return req
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(b)
}

func TestRetriesIdempotentOn503(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		n := len(bodies)
		mu.Unlock()
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok")
	}))
	defer srv.Close()

	resp, err := newClient(testConfig()).Do(post(t, srv.URL, `{"a":1}`, "k1"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || readBody(t, resp) != "ok" {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(bodies) != 3 {
		t.Fatalf("hits = %d, want 3", len(bodies))
	}
	for i, b := range bodies {
		if b != `{"a":1}` {
			t.Fatalf("hit %d body %q", i, b)
		}
	}
}

func TestNoRetryWithoutIdempotencyKey(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	resp, err := newClient(testConfig()).Do(post(t, srv.URL, "{}", ""))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 || hits.Load() != 1 {
		t.Fatalf("status %d hits %d", resp.StatusCode, hits.Load())
	}
}

func TestNoRetryOn400(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	resp, err := newClient(testConfig()).Do(post(t, srv.URL, "{}", "k1"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 || hits.Load() != 1 {
		t.Fatalf("status %d hits %d", resp.StatusCode, hits.Load())
	}
}

func TestPerAttemptTimeout(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			select {
			case <-time.After(200 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
		// Send headers first and the body later, so the body is still being
		// read after Do returns.
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		time.Sleep(20 * time.Millisecond)
		io.WriteString(w, "ok")
	}))
	defer srv.Close()

	cfg := testConfig()
	cfg.Timeout = 100 * time.Millisecond
	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	resp, err := newClient(cfg).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || hits.Load() != 2 {
		t.Fatalf("status %d hits %d", resp.StatusCode, hits.Load())
	}
	// Body must still be readable after Do returns (per-attempt ctx not yet cancelled).
	if b := readBody(t, resp); b != "ok" {
		t.Fatalf("body %q", b)
	}
}

func TestBreakerOpensAndFailsFast(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cfg := testConfig()
	cfg.BreakerFailures = 2
	cfg.MaxRetries = 0
	c := newClient(cfg)
	for i := 0; i < 2; i++ {
		resp, err := c.Do(post(t, srv.URL, "{}", "k"))
		if err != nil {
			t.Fatalf("call %d: %v", i+1, err)
		}
		resp.Body.Close()
		if resp.StatusCode != 500 {
			t.Fatalf("call %d status %d", i+1, resp.StatusCode)
		}
	}
	if _, err := c.Do(post(t, srv.URL, "{}", "k")); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v, want ErrCircuitOpen", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("hits = %d, want 2", hits.Load())
	}
}

func TestBreakerHalfOpenRecovers(t *testing.T) {
	var hits atomic.Int32
	var healthy atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if !healthy.Load() {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	cfg := testConfig()
	cfg.BreakerFailures = 1
	cfg.BreakerOpen = 50 * time.Millisecond
	cfg.MaxRetries = 0
	c := newClient(cfg)
	resp, err := c.Do(post(t, srv.URL, "{}", "k"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if _, err := c.Do(post(t, srv.URL, "{}", "k")); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v, want ErrCircuitOpen", err)
	}

	time.Sleep(60 * time.Millisecond)
	healthy.Store(true)
	// First call is the half-open probe; the following ones only reach the
	// server if the probe closed the breaker (half-open allows 1 request).
	for i := 0; i < 3; i++ {
		resp, err := c.Do(post(t, srv.URL, "{}", "k"))
		if err != nil {
			t.Fatalf("call %d after recovery: %v", i+1, err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
	if hits.Load() != 4 {
		t.Fatalf("hits = %d, want 4", hits.Load())
	}
}

func TestLogsContainNoSecrets(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
	}))
	defer srv.Close()

	var buf bytes.Buffer
	c := New(testConfig(), slog.New(slog.NewJSONHandler(&buf, nil)))
	req := post(t, srv.URL+"/charge?token=qsecret", `{"card":"4111"}`, "k")
	req.Header.Set("Authorization", "Bearer s3cret")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	out := buf.String()
	for _, secret := range []string{"s3cret", "4111", "qsecret"} {
		if strings.Contains(out, secret) {
			t.Fatalf("log leaks %q: %s", secret, out)
		}
	}
	for _, want := range []string{`"provider":"test"`, `"method":"POST"`, `"path":"/charge"`, `"status":200`, `"attempt":1`, `"duration_ms"`, `"host"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("log missing %s: %s", want, out)
		}
	}
}

func TestErrorsContainNoQuery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	var buf bytes.Buffer
	cfg := testConfig()
	cfg.Timeout = 20 * time.Millisecond
	cfg.MaxRetries = 0
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/charge?token=qsecret", nil)
	_, err := New(cfg, slog.New(slog.NewJSONHandler(&buf, nil))).Do(req)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if strings.Contains(buf.String(), "qsecret") || strings.Contains(err.Error(), "qsecret") {
		t.Fatalf("query leaked: log=%s err=%v", buf.String(), err)
	}
}
