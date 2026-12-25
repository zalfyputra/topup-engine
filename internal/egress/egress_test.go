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

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/zalfyputra/topup-engine/internal/telemetry"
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

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}

func setupTelemetry(t *testing.T) http.Handler {
	t.Helper()
	shutdown, metrics, _, err := telemetry.Setup(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdown(context.Background()) })
	return metrics
}

func TestEgressMetricsRecorded(t *testing.T) {
	metrics := setupTelemetry(t)
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	resp, err := newClient(testConfig()).Do(post(t, srv.URL, "{}", "k"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	out := scrape(t, metrics)
	for _, want := range []string{
		`egress_requests_total{provider="test",status="503"} 1`,
		`egress_requests_total{provider="test",status="200"} 1`,
		`egress_request_duration_seconds_count{provider="test"} 2`,
		`egress_circuit_state{provider="test"} 0`,
	} {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestEgressMetricsCircuitOpen(t *testing.T) {
	metrics := setupTelemetry(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cfg := testConfig()
	cfg.BreakerFailures = 1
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
	cfg.Provider = "test2" // a second "test" client would reset its circuit gauge to 0
	if _, err := newClient(cfg).Do(post(t, "http://127.0.0.1:1", "{}", "k")); err == nil {
		t.Fatal("want transport error")
	}

	out := scrape(t, metrics)
	for _, want := range []string{
		`egress_requests_total{provider="test",status="500"} 1`,
		`egress_requests_total{provider="test",status="circuit_open"} 1`,
		`egress_requests_total{provider="test2",status="error"} 1`,
		`egress_circuit_state{provider="test"} 2`,
	} {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestSpansOmitQueryString(t *testing.T) {
	setupTelemetry(t)
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	otel.SetTracerProvider(tp)
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	resp, err := newClient(testConfig()).Do(post(t, srv.URL+"/charge?token=qsecret", "{}", "k"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	spans := exp.GetSpans()
	if len(spans) == 0 {
		t.Fatal("no spans exported")
	}
	for _, s := range spans {
		for _, a := range s.Attributes {
			if strings.Contains(a.Value.Emit(), "qsecret") {
				t.Errorf("span %q attribute %s leaks query: %s", s.Name, a.Key, a.Value.Emit())
			}
		}
	}
}
