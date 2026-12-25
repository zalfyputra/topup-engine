package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zalfyputra/topup-engine/internal/fakes"
)

type delivery struct {
	ts, sig string
	body    []byte
}

// receiver records webhooks; the first `fail` deliveries get a 500.
func receiver(t *testing.T, fail int32) (*httptest.Server, chan delivery) {
	ch := make(chan delivery, 16)
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) <= fail {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		body, _ := io.ReadAll(r.Body)
		ch <- delivery{r.Header.Get("X-Timestamp"), r.Header.Get("X-Signature"), body}
	}))
	t.Cleanup(srv.Close)
	return srv, ch
}

func testConfig(webhookURL string) config {
	return config{WebhookURL: webhookURL, WebhookSecret: []byte("s3cret"), SuccessRate: 1}
}

func post(t *testing.T, url, key, body string) (int, map[string]string) {
	t.Helper()
	req, _ := http.NewRequest("POST", url, strings.NewReader(body))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

const payBody = `{"order_id":"o1","amount":15000,"currency":"IDR"}`

func wait(t *testing.T, ch chan delivery) delivery {
	t.Helper()
	select {
	case d := <-ch:
		return d
	case <-time.After(3 * time.Second):
		t.Fatal("no webhook received")
		return delivery{}
	}
}

func noMore(t *testing.T, ch chan delivery) {
	t.Helper()
	select {
	case d := <-ch:
		t.Fatalf("unexpected extra webhook %s", d.body)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestProcessorPaymentIdempotent(t *testing.T) {
	hook, ch := receiver(t, 0)
	srv := httptest.NewServer(newServer(testConfig(hook.URL)))
	defer srv.Close()

	s1, p1 := post(t, srv.URL+"/payments", "order:o1:payment", payBody)
	s2, p2 := post(t, srv.URL+"/payments", "order:o1:payment", payBody)
	if s1 != http.StatusCreated || s2 != http.StatusCreated {
		t.Fatalf("statuses %d %d", s1, s2)
	}
	if p1["payment_id"] == "" || p1["payment_id"] != p2["payment_id"] || p1["checkout_url"] != p2["checkout_url"] {
		t.Fatalf("not idempotent: %v vs %v", p1, p2)
	}
	wait(t, ch)
	noMore(t, ch) // the replay must not schedule a second webhook

	if s, _ := post(t, srv.URL+"/payments", "", payBody); s != http.StatusBadRequest {
		t.Errorf("missing key: status %d, want 400", s)
	}
}

func TestProcessorSendsSignedWebhook(t *testing.T) {
	hook, ch := receiver(t, 0)
	cfg := testConfig(hook.URL)
	srv := httptest.NewServer(newServer(cfg))
	defer srv.Close()

	_, p := post(t, srv.URL+"/payments", "order:o1:payment", payBody)
	d := wait(t, ch)
	noMore(t, ch)

	if d.sig != fakes.Sign(cfg.WebhookSecret, d.ts, d.body) {
		t.Fatalf("signature %q does not match fakes.Sign", d.sig)
	}
	mac := hmac.New(sha256.New, cfg.WebhookSecret)
	mac.Write([]byte(d.ts + "." + string(d.body)))
	if want := "sha256=" + hex.EncodeToString(mac.Sum(nil)); d.sig != want {
		t.Fatalf("signature %q, want %q", d.sig, want)
	}
	if ts, err := strconv.ParseInt(d.ts, 10, 64); err != nil || time.Since(time.Unix(ts, 0)) > time.Minute {
		t.Fatalf("bad X-Timestamp %q", d.ts)
	}
	var ev map[string]string
	if err := json.Unmarshal(d.body, &ev); err != nil {
		t.Fatal(err)
	}
	if ev["id"] == "" || ev["type"] != "payment.succeeded" || ev["payment_id"] != p["payment_id"] || ev["order_id"] != "o1" {
		t.Fatalf("bad webhook %v", ev)
	}
}

func TestProcessorFailedPayment(t *testing.T) {
	hook, ch := receiver(t, 0)
	cfg := testConfig(hook.URL)
	cfg.SuccessRate = 0
	srv := httptest.NewServer(newServer(cfg))
	defer srv.Close()
	post(t, srv.URL+"/payments", "order:o1:payment", payBody)
	var ev map[string]string
	_ = json.Unmarshal(wait(t, ch).body, &ev)
	if ev["type"] != "payment.failed" {
		t.Fatalf("type %q, want payment.failed", ev["type"])
	}
}

func TestProcessorDuplicateWebhookIdentical(t *testing.T) {
	hook, ch := receiver(t, 0)
	cfg := testConfig(hook.URL)
	cfg.DuplicateRate = 1
	srv := httptest.NewServer(newServer(cfg))
	defer srv.Close()
	post(t, srv.URL+"/payments", "order:o1:payment", payBody)
	a, b := wait(t, ch), wait(t, ch)
	if a.ts != b.ts || a.sig != b.sig || string(a.body) != string(b.body) {
		t.Fatalf("duplicate differs:\n%+v\n%+v", a, b)
	}
}

func TestProcessorWebhookRetries(t *testing.T) {
	hook, ch := receiver(t, 2) // two 500s, then success
	srv := httptest.NewServer(newServer(testConfig(hook.URL)))
	defer srv.Close()
	post(t, srv.URL+"/payments", "order:o1:payment", payBody)
	wait(t, ch)
}

func TestProcessorRefunds(t *testing.T) {
	hook, _ := receiver(t, 0)
	srv := httptest.NewServer(newServer(testConfig(hook.URL)))
	defer srv.Close()
	_, p := post(t, srv.URL+"/payments", "order:o1:payment", payBody)

	body := `{"payment_id":"` + p["payment_id"] + `"}`
	s1, r1 := post(t, srv.URL+"/refunds", "order:o1:refund", body)
	s2, r2 := post(t, srv.URL+"/refunds", "order:o1:refund", body)
	if s1 != http.StatusOK || s2 != http.StatusOK || r1["status"] != "succeeded" {
		t.Fatalf("got %d %v / %d %v", s1, r1, s2, r2)
	}
	if r1["refund_id"] == "" || r1["refund_id"] != r2["refund_id"] {
		t.Fatalf("refund not idempotent: %v vs %v", r1, r2)
	}
	if s, _ := post(t, srv.URL+"/refunds", "order:o2:refund", `{"payment_id":"nope"}`); s != http.StatusNotFound {
		t.Errorf("unknown payment: status %d, want 404", s)
	}
	if s, _ := post(t, srv.URL+"/refunds", "", body); s != http.StatusBadRequest {
		t.Errorf("missing key: status %d, want 400", s)
	}
}

func TestProcessorAdminSetsOutcomes(t *testing.T) {
	hook, ch := receiver(t, 0)
	srv := httptest.NewServer(newServer(testConfig(hook.URL))) // SuccessRate 1, DuplicateRate 0
	defer srv.Close()
	if code, _ := post(t, srv.URL+"/admin/faults", "", `{"success_rate":0,"duplicate_rate":1}`); code != http.StatusOK {
		t.Fatalf("admin status %d", code)
	}
	post(t, srv.URL+"/payments", "order:o1:payment", payBody)
	var ev map[string]string
	_ = json.Unmarshal(wait(t, ch).body, &ev)
	if ev["type"] != "payment.failed" {
		t.Fatalf("type %q, want payment.failed", ev["type"])
	}
	wait(t, ch) // duplicate
}
