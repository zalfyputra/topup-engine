package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

func postVoucher(t *testing.T, url, key, body string) (int, map[string]string) {
	t.Helper()
	req, _ := http.NewRequest("POST", url+"/vouchers", strings.NewReader(body))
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

func TestSupplierVoucherIdempotent(t *testing.T) {
	srv := httptest.NewServer(newServer(config{}))
	defer srv.Close()
	body := `{"order_id":"o1","product_id":"starlight-60-gems"}`

	s1, v1 := postVoucher(t, srv.URL, "order:o1:voucher", body)
	s2, v2 := postVoucher(t, srv.URL, "order:o1:voucher", body)
	_, v3 := postVoucher(t, srv.URL, "order:o2:voucher", body)
	if s1 != http.StatusCreated || s2 != http.StatusCreated {
		t.Fatalf("statuses %d %d", s1, s2)
	}
	if !regexp.MustCompile(`^[A-Z0-9]{4}-[A-Z0-9]{4}-[A-Z0-9]{4}$`).MatchString(v1["voucher_code"]) {
		t.Fatalf("bad code %q", v1["voucher_code"])
	}
	if v1["voucher_code"] != v2["voucher_code"] {
		t.Errorf("same key gave %q and %q", v1["voucher_code"], v2["voucher_code"])
	}
	if v3["voucher_code"] == v1["voucher_code"] {
		t.Errorf("different key reused code %q", v3["voucher_code"])
	}
	if s, _ := postVoucher(t, srv.URL, "", body); s != http.StatusBadRequest {
		t.Errorf("missing key: status %d, want 400", s)
	}
}

func TestSupplierOutOfStock(t *testing.T) {
	srv := httptest.NewServer(newServer(config{OutOfStock: []string{"ironvale-1000-coins"}}))
	defer srv.Close()
	s, out := postVoucher(t, srv.URL, "order:o1:voucher", `{"order_id":"o1","product_id":"ironvale-1000-coins"}`)
	if s != http.StatusConflict || out["error"] != "out_of_stock" {
		t.Fatalf("got %d %v, want 409 out_of_stock", s, out)
	}
}

func TestSupplierAdminBypassesFaults(t *testing.T) {
	srv := httptest.NewServer(newServer(config{ErrorRate: 1}))
	defer srv.Close()
	if s, _ := postVoucher(t, srv.URL, "k", `{"order_id":"o1","product_id":"p"}`); s != http.StatusServiceUnavailable {
		t.Fatalf("vouchers status %d, want 503", s)
	}
	resp, err := http.Post(srv.URL+"/admin/faults", "application/json", strings.NewReader(`{"error_rate":0}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin status %d", resp.StatusCode)
	}
	if s, _ := postVoucher(t, srv.URL, "k", `{"order_id":"o1","product_id":"p"}`); s != http.StatusCreated {
		t.Fatalf("after heal status %d, want 201", s)
	}
}
