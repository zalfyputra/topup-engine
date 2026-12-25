// Package supplier talks to the voucher supplier.
package supplier

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/zalfyputra/topup-engine/internal/egress"
)

var (
	// ErrOutOfStock is the supplier's 409: the product cannot be issued.
	ErrOutOfStock = errors.New("out of stock")
	// ErrPermanent marks a 4xx (other than 409 and 429) answer: retrying will not help.
	ErrPermanent = errors.New("permanent provider error")
)

type Client struct {
	baseURL string
	c       *egress.Client
}

func NewClient(baseURL string, c *egress.Client) *Client {
	return &Client{baseURL: baseURL, c: c}
}

// IssueVoucher uses the same idempotency key on every attempt, so a retry
// after a crash gets the code already issued.
func (c *Client) IssueVoucher(ctx context.Context, orderID, productID string) (string, error) {
	b, err := json.Marshal(map[string]string{"order_id": orderID, "product_id": productID})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/vouchers", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "order:"+orderID+":voucher")
	resp, err := c.c.Do(req)
	if err != nil {
		return "", fmt.Errorf("POST /vouchers: %w", err)
	}
	defer resp.Body.Close()
	switch s := resp.StatusCode; {
	case s/100 == 2:
		var out struct {
			VoucherCode string `json:"voucher_code"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
			return "", fmt.Errorf("POST /vouchers: decode: %w", err)
		}
		if out.VoucherCode == "" {
			return "", errors.New("supplier returned no voucher_code")
		}
		return out.VoucherCode, nil
	case s == http.StatusConflict:
		return "", fmt.Errorf("POST /vouchers: %w", ErrOutOfStock)
	case s/100 == 4 && s != http.StatusTooManyRequests:
		return "", fmt.Errorf("POST /vouchers: status %d: %w", s, ErrPermanent)
	default:
		return "", fmt.Errorf("POST /vouchers: status %d", s)
	}
}
