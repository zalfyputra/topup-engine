// Package payment talks to the payment processor and handles its webhooks.
package payment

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

// ErrPermanent marks a 4xx (other than 429) answer: retrying will not help.
var ErrPermanent = errors.New("permanent provider error")

type Client struct {
	baseURL string
	c       *egress.Client
}

func NewClient(baseURL string, c *egress.Client) *Client {
	return &Client{baseURL: baseURL, c: c}
}

func (c *Client) CreatePayment(ctx context.Context, orderID string, amount int64, currency string) (paymentID, checkoutURL string, err error) {
	var resp struct {
		PaymentID   string `json:"payment_id"`
		CheckoutURL string `json:"checkout_url"`
	}
	req := map[string]any{"order_id": orderID, "amount": amount, "currency": currency}
	if err := c.post(ctx, "/payments", "order:"+orderID+":payment", req, &resp); err != nil {
		return "", "", err
	}
	if resp.PaymentID == "" {
		return "", "", errors.New("processor returned no payment_id")
	}
	return resp.PaymentID, resp.CheckoutURL, nil
}

func (c *Client) Refund(ctx context.Context, orderID, paymentID string) error {
	return c.post(ctx, "/refunds", "order:"+orderID+":refund", map[string]string{"payment_id": paymentID}, nil)
}

// post sends body as JSON and decodes a 2xx answer into out (if non-nil).
func (c *Client) post(ctx context.Context, path, key string, body, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := c.c.Do(req)
	if err != nil {
		return fmt.Errorf("POST %s: %w", path, err)
	}
	defer resp.Body.Close()
	switch s := resp.StatusCode; {
	case s/100 == 2:
		if out == nil {
			return nil
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out); err != nil {
			return fmt.Errorf("POST %s: decode: %w", path, err)
		}
		return nil
	case s/100 == 4 && s != http.StatusTooManyRequests:
		return fmt.Errorf("POST %s: status %d: %w", path, s, ErrPermanent)
	default:
		return fmt.Errorf("POST %s: status %d", path, s)
	}
}
