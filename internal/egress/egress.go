// Package egress is the gateway for every outgoing call to an external
// provider: per-attempt timeouts, retries, circuit breaker, rate limit and
// one log line per attempt (no bodies, no headers).
package egress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/sony/gobreaker/v2"
	"golang.org/x/time/rate"
)

var ErrCircuitOpen = errors.New("circuit open")

// errServerStatus marks a 5xx response as a breaker failure; Do never returns it.
var errServerStatus = errors.New("server error status")

type Config struct {
	Provider        string
	Timeout         time.Duration
	MaxRetries      int // retries after the first attempt
	BaseBackoff     time.Duration
	RPS             float64
	Burst           int
	BreakerFailures uint32
	BreakerOpen     time.Duration
}

func Defaults(provider string) Config {
	return Config{
		Provider:        provider,
		Timeout:         3 * time.Second,
		MaxRetries:      3,
		BaseBackoff:     200 * time.Millisecond,
		RPS:             20,
		Burst:           5,
		BreakerFailures: 5,
		BreakerOpen:     15 * time.Second,
	}
}

type Client struct {
	cfg     Config
	log     *slog.Logger
	http    *http.Client
	limiter *rate.Limiter
	breaker *gobreaker.CircuitBreaker[*http.Response]
}

func New(cfg Config, logger *slog.Logger) *Client {
	return &Client{
		cfg:     cfg,
		log:     logger,
		http:    &http.Client{},
		limiter: rate.NewLimiter(rate.Limit(cfg.RPS), cfg.Burst),
		breaker: gobreaker.NewCircuitBreaker[*http.Response](gobreaker.Settings{
			Name:        cfg.Provider,
			MaxRequests: 1,
			Timeout:     cfg.BreakerOpen,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= cfg.BreakerFailures },
			// The caller giving up says nothing about the provider's health.
			IsExcluded: func(err error) bool { return errors.Is(err, context.Canceled) },
		}),
	}
}

// Do sends req with retries. Exhausted retries on a retryable status return
// the last response with nil error; on a network error/timeout, that error.
// The caller must close the returned body.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	maxRetries := 0
	if retryable(req) {
		maxRetries = c.cfg.MaxRetries
	}
	for attempt := 0; ; attempt++ {
		if err := c.limiter.Wait(ctx); err != nil {
			return nil, err
		}
		resp, err := c.attempt(req, attempt)
		if errors.Is(err, ErrCircuitOpen) || ctx.Err() != nil {
			if resp != nil {
				discard(resp)
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}
		if (err == nil && !retryStatus(resp.StatusCode)) || attempt >= maxRetries {
			return resp, err
		}
		wait := c.backoff(attempt, resp)
		if resp != nil {
			discard(resp)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

// attempt sends one try through the breaker. The per-attempt context is
// cancelled when the returned body is closed, or immediately on error.
func (c *Client) attempt(req *http.Request, attempt int) (*http.Response, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(req.Context(), c.cfg.Timeout)
	resp, err := c.breaker.Execute(func() (*http.Response, error) {
		r := req.Clone(ctx)
		if attempt > 0 && req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return nil, err
			}
			r.Body = body
		}
		resp, err := c.http.Do(r)
		// url.Error embeds the full URL; drop the query so tokens never reach logs or callers.
		var ue *url.Error
		if errors.As(err, &ue) {
			u := *req.URL
			u.RawQuery, u.Fragment, u.User = "", "", nil
			ue.URL = u.String()
		}
		if err == nil && resp.StatusCode >= 500 {
			return resp, errServerStatus
		}
		return resp, err
	})
	if errors.Is(err, errServerStatus) {
		err = nil
	}
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		err = ErrCircuitOpen
	}

	status, errMsg := 0, ""
	if resp != nil {
		status = resp.StatusCode
	}
	if err != nil {
		errMsg = err.Error()
	}
	c.log.Info("egress request",
		"provider", c.cfg.Provider,
		"method", req.Method,
		"host", req.URL.Host,
		"path", req.URL.Path,
		"status", status,
		"attempt", attempt+1,
		"duration_ms", time.Since(start).Milliseconds(),
		"error", errMsg,
	)

	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = &cancelBody{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

// backoff honours Retry-After (seconds, ≤10s) on 429/503, else full jitter
// in [0, BaseBackoff*2^attempt).
func (c *Client) backoff(attempt int, resp *http.Response) time.Duration {
	if resp != nil && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable) {
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s >= 0 && s <= 10 {
			return time.Duration(s) * time.Second
		}
	}
	limit := c.cfg.BaseBackoff << attempt
	if limit <= 0 {
		return 0
	}
	return rand.N(limit)
}

// retryable: idempotent method or Idempotency-Key, and the body can be replayed.
func retryable(req *http.Request) bool {
	if req.Body != nil && req.Body != http.NoBody && req.GetBody == nil {
		return false
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete:
		return true
	}
	return req.Header.Get("Idempotency-Key") != ""
}

func retryStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func discard(resp *http.Response) {
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
}

type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}
