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
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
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

	provider metric.MeasurementOption
	requests metric.Int64Counter
	duration metric.Float64Histogram
}

func New(cfg Config, logger *slog.Logger) *Client {
	// Instruments come from the global provider at construction, so a
	// telemetry.Setup that runs earlier is honoured.
	meter := otel.Meter("github.com/zalfyputra/topup-engine/internal/egress")
	requests, _ := meter.Int64Counter("egress_requests_total")
	duration, _ := meter.Float64Histogram("egress_request_duration_seconds", metric.WithUnit("s"))
	circuit, _ := meter.Int64Gauge("egress_circuit_state", metric.WithDescription("0 closed, 1 half-open, 2 open"))
	provider := metric.WithAttributeSet(attribute.NewSet(attribute.String("provider", cfg.Provider)))
	circuit.Record(context.Background(), 0, provider)

	return &Client{
		cfg:      cfg,
		log:      logger,
		provider: provider,
		requests: requests,
		duration: duration,
		// Only spans and propagation; HTTP metrics would add series beyond the egress_* set.
		http:    &http.Client{Transport: otelhttp.NewTransport(redactSpanURL{http.DefaultTransport}, otelhttp.WithMeterProvider(noop.NewMeterProvider()))},
		limiter: rate.NewLimiter(rate.Limit(cfg.RPS), cfg.Burst),
		breaker: gobreaker.NewCircuitBreaker[*http.Response](gobreaker.Settings{
			Name:        cfg.Provider,
			MaxRequests: 1,
			Timeout:     cfg.BreakerOpen,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= cfg.BreakerFailures },
			// The caller giving up says nothing about the provider's health.
			IsExcluded: func(err error) bool { return errors.Is(err, context.Canceled) },
			// gobreaker.State values are 0 closed, 1 half-open, 2 open.
			OnStateChange: func(_ string, _, to gobreaker.State) {
				circuit.Record(context.Background(), int64(to), provider)
			},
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
			ue.URL = redactedURL(req.URL)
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

	status, errMsg, label := 0, "", "error"
	if resp != nil {
		status = resp.StatusCode
		label = strconv.Itoa(status)
	}
	if err != nil {
		errMsg = err.Error()
	}
	if errors.Is(err, ErrCircuitOpen) {
		label = "circuit_open"
	}
	elapsed := time.Since(start)
	c.requests.Add(ctx, 1, c.provider, metric.WithAttributes(attribute.String("status", label)))
	c.duration.Record(ctx, elapsed.Seconds(), c.provider)
	c.log.InfoContext(ctx, "egress request",
		"provider", c.cfg.Provider,
		"method", req.Method,
		"host", req.URL.Host,
		"path", req.URL.Path,
		"status", status,
		"attempt", attempt+1,
		"duration_ms", elapsed.Milliseconds(),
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

// redactedURL drops query, fragment and userinfo so tokens never reach logs, callers or spans.
func redactedURL(u *url.URL) string {
	c := *u
	c.RawQuery, c.Fragment, c.User = "", "", nil
	return c.String()
}

// redactSpanURL runs inside otelhttp's span and overwrites its url.full,
// which otelhttp records with the query string.
type redactSpanURL struct{ next http.RoundTripper }

func (t redactSpanURL) RoundTrip(r *http.Request) (*http.Response, error) {
	trace.SpanFromContext(r.Context()).SetAttributes(semconv.URLFull(redactedURL(r.URL)))
	return t.next.RoundTrip(r)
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
