package telemetry_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/zalfyputra/topup-engine/internal/telemetry"
)

func TestSetupWithoutEndpointsWorks(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_LOGS_ENDPOINT", "")
	shutdown, metrics, logger, err := telemetry.Setup(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown(context.Background())
	if logger == nil {
		t.Fatal("nil logger")
	}
	// The exporter emits nothing for an empty registry, so record one sample.
	c, err := otel.Meter("test").Int64Counter("setup_test_total")
	if err != nil {
		t.Fatal(err)
	}
	c.Add(context.Background(), 1)
	rec := httptest.NewRecorder()
	metrics.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "# HELP") {
		t.Fatalf("metrics: %d %q", rec.Code, rec.Body.String())
	}
}

func TestLogLinesCarryTraceID(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	shutdown, _, logger, err := telemetry.Setup(context.Background(), "test")
	os.Stdout = stdout
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown(context.Background())

	ctx, span := otel.Tracer("test").Start(context.Background(), "op")
	logger.InfoContext(ctx, "with span")
	span.End()
	logger.Info("without span")
	w.Close()
	out, _ := io.ReadAll(r)

	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines: %q", out)
	}
	var withSpan, without map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &withSpan); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &without); err != nil {
		t.Fatal(err)
	}
	if withSpan["trace_id"] != span.SpanContext().TraceID().String() || withSpan["span_id"] != span.SpanContext().SpanID().String() {
		t.Fatalf("with span: %v", withSpan)
	}
	if _, ok := without["trace_id"]; ok {
		t.Fatalf("without span: %v", without)
	}
}

func TestServerSpansOmitQueryString(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	h := otelhttp.NewHandler(telemetry.RedactQuery(http.NotFoundHandler()), "test")
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/orders?token=qsecret", nil))
	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d", len(spans))
	}
	for _, a := range spans[0].Attributes {
		if strings.Contains(a.Value.Emit(), "qsecret") {
			t.Errorf("attribute %s leaks query: %s", a.Key, a.Value.Emit())
		}
	}
}
