package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// NewLogger returns a structured JSON slog.Logger configured with the given level and service name.
func NewLogger(serviceName, level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: lvl,
	})
	return slog.New(handler).With("service", serviceName)
}

// InitTracer initializes the global OpenTelemetry TracerProvider and W3C TraceContext propagator.
// If otlpEndpoint is empty, a no-op tracer provider is installed so local/unit runs work cleanly.
func InitTracer(ctx context.Context, serviceName, otlpEndpoint string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	otlpEndpoint = strings.TrimSpace(otlpEndpoint)
	if otlpEndpoint == "" {
		tp := sdktrace.NewTracerProvider()
		otel.SetTracerProvider(tp)
		return tp.Shutdown, nil
	}

	// Accept either host:port or http(s)://host:port
	endpoint := strings.TrimPrefix(otlpEndpoint, "http://")
	endpoint = strings.TrimPrefix(endpoint, "https://")
	endpoint = strings.TrimRight(endpoint, "/")

	exporter, err := otlptracegrpc.New(
		ctx,
		otlptracegrpc.WithEndpoint(endpoint),
		otlptracegrpc.WithInsecure(),
		otlptracegrpc.WithTimeout(5*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create otlp grpc exporter: %w", err)
	}

	res, err := resource.New(
		ctx,
		resource.WithAttributes(
			semconv.ServiceNameKey.String(serviceName),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("create otel resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// Tracer returns a named OpenTelemetry tracer from the global provider.
func Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}

// InjectTraceparent extracts the W3C traceparent header value from ctx.
func InjectTraceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// ExtractTraceparent returns a child context carrying the W3C traceparent context, if valid.
func ExtractTraceparent(ctx context.Context, traceparent string) context.Context {
	traceparent = strings.TrimSpace(traceparent)
	if traceparent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceparent}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// Metrics holds all EventRelay Prometheus metrics registered on a dedicated Registry.
type Metrics struct {
	Registry *prometheus.Registry

	EventsIngestedTotal   *prometheus.CounterVec
	IngestDurationSeconds *prometheus.HistogramVec
	RateLimitTotal        *prometheus.CounterVec
	OutboxPublishedTotal  prometheus.Counter
	OutboxErrorsTotal     prometheus.Counter
	OutboxLagGauge        prometheus.Gauge
	KafkaConsumedTotal    *prometheus.CounterVec
	DeliveriesTotal       *prometheus.CounterVec
	DeliveryLatencySec    *prometheus.HistogramVec
	DeliveryRetriesTotal  prometheus.Counter
	DLQTotal              prometheus.Gauge
	DLQAddedTotal         prometheus.Counter
	DLQReplayedTotal      prometheus.Counter
	ActiveInFlightGauge   prometheus.Gauge
	WebSocketClientsGauge prometheus.Gauge
	CacheLookupsTotal     *prometheus.CounterVec
}

// NewMetrics constructs and registers all EventRelay Prometheus metrics.
func NewMetrics(service string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	constLabels := prometheus.Labels{"service": service}

	m := &Metrics{
		Registry: reg,
		EventsIngestedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "eventrelay_events_ingested_total",
			Help:        "Total number of events ingested via the API.",
			ConstLabels: constLabels,
		}, []string{"result"}), // created | replayed | conflict | error
		IngestDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "eventrelay_ingest_duration_seconds",
			Help:        "Latency of POST /events requests in seconds.",
			ConstLabels: constLabels,
			Buckets:     []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
		}, []string{"status"}),
		RateLimitTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "eventrelay_rate_limit_total",
			Help:        "Total rate limit checks by decision.",
			ConstLabels: constLabels,
		}, []string{"decision"}), // allowed | denied
		OutboxPublishedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "eventrelay_outbox_published_total",
			Help:        "Total outbox rows successfully published to Kafka.",
			ConstLabels: constLabels,
		}),
		OutboxErrorsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "eventrelay_outbox_errors_total",
			Help:        "Total errors publishing outbox rows to Kafka.",
			ConstLabels: constLabels,
		}),
		OutboxLagGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "eventrelay_outbox_lag",
			Help:        "Current number of unpublished outbox rows.",
			ConstLabels: constLabels,
		}),
		KafkaConsumedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "eventrelay_kafka_consumed_total",
			Help:        "Total Kafka messages consumed by outcome.",
			ConstLabels: constLabels,
		}, []string{"outcome"}), // ok | error
		DeliveriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "eventrelay_deliveries_total",
			Help:        "Total webhook delivery attempts by status and HTTP status code.",
			ConstLabels: constLabels,
		}, []string{"status", "code"}), // status: delivered | retry | dead | error
		DeliveryLatencySec: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "eventrelay_delivery_latency_seconds",
			Help:        "Webhook HTTP delivery latency in seconds.",
			ConstLabels: constLabels,
			Buckets:     []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"outcome"}),
		DeliveryRetriesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "eventrelay_delivery_retries_total",
			Help:        "Total webhook delivery retries scheduled.",
			ConstLabels: constLabels,
		}),
		DLQTotal: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "eventrelay_dlq_count",
			Help:        "Current number of unreplayed entries in the dead-letter queue.",
			ConstLabels: constLabels,
		}),
		DLQAddedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "eventrelay_dlq_added_total",
			Help:        "Total deliveries moved to the dead-letter queue.",
			ConstLabels: constLabels,
		}),
		DLQReplayedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "eventrelay_dlq_replayed_total",
			Help:        "Total dead-letter entries replayed.",
			ConstLabels: constLabels,
		}),
		ActiveInFlightGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "eventrelay_active_inflight_deliveries",
			Help:        "Current number of in-flight webhook deliveries.",
			ConstLabels: constLabels,
		}),
		WebSocketClientsGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "eventrelay_websocket_clients",
			Help:        "Current number of connected WebSocket clients.",
			ConstLabels: constLabels,
		}),
		CacheLookupsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "eventrelay_subscriber_cache_lookups_total",
			Help:        "Subscriber config cache lookups by result.",
			ConstLabels: constLabels,
		}, []string{"result"}), // hit | miss | bypass
	}

	reg.MustRegister(
		m.EventsIngestedTotal,
		m.IngestDurationSeconds,
		m.RateLimitTotal,
		m.OutboxPublishedTotal,
		m.OutboxErrorsTotal,
		m.OutboxLagGauge,
		m.KafkaConsumedTotal,
		m.DeliveriesTotal,
		m.DeliveryLatencySec,
		m.DeliveryRetriesTotal,
		m.DLQTotal,
		m.DLQAddedTotal,
		m.DLQReplayedTotal,
		m.ActiveInFlightGauge,
		m.WebSocketClientsGauge,
		m.CacheLookupsTotal,
	)

	return m
}
