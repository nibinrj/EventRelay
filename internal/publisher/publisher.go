package publisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"eventrelay/internal/config"
	"eventrelay/internal/db"
	"eventrelay/internal/telemetry"
)

// OutboxStore defines the PostgreSQL operations needed by the outbox publisher.
type OutboxStore interface {
	ClaimOutboxBatch(ctx context.Context, lockerID string, batchSize int, staleLease time.Duration) ([]db.OutboxRow, error)
	MarkOutboxPublished(ctx context.Context, outboxID uuid.UUID) error
	MarkOutboxRetry(ctx context.Context, outboxID uuid.UUID, lockerID string) error
	CountOutboxLag(ctx context.Context) (int64, error)
	CountUnreplayedDLQ(ctx context.Context) (int64, error)
	Ping(ctx context.Context) error
}

// EventProducer defines the Kafka producer operations needed by the outbox publisher.
type EventProducer interface {
	PublishEvent(ctx context.Context, topic, eventID string, value []byte, traceparent string) error
	Ping(ctx context.Context) error
}

// Publisher polls the PostgreSQL transactional outbox and publishes events to Kafka
// keyed strictly by event_id.
type Publisher struct {
	cfg      config.PublisherConfig
	store    OutboxStore
	producer EventProducer
	logger   *slog.Logger
	metrics  *telemetry.Metrics
	tracer   trace.Tracer

	lagInterval time.Duration
}

// New constructs a new Publisher.
func New(cfg config.PublisherConfig, store OutboxStore, producer EventProducer, logger *slog.Logger, metrics *telemetry.Metrics) *Publisher {
	if logger == nil {
		logger = slog.Default()
	}
	if metrics == nil {
		metrics = telemetry.NewMetrics(cfg.ServiceName)
	}
	return &Publisher{
		cfg:         cfg,
		store:       store,
		producer:    producer,
		logger:      logger,
		metrics:     metrics,
		tracer:      telemetry.Tracer("eventrelay/publisher"),
		lagInterval: 5 * time.Second,
	}
}

// Handler returns the HTTP handler exposing /healthz and /metrics.
func (p *Publisher) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", p.handleHealthz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(p.metrics.Registry, promhttp.HandlerOpts{}))
	return mux
}

func (p *Publisher) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	dbErr := p.store.Ping(ctx)
	kafkaErr := p.producer.Ping(ctx)

	w.Header().Set("Content-Type", "application/json")
	if dbErr != nil || kafkaErr != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		resp := map[string]string{"status": "unhealthy"}
		if dbErr != nil {
			resp["database"] = dbErr.Error()
		}
		if kafkaErr != nil {
			resp["kafka"] = kafkaErr.Error()
		}
		_ = json.NewEncoder(w).Encode(resp)
		return
	}

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// Run starts the outbox polling and lag-reporting loops and blocks until ctx is canceled.
// Any batch currently being published is finished cleanly using ShutdownTimeout before returning.
func (p *Publisher) Run(ctx context.Context) error {
	var wg sync.WaitGroup

	// Initial lag reading (best effort).
	p.refreshLag(ctx)

	wg.Add(1)
	go func() {
		defer wg.Done()
		p.runLagReporter(ctx)
	}()

	pollInterval := p.cfg.OutboxPollInterval
	if pollInterval <= 0 {
		pollInterval = config.DefaultOutboxPollInterval
	}
	timer := time.NewTimer(0)
	defer timer.Stop()

	p.logger.Info("outbox publisher started",
		"instance_id", p.cfg.InstanceID,
		"topic", p.cfg.KafkaTopic,
		"poll_interval", pollInterval.String(),
		"batch_size", p.cfg.OutboxBatchSize,
		"lease_ttl", p.cfg.LeaseTTL.String(),
	)

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("outbox publisher shutting down")
			wg.Wait()
			return nil
		case <-timer.C:
			claimed, err := p.ProcessOnce(ctx)
			if err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
				p.logger.Error("outbox poll failed", "error", err)
			}
			// If a full batch was claimed, poll again immediately to drain backlog quickly.
			if ctx.Err() == nil {
				next := pollInterval
				if claimed >= p.cfg.OutboxBatchSize {
					next = 10 * time.Millisecond
				}
				timer.Reset(next)
			}
		}
	}
}

// ProcessOnce claims a single batch of outbox rows and publishes them to Kafka.
// Returns the number of rows claimed. Once a batch is claimed, it finishes processing
// even if ctx is canceled mid-batch (within ShutdownTimeout).
func (p *Publisher) ProcessOnce(ctx context.Context) (int, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	rows, err := p.store.ClaimOutboxBatch(ctx, p.cfg.InstanceID, p.cfg.OutboxBatchSize, p.cfg.LeaseTTL)
	if err != nil {
		return 0, fmt.Errorf("claim outbox batch: %w", err)
	}
	if len(rows) == 0 {
		return 0, nil
	}

	shutdownTimeout := p.cfg.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = 15 * time.Second
	}
	batchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()

	for _, row := range rows {
		p.publishRow(batchCtx, row)
	}
	return len(rows), nil
}

func (p *Publisher) publishRow(ctx context.Context, row db.OutboxRow) {
	spanCtx := telemetry.ExtractTraceparent(ctx, row.Traceparent)
	spanCtx, span := p.tracer.Start(spanCtx, "outbox.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("event.id", row.EventID.String()),
			attribute.String("outbox.id", row.ID.String()),
			attribute.String("tenant.id", row.TenantID),
			attribute.String("messaging.destination.name", row.Topic),
			attribute.Int("outbox.attempt", row.Attempts),
		),
	)
	defer span.End()

	topic := row.Topic
	if topic == "" {
		topic = p.cfg.KafkaTopic
	}
	traceparent := telemetry.InjectTraceparent(spanCtx)
	if traceparent == "" {
		traceparent = row.Traceparent
	}

	// Partition key is ALWAYS event_id.
	if err := p.producer.PublishEvent(spanCtx, topic, row.EventID.String(), row.Payload, traceparent); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		p.metrics.OutboxErrorsTotal.Inc()
		p.logger.Error("failed to publish outbox row to kafka",
			"outbox_id", row.ID.String(),
			"event_id", row.EventID.String(),
			"topic", topic,
			"attempt", row.Attempts,
			"error", err,
		)
		if retryErr := p.store.MarkOutboxRetry(ctx, row.ID, p.cfg.InstanceID); retryErr != nil {
			if errors.Is(retryErr, db.ErrNotFound) {
				p.logger.Warn("outbox lease lost before marking retry",
					"outbox_id", row.ID.String(),
					"instance_id", p.cfg.InstanceID,
				)
			} else {
				p.logger.Error("failed to mark outbox row for retry",
					"outbox_id", row.ID.String(),
					"error", retryErr,
				)
			}
		}
		return
	}

	if err := p.store.MarkOutboxPublished(ctx, row.ID); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		p.metrics.OutboxErrorsTotal.Inc()
		p.logger.Error("failed to mark outbox row published",
			"outbox_id", row.ID.String(),
			"event_id", row.EventID.String(),
			"error", err,
		)
		return
	}

	p.metrics.OutboxPublishedTotal.Inc()
	span.SetStatus(codes.Ok, "")
}

func (p *Publisher) runLagReporter(ctx context.Context) {
	interval := p.lagInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.refreshLag(ctx)
		}
	}
}

func (p *Publisher) refreshLag(ctx context.Context) {
	queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	lag, err := p.store.CountOutboxLag(queryCtx)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("failed to query outbox lag", "error", err)
		}
	} else {
		p.metrics.OutboxLagGauge.Set(float64(lag))
	}

	dlqCount, err := p.store.CountUnreplayedDLQ(queryCtx)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("failed to query unreplayed DLQ count", "error", err)
		}
	} else {
		p.metrics.DLQTotal.Set(float64(dlqCount))
	}
}
