package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"eventrelay/internal/config"
	"eventrelay/internal/crypto"
	"eventrelay/internal/db"
	"eventrelay/internal/kafka"
	"eventrelay/internal/redisx"
	"eventrelay/internal/telemetry"
	"eventrelay/internal/webhook"
)

const (
	defaultDeferDelay = 250 * time.Millisecond
	reasonMaxAttempts = "max_attempts_exceeded"
	reasonPermanent   = "permanent_4xx"
	reasonInactive    = "subscriber_inactive"
	reasonDecryptFail = "secret_decrypt_failed"
)

// WorkerStore defines the PostgreSQL operations used by the worker loops.
type WorkerStore interface {
	ListActiveSubscribers(ctx context.Context, tenantID string) ([]db.Subscriber, error)
	MaterializeDeliveries(ctx context.Context, eventID uuid.UUID, tenantID string, subscriberIDs []uuid.UUID, maxAttempts int) (int64, error)
	ClaimDueDeliveries(ctx context.Context, leaseOwner string, batchSize int, leaseTTL time.Duration) ([]db.ClaimedDelivery, error)
	MarkDeliverySucceeded(ctx context.Context, deliveryID uuid.UUID, attemptCount, statusCode int) error
	ScheduleDeliveryRetry(ctx context.Context, deliveryID uuid.UUID, leaseOwner string, attemptCount int, delay time.Duration, statusCode *int, lastErr string) error
	DeferDelivery(ctx context.Context, deliveryID uuid.UUID, leaseOwner string, delay time.Duration) error
	MarkDeliveryDead(ctx context.Context, d db.Delivery, attemptCount int, reason string, statusCode *int, lastErr string) error
	RecordDeliveryAttempt(ctx context.Context, attempt db.DeliveryAttempt) error
	Ping(ctx context.Context) error
}

// WorkerCache defines the Redis operations used by the worker loops.
type WorkerCache interface {
	GetCachedSubscribers(ctx context.Context, tenantID string) ([]db.Subscriber, bool, error)
	SetCachedSubscribers(ctx context.Context, tenantID string, subs []db.Subscriber, ttl time.Duration) error
	AcquireInFlight(ctx context.Context, subscriberID, deliveryID string, cap int, lease time.Duration) (bool, error)
	ReleaseInFlight(ctx context.Context, subscriberID, deliveryID string) error
	PublishStatus(ctx context.Context, ev redisx.StatusEvent) error
	Ping(ctx context.Context) error
}

// WebhookDeliverer sends outbound signed webhook HTTP requests.
type WebhookDeliverer interface {
	Deliver(ctx context.Context, req webhook.DeliveryRequest) webhook.DeliveryResult
}

// EventConsumer consumes EventEnvelopes from Kafka with manual offset commits.
type EventConsumer interface {
	Run(ctx context.Context, handler kafka.MessageHandler) error
	Ping(ctx context.Context) error
}

// Worker runs two concurrent loops:
//   - Loop A: Kafka consumer / delivery materializer
//   - Loop B: Bounded PostgreSQL-backed webhook delivery pool
type Worker struct {
	cfg       config.WorkerConfig
	store     WorkerStore
	cache     WorkerCache
	consumer  EventConsumer
	deliverer WebhookDeliverer
	encryptor *crypto.Encryptor
	logger    *slog.Logger
	metrics   *telemetry.Metrics
	tracer    trace.Tracer
}

// New constructs a Worker instance.
func New(
	cfg config.WorkerConfig,
	store WorkerStore,
	cache WorkerCache,
	consumer EventConsumer,
	deliverer WebhookDeliverer,
	encryptor *crypto.Encryptor,
	logger *slog.Logger,
	metrics *telemetry.Metrics,
) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	if metrics == nil {
		metrics = telemetry.NewMetrics(cfg.ServiceName)
	}
	return &Worker{
		cfg:       cfg,
		store:     store,
		cache:     cache,
		consumer:  consumer,
		deliverer: deliverer,
		encryptor: encryptor,
		logger:    logger,
		metrics:   metrics,
		tracer:    telemetry.Tracer("eventrelay/worker"),
	}
}

// Handler returns the HTTP handler exposing /healthz and /metrics.
func (w *Worker) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", w.handleHealthz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(w.metrics.Registry, promhttp.HandlerOpts{}))
	return mux
}

func (w *Worker) handleHealthz(rw http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	dbErr := w.store.Ping(ctx)
	redisErr := w.cache.Ping(ctx)
	kafkaErr := w.consumer.Ping(ctx)

	rw.Header().Set("Content-Type", "application/json")
	if dbErr != nil || redisErr != nil || kafkaErr != nil {
		rw.WriteHeader(http.StatusServiceUnavailable)
		resp := map[string]string{"status": "unhealthy"}
		if dbErr != nil {
			resp["database"] = dbErr.Error()
		}
		if redisErr != nil {
			resp["redis"] = redisErr.Error()
		}
		if kafkaErr != nil {
			resp["kafka"] = kafkaErr.Error()
		}
		_ = json.NewEncoder(rw).Encode(resp)
		return
	}

	rw.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(rw).Encode(map[string]string{"status": "ok"})
}

// Run starts Loop A (Kafka consumer/materializer) and Loop B (delivery worker pool)
// and blocks until ctx is canceled and all in-flight deliveries finish draining.
func (w *Worker) Run(ctx context.Context) error {
	concurrency := w.cfg.WorkerConcurrency
	if concurrency <= 0 {
		concurrency = config.DefaultWorkerConcurrency
	}
	workCh := make(chan db.ClaimedDelivery, concurrency*2)

	var wg sync.WaitGroup

	// Loop A: Kafka consumer / materializer.
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.runConsumerLoop(ctx)
	}()

	// Loop B worker pool.
	shutdownTimeout := w.cfg.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = 15 * time.Second
	}
	var poolWG sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		poolWG.Add(1)
		go func() {
			defer poolWG.Done()
			for cd := range workCh {
				// Use a non-canceled drain context bounded by ShutdownTimeout so in-flight
				// attempts finishing during shutdown still commit DB state and release Redis locks.
				jobCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
				w.ProcessDelivery(jobCtx, cd)
				cancel()
			}
		}()
	}

	// Loop B poller feeding workCh.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(workCh)
		w.runDeliveryPoller(ctx, workCh)
	}()

	w.logger.Info("worker started",
		"instance_id", w.cfg.InstanceID,
		"topic", w.cfg.KafkaTopic,
		"consumer_group", w.cfg.ConsumerGroup,
		"concurrency", concurrency,
		"poll_interval", w.cfg.DeliveryPollInterval.String(),
		"batch_size", w.cfg.DeliveryBatchSize,
		"lease_ttl", w.cfg.LeaseTTL.String(),
		"subscriber_cache_enabled", w.cfg.SubscriberCacheEnabled,
		"subscriber_inflight_cap", w.cfg.SubscriberInFlightCap,
	)

	<-ctx.Done()
	w.logger.Info("worker shutdown initiated, draining in-flight deliveries")

	wg.Wait()
	poolWG.Wait()
	w.logger.Info("worker drained cleanly")
	return nil
}

func (w *Worker) runConsumerLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		err := w.consumer.Run(ctx, w.HandleEvent)
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return
		}
		w.logger.Error("kafka consumer loop error, restarting", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// HandleEvent processes a single Kafka EventEnvelope: loads active subscribers (with optional
// encrypted Redis cache), matches event_patterns, idempotently materializes deliveries, and
// publishes pending StatusEvents best-effort.
func (w *Worker) HandleEvent(ctx context.Context, env kafka.EventEnvelope, traceparent string) error {
	if traceparent == "" {
		traceparent = env.Traceparent
	}
	spanCtx := telemetry.ExtractTraceparent(ctx, traceparent)
	spanCtx, span := w.tracer.Start(spanCtx, "kafka.consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("event.id", env.EventID),
			attribute.String("tenant.id", env.TenantID),
			attribute.String("event.type", env.EventType),
			attribute.String("messaging.destination.name", w.cfg.KafkaTopic),
		),
	)
	defer span.End()

	eventID, err := uuid.Parse(env.EventID)
	if err != nil {
		w.metrics.KafkaConsumedTotal.WithLabelValues("error").Inc()
		span.RecordError(err)
		span.SetStatus(codes.Error, "invalid event_id")
		// Invalid UUID cannot succeed on retry; log and return nil to avoid poison-pill stall.
		w.logger.Error("skipping kafka event with invalid event_id", "event_id", env.EventID, "error", err)
		return nil
	}

	subs, err := w.loadActiveSubscribers(spanCtx, env.TenantID)
	if err != nil {
		w.metrics.KafkaConsumedTotal.WithLabelValues("error").Inc()
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("load active subscribers for tenant %s: %w", env.TenantID, err)
	}

	matched := make([]uuid.UUID, 0, len(subs))
	for _, sub := range subs {
		if !sub.Active {
			continue
		}
		if webhook.MatchAnyPattern(sub.EventPatterns, env.EventType) {
			matched = append(matched, sub.ID)
		}
	}

	if len(matched) > 0 {
		created, err := w.store.MaterializeDeliveries(spanCtx, eventID, env.TenantID, matched, w.cfg.MaxAttempts)
		if err != nil {
			w.metrics.KafkaConsumedTotal.WithLabelValues("error").Inc()
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return fmt.Errorf("materialize deliveries for event %s: %w", eventID, err)
		}
		span.SetAttributes(
			attribute.Int("subscribers.matched", len(matched)),
			attribute.Int64("deliveries.created", created),
		)
		if created > 0 {
			for _, subID := range matched {
				w.publishStatusBestEffort(spanCtx, redisx.StatusEvent{
					Type:         "delivery_pending",
					TenantID:     env.TenantID,
					EventID:      eventID.String(),
					SubscriberID: subID.String(),
					Status:       db.DeliveryStatusPending,
					Timestamp:    time.Now().UTC(),
				})
			}
		}
	}

	w.metrics.KafkaConsumedTotal.WithLabelValues("ok").Inc()
	span.SetStatus(codes.Ok, "")
	return nil
}

func (w *Worker) loadActiveSubscribers(ctx context.Context, tenantID string) ([]db.Subscriber, error) {
	if !w.cfg.SubscriberCacheEnabled {
		w.metrics.CacheLookupsTotal.WithLabelValues("bypass").Inc()
		return w.store.ListActiveSubscribers(ctx, tenantID)
	}

	cached, hit, err := w.cache.GetCachedSubscribers(ctx, tenantID)
	if err != nil {
		w.logger.Warn("subscriber cache lookup failed, falling back to postgres", "tenant_id", tenantID, "error", err)
	} else if hit {
		w.metrics.CacheLookupsTotal.WithLabelValues("hit").Inc()
		return cached, nil
	}

	w.metrics.CacheLookupsTotal.WithLabelValues("miss").Inc()
	subs, err := w.store.ListActiveSubscribers(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	// Store encrypted secret blobs only.
	if setErr := w.cache.SetCachedSubscribers(ctx, tenantID, subs, w.cfg.SubscriberCacheTTL); setErr != nil {
		w.logger.Warn("failed to populate subscriber cache", "tenant_id", tenantID, "error", setErr)
	}
	return subs, nil
}

func (w *Worker) runDeliveryPoller(ctx context.Context, workCh chan<- db.ClaimedDelivery) {
	pollInterval := w.cfg.DeliveryPollInterval
	if pollInterval <= 0 {
		pollInterval = config.DefaultDeliveryPollInterval
	}
	batchSize := w.cfg.DeliveryBatchSize
	if batchSize <= 0 {
		batchSize = config.DefaultDeliveryBatchSize
	}

	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			// Respect channel backpressure so we don't hold long DB leases while queued in memory.
			available := cap(workCh) - len(workCh)
			if available <= 0 {
				timer.Reset(25 * time.Millisecond)
				continue
			}
			claimLimit := batchSize
			if claimLimit > available {
				claimLimit = available
			}

			claimed, err := w.store.ClaimDueDeliveries(ctx, w.cfg.InstanceID, claimLimit, w.cfg.LeaseTTL)
			if err != nil {
				if ctx.Err() == nil {
					w.logger.Error("failed to claim due deliveries", "error", err)
				}
				timer.Reset(pollInterval)
				continue
			}

			for i, cd := range claimed {
				select {
				case workCh <- cd:
				case <-ctx.Done():
					// Release any unclaimed-by-worker rows back to pending so another replica picks them up right away.
					releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					for _, rem := range claimed[i:] {
						_ = w.store.DeferDelivery(releaseCtx, rem.Delivery.ID, w.cfg.InstanceID, 50*time.Millisecond)
					}
					cancel()
					return
				}
			}

			next := pollInterval
			if len(claimed) >= claimLimit {
				next = 10 * time.Millisecond
			}
			timer.Reset(next)
		}
	}
}

// ProcessDelivery executes a single leased delivery: enforces per-subscriber Redis in-flight
// cap, decrypts secrets in memory, sends the signed HTTP webhook, records attempt metrics,
// updates PostgreSQL state, and publishes a live StatusEvent.
func (w *Worker) ProcessDelivery(ctx context.Context, cd db.ClaimedDelivery) {
	if !cd.SubscriberActive {
		w.markDead(ctx, cd.Delivery, cd.Delivery.AttemptCount, reasonInactive, nil, "subscriber is inactive", 0)
		return
	}

	effectiveCap := cd.SubscriberMaxInFlight
	if effectiveCap <= 0 {
		effectiveCap = w.cfg.SubscriberInFlightCap
	}
	if w.cfg.SubscriberInFlightCap > 0 && w.cfg.SubscriberInFlightCap < effectiveCap {
		effectiveCap = w.cfg.SubscriberInFlightCap
	}
	if effectiveCap <= 0 {
		effectiveCap = config.DefaultSubscriberInFlightCap
	}

	subID := cd.Delivery.SubscriberID.String()
	delID := cd.Delivery.ID.String()

	acquired, err := w.cache.AcquireInFlight(ctx, subID, delID, effectiveCap, w.cfg.LeaseTTL)
	if err != nil {
		w.logger.Warn("failed to acquire redis in-flight slot, deferring delivery",
			"delivery_id", delID,
			"subscriber_id", subID,
			"error", err,
		)
		if deferErr := w.store.DeferDelivery(ctx, cd.Delivery.ID, w.cfg.InstanceID, defaultDeferDelay); deferErr != nil && !errors.Is(deferErr, db.ErrNotFound) {
			w.logger.Error("failed to defer delivery", "delivery_id", delID, "error", deferErr)
		}
		return
	}
	if !acquired {
		if deferErr := w.store.DeferDelivery(ctx, cd.Delivery.ID, w.cfg.InstanceID, defaultDeferDelay); deferErr != nil && !errors.Is(deferErr, db.ErrNotFound) {
			w.logger.Error("failed to defer saturated delivery", "delivery_id", delID, "error", deferErr)
		}
		return
	}

	defer func() {
		relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if relErr := w.cache.ReleaseInFlight(relCtx, subID, delID); relErr != nil {
			w.logger.Warn("failed to release redis in-flight slot",
				"delivery_id", delID,
				"subscriber_id", subID,
				"error", relErr,
			)
		}
	}()

	w.metrics.ActiveInFlightGauge.Inc()
	defer w.metrics.ActiveInFlightGauge.Dec()

	attemptNo := cd.Delivery.AttemptCount + 1

	spanCtx := telemetry.ExtractTraceparent(ctx, cd.Traceparent)
	spanCtx, span := w.tracer.Start(spanCtx, "webhook.deliver",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("event.id", cd.Delivery.EventID.String()),
			attribute.String("delivery.id", delID),
			attribute.String("subscriber.id", subID),
			attribute.String("tenant.id", cd.Delivery.TenantID),
			attribute.Int("delivery.attempt", attemptNo),
			attribute.String("event.type", cd.EventType),
		),
	)
	defer span.End()

	// Decrypt secret(s) in memory immediately prior to signing. Never log plaintext secrets.
	currentSecret, err := w.encryptor.DecryptString(cd.SecretEncrypted)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, reasonDecryptFail)
		w.logger.Error("failed to decrypt subscriber signing secret",
			"delivery_id", delID,
			"subscriber_id", subID,
			"error", err,
		)
		w.markDead(spanCtx, cd.Delivery, attemptNo, reasonDecryptFail, nil, "failed to decrypt signing secret", 0)
		return
	}

	var prevSecret string
	var prevExpires *time.Time
	now := time.Now().UTC()
	if len(cd.PreviousSecretEncrypted) > 0 && cd.PreviousSecretExpiresAt != nil && cd.PreviousSecretExpiresAt.After(now) {
		if ps, decErr := w.encryptor.DecryptString(cd.PreviousSecretEncrypted); decErr == nil {
			prevSecret = ps
			prevExpires = cd.PreviousSecretExpiresAt
		} else {
			w.logger.Warn("failed to decrypt previous subscriber signing secret",
				"delivery_id", delID,
				"subscriber_id", subID,
				"error", decErr,
			)
		}
	}

	timeout := w.cfg.HTTPTimeout
	if cd.SubscriberTimeoutMS > 0 {
		timeout = time.Duration(cd.SubscriberTimeoutMS) * time.Millisecond
	}

	traceparent := telemetry.InjectTraceparent(spanCtx)
	if traceparent == "" {
		traceparent = cd.Traceparent
	}

	req := webhook.DeliveryRequest{
		EventID:           cd.Delivery.EventID.String(),
		DeliveryID:        delID,
		Attempt:           attemptNo,
		URL:               cd.SubscriberURL,
		Body:              cd.Payload,
		CurrentSecret:     currentSecret,
		PreviousSecret:    prevSecret,
		PreviousExpiresAt: prevExpires,
		Traceparent:       traceparent,
		Timeout:           timeout,
	}

	res := w.deliverer.Deliver(spanCtx, req)
	latencyMS := int(res.Latency.Milliseconds())
	if latencyMS < 0 {
		latencyMS = 0
	}

	var statusCodePtr *int
	codeLabel := "0"
	if res.StatusCode > 0 {
		sc := res.StatusCode
		statusCodePtr = &sc
		codeLabel = strconv.Itoa(res.StatusCode)
	}
	var errMsgPtr *string
	errMsg := ""
	if res.Err != nil {
		errMsg = res.Err.Error()
		errMsgPtr = &errMsg
	}

	span.SetAttributes(
		attribute.Int("http.response.status_code", res.StatusCode),
		attribute.String("delivery.outcome", string(res.Outcome)),
	)

	w.metrics.DeliveryLatencySec.WithLabelValues(string(res.Outcome)).Observe(res.Latency.Seconds())

	if recErr := w.store.RecordDeliveryAttempt(spanCtx, db.DeliveryAttempt{
		DeliveryID:   cd.Delivery.ID,
		AttemptNo:    attemptNo,
		StatusCode:   statusCodePtr,
		LatencyMS:    latencyMS,
		ErrorMessage: errMsgPtr,
	}); recErr != nil {
		w.logger.Error("failed to record delivery attempt", "delivery_id", delID, "attempt", attemptNo, "error", recErr)
	}

	switch res.Outcome {
	case webhook.OutcomeSuccess:
		if err := w.store.MarkDeliverySucceeded(spanCtx, cd.Delivery.ID, attemptNo, res.StatusCode); err != nil {
			if errors.Is(err, db.ErrNotFound) {
				w.logger.Warn("delivery lease lost before marking succeeded", "delivery_id", delID, "instance_id", w.cfg.InstanceID)
				return
			}
			w.logger.Error("failed to mark delivery succeeded", "delivery_id", delID, "error", err)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return
		}
		w.metrics.DeliveriesTotal.WithLabelValues("delivered", codeLabel).Inc()
		span.SetStatus(codes.Ok, "")
		w.publishStatusBestEffort(spanCtx, redisx.StatusEvent{
			Type:         "delivery_succeeded",
			TenantID:     cd.Delivery.TenantID,
			EventID:      cd.Delivery.EventID.String(),
			DeliveryID:   delID,
			SubscriberID: subID,
			Status:       db.DeliveryStatusDelivered,
			Attempt:      attemptNo,
			StatusCode:   res.StatusCode,
			LatencyMS:    latencyMS,
			Timestamp:    time.Now().UTC(),
		})

	case webhook.OutcomeRetryable:
		if attemptNo >= cd.Delivery.MaxAttempts {
			span.SetStatus(codes.Error, reasonMaxAttempts)
			w.markDead(spanCtx, cd.Delivery, attemptNo, reasonMaxAttempts, statusCodePtr, errMsg, latencyMS)
			return
		}
		delay := webhook.BackoffWithJitter(attemptNo, w.cfg.BaseBackoff, w.cfg.MaxBackoff)
		if err := w.store.ScheduleDeliveryRetry(spanCtx, cd.Delivery.ID, w.cfg.InstanceID, attemptNo, delay, statusCodePtr, errMsg); err != nil {
			if errors.Is(err, db.ErrNotFound) {
				w.logger.Warn("delivery lease lost before scheduling retry", "delivery_id", delID, "instance_id", w.cfg.InstanceID)
				return
			}
			w.logger.Error("failed to schedule delivery retry", "delivery_id", delID, "error", err)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return
		}
		w.metrics.DeliveriesTotal.WithLabelValues("retry", codeLabel).Inc()
		w.metrics.DeliveryRetriesTotal.Inc()
		span.SetStatus(codes.Error, errMsg)
		w.publishStatusBestEffort(spanCtx, redisx.StatusEvent{
			Type:         "delivery_retry",
			TenantID:     cd.Delivery.TenantID,
			EventID:      cd.Delivery.EventID.String(),
			DeliveryID:   delID,
			SubscriberID: subID,
			Status:       "retrying",
			Attempt:      attemptNo,
			StatusCode:   res.StatusCode,
			LatencyMS:    latencyMS,
			Error:        errMsg,
			Timestamp:    time.Now().UTC(),
		})

	default: // OutcomePermanent
		span.SetStatus(codes.Error, reasonPermanent)
		w.markDead(spanCtx, cd.Delivery, attemptNo, reasonPermanent, statusCodePtr, errMsg, latencyMS)
	}
}

func (w *Worker) markDead(ctx context.Context, d db.Delivery, attemptNo int, reason string, statusCode *int, lastErr string, latencyMS int) {
	codeLabel := "0"
	codeVal := 0
	if statusCode != nil {
		codeVal = *statusCode
		codeLabel = strconv.Itoa(*statusCode)
	}
	if err := w.store.MarkDeliveryDead(ctx, d, attemptNo, reason, statusCode, lastErr); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			w.logger.Warn("delivery lease lost before marking dead",
				"delivery_id", d.ID.String(),
				"reason", reason,
				"instance_id", w.cfg.InstanceID,
			)
			return
		}
		w.logger.Error("failed to mark delivery dead",
			"delivery_id", d.ID.String(),
			"reason", reason,
			"error", err,
		)
		return
	}
	w.metrics.DeliveriesTotal.WithLabelValues("dead", codeLabel).Inc()
	w.metrics.DLQAddedTotal.Inc()
	w.publishStatusBestEffort(ctx, redisx.StatusEvent{
		Type:         "delivery_dead",
		TenantID:     d.TenantID,
		EventID:      d.EventID.String(),
		DeliveryID:   d.ID.String(),
		SubscriberID: d.SubscriberID.String(),
		Status:       db.DeliveryStatusDead,
		Attempt:      attemptNo,
		StatusCode:   codeVal,
		LatencyMS:    latencyMS,
		Error:        lastErr,
		Timestamp:    time.Now().UTC(),
	})
}

func (w *Worker) publishStatusBestEffort(ctx context.Context, ev redisx.StatusEvent) {
	pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := w.cache.PublishStatus(pubCtx, ev); err != nil {
		w.logger.Debug("failed to publish status event", "type", ev.Type, "tenant_id", ev.TenantID, "error", err)
	}
}
