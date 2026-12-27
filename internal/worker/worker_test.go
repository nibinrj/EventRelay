package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"eventrelay/internal/config"
	"eventrelay/internal/crypto"
	"eventrelay/internal/db"
	"eventrelay/internal/kafka"
	"eventrelay/internal/redisx"
	"eventrelay/internal/telemetry"
	"eventrelay/internal/webhook"
)

func gatherMetricValue(t *testing.T, reg *prometheus.Registry, name string, wantLabels map[string]string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			matched := true
			for k, v := range wantLabels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if m.Counter != nil {
				return m.Counter.GetValue()
			}
			if m.Gauge != nil {
				return m.Gauge.GetValue()
			}
		}
	}
	return 0
}

type fakeWorkerStore struct {
	mu           sync.Mutex
	activeSubs   []db.Subscriber
	listSubCalls int
	materialized []uuid.UUID
	claimed      []db.ClaimedDelivery
	succeeded    []uuid.UUID
	retried      []uuid.UUID
	deferred     []uuid.UUID
	dead         []struct {
		id     uuid.UUID
		reason string
	}
	attempts []db.DeliveryAttempt
	pingErr  error
}

func (s *fakeWorkerStore) ListActiveSubscribers(_ context.Context, _ string) ([]db.Subscriber, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listSubCalls++
	return append([]db.Subscriber(nil), s.activeSubs...), nil
}

func (s *fakeWorkerStore) MaterializeDeliveries(_ context.Context, _ uuid.UUID, _ string, subscriberIDs []uuid.UUID, _ int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.materialized = append(s.materialized, subscriberIDs...)
	return int64(len(subscriberIDs)), nil
}

func (s *fakeWorkerStore) ClaimDueDeliveries(_ context.Context, _ string, batchSize int, _ time.Duration) ([]db.ClaimedDelivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.claimed) == 0 {
		return nil, nil
	}
	n := batchSize
	if n > len(s.claimed) {
		n = len(s.claimed)
	}
	out := append([]db.ClaimedDelivery(nil), s.claimed[:n]...)
	s.claimed = s.claimed[n:]
	return out, nil
}

func (s *fakeWorkerStore) MarkDeliverySucceeded(_ context.Context, deliveryID uuid.UUID, _, _ int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.succeeded = append(s.succeeded, deliveryID)
	return nil
}

func (s *fakeWorkerStore) ScheduleDeliveryRetry(_ context.Context, deliveryID uuid.UUID, _ string, _ int, _ time.Duration, _ *int, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retried = append(s.retried, deliveryID)
	return nil
}

func (s *fakeWorkerStore) DeferDelivery(_ context.Context, deliveryID uuid.UUID, _ string, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deferred = append(s.deferred, deliveryID)
	return nil
}

func (s *fakeWorkerStore) MarkDeliveryDead(_ context.Context, d db.Delivery, _ int, reason string, _ *int, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dead = append(s.dead, struct {
		id     uuid.UUID
		reason string
	}{id: d.ID, reason: reason})
	return nil
}

func (s *fakeWorkerStore) RecordDeliveryAttempt(_ context.Context, attempt db.DeliveryAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts = append(s.attempts, attempt)
	return nil
}

func (s *fakeWorkerStore) Ping(_ context.Context) error { return s.pingErr }

type fakeWorkerCache struct {
	mu           sync.Mutex
	cachedSubs   map[string][]db.Subscriber
	acquireAllow bool
	acquireErr   error
	acquiredCaps []int
	released     []string
	statuses     []redisx.StatusEvent
	pingErr      error
}

func newFakeWorkerCache() *fakeWorkerCache {
	return &fakeWorkerCache{
		cachedSubs:   make(map[string][]db.Subscriber),
		acquireAllow: true,
	}
}

func (c *fakeWorkerCache) GetCachedSubscribers(_ context.Context, tenantID string) ([]db.Subscriber, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	subs, ok := c.cachedSubs[tenantID]
	return subs, ok, nil
}

func (c *fakeWorkerCache) SetCachedSubscribers(_ context.Context, tenantID string, subs []db.Subscriber, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cachedSubs[tenantID] = append([]db.Subscriber(nil), subs...)
	return nil
}

func (c *fakeWorkerCache) AcquireInFlight(_ context.Context, _, _ string, cap int, _ time.Duration) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.acquiredCaps = append(c.acquiredCaps, cap)
	if c.acquireErr != nil {
		return false, c.acquireErr
	}
	return c.acquireAllow, nil
}

func (c *fakeWorkerCache) ReleaseInFlight(_ context.Context, _, deliveryID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.released = append(c.released, deliveryID)
	return nil
}

func (c *fakeWorkerCache) PublishStatus(_ context.Context, ev redisx.StatusEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.statuses = append(c.statuses, ev)
	return nil
}

func (c *fakeWorkerCache) Ping(_ context.Context) error { return c.pingErr }

type fakeConsumer struct {
	pingErr error
}

func (f *fakeConsumer) Run(ctx context.Context, _ kafka.MessageHandler) error {
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeConsumer) Ping(_ context.Context) error { return f.pingErr }

type fakeDeliverer struct {
	mu       sync.Mutex
	requests []webhook.DeliveryRequest
	result   webhook.DeliveryResult
}

func (d *fakeDeliverer) Deliver(_ context.Context, req webhook.DeliveryRequest) webhook.DeliveryResult {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.requests = append(d.requests, req)
	return d.result
}

func newTestEncryptor(t *testing.T) *crypto.Encryptor {
	t.Helper()
	key, err := crypto.GenerateKeyBase64()
	if err != nil {
		t.Fatalf("GenerateKeyBase64: %v", err)
	}
	enc, err := crypto.NewEncryptor(key)
	if err != nil {
		t.Fatalf("NewEncryptor: %v", err)
	}
	return enc
}

func testWorkerConfig() config.WorkerConfig {
	return config.WorkerConfig{
		CommonConfig: config.CommonConfig{
			ServiceName:            "eventrelay-worker-test",
			InstanceID:             "worker-test-1",
			KafkaTopic:             "eventrelay.events",
			ConsumerGroup:          "eventrelay-workers",
			WorkerConcurrency:      2,
			DeliveryPollInterval:   20 * time.Millisecond,
			DeliveryBatchSize:      10,
			LeaseTTL:               30 * time.Second,
			MaxAttempts:            3,
			BaseBackoff:            10 * time.Millisecond,
			MaxBackoff:             50 * time.Millisecond,
			HTTPTimeout:            2 * time.Second,
			SubscriberCacheEnabled: true,
			SubscriberCacheTTL:     60 * time.Second,
			SubscriberInFlightCap:  8,
			ShutdownTimeout:        2 * time.Second,
		},
		MetricsAddr: ":0",
	}
}

func TestHandleEvent_CacheMissThenHitAndPatternMatching(t *testing.T) {
	enc := newTestEncryptor(t)
	secEnc, _ := enc.EncryptString("whsec_test_1")

	subMatch := db.Subscriber{
		ID:              uuid.New(),
		TenantID:        "tenant-1",
		Active:          true,
		EventPatterns:   []string{"order.*"},
		SecretEncrypted: secEnc,
	}
	subOther := db.Subscriber{
		ID:              uuid.New(),
		TenantID:        "tenant-1",
		Active:          true,
		EventPatterns:   []string{"invoice.paid"},
		SecretEncrypted: secEnc,
	}

	store := &fakeWorkerStore{activeSubs: []db.Subscriber{subMatch, subOther}}
	cache := newFakeWorkerCache()
	metrics := telemetry.NewMetrics("eventrelay-worker-test")
	w := New(testWorkerConfig(), store, cache, &fakeConsumer{}, &fakeDeliverer{}, enc, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)

	env := kafka.EventEnvelope{
		EventID:   uuid.New().String(),
		TenantID:  "tenant-1",
		EventType: "order.created",
		Payload:   json.RawMessage(`{"id":123}`),
	}

	// First call: cache miss -> loads from DB and populates encrypted cache.
	if err := w.HandleEvent(context.Background(), env, ""); err != nil {
		t.Fatalf("HandleEvent #1: %v", err)
	}
	if store.listSubCalls != 1 {
		t.Fatalf("expected 1 DB call on cache miss, got %d", store.listSubCalls)
	}
	if len(store.materialized) != 1 || store.materialized[0] != subMatch.ID {
		t.Fatalf("expected only matching subscriber %s, got %v", subMatch.ID, store.materialized)
	}
	if got := gatherMetricValue(t, metrics.Registry, "eventrelay_subscriber_cache_lookups_total", map[string]string{"result": "miss"}); got != 1 {
		t.Fatalf("expected cache miss=1, got %v", got)
	}

	// Second call: cache hit -> does NOT query DB again.
	env.EventID = uuid.New().String()
	if err := w.HandleEvent(context.Background(), env, ""); err != nil {
		t.Fatalf("HandleEvent #2: %v", err)
	}
	if store.listSubCalls != 1 {
		t.Fatalf("expected DB call count to remain 1 on cache hit, got %d", store.listSubCalls)
	}
	if got := gatherMetricValue(t, metrics.Registry, "eventrelay_subscriber_cache_lookups_total", map[string]string{"result": "hit"}); got != 1 {
		t.Fatalf("expected cache hit=1, got %v", got)
	}
	if len(cache.statuses) != 2 {
		t.Fatalf("expected 2 pending StatusEvents, got %d", len(cache.statuses))
	}
}

func TestProcessDelivery_SuccessWithDualSecretRotation(t *testing.T) {
	enc := newTestEncryptor(t)
	curEnc, _ := enc.EncryptString("whsec_new")
	prevEnc, _ := enc.EncryptString("whsec_old")
	future := time.Now().UTC().Add(time.Hour)

	store := &fakeWorkerStore{}
	cache := newFakeWorkerCache()
	deliv := &fakeDeliverer{
		result: webhook.DeliveryResult{
			StatusCode: 200,
			Latency:    15 * time.Millisecond,
			Outcome:    webhook.OutcomeSuccess,
		},
	}
	metrics := telemetry.NewMetrics("eventrelay-worker-test")
	w := New(testWorkerConfig(), store, cache, &fakeConsumer{}, deliv, enc, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)

	cd := db.ClaimedDelivery{
		Delivery: db.Delivery{
			ID:           uuid.New(),
			EventID:      uuid.New(),
			SubscriberID: uuid.New(),
			TenantID:     "tenant-1",
			AttemptCount: 0,
			MaxAttempts:  3,
		},
		EventType:               "order.created",
		Payload:                 json.RawMessage(`{"amount":42}`),
		SubscriberURL:           "https://example.com/hook",
		SecretEncrypted:         curEnc,
		PreviousSecretEncrypted: prevEnc,
		PreviousSecretExpiresAt: &future,
		SubscriberMaxInFlight:   20, // capped to cfg.SubscriberInFlightCap (8)
		SubscriberTimeoutMS:     1500,
		SubscriberActive:        true,
	}

	w.ProcessDelivery(context.Background(), cd)

	if len(cache.acquiredCaps) != 1 || cache.acquiredCaps[0] != 8 {
		t.Fatalf("expected effective cap 8, got %v", cache.acquiredCaps)
	}
	if len(cache.released) != 1 || cache.released[0] != cd.Delivery.ID.String() {
		t.Fatalf("expected semaphore slot released, got %v", cache.released)
	}
	if len(deliv.requests) != 1 {
		t.Fatalf("expected 1 webhook request, got %d", len(deliv.requests))
	}
	req := deliv.requests[0]
	if req.CurrentSecret != "whsec_new" || req.PreviousSecret != "whsec_old" {
		t.Fatalf("expected decrypted dual secrets, got current=%q prev=%q", req.CurrentSecret, req.PreviousSecret)
	}
	if req.Attempt != 1 {
		t.Fatalf("expected attempt=1, got %d", req.Attempt)
	}
	if len(store.succeeded) != 1 || store.succeeded[0] != cd.Delivery.ID {
		t.Fatalf("expected delivery marked succeeded")
	}
	if len(store.attempts) != 1 {
		t.Fatalf("expected 1 attempt recorded")
	}
	if got := gatherMetricValue(t, metrics.Registry, "eventrelay_deliveries_total", map[string]string{"status": "delivered", "code": "200"}); got != 1 {
		t.Fatalf("expected delivered counter=1, got %v", got)
	}
}

func TestProcessDelivery_DefersWhenInFlightSaturated(t *testing.T) {
	enc := newTestEncryptor(t)
	curEnc, _ := enc.EncryptString("whsec_new")
	store := &fakeWorkerStore{}
	cache := newFakeWorkerCache()
	cache.acquireAllow = false
	deliv := &fakeDeliverer{}

	w := New(testWorkerConfig(), store, cache, &fakeConsumer{}, deliv, enc, slog.New(slog.NewTextHandler(io.Discard, nil)), telemetry.NewMetrics("w-defer"))

	cd := db.ClaimedDelivery{
		Delivery: db.Delivery{
			ID:           uuid.New(),
			EventID:      uuid.New(),
			SubscriberID: uuid.New(),
			TenantID:     "tenant-1",
			AttemptCount: 0,
			MaxAttempts:  3,
		},
		SecretEncrypted:       curEnc,
		SubscriberMaxInFlight: 4,
		SubscriberActive:      true,
	}

	w.ProcessDelivery(context.Background(), cd)

	if len(deliv.requests) != 0 {
		t.Fatalf("expected no outbound HTTP call when saturated")
	}
	if len(store.deferred) != 1 || store.deferred[0] != cd.Delivery.ID {
		t.Fatalf("expected delivery deferred, got %v", store.deferred)
	}
	if len(store.attempts) != 0 {
		t.Fatalf("expected no attempt recorded on defer")
	}
}

func TestProcessDelivery_RetryExhaustionAndPermanentFailure(t *testing.T) {
	enc := newTestEncryptor(t)
	curEnc, _ := enc.EncryptString("whsec_new")

	cases := []struct {
		name         string
		attemptCount int
		maxAttempts  int
		result       webhook.DeliveryResult
		expectRetry  bool
		expectReason string
	}{
		{
			name:         "retryable schedules retry",
			attemptCount: 0,
			maxAttempts:  3,
			result:       webhook.DeliveryResult{StatusCode: 503, Outcome: webhook.OutcomeRetryable, Err: errors.New("http 503")},
			expectRetry:  true,
		},
		{
			name:         "retryable hits max attempts",
			attemptCount: 2,
			maxAttempts:  3,
			result:       webhook.DeliveryResult{StatusCode: 500, Outcome: webhook.OutcomeRetryable, Err: errors.New("http 500")},
			expectReason: reasonMaxAttempts,
		},
		{
			name:         "permanent 4xx goes straight to dlq",
			attemptCount: 0,
			maxAttempts:  5,
			result:       webhook.DeliveryResult{StatusCode: 400, Outcome: webhook.OutcomePermanent, Err: errors.New("http 400")},
			expectReason: reasonPermanent,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeWorkerStore{}
			cache := newFakeWorkerCache()
			deliv := &fakeDeliverer{result: tc.result}
			metrics := telemetry.NewMetrics("w-case")
			w := New(testWorkerConfig(), store, cache, &fakeConsumer{}, deliv, enc, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)

			cd := db.ClaimedDelivery{
				Delivery: db.Delivery{
					ID:           uuid.New(),
					EventID:      uuid.New(),
					SubscriberID: uuid.New(),
					TenantID:     "tenant-1",
					AttemptCount: tc.attemptCount,
					MaxAttempts:  tc.maxAttempts,
				},
				SecretEncrypted:  curEnc,
				SubscriberActive: true,
			}

			w.ProcessDelivery(context.Background(), cd)

			if tc.expectRetry {
				if len(store.retried) != 1 {
					t.Fatalf("expected retry scheduled, got %v", store.retried)
				}
				if got := gatherMetricValue(t, metrics.Registry, "eventrelay_delivery_retries_total", nil); got != 1 {
					t.Fatalf("expected DeliveryRetriesTotal=1, got %v", got)
				}
			} else {
				if len(store.dead) != 1 || store.dead[0].reason != tc.expectReason {
					t.Fatalf("expected dead reason %q, got %+v", tc.expectReason, store.dead)
				}
				if got := gatherMetricValue(t, metrics.Registry, "eventrelay_dlq_added_total", nil); got != 1 {
					t.Fatalf("expected DLQAddedTotal=1, got %v", got)
				}
			}
		})
	}
}

func TestHandler_Healthz(t *testing.T) {
	enc := newTestEncryptor(t)
	store := &fakeWorkerStore{}
	cache := newFakeWorkerCache()
	cons := &fakeConsumer{}
	w := New(testWorkerConfig(), store, cache, cons, &fakeDeliverer{}, enc, slog.New(slog.NewTextHandler(io.Discard, nil)), telemetry.NewMetrics("w-health"))

	rr := httptest.NewRecorder()
	w.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	cache.pingErr = errors.New("redis down")
	rr = httptest.NewRecorder()
	w.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when redis down, got %d", rr.Code)
	}
}
