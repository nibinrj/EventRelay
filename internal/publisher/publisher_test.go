package publisher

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
	"eventrelay/internal/db"
	"eventrelay/internal/telemetry"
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

type fakeOutboxStore struct {
	mu        sync.Mutex
	rows      []db.OutboxRow
	published []uuid.UUID
	retried   []uuid.UUID
	lag       int64
	dlqCount  int64
	pingErr   error
	claimErr  error
}

func (f *fakeOutboxStore) ClaimOutboxBatch(_ context.Context, _ string, batchSize int, _ time.Duration) ([]db.OutboxRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	if len(f.rows) == 0 {
		return nil, nil
	}
	n := batchSize
	if n > len(f.rows) {
		n = len(f.rows)
	}
	out := append([]db.OutboxRow(nil), f.rows[:n]...)
	f.rows = f.rows[n:]
	return out, nil
}

func (f *fakeOutboxStore) MarkOutboxPublished(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, id)
	return nil
}

func (f *fakeOutboxStore) MarkOutboxRetry(_ context.Context, id uuid.UUID, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retried = append(f.retried, id)
	return nil
}

func (f *fakeOutboxStore) CountOutboxLag(_ context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lag, nil
}

func (f *fakeOutboxStore) CountUnreplayedDLQ(_ context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dlqCount, nil
}

func (f *fakeOutboxStore) Ping(_ context.Context) error {
	return f.pingErr
}

type publishedRecord struct {
	topic       string
	eventID     string
	value       []byte
	traceparent string
}

type fakeProducer struct {
	mu      sync.Mutex
	records []publishedRecord
	errByID map[string]error
	pingErr error
}

func (p *fakeProducer) PublishEvent(_ context.Context, topic, eventID string, value []byte, traceparent string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.errByID[eventID]; err != nil {
		return err
	}
	p.records = append(p.records, publishedRecord{
		topic:       topic,
		eventID:     eventID,
		value:       value,
		traceparent: traceparent,
	})
	return nil
}

func (p *fakeProducer) Ping(_ context.Context) error {
	return p.pingErr
}

func testPubConfig() config.PublisherConfig {
	return config.PublisherConfig{
		CommonConfig: config.CommonConfig{
			ServiceName:        "eventrelay-publisher-test",
			InstanceID:         "pub-test-1",
			KafkaTopic:         "eventrelay.events",
			OutboxPollInterval: 20 * time.Millisecond,
			OutboxBatchSize:    10,
			LeaseTTL:           30 * time.Second,
			ShutdownTimeout:    2 * time.Second,
		},
		MetricsAddr: ":0",
	}
}

func TestProcessOnce_PublishesKeyedByEventIDAndHandlesRetry(t *testing.T) {
	evOK := uuid.New()
	outOK := uuid.New()
	evFail := uuid.New()
	outFail := uuid.New()

	store := &fakeOutboxStore{
		rows: []db.OutboxRow{
			{
				ID:          outOK,
				EventID:     evOK,
				TenantID:    "tenant-1",
				Topic:       "eventrelay.events",
				Payload:     json.RawMessage(`{"event_type":"order.created"}`),
				Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
				Attempts:    1,
			},
			{
				ID:       outFail,
				EventID:  evFail,
				TenantID: "tenant-1",
				Topic:    "", // should fall back to cfg.KafkaTopic
				Payload:  json.RawMessage(`{"event_type":"order.failed"}`),
				Attempts: 2,
			},
		},
		lag:      7,
		dlqCount: 3,
	}
	prod := &fakeProducer{
		errByID: map[string]error{
			evFail.String(): errors.New("broker timeout"),
		},
	}

	metrics := telemetry.NewMetrics("eventrelay-publisher-test")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	pub := New(testPubConfig(), store, prod, logger, metrics)

	claimed, err := pub.ProcessOnce(context.Background())
	if err != nil {
		t.Fatalf("ProcessOnce failed: %v", err)
	}
	if claimed != 2 {
		t.Fatalf("expected 2 claimed rows, got %d", claimed)
	}

	if len(prod.records) != 1 {
		t.Fatalf("expected 1 published record, got %d", len(prod.records))
	}
	if prod.records[0].eventID != evOK.String() {
		t.Fatalf("expected kafka key %s, got %s", evOK, prod.records[0].eventID)
	}
	if prod.records[0].topic != "eventrelay.events" {
		t.Fatalf("unexpected topic %s", prod.records[0].topic)
	}
	if len(store.published) != 1 || store.published[0] != outOK {
		t.Fatalf("expected outbox %s marked published, got %v", outOK, store.published)
	}
	if len(store.retried) != 1 || store.retried[0] != outFail {
		t.Fatalf("expected outbox %s marked retry, got %v", outFail, store.retried)
	}
	if got := gatherMetricValue(t, metrics.Registry, "eventrelay_outbox_published_total", nil); got != 1 {
		t.Fatalf("expected OutboxPublishedTotal=1, got %v", got)
	}
	if got := gatherMetricValue(t, metrics.Registry, "eventrelay_outbox_errors_total", nil); got != 1 {
		t.Fatalf("expected OutboxErrorsTotal=1, got %v", got)
	}

	pub.refreshLag(context.Background())
	if got := gatherMetricValue(t, metrics.Registry, "eventrelay_outbox_lag", nil); got != 7 {
		t.Fatalf("expected OutboxLagGauge=7, got %v", got)
	}
	if got := gatherMetricValue(t, metrics.Registry, "eventrelay_dlq_count", nil); got != 3 {
		t.Fatalf("expected DLQTotal=3, got %v", got)
	}
}

func TestHandler_HealthzAndMetrics(t *testing.T) {
	store := &fakeOutboxStore{}
	prod := &fakeProducer{}
	metrics := telemetry.NewMetrics("eventrelay-publisher-test")
	pub := New(testPubConfig(), store, prod, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)

	h := pub.Handler()

	// Healthy
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	// Unhealthy when Kafka ping fails
	prod.pingErr = errors.New("kafka down")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rr.Code)
	}

	// Metrics endpoint
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 for /metrics, got %d", rr.Code)
	}
}

func TestRun_GracefulShutdown(t *testing.T) {
	evID := uuid.New()
	outID := uuid.New()
	store := &fakeOutboxStore{
		rows: []db.OutboxRow{
			{
				ID:       outID,
				EventID:  evID,
				TenantID: "t1",
				Topic:    "eventrelay.events",
				Payload:  json.RawMessage(`{"event_type":"ping"}`),
			},
		},
	}
	prod := &fakeProducer{}
	pub := New(testPubConfig(), store, prod, slog.New(slog.NewTextHandler(io.Discard, nil)), telemetry.NewMetrics("pub-shutdown"))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- pub.Run(ctx)
	}()

	time.Sleep(60 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected Run error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("publisher did not shut down in time")
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.published) != 1 || store.published[0] != outID {
		t.Fatalf("expected outbox row to be published before shutdown, got %v", store.published)
	}
}
