//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"eventrelay/internal/api"
	"eventrelay/internal/auth"
	"eventrelay/internal/config"
	"eventrelay/internal/crypto"
	"eventrelay/internal/db"
	"eventrelay/internal/kafka"
	"eventrelay/internal/publisher"
	"eventrelay/internal/redisx"
	"eventrelay/internal/telemetry"
	"eventrelay/internal/webhook"
	"eventrelay/internal/worker"
	"eventrelay/internal/ws"
)

const testJWTSecret = "integration-test-jwt-secret-key-0123456789"

type capturedWebhook struct {
	Headers http.Header
	Body    []byte
}

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestEncryptor(t *testing.T) *crypto.Encryptor {
	t.Helper()
	keyB64, err := crypto.GenerateKeyBase64()
	if err != nil {
		t.Fatalf("generate encryption key: %v", err)
	}
	enc, err := crypto.NewEncryptor(keyB64)
	if err != nil {
		t.Fatalf("create encryptor: %v", err)
	}
	return enc
}

func mintTestJWT(t *testing.T, tenantID, apiKeyID string) string {
	t.Helper()
	tok, err := auth.MintToken(testJWTSecret, tenantID, apiKeyID, time.Hour)
	if err != nil {
		t.Fatalf("mint token: %v", err)
	}
	return tok
}

func newTestAPIServer(
	t *testing.T,
	env *testEnv,
	enc *crypto.Encryptor,
	topic string,
) (*httptest.Server, *ws.Hub) {
	t.Helper()
	logger := newTestLogger()
	metrics := telemetry.NewMetrics("eventrelay-api-test")
	hub := ws.NewHub(env.redis, logger, metrics)
	t.Cleanup(func() {
		hub.Close()
	})

	cfg := config.APIConfig{
		CommonConfig: config.CommonConfig{
			ServiceName:            "eventrelay-api-test",
			InstanceID:             "api-test-1",
			DatabaseURL:            env.DatabaseURL,
			RedisAddr:              env.RedisAddr,
			KafkaBrokers:           env.KafkaBrokers,
			KafkaTopic:             topic,
			JWTSecret:              testJWTSecret,
			HTTPTimeout:            5 * time.Second,
			RateLimitRPS:           1000,
			RateLimitBurst:         1000,
			SubscriberCacheTTL:     60 * time.Second,
			SubscriberCacheEnabled: true,
			SubscriberInFlightCap:  16,
			SecretRotationGrace:    5 * time.Minute,
			ShutdownTimeout:        5 * time.Second,
		},
		HTTPAddr: ":0",
	}

	srv := api.NewServer(cfg, env.store, env.redis, enc, hub, logger, metrics)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, hub
}

func newTestPublisher(t *testing.T, env *testEnv, topic string) (*publisher.Publisher, *kafka.Producer) {
	t.Helper()
	prod, err := kafka.NewProducer(env.KafkaBrokers, topic)
	if err != nil {
		t.Fatalf("create kafka producer: %v", err)
	}
	t.Cleanup(prod.Close)

	cfg := config.PublisherConfig{
		CommonConfig: config.CommonConfig{
			ServiceName:        "eventrelay-publisher-test",
			InstanceID:         "pub-test-" + uuid.NewString()[:8],
			DatabaseURL:        env.DatabaseURL,
			RedisAddr:          env.RedisAddr,
			KafkaBrokers:       env.KafkaBrokers,
			KafkaTopic:         topic,
			LeaseTTL:           10 * time.Second,
			OutboxPollInterval: 50 * time.Millisecond,
			OutboxBatchSize:    50,
			ShutdownTimeout:    5 * time.Second,
		},
	}
	metrics := telemetry.NewMetrics("eventrelay-publisher-test")
	pub := publisher.New(cfg, env.store, prod, newTestLogger(), metrics)
	return pub, prod
}

func newTestWorker(
	t *testing.T,
	env *testEnv,
	enc *crypto.Encryptor,
	topic string,
	group string,
	maxAttempts int,
) *worker.Worker {
	t.Helper()
	cons, err := kafka.NewConsumer(env.KafkaBrokers, group, topic)
	if err != nil {
		t.Fatalf("create kafka consumer: %v", err)
	}
	t.Cleanup(cons.Close)

	cfg := config.WorkerConfig{
		CommonConfig: config.CommonConfig{
			ServiceName:            "eventrelay-worker-test",
			InstanceID:             "worker-test-" + uuid.NewString()[:8],
			DatabaseURL:            env.DatabaseURL,
			RedisAddr:              env.RedisAddr,
			KafkaBrokers:           env.KafkaBrokers,
			KafkaTopic:             topic,
			ConsumerGroup:          group,
			SubscriberCacheTTL:     60 * time.Second,
			SubscriberCacheEnabled: true,
			SubscriberInFlightCap:  16,
			WorkerConcurrency:      4,
			DeliveryPollInterval:   50 * time.Millisecond,
			DeliveryBatchSize:      20,
			MaxAttempts:            maxAttempts,
			BaseBackoff:            100 * time.Millisecond,
			MaxBackoff:             300 * time.Millisecond,
			HTTPTimeout:            5 * time.Second,
			LeaseTTL:               5 * time.Second,
			ShutdownTimeout:        5 * time.Second,
		},
	}
	metrics := telemetry.NewMetrics("eventrelay-worker-test")
	deliverer := webhook.NewClient(cfg.HTTPTimeout)
	return worker.New(cfg, env.store, env.redis, cons, deliverer, enc, newTestLogger(), metrics)
}

func doJSONRequest(
	t *testing.T,
	method, url, token string,
	headers map[string]string,
	body []byte,
) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp, respBody
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func TestIntegration(t *testing.T) {
	shutdownTracer, err := telemetry.InitTracer(context.Background(), "eventrelay-integration-test", "")
	if err != nil {
		t.Fatalf("init tracer: %v", err)
	}
	t.Cleanup(func() {
		_ = shutdownTracer(context.Background())
	})

	env := setupTestEnv(t)

	t.Run("SchemaAndTransactionalOutbox", func(t *testing.T) {
		testSchemaAndTransactionalOutbox(t, env)
	})
	t.Run("IdempotencyReplayAndConflict", func(t *testing.T) {
		testIdempotencyReplayAndConflict(t, env)
	})
	t.Run("SecretEncryptionAtRestAndRotation", func(t *testing.T) {
		testSecretEncryptionAtRestAndRotation(t, env)
	})
	t.Run("RedisLuaRateLimiterAndInFlightSemaphore", func(t *testing.T) {
		testRedisLuaRateLimiterAndInFlightSemaphore(t, env)
	})
	t.Run("KafkaPartitioningAndRedeliveryDedup", func(t *testing.T) {
		testKafkaPartitioningAndRedeliveryDedup(t, env)
	})
	t.Run("EndToEndFlowRetryDLQAndReplay", func(t *testing.T) {
		testEndToEndFlowRetryDLQAndReplay(t, env)
	})
}

// 1. Schema & Transactional Outbox
func testSchemaAndTransactionalOutbox(t *testing.T, env *testEnv) {
	ctx := context.Background()
	tenantID := "tenant-outbox-" + uuid.NewString()[:8]

	// Verify all expected tables exist after V1 & V2 migrations.
	expectedTables := []string{"events", "subscribers", "outbox", "deliveries", "delivery_attempts", "dead_letters"}
	for _, tbl := range expectedTables {
		var exists bool
		err := env.store.Pool().QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM information_schema.tables
				WHERE table_schema = 'public' AND table_name = $1
			)
		`, tbl).Scan(&exists)
		if err != nil || !exists {
			t.Fatalf("expected table %q to exist (err=%v, exists=%v)", tbl, err, exists)
		}
	}

	// Verify atomic event + outbox insert.
	idemKey := "idem-atomic-" + uuid.NewString()[:8]
	payload := json.RawMessage(`{"order_id":"ord-1","amount":42}`)
	reqHash, err := webhook.CanonicalRequestHash("order.created", payload)
	if err != nil {
		t.Fatalf("canonical hash: %v", err)
	}
	res, err := env.store.CreateEventWithOutbox(ctx, db.CreateEventInput{
		TenantID:       tenantID,
		IdempotencyKey: &idemKey,
		RequestHash:    reqHash,
		EventType:      "order.created",
		Payload:        payload,
		Topic:          "eventrelay.test.outbox",
		ResponseStatus: 202,
	})
	if err != nil {
		t.Fatalf("CreateEventWithOutbox: %v", err)
	}
	if res.Replayed {
		t.Fatalf("expected Replayed=false on first insert")
	}

	var evCount, obCount int
	if err := env.store.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE id = $1`, res.Event.ID).Scan(&evCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if err := env.store.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE event_id = $1 AND status = 'pending'`, res.Event.ID).Scan(&obCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if evCount != 1 || obCount != 1 {
		t.Fatalf("expected 1 event and 1 pending outbox row, got events=%d outbox=%d", evCount, obCount)
	}

	// Conflict must not insert an extra outbox row.
	diffPayload := json.RawMessage(`{"order_id":"ord-999","amount":99}`)
	diffHash, _ := webhook.CanonicalRequestHash("order.created", diffPayload)
	_, err = env.store.CreateEventWithOutbox(ctx, db.CreateEventInput{
		TenantID:       tenantID,
		IdempotencyKey: &idemKey,
		RequestHash:    diffHash,
		EventType:      "order.created",
		Payload:        diffPayload,
		Topic:          "eventrelay.test.outbox",
	})
	if !errors.Is(err, db.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}
	var totalOb int
	_ = env.store.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE tenant_id = $1`, tenantID).Scan(&totalOb)
	if totalOb != 1 {
		t.Fatalf("expected 1 outbox row after conflict, got %d", totalOb)
	}

	// Clean outbox table so concurrent claim test starts from a known set of pending rows.
	if _, err := env.store.Pool().Exec(ctx, `DELETE FROM outbox`); err != nil {
		t.Fatalf("cleanup outbox: %v", err)
	}

	// Insert 10 pending outbox rows.
	const totalRows = 10
	for i := 0; i < totalRows; i++ {
		p := json.RawMessage(fmt.Sprintf(`{"seq":%d}`, i))
		h, _ := webhook.CanonicalRequestHash("order.created", p)
		_, err := env.store.CreateEventWithOutbox(ctx, db.CreateEventInput{
			TenantID:       tenantID,
			RequestHash:    h,
			EventType:      "order.created",
			Payload:        p,
			Topic:          "eventrelay.test.outbox",
			ResponseStatus: 202,
		})
		if err != nil {
			t.Fatalf("seed event %d: %v", i, err)
		}
	}

	// Two concurrent ClaimOutboxBatch callers (FOR UPDATE SKIP LOCKED) must never claim the same row.
	start := make(chan struct{})
	var wg sync.WaitGroup
	var batch1, batch2 []db.OutboxRow
	var err1, err2 error

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		batch1, err1 = env.store.ClaimOutboxBatch(ctx, "pub-1", 6, 30*time.Second)
	}()
	go func() {
		defer wg.Done()
		<-start
		batch2, err2 = env.store.ClaimOutboxBatch(ctx, "pub-2", 6, 30*time.Second)
	}()
	close(start)
	wg.Wait()

	if err1 != nil || err2 != nil {
		t.Fatalf("concurrent ClaimOutboxBatch errors: err1=%v err2=%v", err1, err2)
	}
	seen := make(map[uuid.UUID]string)
	for _, r := range batch1 {
		seen[r.ID] = "pub-1"
	}
	for _, r := range batch2 {
		if owner, dup := seen[r.ID]; dup {
			t.Fatalf("outbox row %s claimed concurrently by both %s and pub-2", r.ID, owner)
		}
		seen[r.ID] = "pub-2"
	}
	if len(batch1)+len(batch2) != totalRows {
		t.Fatalf("expected total claimed %d, got %d (%d + %d)", totalRows, len(batch1)+len(batch2), len(batch1), len(batch2))
	}

	// Reclaim stale 'processing' row after lease expiry.
	staleID := batch1[0].ID
	if _, err := env.store.Pool().Exec(ctx, `
		UPDATE outbox SET locked_at = NOW() - INTERVAL '60 seconds' WHERE id = $1
	`, staleID); err != nil {
		t.Fatalf("age outbox lock: %v", err)
	}
	reclaimed, err := env.store.ClaimOutboxBatch(ctx, "pub-recovery", 10, 30*time.Second)
	if err != nil {
		t.Fatalf("reclaim stale outbox: %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].ID != staleID {
		t.Fatalf("expected only stale row %s reclaimed, got %d rows", staleID, len(reclaimed))
	}
	if reclaimed[0].LockedBy == nil || *reclaimed[0].LockedBy != "pub-recovery" {
		t.Fatalf("expected locked_by=pub-recovery, got %v", reclaimed[0].LockedBy)
	}
	if reclaimed[0].Attempts != 2 {
		t.Fatalf("expected attempts=2 after reclaim, got %d", reclaimed[0].Attempts)
	}
	// Mark all rows published so subsequent tests start clean.
	_, _ = env.store.Pool().Exec(ctx, `UPDATE outbox SET status = 'published', published_at = NOW()`)
}

// 2. Idempotency-Key Replay & 409 Conflict
func testIdempotencyReplayAndConflict(t *testing.T, env *testEnv) {
	ctx := context.Background()
	tenantID := "tenant-idem-" + uuid.NewString()[:8]
	token := mintTestJWT(t, tenantID, "key-idem-1")
	enc := newTestEncryptor(t)
	ts, _ := newTestAPIServer(t, env, enc, "eventrelay.test.idem")

	idemKey := "idem-" + uuid.NewString()
	body1 := []byte(`{"event_type":"invoice.paid","payload":{"b":2,"a":{"y":true,"x":1}}}`)
	resp1, raw1 := doJSONRequest(t, http.MethodPost, ts.URL+"/events", token, map[string]string{
		"Idempotency-Key": idemKey,
	}, body1)
	if resp1.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", resp1.StatusCode, string(raw1))
	}
	if resp1.Header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("expected empty Idempotent-Replayed header on first call, got %q", resp1.Header.Get("Idempotent-Replayed"))
	}

	// Retry with same semantic payload but different JSON key ordering.
	body2 := []byte(`{"payload":{"a":{"x":1,"y":true},"b":2},"event_type":"invoice.paid"}`)
	resp2, raw2 := doJSONRequest(t, http.MethodPost, ts.URL+"/events", token, map[string]string{
		"Idempotency-Key": idemKey,
	}, body2)
	if resp2.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 on replay, got %d: %s", resp2.StatusCode, string(raw2))
	}
	if resp2.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("expected Idempotent-Replayed: true, got %q", resp2.Header.Get("Idempotent-Replayed"))
	}
	// Compare parsed JSON because Postgres JSONB normalizes whitespace/key order.
	var parsed1, parsed2 map[string]any
	if err := json.Unmarshal(raw1, &parsed1); err != nil {
		t.Fatalf("unmarshal raw1: %v", err)
	}
	if err := json.Unmarshal(raw2, &parsed2); err != nil {
		t.Fatalf("unmarshal raw2: %v", err)
	}
	if parsed1["event_id"] != parsed2["event_id"] || parsed1["status"] != parsed2["status"] {
		t.Fatalf("replayed response mismatch: first=%s second=%s", string(raw1), string(raw2))
	}

	var outboxCount int
	if err := env.store.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE tenant_id = $1`, tenantID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("expected exactly 1 outbox row after idempotent replay, got %d", outboxCount)
	}

	// Retry with same key and different payload -> 409 Conflict.
	body3 := []byte(`{"event_type":"invoice.paid","payload":{"a":{"x":999,"y":true},"b":2}}`)
	resp3, raw3 := doJSONRequest(t, http.MethodPost, ts.URL+"/events", token, map[string]string{
		"Idempotency-Key": idemKey,
	}, body3)
	if resp3.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict, got %d: %s", resp3.StatusCode, string(raw3))
	}
	if err := env.store.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE tenant_id = $1`, tenantID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox after conflict: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("expected still 1 outbox row after conflict, got %d", outboxCount)
	}
}

// 3. Subscriber Secret Encryption at Rest & Rotation
func testSecretEncryptionAtRestAndRotation(t *testing.T, env *testEnv) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tenantID := "tenant-sec-" + uuid.NewString()[:8]
	topic := "eventrelay.test.sec." + uuid.NewString()[:8]
	env.createKafkaTopic(t, ctx, topic, 6)

	token := mintTestJWT(t, tenantID, "key-sec-1")
	enc := newTestEncryptor(t)
	ts, _ := newTestAPIServer(t, env, enc, topic)

	// Receiver server captures headers and raw body.
	var mu sync.Mutex
	var received []capturedWebhook
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		received = append(received, capturedWebhook{Headers: r.Header.Clone(), Body: b})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	// Create subscriber via API.
	createSubBody, _ := json.Marshal(map[string]any{
		"name":           "rotation-sub",
		"url":            receiver.URL + "/webhook",
		"event_patterns": []string{"secret.*"},
		"max_in_flight":  4,
		"timeout_ms":     5000,
	})
	resp, raw := doJSONRequest(t, http.MethodPost, ts.URL+"/subscribers", token, nil, createSubBody)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create subscriber: expected 201, got %d: %s", resp.StatusCode, string(raw))
	}
	if strings.Contains(string(raw), "secret_encrypted") || strings.Contains(string(raw), "previous_secret_encrypted") {
		t.Fatalf("API response leaked encrypted column names: %s", string(raw))
	}
	var created struct {
		ID     uuid.UUID `json:"id"`
		Secret string    `json:"secret"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatalf("unmarshal subscriber: %v", err)
	}
	oldSecret := created.Secret
	if !strings.HasPrefix(oldSecret, "whsec_") {
		t.Fatalf("expected whsec_ prefix, got %q", oldSecret)
	}

	// Verify Postgres stores encrypted bytes (no plaintext secret).
	var encBytes []byte
	if err := env.store.Pool().QueryRow(ctx, `SELECT secret_encrypted FROM subscribers WHERE id = $1`, created.ID).Scan(&encBytes); err != nil {
		t.Fatalf("query secret_encrypted: %v", err)
	}
	if bytes.Contains(encBytes, []byte("whsec_")) || bytes.Contains(encBytes, []byte(oldSecret)) {
		t.Fatalf("postgres secret_encrypted contains plaintext secret!")
	}
	decrypted, err := enc.DecryptString(encBytes)
	if err != nil || decrypted != oldSecret {
		t.Fatalf("decrypt postgres secret failed: err=%v match=%v", err, decrypted == oldSecret)
	}

	// Warm Redis subscriber cache and verify cached blob contains ONLY encrypted secret bytes.
	subs, err := env.store.ListActiveSubscribers(ctx, tenantID)
	if err != nil || len(subs) != 1 {
		t.Fatalf("list active subscribers: err=%v len=%d", err, len(subs))
	}
	if err := env.redis.SetCachedSubscribers(ctx, tenantID, subs, time.Minute); err != nil {
		t.Fatalf("set cached subscribers: %v", err)
	}
	rawCache, err := env.redis.Raw().Get(ctx, "subscribers:active:"+tenantID).Bytes()
	if err != nil {
		t.Fatalf("read raw redis cache: %v", err)
	}
	if bytes.Contains(rawCache, []byte("whsec_")) || bytes.Contains(rawCache, []byte(oldSecret)) {
		t.Fatalf("redis subscriber cache contains plaintext secret!")
	}

	// Rotate secret with 5-minute grace window.
	rotResp, rotRaw := doJSONRequest(t, http.MethodPost, ts.URL+"/subscribers/"+created.ID.String()+"/rotate-secret", token, nil, []byte(`{"grace_seconds":300}`))
	if rotResp.StatusCode != http.StatusOK {
		t.Fatalf("rotate secret: expected 200, got %d: %s", rotResp.StatusCode, string(rotRaw))
	}
	var rotated struct {
		Secret                  string     `json:"secret"`
		PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at"`
	}
	if err := json.Unmarshal(rotRaw, &rotated); err != nil {
		t.Fatalf("unmarshal rotated subscriber: %v", err)
	}
	newSecret := rotated.Secret
	if !strings.HasPrefix(newSecret, "whsec_") || newSecret == oldSecret {
		t.Fatalf("unexpected rotated secret: %q", newSecret)
	}
	if rotated.PreviousSecretExpiresAt == nil || !rotated.PreviousSecretExpiresAt.After(time.Now()) {
		t.Fatalf("expected future previous_secret_expires_at, got %v", rotated.PreviousSecretExpiresAt)
	}

	// Verify DB holds encrypted new + previous secrets.
	var curEnc, prevEnc []byte
	if err := env.store.Pool().QueryRow(ctx, `
		SELECT secret_encrypted, previous_secret_encrypted FROM subscribers WHERE id = $1
	`, created.ID).Scan(&curEnc, &prevEnc); err != nil {
		t.Fatalf("query rotated secrets: %v", err)
	}
	if gotCur, err := enc.DecryptString(curEnc); err != nil || gotCur != newSecret {
		t.Fatalf("current secret decrypt mismatch: err=%v", err)
	}
	if gotPrev, err := enc.DecryptString(prevEnc); err != nil || gotPrev != oldSecret {
		t.Fatalf("previous secret decrypt mismatch: err=%v", err)
	}

	// Deliver event via publisher -> Kafka -> worker -> receiver and verify dual HMAC signatures.
	pub, _ := newTestPublisher(t, env, topic)
	wkr := newTestWorker(t, env, enc, topic, "grp-sec-"+uuid.NewString()[:8], 3)

	wkrCtx, wkrCancel := context.WithCancel(ctx)
	defer wkrCancel()
	wkrDone := make(chan struct{})
	go func() {
		defer close(wkrDone)
		_ = wkr.Run(wkrCtx)
	}()

	evResp, evRaw := doJSONRequest(t, http.MethodPost, ts.URL+"/events", token, nil, []byte(`{"event_type":"secret.rotated_check","payload":{"ok":true}}`))
	if evResp.StatusCode != http.StatusAccepted {
		t.Fatalf("post event: expected 202, got %d: %s", evResp.StatusCode, string(evRaw))
	}

	if _, err := pub.ProcessOnce(ctx); err != nil {
		t.Fatalf("publisher ProcessOnce: %v", err)
	}

	waitUntil(t, 20*time.Second, "dual-signed webhook delivery", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) >= 1
	})

	wkrCancel()
	<-wkrDone

	mu.Lock()
	wh := received[0]
	mu.Unlock()
	tsH := wh.Headers.Get(webhook.HeaderTimestamp)
	sigH := wh.Headers.Get(webhook.HeaderSignature)
	if strings.Count(sigH, "v1=") != 2 {
		t.Fatalf("expected 2 v1= signatures during grace window, got %q", sigH)
	}
	if !webhook.VerifySignature(newSecret, tsH, sigH, wh.Body, time.Now(), 5*time.Minute) {
		t.Fatalf("signature did not verify against new secret: %q", sigH)
	}
	if !webhook.VerifySignature(oldSecret, tsH, sigH, wh.Body, time.Now(), 5*time.Minute) {
		t.Fatalf("signature did not verify against previous secret: %q", sigH)
	}
}

// 4. Redis Lua Rate Limiter & In-Flight Semaphore
func testRedisLuaRateLimiterAndInFlightSemaphore(t *testing.T, env *testEnv) {
	ctx := context.Background()

	// Concurrent rate limit burst cap test (slow refill so no tokens regenerate during burst).
	rlKey := "test-rl-" + uuid.NewString()
	const burst = 10
	const totalCallers = 40

	start := make(chan struct{})
	var allowedCount atomic.Int64
	var deniedCount atomic.Int64
	var wg sync.WaitGroup
	wg.Add(totalCallers)
	for i := 0; i < totalCallers; i++ {
		go func() {
			defer wg.Done()
			<-start
			res, err := env.redis.AllowRateLimit(ctx, rlKey, 0.1, burst)
			if err != nil {
				t.Errorf("AllowRateLimit error: %v", err)
				return
			}
			if res.Allowed {
				allowedCount.Add(1)
			} else {
				deniedCount.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if allowedCount.Load() != burst || deniedCount.Load() != totalCallers-burst {
		t.Fatalf("rate limit burst mismatch: allowed=%d denied=%d (want %d / %d)",
			allowedCount.Load(), deniedCount.Load(), burst, totalCallers-burst)
	}

	// Concurrent in-flight semaphore cap + automatic lease expiry test.
	subID := "sub-sem-" + uuid.NewString()
	const capLimit = 3
	const semCallers = 10

	startSem := make(chan struct{})
	var acquiredCount atomic.Int64
	wg.Add(semCallers)
	for i := 0; i < semCallers; i++ {
		delID := fmt.Sprintf("del-%d", i)
		go func(id string) {
			defer wg.Done()
			<-startSem
			ok, err := env.redis.AcquireInFlight(ctx, subID, id, capLimit, 250*time.Millisecond)
			if err != nil {
				t.Errorf("AcquireInFlight error: %v", err)
				return
			}
			if ok {
				acquiredCount.Add(1)
			}
		}(delID)
	}
	close(startSem)
	wg.Wait()

	if acquiredCount.Load() != capLimit {
		t.Fatalf("in-flight semaphore acquired=%d, want %d", acquiredCount.Load(), capLimit)
	}

	// Do NOT release — wait past lease TTL to simulate a crashed worker.
	time.Sleep(350 * time.Millisecond)

	// New deliveries must succeed because expired slots are pruned automatically.
	for i := 0; i < capLimit; i++ {
		ok, err := env.redis.AcquireInFlight(ctx, subID, fmt.Sprintf("reclaimed-%d", i), capLimit, 5*time.Second)
		if err != nil || !ok {
			t.Fatalf("expected slot %d to be reclaimed after TTL expiry (ok=%v, err=%v)", i, ok, err)
		}
	}
	cnt, err := env.redis.CountInFlight(ctx, subID)
	if err != nil || cnt != capLimit {
		t.Fatalf("expected CountInFlight=%d, got %d (err=%v)", capLimit, cnt, err)
	}
	if err := env.redis.ReleaseInFlight(ctx, subID, "reclaimed-0"); err != nil {
		t.Fatalf("ReleaseInFlight: %v", err)
	}
	cnt, err = env.redis.CountInFlight(ctx, subID)
	if err != nil || cnt != capLimit-1 {
		t.Fatalf("expected CountInFlight=%d after release, got %d (err=%v)", capLimit-1, cnt, err)
	}
}

// 5. Kafka event_id Partitioning & Redelivery Deduplication
func testKafkaPartitioningAndRedeliveryDedup(t *testing.T, env *testEnv) {
	ctx := context.Background()
	tenantID := "tenant-kafka-" + uuid.NewString()[:8]
	topic := "eventrelay.test.part." + uuid.NewString()[:8]
	env.createKafkaTopic(t, ctx, topic, 6)

	prod, err := kafka.NewProducer(env.KafkaBrokers, topic)
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	defer prod.Close()

	const numEvents = 30
	publishedIDs := make(map[string]bool, numEvents)
	for i := 0; i < numEvents; i++ {
		evID := uuid.NewString()
		publishedIDs[evID] = true
		val, _ := json.Marshal(kafka.EventEnvelope{
			EventID:   evID,
			TenantID:  tenantID,
			EventType: "order.created",
			Payload:   json.RawMessage(fmt.Sprintf(`{"i":%d}`, i)),
		})
		if err := prod.PublishEvent(ctx, topic, evID, val, ""); err != nil {
			t.Fatalf("publish event %d: %v", i, err)
		}
	}

	// Read raw records directly with franz-go to verify keys and partition spread.
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(env.KafkaBrokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("create raw kafka reader: %v", err)
	}
	defer reader.Close()

	partitionsSeen := make(map[int32]int)
	recordsRead := 0
	readDeadline := time.Now().Add(15 * time.Second)
	for recordsRead < numEvents && time.Now().Before(readDeadline) {
		pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
		fetches := reader.PollFetches(pctx)
		pcancel()
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			var ev kafka.EventEnvelope
			if err := json.Unmarshal(rec.Value, &ev); err != nil {
				t.Fatalf("unmarshal kafka record: %v", err)
			}
			if string(rec.Key) != ev.EventID {
				t.Fatalf("kafka record key %q != event_id %q", string(rec.Key), ev.EventID)
			}
			if !publishedIDs[ev.EventID] {
				t.Fatalf("unexpected event_id %q", ev.EventID)
			}
			partitionsSeen[rec.Partition]++
			recordsRead++
		}
	}
	if recordsRead != numEvents {
		t.Fatalf("expected to read %d records from kafka, got %d", numEvents, recordsRead)
	}
	if len(partitionsSeen) < 3 {
		t.Fatalf("expected events for same tenant_id spread across >=3 partitions, got %v", partitionsSeen)
	}

	// Verify HandleEvent redelivery creates EXACTLY ONE row in deliveries.
	enc := newTestEncryptor(t)
	secEnc, err := enc.EncryptString("whsec_dedup_test_secret")
	if err != nil {
		t.Fatalf("encrypt secret: %v", err)
	}
	sub, err := env.store.CreateSubscriber(ctx, db.CreateSubscriberInput{
		TenantID:        tenantID,
		Name:            "dedup-sub",
		URL:             "http://127.0.0.1:1/never-called",
		SecretEncrypted: secEnc,
		EventPatterns:   []string{"order.*"},
		MaxInFlight:     4,
		TimeoutMS:       5000,
		Active:          true,
	})
	if err != nil {
		t.Fatalf("create subscriber: %v", err)
	}

	dedupPayload := json.RawMessage(`{"order_id":"dup-1"}`)
	dedupHash, _ := webhook.CanonicalRequestHash("order.created", dedupPayload)
	evRes, err := env.store.CreateEventWithOutbox(ctx, db.CreateEventInput{
		TenantID:       tenantID,
		RequestHash:    dedupHash,
		EventType:      "order.created",
		Payload:        dedupPayload,
		Topic:          topic,
		ResponseStatus: 202,
	})
	if err != nil {
		t.Fatalf("create event: %v", err)
	}

	wkr := newTestWorker(t, env, enc, topic, "grp-dedup-"+uuid.NewString()[:8], 3)
	kafkaEnv := kafka.EventEnvelope{
		EventID:   evRes.Event.ID.String(),
		TenantID:  tenantID,
		EventType: "order.created",
		Payload:   dedupPayload,
	}
	if err := wkr.HandleEvent(ctx, kafkaEnv, ""); err != nil {
		t.Fatalf("first HandleEvent: %v", err)
	}
	if err := wkr.HandleEvent(ctx, kafkaEnv, ""); err != nil {
		t.Fatalf("second HandleEvent (redelivery): %v", err)
	}

	var deliveryCount int
	if err := env.store.Pool().QueryRow(ctx, `
		SELECT COUNT(*) FROM deliveries WHERE event_id = $1 AND subscriber_id = $2
	`, evRes.Event.ID, sub.ID).Scan(&deliveryCount); err != nil {
		t.Fatalf("count deliveries: %v", err)
	}
	if deliveryCount != 1 {
		t.Fatalf("expected exactly 1 delivery row after redelivery, got %d", deliveryCount)
	}
	// Mark this un-delivered test event's delivery dead so it doesn't interfere with later workers.
	_, _ = env.store.Pool().Exec(ctx, `UPDATE deliveries SET status = 'delivered' WHERE tenant_id = $1`, tenantID)
	_, _ = env.store.Pool().Exec(ctx, `UPDATE outbox SET status = 'published' WHERE tenant_id = $1`, tenantID)
}

// 6. End-to-End Flow, Retry, DLQ & Replay
func testEndToEndFlowRetryDLQAndReplay(t *testing.T, env *testEnv) {
	ctx := context.Background()
	tenantID := "tenant-e2e-" + uuid.NewString()[:8]
	topic := "eventrelay.test.e2e." + uuid.NewString()[:8]
	env.createKafkaTopic(t, ctx, topic, 6)

	token := mintTestJWT(t, tenantID, "key-e2e-1")
	enc := newTestEncryptor(t)
	ts, hub := newTestAPIServer(t, env, enc, topic)
	pub, _ := newTestPublisher(t, env, topic)
	wkr := newTestWorker(t, env, enc, topic, "grp-e2e-"+uuid.NewString()[:8], 3)

	// Start worker loops in background.
	wkrCtx, wkrCancel := context.WithCancel(ctx)
	wkrDone := make(chan struct{})
	go func() {
		defer close(wkrDone)
		_ = wkr.Run(wkrCtx)
	}()
	defer func() {
		wkrCancel()
		<-wkrDone
	}()

	// Configurable receiver server.
	var statusCode atomic.Int32
	statusCode.Store(http.StatusOK)
	var mu sync.Mutex
	var received []capturedWebhook
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		received = append(received, capturedWebhook{Headers: r.Header.Clone(), Body: b})
		mu.Unlock()
		w.WriteHeader(int(statusCode.Load()))
	}))
	defer receiver.Close()

	// Create subscriber.
	createSubBody, _ := json.Marshal(map[string]any{
		"name":           "e2e-sub",
		"url":            receiver.URL + "/webhook",
		"event_patterns": []string{"e2e.*"},
		"max_in_flight":  8,
		"timeout_ms":     5000,
	})
	subResp, subRaw := doJSONRequest(t, http.MethodPost, ts.URL+"/subscribers", token, nil, createSubBody)
	if subResp.StatusCode != http.StatusCreated {
		t.Fatalf("create subscriber: expected 201, got %d: %s", subResp.StatusCode, string(subRaw))
	}
	var sub struct {
		ID     uuid.UUID `json:"id"`
		Secret string    `json:"secret"`
	}
	if err := json.Unmarshal(subRaw, &sub); err != nil {
		t.Fatalf("unmarshal subscriber: %v", err)
	}

	// --- Subtest A: Happy path + traceparent + live WS status event ---
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws?token=" + token
	wsConn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer func() { _ = wsConn.Close(websocket.StatusNormalClosure, "done") }()

	waitUntil(t, 5*time.Second, "ws tenant subscription active", func() bool {
		return hub.TenantSubscriptionCount() >= 1
	})

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	inTraceparent := "00-" + traceID + "-00f067aa0ba902b7-01"
	evResp, evRaw := doJSONRequest(t, http.MethodPost, ts.URL+"/events", token, map[string]string{
		"traceparent": inTraceparent,
	}, []byte(`{"event_type":"e2e.happy","payload":{"hello":"world"}}`))
	if evResp.StatusCode != http.StatusAccepted {
		t.Fatalf("post happy event: %d %s", evResp.StatusCode, string(evRaw))
	}
	var evCreated struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(evRaw, &evCreated); err != nil {
		t.Fatalf("unmarshal happy event: %v", err)
	}

	if _, err := pub.ProcessOnce(ctx); err != nil {
		t.Fatalf("publisher ProcessOnce (happy): %v", err)
	}

	waitUntil(t, 15*time.Second, "happy webhook delivered", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) >= 1
	})

	mu.Lock()
	wh := received[0]
	mu.Unlock()
	if gotEvID := wh.Headers.Get(webhook.HeaderEventID); gotEvID != evCreated.EventID {
		t.Fatalf("X-EventRelay-Event-Id=%q, want %q", gotEvID, evCreated.EventID)
	}
	if wh.Headers.Get(webhook.HeaderDeliveryID) == "" {
		t.Fatalf("expected non-empty X-EventRelay-Delivery-Id")
	}
	if tp := wh.Headers.Get(webhook.HeaderTrace); !strings.HasPrefix(tp, "00-"+traceID+"-") {
		t.Fatalf("expected propagated traceparent starting with 00-%s-, got %q", traceID, tp)
	}
	if !webhook.VerifySignature(sub.Secret, wh.Headers.Get(webhook.HeaderTimestamp), wh.Headers.Get(webhook.HeaderSignature), wh.Body, time.Now(), 5*time.Minute) {
		t.Fatalf("happy path HMAC signature verification failed")
	}

	// Read WS messages until we receive delivered status for evCreated.EventID.
	wsDelivered := false
	wsDeadline := time.Now().Add(10 * time.Second)
	for !wsDelivered && time.Now().Before(wsDeadline) {
		rctx, rcancel := context.WithTimeout(ctx, 2*time.Second)
		_, data, err := wsConn.Read(rctx)
		rcancel()
		if err != nil {
			t.Fatalf("ws read error waiting for delivered status: %v", err)
		}
		var se redisx.StatusEvent
		if err := json.Unmarshal(data, &se); err != nil {
			t.Fatalf("unmarshal ws status event: %v", err)
		}
		if se.EventID == evCreated.EventID && se.Status == db.DeliveryStatusDelivered {
			wsDelivered = true
		}
	}
	if !wsDelivered {
		t.Fatalf("did not receive WS delivered status for event %s", evCreated.EventID)
	}

	// --- Subtest B: Retry (503) -> DLQ -> Replay -> Delivered ---
	statusCode.Store(http.StatusServiceUnavailable)
	mu.Lock()
	received = nil
	mu.Unlock()

	ev503Resp, ev503Raw := doJSONRequest(t, http.MethodPost, ts.URL+"/events", token, nil, []byte(`{"event_type":"e2e.retry_dlq","payload":{"case":"503"}}`))
	if ev503Resp.StatusCode != http.StatusAccepted {
		t.Fatalf("post 503 event: %d %s", ev503Resp.StatusCode, string(ev503Raw))
	}
	var ev503 struct {
		EventID string `json:"event_id"`
	}
	_ = json.Unmarshal(ev503Raw, &ev503)

	if _, err := pub.ProcessOnce(ctx); err != nil {
		t.Fatalf("publisher ProcessOnce (503): %v", err)
	}

	var dlqRow db.DeadLetter
	waitUntil(t, 20*time.Second, "503 event moved to dead_letters after max_attempts", func() bool {
		evID, _ := uuid.Parse(ev503.EventID)
		rows, err := env.store.ListDeadLetters(ctx, tenantID, false, 10, 0)
		if err != nil {
			return false
		}
		for _, r := range rows {
			if r.EventID == evID {
				dlqRow = r
				return true
			}
		}
		return false
	})

	if dlqRow.Reason != "max_attempts_exceeded" {
		t.Fatalf("expected DLQ reason max_attempts_exceeded, got %q", dlqRow.Reason)
	}
	attempts, err := env.store.ListDeliveryAttempts(ctx, tenantID, dlqRow.DeliveryID)
	if err != nil || len(attempts) != 3 {
		t.Fatalf("expected 3 delivery attempts for 503 event, got %d (err=%v)", len(attempts), err)
	}

	// Switch receiver to 200 and replay via API.
	statusCode.Store(http.StatusOK)
	mu.Lock()
	received = nil
	mu.Unlock()

	replayResp, replayRaw := doJSONRequest(t, http.MethodPost, ts.URL+"/dlq/"+dlqRow.ID.String()+"/replay", token, nil, nil)
	if replayResp.StatusCode != http.StatusOK {
		t.Fatalf("replay dlq: expected 200, got %d: %s", replayResp.StatusCode, string(replayRaw))
	}

	waitUntil(t, 15*time.Second, "replayed delivery delivered", func() bool {
		evID, _ := uuid.Parse(ev503.EventID)
		dels, err := env.store.ListDeliveries(ctx, db.DeliveryFilter{
			TenantID: tenantID,
			EventID:  &evID,
		})
		return err == nil && len(dels) == 1 && dels[0].Status == db.DeliveryStatusDelivered
	})

	updatedDLQ, err := env.store.GetDeadLetter(ctx, tenantID, dlqRow.ID)
	if err != nil || updatedDLQ.ReplayedAt == nil {
		t.Fatalf("expected dead_letters.replayed_at to be set after replay (err=%v, replayed_at=%v)", err, updatedDLQ.ReplayedAt)
	}
	mu.Lock()
	replayedCount := len(received)
	mu.Unlock()
	if replayedCount < 1 {
		t.Fatalf("expected receiver to get replayed webhook")
	}

	// --- Subtest C: Permanent 4xx goes straight to DLQ on attempt 1 ---
	statusCode.Store(http.StatusBadRequest)
	mu.Lock()
	received = nil
	mu.Unlock()

	ev400Resp, ev400Raw := doJSONRequest(t, http.MethodPost, ts.URL+"/events", token, nil, []byte(`{"event_type":"e2e.permanent_4xx","payload":{"case":"400"}}`))
	if ev400Resp.StatusCode != http.StatusAccepted {
		t.Fatalf("post 400 event: %d %s", ev400Resp.StatusCode, string(ev400Raw))
	}
	var ev400 struct {
		EventID string `json:"event_id"`
	}
	_ = json.Unmarshal(ev400Raw, &ev400)

	if _, err := pub.ProcessOnce(ctx); err != nil {
		t.Fatalf("publisher ProcessOnce (400): %v", err)
	}

	var dlq400 db.DeadLetter
	waitUntil(t, 15*time.Second, "400 event moved straight to dead_letters", func() bool {
		evID, _ := uuid.Parse(ev400.EventID)
		rows, err := env.store.ListDeadLetters(ctx, tenantID, false, 10, 0)
		if err != nil {
			return false
		}
		for _, r := range rows {
			if r.EventID == evID {
				dlq400 = r
				return true
			}
		}
		return false
	})

	if dlq400.Reason != "permanent_4xx" {
		t.Fatalf("expected DLQ reason permanent_4xx, got %q", dlq400.Reason)
	}
	if dlq400.LastStatusCode == nil || *dlq400.LastStatusCode != http.StatusBadRequest {
		t.Fatalf("expected last_status_code=400, got %v", dlq400.LastStatusCode)
	}
	attempts400, err := env.store.ListDeliveryAttempts(ctx, tenantID, dlq400.DeliveryID)
	if err != nil || len(attempts400) != 1 {
		t.Fatalf("expected exactly 1 delivery attempt for permanent 400, got %d (err=%v)", len(attempts400), err)
	}
}
