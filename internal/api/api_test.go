package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"eventrelay/internal/auth"
	"eventrelay/internal/config"
	"eventrelay/internal/crypto"
	"eventrelay/internal/db"
	"eventrelay/internal/redisx"
	"eventrelay/internal/telemetry"
)

type fakeStore struct {
	mu sync.Mutex

	pingErr error

	events    map[uuid.UUID]db.Event
	idemIndex map[string]uuid.UUID // tenant|key -> eventID
	subs      map[uuid.UUID]db.Subscriber
	dlq       map[uuid.UUID]db.DeadLetter
	stats     db.Stats
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		events:    make(map[uuid.UUID]db.Event),
		idemIndex: make(map[string]uuid.UUID),
		subs:      make(map[uuid.UUID]db.Subscriber),
		dlq:       make(map[uuid.UUID]db.DeadLetter),
	}
}

func (f *fakeStore) Ping(context.Context) error { return f.pingErr }

func (f *fakeStore) CreateEventWithOutbox(_ context.Context, in db.CreateEventInput) (db.CreateEventResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if in.IdempotencyKey != nil {
		k := in.TenantID + "|" + *in.IdempotencyKey
		if existingID, ok := f.idemIndex[k]; ok {
			ev := f.events[existingID]
			if !bytes.Equal(ev.RequestHash, in.RequestHash) {
				return db.CreateEventResult{}, db.ErrIdempotencyConflict
			}
			return db.CreateEventResult{
				Event:          ev,
				Replayed:       true,
				ResponseStatus: ev.ResponseStatus,
				ResponseBody:   ev.ResponseBody,
			}, nil
		}
	}
	ev := db.Event{
		ID:             in.ID,
		TenantID:       in.TenantID,
		IdempotencyKey: in.IdempotencyKey,
		RequestHash:    in.RequestHash,
		ResponseStatus: in.ResponseStatus,
		ResponseBody:   in.ResponseBody,
		EventType:      in.EventType,
		Payload:        in.Payload,
		Traceparent:    in.Traceparent,
		CreatedAt:      time.Now().UTC(),
	}
	f.events[ev.ID] = ev
	if in.IdempotencyKey != nil {
		f.idemIndex[in.TenantID+"|"+*in.IdempotencyKey] = ev.ID
	}
	return db.CreateEventResult{
		Event:          ev,
		Replayed:       false,
		ResponseStatus: ev.ResponseStatus,
		ResponseBody:   ev.ResponseBody,
	}, nil
}

func (f *fakeStore) GetEvent(_ context.Context, tenantID string, eventID uuid.UUID) (db.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ev, ok := f.events[eventID]
	if !ok || (tenantID != "" && ev.TenantID != tenantID) {
		return db.Event{}, db.ErrNotFound
	}
	return ev, nil
}

func (f *fakeStore) ListEvents(_ context.Context, tenantID string, _, _ int) ([]db.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []db.Event
	for _, ev := range f.events {
		if ev.TenantID == tenantID {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (f *fakeStore) CreateSubscriber(_ context.Context, in db.CreateSubscriberInput) (db.Subscriber, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now().UTC()
	sub := db.Subscriber{
		ID:              in.ID,
		TenantID:        in.TenantID,
		Name:            in.Name,
		URL:             in.URL,
		SecretEncrypted: in.SecretEncrypted,
		EventPatterns:   in.EventPatterns,
		MaxInFlight:     in.MaxInFlight,
		TimeoutMS:       in.TimeoutMS,
		Active:          in.Active,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	f.subs[sub.ID] = sub
	return sub, nil
}

func (f *fakeStore) GetSubscriber(_ context.Context, tenantID string, id uuid.UUID) (db.Subscriber, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sub, ok := f.subs[id]
	if !ok || sub.TenantID != tenantID {
		return db.Subscriber{}, db.ErrNotFound
	}
	return sub, nil
}

func (f *fakeStore) ListSubscribers(_ context.Context, tenantID string) ([]db.Subscriber, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []db.Subscriber
	for _, sub := range f.subs {
		if sub.TenantID == tenantID {
			out = append(out, sub)
		}
	}
	return out, nil
}

func (f *fakeStore) UpdateSubscriber(_ context.Context, tenantID string, id uuid.UUID, in db.UpdateSubscriberInput) (db.Subscriber, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sub, ok := f.subs[id]
	if !ok || sub.TenantID != tenantID {
		return db.Subscriber{}, db.ErrNotFound
	}
	if in.Name != nil {
		sub.Name = *in.Name
	}
	if in.URL != nil {
		sub.URL = *in.URL
	}
	if in.EventPatterns != nil {
		sub.EventPatterns = in.EventPatterns
	}
	if in.MaxInFlight != nil {
		sub.MaxInFlight = *in.MaxInFlight
	}
	if in.TimeoutMS != nil {
		sub.TimeoutMS = *in.TimeoutMS
	}
	if in.Active != nil {
		sub.Active = *in.Active
	}
	sub.UpdatedAt = time.Now().UTC()
	f.subs[id] = sub
	return sub, nil
}

func (f *fakeStore) DeleteSubscriber(_ context.Context, tenantID string, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	sub, ok := f.subs[id]
	if !ok || sub.TenantID != tenantID {
		return db.ErrNotFound
	}
	delete(f.subs, id)
	return nil
}

func (f *fakeStore) RotateSubscriberSecret(_ context.Context, tenantID string, id uuid.UUID, newSecretEncrypted []byte, grace time.Duration) (db.Subscriber, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sub, ok := f.subs[id]
	if !ok || sub.TenantID != tenantID {
		return db.Subscriber{}, db.ErrNotFound
	}
	now := time.Now().UTC()
	exp := now.Add(grace)
	sub.PreviousSecretEncrypted = sub.SecretEncrypted
	sub.SecretEncrypted = newSecretEncrypted
	sub.SecretRotatedAt = &now
	sub.PreviousSecretExpiresAt = &exp
	sub.UpdatedAt = now
	f.subs[id] = sub
	return sub, nil
}

func (f *fakeStore) ListDeliveries(context.Context, db.DeliveryFilter) ([]db.Delivery, error) {
	return nil, nil
}

func (f *fakeStore) ListDeliveryAttempts(context.Context, string, uuid.UUID) ([]db.DeliveryAttempt, error) {
	return nil, nil
}

func (f *fakeStore) ListDeadLetters(_ context.Context, tenantID string, includeReplayed bool, _, _ int) ([]db.DeadLetter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []db.DeadLetter
	for _, dl := range f.dlq {
		if dl.TenantID == tenantID && (includeReplayed || dl.ReplayedAt == nil) {
			out = append(out, dl)
		}
	}
	return out, nil
}

func (f *fakeStore) GetDeadLetter(_ context.Context, tenantID string, dlqID uuid.UUID) (db.DeadLetter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dl, ok := f.dlq[dlqID]
	if !ok || dl.TenantID != tenantID {
		return db.DeadLetter{}, db.ErrNotFound
	}
	return dl, nil
}

func (f *fakeStore) ReplayDeadLetter(_ context.Context, tenantID string, dlqID uuid.UUID) (db.DeadLetter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dl, ok := f.dlq[dlqID]
	if !ok || dl.TenantID != tenantID {
		return db.DeadLetter{}, db.ErrNotFound
	}
	now := time.Now().UTC()
	dl.ReplayedAt = &now
	f.dlq[dlqID] = dl
	return dl, nil
}

func (f *fakeStore) ReplayAllDeadLetters(_ context.Context, tenantID string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var count int64
	now := time.Now().UTC()
	for id, dl := range f.dlq {
		if dl.TenantID == tenantID && dl.ReplayedAt == nil {
			dl.ReplayedAt = &now
			f.dlq[id] = dl
			count++
		}
	}
	return count, nil
}

func (f *fakeStore) GetStats(context.Context, string) (db.Stats, error) {
	return f.stats, nil
}

type fakeRedis struct {
	mu           sync.Mutex
	pingErr      error
	allow        bool
	remaining    int64
	retryAfter   time.Duration
	invalidated  []string
	published    []redisx.StatusEvent
	lastLimitKey string
}

func newFakeRedis() *fakeRedis {
	return &fakeRedis{allow: true, remaining: 99}
}

func (f *fakeRedis) Ping(context.Context) error { return f.pingErr }

func (f *fakeRedis) AllowRateLimit(_ context.Context, key string, _ float64, _ int) (redisx.RateLimitResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastLimitKey = key
	return redisx.RateLimitResult{Allowed: f.allow, Remaining: f.remaining, RetryAfter: f.retryAfter}, nil
}

func (f *fakeRedis) InvalidateSubscribers(_ context.Context, tenantID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.invalidated = append(f.invalidated, tenantID)
	return nil
}

func (f *fakeRedis) PublishStatus(_ context.Context, ev redisx.StatusEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, ev)
	return nil
}

type fakeHub struct {
	lastTenant string
}

func (h *fakeHub) ServeWS(w http.ResponseWriter, _ *http.Request, tenantID string) {
	h.lastTenant = tenantID
	w.WriteHeader(http.StatusSwitchingProtocols)
}

func newTestServer(t *testing.T) (*Server, *fakeStore, *fakeRedis, *fakeHub, *crypto.Encryptor, string) {
	t.Helper()
	keyB64, err := crypto.GenerateKeyBase64()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	enc, err := crypto.NewEncryptor(keyB64)
	if err != nil {
		t.Fatalf("new encryptor: %v", err)
	}
	jwtSecret := "test-jwt-secret-12345"
	cfg := config.APIConfig{
		CommonConfig: config.CommonConfig{
			JWTSecret:             jwtSecret,
			KafkaTopic:            "eventrelay.events",
			RateLimitRPS:          100,
			RateLimitBurst:        200,
			SecretRotationGrace:   24 * time.Hour,
			SubscriberInFlightCap: 16,
			HTTPTimeout:           5 * time.Second,
		},
		HTTPAddr: ":0",
	}
	st := newFakeStore()
	rd := newFakeRedis()
	hub := &fakeHub{}
	metrics := telemetry.NewMetrics("eventrelay-api-test")
	srv := NewServer(cfg, st, rd, enc, hub, telemetry.NewLogger("test", "error"), metrics)
	return srv, st, rd, hub, enc, jwtSecret
}

func mint(t *testing.T, secret, tenant, apiKey string) string {
	t.Helper()
	tok, err := auth.MintToken(secret, tenant, apiKey, time.Hour)
	if err != nil {
		t.Fatalf("mint token: %v", err)
	}
	return tok
}

func TestPublicEndpoints(t *testing.T) {
	srv, st, _, _, _, _ := newTestServer(t)

	// Healthy
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	// Degraded when postgres down
	st.pingErr = errors.New("db down")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("healthz expected 503 when db down, got %d", rec.Code)
	}

	// Metrics
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "eventrelay_") {
		t.Fatalf("metrics unexpected: code=%d", rec.Code)
	}

	// Dashboard
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dashboard", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "EventRelay") {
		t.Fatalf("dashboard unexpected: code=%d", rec.Code)
	}
}

func TestEventsIdempotencyAndConflict(t *testing.T) {
	srv, _, rd, _, _, secret := newTestServer(t)
	tok := mint(t, secret, "tenant-1", "key-1")

	body1 := `{"event_type":"order.created","payload":{"b":2,"a":1}}`
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body1))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Idempotency-Key", "idem-1")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("first POST /events expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Idempotent-Replayed") != "" {
		t.Fatalf("first request should not set Idempotent-Replayed header")
	}
	firstResp := rec.Body.String()

	if len(rd.published) != 1 || rd.published[0].Status != "queued" || rd.published[0].TenantID != "tenant-1" {
		t.Fatalf("expected 1 queued status event published, got %+v", rd.published)
	}

	// Replay with canonically identical payload (different key ordering)
	body2 := `{"event_type":"order.created","payload":{"a":1,"b":2}}`
	req2 := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body2))
	req2.Header.Set("Authorization", "Bearer "+tok)
	req2.Header.Set("Idempotency-Key", "idem-1")
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusAccepted {
		t.Fatalf("replay expected 202, got %d: %s", rec2.Code, rec2.Body.String())
	}
	if rec2.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay missing Idempotent-Replayed: true")
	}
	if rec2.Body.String() != firstResp {
		t.Fatalf("replay body mismatch: got %s, want %s", rec2.Body.String(), firstResp)
	}

	// Conflict with same key, different payload
	body3 := `{"event_type":"order.created","payload":{"a":999}}`
	req3 := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body3))
	req3.Header.Set("Authorization", "Bearer "+tok)
	req3.Header.Set("Idempotency-Key", "idem-1")
	rec3 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec3, req3)

	if rec3.Code != http.StatusConflict {
		t.Fatalf("conflict expected 409, got %d: %s", rec3.Code, rec3.Body.String())
	}
}

func TestRateLimit429(t *testing.T) {
	srv, _, rd, _, _, secret := newTestServer(t)
	tok := mint(t, secret, "tenant-1", "key-rl")
	rd.allow = false
	rd.remaining = 0
	rd.retryAfter = 1500 * time.Millisecond

	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "2" {
		t.Fatalf("expected Retry-After: 2, got %q", rec.Header().Get("Retry-After"))
	}
	if rec.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("expected X-RateLimit-Remaining: 0, got %q", rec.Header().Get("X-RateLimit-Remaining"))
	}
	if rd.lastLimitKey != "key-rl" {
		t.Fatalf("expected rate limit key key-rl, got %q", rd.lastLimitKey)
	}
}

func TestSubscriberSecretEncryptionAndRotation(t *testing.T) {
	srv, st, rd, _, enc, secret := newTestServer(t)
	tok := mint(t, secret, "tenant-sec", "key-sec")

	// Create subscriber
	req := httptest.NewRequest(http.MethodPost, "/subscribers", strings.NewReader(`{
		"name": "orders-hook",
		"url": "https://example.com/webhook",
		"event_patterns": ["order.*"]
	}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("create sub expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "secret_encrypted") {
		t.Fatalf("response leaked secret_encrypted: %s", rec.Body.String())
	}

	var created map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	plainSecret, _ := created["secret"].(string)
	if !strings.HasPrefix(plainSecret, crypto.SecretPrefix) {
		t.Fatalf("expected generated whsec_ secret, got %q", plainSecret)
	}
	subID, _ := uuid.Parse(created["id"].(string))

	// Stored secret must be encrypted, NOT plaintext
	stored := st.subs[subID]
	if string(stored.SecretEncrypted) == plainSecret {
		t.Fatalf("plaintext secret was stored in DB!")
	}
	decrypted, err := enc.DecryptString(stored.SecretEncrypted)
	if err != nil || decrypted != plainSecret {
		t.Fatalf("decrypt stored secret failed: err=%v got=%q want=%q", err, decrypted, plainSecret)
	}

	// GET subscriber must NOT expose secret or secret_encrypted
	getReq := httptest.NewRequest(http.MethodGet, "/subscribers/"+subID.String(), nil)
	getReq.Header.Set("Authorization", "Bearer "+tok)
	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("get sub expected 200, got %d", getRec.Code)
	}
	if strings.Contains(getRec.Body.String(), "secret") {
		t.Fatalf("GET /subscribers/{id} leaked secret field: %s", getRec.Body.String())
	}

	// Rotate secret with explicit grace_seconds=0 -> 400 Bad Request
	zeroReq := httptest.NewRequest(http.MethodPost, "/subscribers/"+subID.String()+"/rotate-secret", strings.NewReader(`{"grace_seconds":0}`))
	zeroReq.Header.Set("Authorization", "Bearer "+tok)
	zeroRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(zeroRec, zeroReq)
	if zeroRec.Code != http.StatusBadRequest {
		t.Fatalf("rotate with grace_seconds=0 expected 400, got %d: %s", zeroRec.Code, zeroRec.Body.String())
	}

	// Rotate secret
	rotReq := httptest.NewRequest(http.MethodPost, "/subscribers/"+subID.String()+"/rotate-secret", strings.NewReader(`{"grace_seconds":3600}`))
	rotReq.Header.Set("Authorization", "Bearer "+tok)
	rotRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rotRec, rotReq)
	if rotRec.Code != http.StatusOK {
		t.Fatalf("rotate expected 200, got %d: %s", rotRec.Code, rotRec.Body.String())
	}
	var rotated map[string]any
	if err := json.Unmarshal(rotRec.Body.Bytes(), &rotated); err != nil {
		t.Fatalf("unmarshal rotated: %v", err)
	}
	newSecret, _ := rotated["secret"].(string)
	if !strings.HasPrefix(newSecret, crypto.SecretPrefix) || newSecret == plainSecret {
		t.Fatalf("expected distinct new whsec_ secret, got %q", newSecret)
	}
	if rotated["secret_rotated_at"] == nil || rotated["previous_secret_expires_at"] == nil {
		t.Fatalf("rotate response missing timestamps: %+v", rotated)
	}
	if len(rd.invalidated) != 2 {
		t.Fatalf("expected 2 cache invalidations (create + rotate), got %v", rd.invalidated)
	}
}

func TestDLQReplayAndWSAuthQueryParam(t *testing.T) {
	srv, st, rd, hub, _, secret := newTestServer(t)
	tok := mint(t, secret, "tenant-dlq", "key-dlq")

	dlID := uuid.New()
	st.dlq[dlID] = db.DeadLetter{
		ID:           dlID,
		DeliveryID:   uuid.New(),
		EventID:      uuid.New(),
		SubscriberID: uuid.New(),
		TenantID:     "tenant-dlq",
		Reason:       "max_attempts_exhausted",
	}

	// Replay single DLQ item
	req := httptest.NewRequest(http.MethodPost, "/dlq/"+dlID.String()+"/replay", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("replay expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(rd.published) != 1 || rd.published[0].Type != "dlq_replayed" {
		t.Fatalf("expected dlq_replayed status event, got %+v", rd.published)
	}

	// WS auth via ?token= query param
	wsReq := httptest.NewRequest(http.MethodGet, "/ws?token="+tok, nil)
	wsRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(wsRec, wsReq)
	if wsRec.Code != http.StatusSwitchingProtocols {
		t.Fatalf("ws expected 101, got %d: %s", wsRec.Code, wsRec.Body.String())
	}
	if hub.lastTenant != "tenant-dlq" {
		t.Fatalf("expected ws tenant tenant-dlq, got %q", hub.lastTenant)
	}

	// Missing token -> 401
	unauthRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "/events", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		b, _ := io.ReadAll(unauthRec.Body)
		t.Fatalf("expected 401, got %d: %s", unauthRec.Code, b)
	}
}
