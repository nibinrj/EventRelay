package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"eventrelay/internal/auth"
	"eventrelay/internal/crypto"
	"eventrelay/internal/db"
	"eventrelay/internal/redisx"
	"eventrelay/internal/telemetry"
	"eventrelay/internal/webhook"
)

const maxJSONBodyBytes = 1 << 20 // 1 MiB

// subscriberResponse omits secret_encrypted and previous_secret_encrypted from all API responses.
// Secret is populated ONLY on create and rotate-secret responses.
type subscriberResponse struct {
	ID                      uuid.UUID  `json:"id"`
	TenantID                string     `json:"tenant_id"`
	Name                    string     `json:"name"`
	URL                     string     `json:"url"`
	Secret                  string     `json:"secret,omitempty"`
	SecretRotatedAt         *time.Time `json:"secret_rotated_at,omitempty"`
	PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at,omitempty"`
	EventPatterns           []string   `json:"event_patterns"`
	MaxInFlight             int        `json:"max_in_flight"`
	TimeoutMS               int        `json:"timeout_ms"`
	Active                  bool       `json:"active"`
	CreatedAt               time.Time  `json:"created_at"`
	UpdatedAt               time.Time  `json:"updated_at"`
}

func toSubscriberResponse(sub db.Subscriber, plaintextSecret string) subscriberResponse {
	patterns := sub.EventPatterns
	if patterns == nil {
		patterns = []string{}
	}
	return subscriberResponse{
		ID:                      sub.ID,
		TenantID:                sub.TenantID,
		Name:                    sub.Name,
		URL:                     sub.URL,
		Secret:                  plaintextSecret,
		SecretRotatedAt:         sub.SecretRotatedAt,
		PreviousSecretExpiresAt: sub.PreviousSecretExpiresAt,
		EventPatterns:           patterns,
		MaxInFlight:             sub.MaxInFlight,
		TimeoutMS:               sub.TimeoutMS,
		Active:                  sub.Active,
		CreatedAt:               sub.CreatedAt,
		UpdatedAt:               sub.UpdatedAt,
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	checks := map[string]string{
		"postgres": "ok",
		"redis":    "ok",
	}
	healthy := true

	if err := s.store.Ping(ctx); err != nil {
		checks["postgres"] = err.Error()
		healthy = false
	}
	if err := s.redis.Ping(ctx); err != nil {
		checks["redis"] = err.Error()
		healthy = false
	}

	status := http.StatusOK
	overall := "ok"
	if !healthy {
		status = http.StatusServiceUnavailable
		overall = "degraded"
	}
	writeJSON(w, status, map[string]any{
		"status": overall,
		"checks": checks,
	})
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	if tenantID == "" {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if s.hub == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "websocket hub unavailable")
		return
	}
	s.hub.ServeWS(w, r, tenantID)
}

// --- Events ---

type createEventRequest struct {
	EventType string          `json:"event_type"`
	Payload   json.RawMessage `json:"payload"`
}

func (s *Server) handleCreateEvent(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	tenantID := auth.TenantIDFromContext(r.Context())

	var req createEventRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	req.EventType = strings.TrimSpace(req.EventType)
	if req.EventType == "" {
		writeJSONError(w, http.StatusBadRequest, "event_type is required")
		return
	}
	if len(bytes.TrimSpace(req.Payload)) == 0 || !json.Valid(req.Payload) {
		writeJSONError(w, http.StatusBadRequest, "payload must be valid JSON")
		return
	}

	reqHash, err := webhook.CanonicalRequestHash(req.EventType, req.Payload)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid payload: "+err.Error())
		return
	}

	var idemKey *string
	if rawKey := strings.TrimSpace(r.Header.Get("Idempotency-Key")); rawKey != "" {
		idemKey = &rawKey
	}

	eventID := uuid.New()
	now := time.Now().UTC()
	respBody, err := json.Marshal(map[string]any{
		"event_id":   eventID.String(),
		"event_type": req.EventType,
		"status":     "queued",
		"created_at": now.Format(time.RFC3339Nano),
	})
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to encode response")
		return
	}

	traceparent := telemetry.InjectTraceparent(r.Context())
	res, err := s.store.CreateEventWithOutbox(r.Context(), db.CreateEventInput{
		ID:             eventID,
		TenantID:       tenantID,
		IdempotencyKey: idemKey,
		RequestHash:    reqHash,
		EventType:      req.EventType,
		Payload:        req.Payload,
		Topic:          s.cfg.KafkaTopic,
		Traceparent:    traceparent,
		ResponseStatus: http.StatusAccepted,
		ResponseBody:   respBody,
	})
	if err != nil {
		if errors.Is(err, db.ErrIdempotencyConflict) {
			s.recordIngest("conflict", http.StatusConflict, start)
			writeJSONError(w, http.StatusConflict, err.Error())
			return
		}
		s.recordIngest("error", http.StatusInternalServerError, start)
		s.logger.Error("create event failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to store event")
		return
	}

	if res.Replayed {
		s.recordIngest("replayed", res.ResponseStatus, start)
		w.Header().Set("Idempotent-Replayed", "true")
		writeRawJSON(w, res.ResponseStatus, res.ResponseBody)
		return
	}

	s.recordIngest("created", res.ResponseStatus, start)
	// Best-effort real-time status event publish for live dashboards.
	if pubErr := s.redis.PublishStatus(r.Context(), redisx.StatusEvent{
		Type:      "event_ingested",
		TenantID:  tenantID,
		EventID:   res.Event.ID.String(),
		Status:    "queued",
		Timestamp: now,
	}); pubErr != nil {
		s.logger.Warn("failed to publish queued status event", "tenant_id", tenantID, "event_id", res.Event.ID, "err", pubErr)
	}

	writeRawJSON(w, res.ResponseStatus, res.ResponseBody)
}

func (s *Server) recordIngest(result string, status int, start time.Time) {
	if s.metrics == nil {
		return
	}
	if s.metrics.EventsIngestedTotal != nil {
		s.metrics.EventsIngestedTotal.WithLabelValues(result).Inc()
	}
	if s.metrics.IngestDurationSeconds != nil {
		s.metrics.IngestDurationSeconds.WithLabelValues(strconv.Itoa(status)).Observe(time.Since(start).Seconds())
	}
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	limit, offset := parsePagination(r)

	events, err := s.store.ListEvents(r.Context(), tenantID, limit, offset)
	if err != nil {
		s.logger.Error("list events failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list events")
		return
	}
	if events == nil {
		events = []db.Event{}
	}
	writeJSON(w, http.StatusOK, events)
}

func (s *Server) handleGetEvent(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid event id")
		return
	}

	ev, err := s.store.GetEvent(r.Context(), tenantID, id)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "event not found")
			return
		}
		s.logger.Error("get event failed", "tenant_id", tenantID, "event_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to fetch event")
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

// --- Deliveries & Stats ---

func (s *Server) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	limit, offset := parsePagination(r)
	q := r.URL.Query()

	filter := db.DeliveryFilter{
		TenantID: tenantID,
		Status:   strings.TrimSpace(q.Get("status")),
		Limit:    limit,
		Offset:   offset,
	}
	if raw := strings.TrimSpace(q.Get("event_id")); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid event_id")
			return
		}
		filter.EventID = &id
	}
	if raw := strings.TrimSpace(q.Get("subscriber_id")); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid subscriber_id")
			return
		}
		filter.SubscriberID = &id
	}

	deliveries, err := s.store.ListDeliveries(r.Context(), filter)
	if err != nil {
		s.logger.Error("list deliveries failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list deliveries")
		return
	}
	if deliveries == nil {
		deliveries = []db.Delivery{}
	}
	writeJSON(w, http.StatusOK, deliveries)
}

func (s *Server) handleListDeliveryAttempts(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid delivery id")
		return
	}

	attempts, err := s.store.ListDeliveryAttempts(r.Context(), tenantID, id)
	if err != nil {
		s.logger.Error("list delivery attempts failed", "tenant_id", tenantID, "delivery_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list delivery attempts")
		return
	}
	if attempts == nil {
		attempts = []db.DeliveryAttempt{}
	}
	writeJSON(w, http.StatusOK, attempts)
}

func (s *Server) handleGetStats(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	stats, err := s.store.GetStats(r.Context(), tenantID)
	if err != nil {
		s.logger.Error("get stats failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to fetch stats")
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

// --- Subscribers ---

type createSubscriberRequest struct {
	Name          string   `json:"name"`
	URL           string   `json:"url"`
	Secret        string   `json:"secret,omitempty"`
	EventPatterns []string `json:"event_patterns"`
	MaxInFlight   int      `json:"max_in_flight,omitempty"`
	TimeoutMS     int      `json:"timeout_ms,omitempty"`
	Active        *bool    `json:"active,omitempty"`
}

func (s *Server) handleCreateSubscriber(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())

	var req createSubscriberRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	req.Name = strings.TrimSpace(req.Name)
	req.URL = strings.TrimSpace(req.URL)
	if req.Name == "" {
		writeJSONError(w, http.StatusBadRequest, "name is required")
		return
	}
	if err := validateWebhookURL(req.URL); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	patterns, err := cleanEventPatterns(req.EventPatterns)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	plaintextSecret := strings.TrimSpace(req.Secret)
	if plaintextSecret == "" {
		plaintextSecret, err = crypto.GenerateWebhookSecret()
		if err != nil {
			s.logger.Error("generate webhook secret failed", "err", err)
			writeJSONError(w, http.StatusInternalServerError, "failed to generate secret")
			return
		}
	}

	encSecret, err := s.encryptor.EncryptString(plaintextSecret)
	if err != nil {
		s.logger.Error("encrypt webhook secret failed", "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to encrypt secret")
		return
	}

	active := true
	if req.Active != nil {
		active = *req.Active
	}
	maxInFlight := req.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = s.cfg.SubscriberInFlightCap
	}
	timeoutMS := req.TimeoutMS
	if timeoutMS <= 0 {
		timeoutMS = int(s.cfg.HTTPTimeout.Milliseconds())
	}

	sub, err := s.store.CreateSubscriber(r.Context(), db.CreateSubscriberInput{
		ID:              uuid.New(),
		TenantID:        tenantID,
		Name:            req.Name,
		URL:             req.URL,
		SecretEncrypted: encSecret,
		EventPatterns:   patterns,
		MaxInFlight:     maxInFlight,
		TimeoutMS:       timeoutMS,
		Active:          active,
	})
	if err != nil {
		s.logger.Error("create subscriber failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to create subscriber")
		return
	}

	s.invalidateSubCache(r.Context(), tenantID)
	// Return plaintext secret ONCE on creation.
	writeJSON(w, http.StatusCreated, toSubscriberResponse(sub, plaintextSecret))
}

func (s *Server) handleListSubscribers(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	subs, err := s.store.ListSubscribers(r.Context(), tenantID)
	if err != nil {
		s.logger.Error("list subscribers failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list subscribers")
		return
	}
	resp := make([]subscriberResponse, 0, len(subs))
	for _, sub := range subs {
		resp = append(resp, toSubscriberResponse(sub, ""))
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetSubscriber(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid subscriber id")
		return
	}

	sub, err := s.store.GetSubscriber(r.Context(), tenantID, id)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "subscriber not found")
			return
		}
		s.logger.Error("get subscriber failed", "tenant_id", tenantID, "subscriber_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to get subscriber")
		return
	}
	writeJSON(w, http.StatusOK, toSubscriberResponse(sub, ""))
}

type updateSubscriberRequest struct {
	Name          *string  `json:"name,omitempty"`
	URL           *string  `json:"url,omitempty"`
	EventPatterns []string `json:"event_patterns,omitempty"`
	MaxInFlight   *int     `json:"max_in_flight,omitempty"`
	TimeoutMS     *int     `json:"timeout_ms,omitempty"`
	Active        *bool    `json:"active,omitempty"`
}

func (s *Server) handleUpdateSubscriber(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid subscriber id")
		return
	}

	var req updateSubscriberRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	in := db.UpdateSubscriberInput{
		MaxInFlight: req.MaxInFlight,
		TimeoutMS:   req.TimeoutMS,
		Active:      req.Active,
	}
	if req.Name != nil {
		trimmed := strings.TrimSpace(*req.Name)
		if trimmed == "" {
			writeJSONError(w, http.StatusBadRequest, "name must not be empty")
			return
		}
		in.Name = &trimmed
	}
	if req.URL != nil {
		trimmed := strings.TrimSpace(*req.URL)
		if err := validateWebhookURL(trimmed); err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		in.URL = &trimmed
	}
	if req.EventPatterns != nil {
		patterns, err := cleanEventPatterns(req.EventPatterns)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		in.EventPatterns = patterns
	}
	if req.MaxInFlight != nil && *req.MaxInFlight <= 0 {
		writeJSONError(w, http.StatusBadRequest, "max_in_flight must be > 0")
		return
	}
	if req.TimeoutMS != nil && *req.TimeoutMS <= 0 {
		writeJSONError(w, http.StatusBadRequest, "timeout_ms must be > 0")
		return
	}

	sub, err := s.store.UpdateSubscriber(r.Context(), tenantID, id, in)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "subscriber not found")
			return
		}
		s.logger.Error("update subscriber failed", "tenant_id", tenantID, "subscriber_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to update subscriber")
		return
	}

	s.invalidateSubCache(r.Context(), tenantID)
	writeJSON(w, http.StatusOK, toSubscriberResponse(sub, ""))
}

func (s *Server) handleDeleteSubscriber(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid subscriber id")
		return
	}

	err = s.store.DeleteSubscriber(r.Context(), tenantID, id)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "subscriber not found")
			return
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" {
			writeJSONError(w, http.StatusConflict, "subscriber has existing deliveries; deactivate it via PUT instead")
			return
		}
		s.logger.Error("delete subscriber failed", "tenant_id", tenantID, "subscriber_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to delete subscriber")
		return
	}

	s.invalidateSubCache(r.Context(), tenantID)
	w.WriteHeader(http.StatusNoContent)
}

type rotateSecretRequest struct {
	GraceSeconds *int `json:"grace_seconds,omitempty"`
}

func (s *Server) handleRotateSubscriberSecret(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid subscriber id")
		return
	}

	grace := s.cfg.SecretRotationGrace
	if r.Body != nil {
		var req rotateSecretRequest
		bodyBytes, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxJSONBodyBytes))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "failed to read request body")
			return
		}
		if len(bytes.TrimSpace(bodyBytes)) > 0 {
			if err := json.Unmarshal(bodyBytes, &req); err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
				return
			}
			if req.GraceSeconds != nil {
				if *req.GraceSeconds <= 0 {
					writeJSONError(w, http.StatusBadRequest, "grace_seconds must be > 0")
					return
				}
				grace = time.Duration(*req.GraceSeconds) * time.Second
			}
		}
	}

	newSecret, err := crypto.GenerateWebhookSecret()
	if err != nil {
		s.logger.Error("generate rotated secret failed", "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to generate secret")
		return
	}
	encSecret, err := s.encryptor.EncryptString(newSecret)
	if err != nil {
		s.logger.Error("encrypt rotated secret failed", "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to encrypt secret")
		return
	}

	sub, err := s.store.RotateSubscriberSecret(r.Context(), tenantID, id, encSecret, grace)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "subscriber not found")
			return
		}
		s.logger.Error("rotate subscriber secret failed", "tenant_id", tenantID, "subscriber_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to rotate secret")
		return
	}

	s.invalidateSubCache(r.Context(), tenantID)
	writeJSON(w, http.StatusOK, map[string]any{
		"id":                         sub.ID,
		"secret":                     newSecret,
		"secret_rotated_at":          sub.SecretRotatedAt,
		"previous_secret_expires_at": sub.PreviousSecretExpiresAt,
	})
}

func (s *Server) invalidateSubCache(ctx context.Context, tenantID string) {
	if err := s.redis.InvalidateSubscribers(ctx, tenantID); err != nil {
		s.logger.Warn("failed to invalidate subscriber cache", "tenant_id", tenantID, "err", err)
	}
}

// --- Dead-letter queue ---

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	limit, offset := parsePagination(r)
	includeReplayed := strings.EqualFold(r.URL.Query().Get("include_replayed"), "true") ||
		r.URL.Query().Get("include_replayed") == "1"

	items, err := s.store.ListDeadLetters(r.Context(), tenantID, includeReplayed, limit, offset)
	if err != nil {
		s.logger.Error("list dlq failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list dead letters")
		return
	}
	if items == nil {
		items = []db.DeadLetter{}
	}
	writeJSON(w, http.StatusOK, items)
}

func (s *Server) handleGetDLQ(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid dlq id")
		return
	}

	dl, err := s.store.GetDeadLetter(r.Context(), tenantID, id)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "dead letter not found")
			return
		}
		s.logger.Error("get dlq failed", "tenant_id", tenantID, "dlq_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to get dead letter")
		return
	}
	writeJSON(w, http.StatusOK, dl)
}

func (s *Server) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid dlq id")
		return
	}

	dl, err := s.store.ReplayDeadLetter(r.Context(), tenantID, id)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "dead letter not found")
			return
		}
		s.logger.Error("replay dlq failed", "tenant_id", tenantID, "dlq_id", id, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to replay dead letter")
		return
	}

	if s.metrics != nil && s.metrics.DLQReplayedTotal != nil {
		s.metrics.DLQReplayedTotal.Inc()
	}
	if pubErr := s.redis.PublishStatus(r.Context(), redisx.StatusEvent{
		Type:         "dlq_replayed",
		TenantID:     tenantID,
		EventID:      dl.EventID.String(),
		DeliveryID:   dl.DeliveryID.String(),
		SubscriberID: dl.SubscriberID.String(),
		Status:       "queued",
		Timestamp:    time.Now().UTC(),
	}); pubErr != nil {
		s.logger.Warn("failed to publish dlq replay status", "tenant_id", tenantID, "dlq_id", id, "err", pubErr)
	}

	writeJSON(w, http.StatusOK, dl)
}

func (s *Server) handleReplayAllDLQ(w http.ResponseWriter, r *http.Request) {
	tenantID := auth.TenantIDFromContext(r.Context())

	count, err := s.store.ReplayAllDeadLetters(r.Context(), tenantID)
	if err != nil {
		s.logger.Error("replay all dlq failed", "tenant_id", tenantID, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to replay dead letters")
		return
	}

	if count > 0 {
		if s.metrics != nil && s.metrics.DLQReplayedTotal != nil {
			s.metrics.DLQReplayedTotal.Add(float64(count))
		}
		if pubErr := s.redis.PublishStatus(r.Context(), redisx.StatusEvent{
			Type:      "dlq_replayed",
			TenantID:  tenantID,
			Status:    "queued",
			Timestamp: time.Now().UTC(),
		}); pubErr != nil {
			s.logger.Warn("failed to publish bulk dlq replay status", "tenant_id", tenantID, "err", pubErr)
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{"replayed": count})
}

// --- Helpers ---

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func parseUUIDParam(r *http.Request, name string) (uuid.UUID, error) {
	return uuid.Parse(strings.TrimSpace(r.PathValue(name)))
}

func parsePagination(r *http.Request) (limit, offset int) {
	limit = 50
	offset = 0
	q := r.URL.Query()
	if v := strings.TrimSpace(q.Get("limit")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			if n > 200 {
				n = 200
			}
			limit = n
		}
	}
	if v := strings.TrimSpace(q.Get("offset")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			offset = n
		}
	}
	return limit, offset
}

func validateWebhookURL(raw string) error {
	if raw == "" {
		return errors.New("url is required")
	}
	u, err := url.ParseRequestURI(raw)
	if err != nil {
		return errors.New("url must be a valid absolute URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New("url scheme must be http or https")
	}
	if u.Host == "" {
		return errors.New("url host is required")
	}
	return nil
}

func cleanEventPatterns(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, errors.New("event_patterns must contain at least one pattern")
	}
	out := make([]string, 0, len(in))
	for _, p := range in {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return nil, errors.New("event_patterns must not contain empty values")
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeRawJSON(w http.ResponseWriter, status int, raw json.RawMessage) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
