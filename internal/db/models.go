package db

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrNotFound            = errors.New("record not found")
	ErrIdempotencyConflict = errors.New("idempotency key reused with different request payload")
)

const (
	OutboxStatusPending    = "pending"
	OutboxStatusProcessing = "processing"
	OutboxStatusPublished  = "published"

	DeliveryStatusPending   = "pending"
	DeliveryStatusInFlight  = "in_flight"
	DeliveryStatusDelivered = "delivered"
	DeliveryStatusDead      = "dead"
)

// Event represents a persisted inbound event.
type Event struct {
	ID             uuid.UUID       `json:"id"`
	TenantID       string          `json:"tenant_id"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	RequestHash    []byte          `json:"-"`
	ResponseStatus int             `json:"response_status"`
	ResponseBody   json.RawMessage `json:"response_body"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	Traceparent    string          `json:"traceparent,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
}

// CreateEventInput holds fields required to persist an event and its outbox row atomically.
type CreateEventInput struct {
	ID             uuid.UUID
	TenantID       string
	IdempotencyKey *string
	RequestHash    []byte
	EventType      string
	Payload        json.RawMessage
	Topic          string
	Traceparent    string
	ResponseStatus int
	ResponseBody   json.RawMessage
}

// CreateEventResult describes whether an event was newly created or replayed via idempotency.
type CreateEventResult struct {
	Event          Event
	Replayed       bool
	ResponseStatus int
	ResponseBody   json.RawMessage
}

// Subscriber represents a webhook subscriber stored in PostgreSQL.
// Secrets are ALWAYS stored encrypted as AES-256-GCM ciphertext blobs.
type Subscriber struct {
	ID                      uuid.UUID  `json:"id"`
	TenantID                string     `json:"tenant_id"`
	Name                    string     `json:"name"`
	URL                     string     `json:"url"`
	SecretEncrypted         []byte     `json:"secret_encrypted,omitempty"`
	PreviousSecretEncrypted []byte     `json:"previous_secret_encrypted,omitempty"`
	SecretRotatedAt         *time.Time `json:"secret_rotated_at,omitempty"`
	PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at,omitempty"`
	EventPatterns           []string   `json:"event_patterns"`
	MaxInFlight             int        `json:"max_in_flight"`
	TimeoutMS               int        `json:"timeout_ms"`
	Active                  bool       `json:"active"`
	CreatedAt               time.Time  `json:"created_at"`
	UpdatedAt               time.Time  `json:"updated_at"`
}

// CreateSubscriberInput holds fields for creating a new subscriber.
type CreateSubscriberInput struct {
	ID              uuid.UUID
	TenantID        string
	Name            string
	URL             string
	SecretEncrypted []byte
	EventPatterns   []string
	MaxInFlight     int
	TimeoutMS       int
	Active          bool
}

// UpdateSubscriberInput holds mutable fields for updating a subscriber.
type UpdateSubscriberInput struct {
	Name          *string
	URL           *string
	EventPatterns []string
	MaxInFlight   *int
	TimeoutMS     *int
	Active        *bool
}

// OutboxRow represents a transactional outbox message awaiting Kafka publication.
type OutboxRow struct {
	ID          uuid.UUID       `json:"id"`
	EventID     uuid.UUID       `json:"event_id"`
	TenantID    string          `json:"tenant_id"`
	Topic       string          `json:"topic"`
	Payload     json.RawMessage `json:"payload"`
	Traceparent string          `json:"traceparent"`
	Status      string          `json:"status"`
	LockedBy    *string         `json:"locked_by,omitempty"`
	LockedAt    *time.Time      `json:"locked_at,omitempty"`
	PublishedAt *time.Time      `json:"published_at,omitempty"`
	Attempts    int             `json:"attempts"`
	CreatedAt   time.Time       `json:"created_at"`
}

// Delivery represents a single (event, subscriber) webhook delivery state machine.
type Delivery struct {
	ID             uuid.UUID  `json:"id"`
	EventID        uuid.UUID  `json:"event_id"`
	SubscriberID   uuid.UUID  `json:"subscriber_id"`
	TenantID       string     `json:"tenant_id"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attempt_count"`
	MaxAttempts    int        `json:"max_attempts"`
	NextRetryAt    time.Time  `json:"next_retry_at"`
	LeaseOwner     *string    `json:"lease_owner,omitempty"`
	LeaseUntil     *time.Time `json:"lease_until,omitempty"`
	LastError      *string    `json:"last_error,omitempty"`
	LastStatusCode *int       `json:"last_status_code,omitempty"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// ClaimedDelivery bundles a leased Delivery with the event and subscriber data needed to execute it.
type ClaimedDelivery struct {
	Delivery                Delivery
	EventType               string
	Payload                 json.RawMessage
	Traceparent             string
	SubscriberURL           string
	SecretEncrypted         []byte
	PreviousSecretEncrypted []byte
	PreviousSecretExpiresAt *time.Time
	SubscriberMaxInFlight   int
	SubscriberTimeoutMS     int
	SubscriberActive        bool
}

// DeliveryAttempt records one outbound HTTP delivery attempt.
type DeliveryAttempt struct {
	ID           uuid.UUID `json:"id"`
	DeliveryID   uuid.UUID `json:"delivery_id"`
	AttemptNo    int       `json:"attempt_no"`
	StatusCode   *int      `json:"status_code,omitempty"`
	LatencyMS    int       `json:"latency_ms"`
	ErrorMessage *string   `json:"error_message,omitempty"`
	AttemptedAt  time.Time `json:"attempted_at"`
}

// DeadLetter represents a permanently failed or exhausted delivery in the DLQ.
type DeadLetter struct {
	ID             uuid.UUID  `json:"id"`
	DeliveryID     uuid.UUID  `json:"delivery_id"`
	EventID        uuid.UUID  `json:"event_id"`
	SubscriberID   uuid.UUID  `json:"subscriber_id"`
	TenantID       string     `json:"tenant_id"`
	Reason         string     `json:"reason"`
	LastStatusCode *int       `json:"last_status_code,omitempty"`
	LastError      *string    `json:"last_error,omitempty"`
	ReplayedAt     *time.Time `json:"replayed_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
}

// Stats holds aggregate operational counts for monitoring and dashboards.
type Stats struct {
	EventsTotal         int64 `json:"events_total"`
	OutboxPending       int64 `json:"outbox_pending"`
	OutboxProcessing    int64 `json:"outbox_processing"`
	DeliveriesPending   int64 `json:"deliveries_pending"`
	DeliveriesInFlight  int64 `json:"deliveries_in_flight"`
	DeliveriesDelivered int64 `json:"deliveries_delivered"`
	DeliveriesDead      int64 `json:"deliveries_dead"`
	DLQUnreplayed       int64 `json:"dlq_unreplayed"`
	ActiveSubscribers   int64 `json:"active_subscribers"`
}

// DeliveryFilter filters ListDeliveries queries.
type DeliveryFilter struct {
	TenantID     string
	Status       string
	EventID      *uuid.UUID
	SubscriberID *uuid.UUID
	Limit        int
	Offset       int
}
