package api

import (
	"context"
	"net/http"
	"time"

	"github.com/google/uuid"

	"eventrelay/internal/db"
	"eventrelay/internal/redisx"
)

// Store abstracts the PostgreSQL repository methods used by the API server.
type Store interface {
	Ping(ctx context.Context) error
	CreateEventWithOutbox(ctx context.Context, in db.CreateEventInput) (db.CreateEventResult, error)
	GetEvent(ctx context.Context, tenantID string, eventID uuid.UUID) (db.Event, error)
	ListEvents(ctx context.Context, tenantID string, limit, offset int) ([]db.Event, error)

	CreateSubscriber(ctx context.Context, in db.CreateSubscriberInput) (db.Subscriber, error)
	GetSubscriber(ctx context.Context, tenantID string, id uuid.UUID) (db.Subscriber, error)
	ListSubscribers(ctx context.Context, tenantID string) ([]db.Subscriber, error)
	UpdateSubscriber(ctx context.Context, tenantID string, id uuid.UUID, in db.UpdateSubscriberInput) (db.Subscriber, error)
	DeleteSubscriber(ctx context.Context, tenantID string, id uuid.UUID) error
	RotateSubscriberSecret(ctx context.Context, tenantID string, id uuid.UUID, newSecretEncrypted []byte, grace time.Duration) (db.Subscriber, error)

	ListDeliveries(ctx context.Context, f db.DeliveryFilter) ([]db.Delivery, error)
	ListDeliveryAttempts(ctx context.Context, tenantID string, deliveryID uuid.UUID) ([]db.DeliveryAttempt, error)

	ListDeadLetters(ctx context.Context, tenantID string, includeReplayed bool, limit, offset int) ([]db.DeadLetter, error)
	GetDeadLetter(ctx context.Context, tenantID string, dlqID uuid.UUID) (db.DeadLetter, error)
	ReplayDeadLetter(ctx context.Context, tenantID string, dlqID uuid.UUID) (db.DeadLetter, error)
	ReplayAllDeadLetters(ctx context.Context, tenantID string) (int64, error)

	GetStats(ctx context.Context, tenantID string) (db.Stats, error)
}

// RedisClient abstracts the Redis helpers used by the API server.
type RedisClient interface {
	Ping(ctx context.Context) error
	AllowRateLimit(ctx context.Context, key string, ratePerSec float64, burst int) (redisx.RateLimitResult, error)
	InvalidateSubscribers(ctx context.Context, tenantID string) error
	PublishStatus(ctx context.Context, ev redisx.StatusEvent) error
}

// WSHub abstracts the WebSocket hub used for live tenant status streaming.
type WSHub interface {
	ServeWS(w http.ResponseWriter, r *http.Request, tenantID string)
}
