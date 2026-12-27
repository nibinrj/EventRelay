package db

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CreateEventWithOutbox atomically inserts an event and its corresponding outbox row in a single
// PostgreSQL transaction. When an IdempotencyKey is set and already exists for the tenant:
//   - If request_hash matches, returns Replayed=true with the stored response status and body.
//   - If request_hash differs, returns ErrIdempotencyConflict.
func (s *Store) CreateEventWithOutbox(ctx context.Context, in CreateEventInput) (CreateEventResult, error) {
	if in.ID == uuid.Nil {
		in.ID = uuid.New()
	}
	if in.ResponseStatus == 0 {
		in.ResponseStatus = 202
	}
	if len(in.Payload) == 0 {
		in.Payload = json.RawMessage(`{}`)
	}
	if len(in.ResponseBody) == 0 {
		rb, err := json.Marshal(map[string]any{
			"event_id":   in.ID.String(),
			"event_type": in.EventType,
			"status":     "accepted",
		})
		if err != nil {
			return CreateEventResult{}, fmt.Errorf("marshal default response body: %w", err)
		}
		in.ResponseBody = rb
	}

	var result CreateEventResult
	err := s.WithTx(ctx, func(tx pgx.Tx) error {
		var inserted Event
		err := tx.QueryRow(ctx, `
			INSERT INTO events (
				id, tenant_id, idempotency_key, request_hash,
				response_status, response_body, event_type, payload, traceparent
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
			RETURNING id, tenant_id, idempotency_key, request_hash,
			          response_status, response_body, event_type, payload, traceparent, created_at
		`,
			in.ID, in.TenantID, in.IdempotencyKey, in.RequestHash,
			in.ResponseStatus, in.ResponseBody, in.EventType, in.Payload, in.Traceparent,
		).Scan(
			&inserted.ID, &inserted.TenantID, &inserted.IdempotencyKey, &inserted.RequestHash,
			&inserted.ResponseStatus, &inserted.ResponseBody, &inserted.EventType, &inserted.Payload,
			&inserted.Traceparent, &inserted.CreatedAt,
		)

		if errors.Is(err, pgx.ErrNoRows) {
			if in.IdempotencyKey == nil {
				return fmt.Errorf("unexpected conflict without idempotency key")
			}
			var existing Event
			selErr := tx.QueryRow(ctx, `
				SELECT id, tenant_id, idempotency_key, request_hash,
				       response_status, response_body, event_type, payload, traceparent, created_at
				FROM events
				WHERE tenant_id = $1 AND idempotency_key = $2
			`, in.TenantID, *in.IdempotencyKey).Scan(
				&existing.ID, &existing.TenantID, &existing.IdempotencyKey, &existing.RequestHash,
				&existing.ResponseStatus, &existing.ResponseBody, &existing.EventType, &existing.Payload,
				&existing.Traceparent, &existing.CreatedAt,
			)
			if selErr != nil {
				return fmt.Errorf("select existing idempotent event: %w", selErr)
			}
			if !bytes.Equal(existing.RequestHash, in.RequestHash) {
				return ErrIdempotencyConflict
			}
			result = CreateEventResult{
				Event:          existing,
				Replayed:       true,
				ResponseStatus: existing.ResponseStatus,
				ResponseBody:   existing.ResponseBody,
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("insert event: %w", err)
		}

		outboxPayload, err := json.Marshal(map[string]any{
			"event_id":    inserted.ID.String(),
			"tenant_id":   inserted.TenantID,
			"event_type":  inserted.EventType,
			"payload":     inserted.Payload,
			"traceparent": inserted.Traceparent,
			"created_at":  inserted.CreatedAt.UTC().Format(time.RFC3339Nano),
		})
		if err != nil {
			return fmt.Errorf("marshal outbox payload: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO outbox (id, event_id, tenant_id, topic, payload, traceparent, status)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`,
			uuid.New(), inserted.ID, inserted.TenantID, in.Topic, outboxPayload, inserted.Traceparent, OutboxStatusPending,
		); err != nil {
			return fmt.Errorf("insert outbox: %w", err)
		}

		result = CreateEventResult{
			Event:          inserted,
			Replayed:       false,
			ResponseStatus: inserted.ResponseStatus,
			ResponseBody:   inserted.ResponseBody,
		}
		return nil
	})
	return result, err
}

// GetEvent retrieves an event by ID (optionally scoped to tenantID when non-empty).
func (s *Store) GetEvent(ctx context.Context, tenantID string, eventID uuid.UUID) (Event, error) {
	var ev Event
	var err error
	if tenantID != "" {
		err = s.pool.QueryRow(ctx, `
			SELECT id, tenant_id, idempotency_key, request_hash,
			       response_status, response_body, event_type, payload, traceparent, created_at
			FROM events
			WHERE id = $1 AND tenant_id = $2
		`, eventID, tenantID).Scan(
			&ev.ID, &ev.TenantID, &ev.IdempotencyKey, &ev.RequestHash,
			&ev.ResponseStatus, &ev.ResponseBody, &ev.EventType, &ev.Payload,
			&ev.Traceparent, &ev.CreatedAt,
		)
	} else {
		err = s.pool.QueryRow(ctx, `
			SELECT id, tenant_id, idempotency_key, request_hash,
			       response_status, response_body, event_type, payload, traceparent, created_at
			FROM events
			WHERE id = $1
		`, eventID).Scan(
			&ev.ID, &ev.TenantID, &ev.IdempotencyKey, &ev.RequestHash,
			&ev.ResponseStatus, &ev.ResponseBody, &ev.EventType, &ev.Payload,
			&ev.Traceparent, &ev.CreatedAt,
		)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, ErrNotFound
	}
	if err != nil {
		return Event{}, fmt.Errorf("get event: %w", err)
	}
	return ev, nil
}

// ListEvents lists recent events for a tenant.
func (s *Store) ListEvents(ctx context.Context, tenantID string, limit, offset int) ([]Event, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, tenant_id, idempotency_key, request_hash,
		       response_status, response_body, event_type, payload, traceparent, created_at
		FROM events
		WHERE tenant_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var ev Event
		if err := rows.Scan(
			&ev.ID, &ev.TenantID, &ev.IdempotencyKey, &ev.RequestHash,
			&ev.ResponseStatus, &ev.ResponseBody, &ev.EventType, &ev.Payload,
			&ev.Traceparent, &ev.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// --- Subscribers ---

const subscriberColumns = `id, tenant_id, name, url, secret_encrypted, previous_secret_encrypted,
	secret_rotated_at, previous_secret_expires_at, event_patterns,
	max_in_flight, timeout_ms, active, created_at, updated_at`

func scanSubscriber(row pgx.Row) (Subscriber, error) {
	var sub Subscriber
	err := row.Scan(
		&sub.ID, &sub.TenantID, &sub.Name, &sub.URL,
		&sub.SecretEncrypted, &sub.PreviousSecretEncrypted,
		&sub.SecretRotatedAt, &sub.PreviousSecretExpiresAt,
		&sub.EventPatterns, &sub.MaxInFlight, &sub.TimeoutMS,
		&sub.Active, &sub.CreatedAt, &sub.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Subscriber{}, ErrNotFound
	}
	return sub, err
}

// CreateSubscriber inserts a new subscriber with an already-encrypted secret blob.
func (s *Store) CreateSubscriber(ctx context.Context, in CreateSubscriberInput) (Subscriber, error) {
	if in.ID == uuid.Nil {
		in.ID = uuid.New()
	}
	if in.MaxInFlight <= 0 {
		in.MaxInFlight = 16
	}
	if in.TimeoutMS <= 0 {
		in.TimeoutMS = 5000
	}
	row := s.pool.QueryRow(ctx, `
		INSERT INTO subscribers (
			id, tenant_id, name, url, secret_encrypted,
			event_patterns, max_in_flight, timeout_ms, active
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING `+subscriberColumns,
		in.ID, in.TenantID, in.Name, in.URL, in.SecretEncrypted,
		in.EventPatterns, in.MaxInFlight, in.TimeoutMS, in.Active,
	)
	sub, err := scanSubscriber(row)
	if err != nil {
		return Subscriber{}, fmt.Errorf("create subscriber: %w", err)
	}
	return sub, nil
}

// GetSubscriber fetches a subscriber by ID scoped to tenantID.
func (s *Store) GetSubscriber(ctx context.Context, tenantID string, id uuid.UUID) (Subscriber, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT `+subscriberColumns+`
		FROM subscribers
		WHERE id = $1 AND tenant_id = $2
	`, id, tenantID)
	sub, err := scanSubscriber(row)
	if err != nil {
		return Subscriber{}, err
	}
	return sub, nil
}

// ListSubscribers returns all subscribers for a tenant.
func (s *Store) ListSubscribers(ctx context.Context, tenantID string) ([]Subscriber, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+subscriberColumns+`
		FROM subscribers
		WHERE tenant_id = $1
		ORDER BY created_at DESC
	`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list subscribers: %w", err)
	}
	defer rows.Close()

	var out []Subscriber
	for rows.Next() {
		sub, err := scanSubscriber(rows)
		if err != nil {
			return nil, fmt.Errorf("scan subscriber: %w", err)
		}
		out = append(out, sub)
	}
	return out, rows.Err()
}

// ListActiveSubscribers returns active subscribers for a tenant (used for fan-out and cache warming).
func (s *Store) ListActiveSubscribers(ctx context.Context, tenantID string) ([]Subscriber, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+subscriberColumns+`
		FROM subscribers
		WHERE tenant_id = $1 AND active = TRUE
		ORDER BY created_at ASC
	`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list active subscribers: %w", err)
	}
	defer rows.Close()

	var out []Subscriber
	for rows.Next() {
		sub, err := scanSubscriber(rows)
		if err != nil {
			return nil, fmt.Errorf("scan active subscriber: %w", err)
		}
		out = append(out, sub)
	}
	return out, rows.Err()
}

// UpdateSubscriber updates mutable fields of a subscriber belonging to tenantID.
func (s *Store) UpdateSubscriber(ctx context.Context, tenantID string, id uuid.UUID, in UpdateSubscriberInput) (Subscriber, error) {
	var patternsArg any
	if in.EventPatterns != nil {
		patternsArg = in.EventPatterns
	}
	row := s.pool.QueryRow(ctx, `
		UPDATE subscribers
		SET name           = COALESCE($3, name),
		    url            = COALESCE($4, url),
		    event_patterns = COALESCE($5, event_patterns),
		    max_in_flight  = COALESCE($6, max_in_flight),
		    timeout_ms     = COALESCE($7, timeout_ms),
		    active         = COALESCE($8, active),
		    updated_at     = NOW()
		WHERE id = $1 AND tenant_id = $2
		RETURNING `+subscriberColumns,
		id, tenantID, in.Name, in.URL, patternsArg, in.MaxInFlight, in.TimeoutMS, in.Active,
	)
	sub, err := scanSubscriber(row)
	if err != nil {
		return Subscriber{}, err
	}
	return sub, nil
}

// DeleteSubscriber soft-disables or deletes a subscriber. Here we delete only if no references exist,
// otherwise deactivate and return ErrNotFound if not owned by tenant.
// Actually let's perform a hard delete when possible, returning FK error only if deliveries exist.
func (s *Store) DeleteSubscriber(ctx context.Context, tenantID string, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM subscribers WHERE id = $1 AND tenant_id = $2
	`, id, tenantID)
	if err != nil {
		return fmt.Errorf("delete subscriber: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RotateSubscriberSecret atomically moves secret_encrypted to previous_secret_encrypted,
// sets secret_encrypted to newSecretEncrypted, records secret_rotated_at=NOW(),
// and sets previous_secret_expires_at = NOW() + grace.
func (s *Store) RotateSubscriberSecret(ctx context.Context, tenantID string, id uuid.UUID, newSecretEncrypted []byte, grace time.Duration) (Subscriber, error) {
	graceSecs := grace.Seconds()
	if graceSecs <= 0 {
		graceSecs = (24 * time.Hour).Seconds()
	}
	row := s.pool.QueryRow(ctx, `
		UPDATE subscribers
		SET previous_secret_encrypted  = secret_encrypted,
		    secret_encrypted           = $3,
		    secret_rotated_at          = NOW(),
		    previous_secret_expires_at = NOW() + make_interval(secs => $4),
		    updated_at                 = NOW()
		WHERE id = $1 AND tenant_id = $2
		RETURNING `+subscriberColumns,
		id, tenantID, newSecretEncrypted, graceSecs,
	)
	sub, err := scanSubscriber(row)
	if err != nil {
		return Subscriber{}, err
	}
	return sub, nil
}

// --- Outbox ---

// ClaimOutboxBatch claims up to batchSize pending or stale-processing outbox rows using
// FOR UPDATE SKIP LOCKED so concurrent publisher instances never claim the same live row.
func (s *Store) ClaimOutboxBatch(ctx context.Context, lockerID string, batchSize int, staleLease time.Duration) ([]OutboxRow, error) {
	if batchSize <= 0 {
		batchSize = 100
	}
	leaseSecs := staleLease.Seconds()
	if leaseSecs <= 0 {
		leaseSecs = 30
	}

	rows, err := s.pool.Query(ctx, `
		WITH claimable AS (
			SELECT id
			FROM outbox
			WHERE status = 'pending'
			   OR (status = 'processing' AND locked_at <= NOW() - make_interval(secs => $2))
			ORDER BY created_at ASC
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox o
		SET status    = 'processing',
		    locked_by = $1,
		    locked_at = NOW(),
		    attempts  = o.attempts + 1
		FROM claimable c
		WHERE o.id = c.id
		RETURNING o.id, o.event_id, o.tenant_id, o.topic, o.payload, o.traceparent,
		          o.status, o.locked_by, o.locked_at, o.published_at, o.attempts, o.created_at
	`, lockerID, leaseSecs, batchSize)
	if err != nil {
		return nil, fmt.Errorf("claim outbox batch: %w", err)
	}
	defer rows.Close()

	var out []OutboxRow
	for rows.Next() {
		var r OutboxRow
		if err := rows.Scan(
			&r.ID, &r.EventID, &r.TenantID, &r.Topic, &r.Payload, &r.Traceparent,
			&r.Status, &r.LockedBy, &r.LockedAt, &r.PublishedAt, &r.Attempts, &r.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan outbox row: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarkOutboxPublished marks a claimed outbox row as published.
func (s *Store) MarkOutboxPublished(ctx context.Context, outboxID uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE outbox
		SET status       = 'published',
		    published_at = NOW(),
		    locked_by    = NULL,
		    locked_at    = NULL
		WHERE id = $1 AND status = 'processing'
	`, outboxID)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	return nil
}

// MarkOutboxRetry returns a failed outbox row to pending status so it will be retried.
// When lockerID is non-empty, updates are fenced to that lock owner and ErrNotFound is returned
// if the lease was already reclaimed or completed.
func (s *Store) MarkOutboxRetry(ctx context.Context, outboxID uuid.UUID, lockerID string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox
		SET status    = 'pending',
		    locked_by = NULL,
		    locked_at = NULL
		WHERE id = $1 AND status = 'processing' AND ($2 = '' OR locked_by = $2)
	`, outboxID, lockerID)
	if err != nil {
		return fmt.Errorf("mark outbox retry: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// CountOutboxLag returns the number of unpublished (pending or processing) outbox rows.
func (s *Store) CountOutboxLag(ctx context.Context) (int64, error) {
	var count int64
	err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM outbox WHERE status IN ('pending', 'processing')
	`).Scan(&count)
	return count, err
}

// --- Deliveries ---

// MaterializeDeliveries inserts delivery rows for (eventID, subscriberIDs) idempotently
// using ON CONFLICT (event_id, subscriber_id) DO NOTHING. Returns the number of newly created rows.
func (s *Store) MaterializeDeliveries(ctx context.Context, eventID uuid.UUID, tenantID string, subscriberIDs []uuid.UUID, maxAttempts int) (int64, error) {
	if len(subscriberIDs) == 0 {
		return 0, nil
	}
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	var created int64
	err := s.WithTx(ctx, func(tx pgx.Tx) error {
		for _, subID := range subscriberIDs {
			tag, err := tx.Exec(ctx, `
				INSERT INTO deliveries (id, event_id, subscriber_id, tenant_id, status, max_attempts, next_retry_at)
				VALUES ($1, $2, $3, $4, 'pending', $5, NOW())
				ON CONFLICT (event_id, subscriber_id) DO NOTHING
			`, uuid.New(), eventID, subID, tenantID, maxAttempts)
			if err != nil {
				return fmt.Errorf("materialize delivery for subscriber %s: %w", subID, err)
			}
			created += tag.RowsAffected()
		}
		return nil
	})
	return created, err
}

// ClaimDueDeliveries claims due pending deliveries or expired in-flight leases using
// FOR UPDATE SKIP LOCKED and returns them hydrated with event and subscriber details.
func (s *Store) ClaimDueDeliveries(ctx context.Context, leaseOwner string, batchSize int, leaseTTL time.Duration) ([]ClaimedDelivery, error) {
	if batchSize <= 0 {
		batchSize = 50
	}
	leaseSecs := leaseTTL.Seconds()
	if leaseSecs <= 0 {
		leaseSecs = 30
	}

	rows, err := s.pool.Query(ctx, `
		WITH claimable AS (
			SELECT id
			FROM deliveries
			WHERE (status = 'pending' AND next_retry_at <= NOW())
			   OR (status = 'in_flight' AND lease_until <= NOW())
			ORDER BY next_retry_at ASC, created_at ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		),
		claimed AS (
			UPDATE deliveries d
			SET status      = 'in_flight',
			    lease_owner = $1,
			    lease_until = NOW() + make_interval(secs => $3),
			    updated_at  = NOW()
			FROM claimable c
			WHERE d.id = c.id
			RETURNING d.id, d.event_id, d.subscriber_id, d.tenant_id, d.status,
			          d.attempt_count, d.max_attempts, d.next_retry_at,
			          d.lease_owner, d.lease_until, d.last_error, d.last_status_code,
			          d.delivered_at, d.created_at, d.updated_at
		)
		SELECT c.id, c.event_id, c.subscriber_id, c.tenant_id, c.status,
		       c.attempt_count, c.max_attempts, c.next_retry_at,
		       c.lease_owner, c.lease_until, c.last_error, c.last_status_code,
		       c.delivered_at, c.created_at, c.updated_at,
		       e.event_type, e.payload, e.traceparent,
		       sub.url, sub.secret_encrypted, sub.previous_secret_encrypted,
		       sub.previous_secret_expires_at, sub.max_in_flight, sub.timeout_ms, sub.active
		FROM claimed c
		JOIN events e ON e.id = c.event_id
		JOIN subscribers sub ON sub.id = c.subscriber_id
	`, leaseOwner, batchSize, leaseSecs)
	if err != nil {
		return nil, fmt.Errorf("claim due deliveries: %w", err)
	}
	defer rows.Close()

	var out []ClaimedDelivery
	for rows.Next() {
		var cd ClaimedDelivery
		if err := rows.Scan(
			&cd.Delivery.ID, &cd.Delivery.EventID, &cd.Delivery.SubscriberID, &cd.Delivery.TenantID, &cd.Delivery.Status,
			&cd.Delivery.AttemptCount, &cd.Delivery.MaxAttempts, &cd.Delivery.NextRetryAt,
			&cd.Delivery.LeaseOwner, &cd.Delivery.LeaseUntil, &cd.Delivery.LastError, &cd.Delivery.LastStatusCode,
			&cd.Delivery.DeliveredAt, &cd.Delivery.CreatedAt, &cd.Delivery.UpdatedAt,
			&cd.EventType, &cd.Payload, &cd.Traceparent,
			&cd.SubscriberURL, &cd.SecretEncrypted, &cd.PreviousSecretEncrypted,
			&cd.PreviousSecretExpiresAt, &cd.SubscriberMaxInFlight, &cd.SubscriberTimeoutMS, &cd.SubscriberActive,
		); err != nil {
			return nil, fmt.Errorf("scan claimed delivery: %w", err)
		}
		out = append(out, cd)
	}
	return out, rows.Err()
}

// MarkDeliverySucceeded marks a claimed in-flight delivery as delivered.
func (s *Store) MarkDeliverySucceeded(ctx context.Context, deliveryID uuid.UUID, attemptCount, statusCode int) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status           = 'delivered',
		    attempt_count    = $2,
		    last_status_code = $3,
		    last_error       = NULL,
		    lease_owner      = NULL,
		    lease_until      = NULL,
		    delivered_at     = NOW(),
		    updated_at       = NOW()
		WHERE id = $1 AND status = 'in_flight'
	`, deliveryID, attemptCount, statusCode)
	if err != nil {
		return fmt.Errorf("mark delivery succeeded: %w", err)
	}
	return nil
}

// ScheduleDeliveryRetry returns a claimed in-flight delivery to pending status with next_retry_at set to NOW() + delay.
// When leaseOwner is non-empty, updates are fenced to that lease owner and ErrNotFound is returned
// if the lease was already reclaimed or completed.
func (s *Store) ScheduleDeliveryRetry(ctx context.Context, deliveryID uuid.UUID, leaseOwner string, attemptCount int, delay time.Duration, statusCode *int, lastErr string) error {
	delaySecs := delay.Seconds()
	if delaySecs < 0 {
		delaySecs = 0
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status           = 'pending',
		    attempt_count    = $2,
		    next_retry_at    = NOW() + make_interval(secs => $3),
		    last_status_code = $4,
		    last_error       = $5,
		    lease_owner      = NULL,
		    lease_until      = NULL,
		    updated_at       = NOW()
		WHERE id = $1 AND status = 'in_flight' AND ($6 = '' OR lease_owner = $6)
	`, deliveryID, attemptCount, delaySecs, statusCode, lastErr, leaseOwner)
	if err != nil {
		return fmt.Errorf("schedule delivery retry: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// DeferDelivery releases a leased delivery back to pending after delay without incrementing attempt_count.
// Used when the per-subscriber Redis in-flight semaphore is saturated.
// When leaseOwner is non-empty, updates are fenced to that lease owner and ErrNotFound is returned
// if the lease was already reclaimed or completed.
func (s *Store) DeferDelivery(ctx context.Context, deliveryID uuid.UUID, leaseOwner string, delay time.Duration) error {
	delaySecs := delay.Seconds()
	if delaySecs < 0.05 {
		delaySecs = 0.05
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status        = 'pending',
		    next_retry_at = NOW() + make_interval(secs => $2),
		    lease_owner   = NULL,
		    lease_until   = NULL,
		    updated_at    = NOW()
		WHERE id = $1 AND status = 'in_flight' AND ($3 = '' OR lease_owner = $3)
	`, deliveryID, delaySecs, leaseOwner)
	if err != nil {
		return fmt.Errorf("defer delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// MarkDeliveryDead atomically marks an in-flight delivery dead (fenced by d.LeaseOwner when set)
// and inserts (or updates) its dead_letters row. Returns ErrNotFound if the lease was already lost.
func (s *Store) MarkDeliveryDead(ctx context.Context, d Delivery, attemptCount int, reason string, statusCode *int, lastErr string) error {
	return s.WithTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE deliveries
			SET status           = 'dead',
			    attempt_count    = $2,
			    last_status_code = $3,
			    last_error       = $4,
			    lease_owner      = NULL,
			    lease_until      = NULL,
			    updated_at       = NOW()
			WHERE id = $1
			  AND status = 'in_flight'
			  AND ($5::text IS NULL OR lease_owner = $5)
		`, d.ID, attemptCount, statusCode, lastErr, d.LeaseOwner)
		if err != nil {
			return fmt.Errorf("update delivery dead: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO dead_letters (
				id, delivery_id, event_id, subscriber_id, tenant_id,
				reason, last_status_code, last_error
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (delivery_id) DO UPDATE
			SET reason           = EXCLUDED.reason,
			    last_status_code = EXCLUDED.last_status_code,
			    last_error       = EXCLUDED.last_error,
			    replayed_at      = NULL
		`, uuid.New(), d.ID, d.EventID, d.SubscriberID, d.TenantID, reason, statusCode, lastErr); err != nil {
			return fmt.Errorf("insert dead letter: %w", err)
		}
		return nil
	})
}

// RecordDeliveryAttempt appends an immutable attempt record for observability and auditing.
func (s *Store) RecordDeliveryAttempt(ctx context.Context, attempt DeliveryAttempt) error {
	if attempt.ID == uuid.Nil {
		attempt.ID = uuid.New()
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO delivery_attempts (id, delivery_id, attempt_no, status_code, latency_ms, error_message)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, attempt.ID, attempt.DeliveryID, attempt.AttemptNo, attempt.StatusCode, attempt.LatencyMS, attempt.ErrorMessage)
	if err != nil {
		return fmt.Errorf("record delivery attempt: %w", err)
	}
	return nil
}

// ListDeliveries queries deliveries matching filter.
func (s *Store) ListDeliveries(ctx context.Context, f DeliveryFilter) ([]Delivery, error) {
	if f.Limit <= 0 || f.Limit > 200 {
		f.Limit = 50
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, event_id, subscriber_id, tenant_id, status,
		       attempt_count, max_attempts, next_retry_at,
		       lease_owner, lease_until, last_error, last_status_code,
		       delivered_at, created_at, updated_at
		FROM deliveries
		WHERE tenant_id = $1
		  AND ($2 = '' OR status = $2)
		  AND ($3::uuid IS NULL OR event_id = $3)
		  AND ($4::uuid IS NULL OR subscriber_id = $4)
		ORDER BY created_at DESC
		LIMIT $5 OFFSET $6
	`, f.TenantID, f.Status, f.EventID, f.SubscriberID, f.Limit, f.Offset)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()

	var out []Delivery
	for rows.Next() {
		var d Delivery
		if err := rows.Scan(
			&d.ID, &d.EventID, &d.SubscriberID, &d.TenantID, &d.Status,
			&d.AttemptCount, &d.MaxAttempts, &d.NextRetryAt,
			&d.LeaseOwner, &d.LeaseUntil, &d.LastError, &d.LastStatusCode,
			&d.DeliveredAt, &d.CreatedAt, &d.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// ListDeliveryAttempts returns attempt logs for a delivery scoped to tenantID.
func (s *Store) ListDeliveryAttempts(ctx context.Context, tenantID string, deliveryID uuid.UUID) ([]DeliveryAttempt, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT da.id, da.delivery_id, da.attempt_no, da.status_code, da.latency_ms, da.error_message, da.attempted_at
		FROM delivery_attempts da
		JOIN deliveries d ON d.id = da.delivery_id
		WHERE da.delivery_id = $1 AND d.tenant_id = $2
		ORDER BY da.attempt_no ASC
	`, deliveryID, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list delivery attempts: %w", err)
	}
	defer rows.Close()

	var out []DeliveryAttempt
	for rows.Next() {
		var a DeliveryAttempt
		if err := rows.Scan(
			&a.ID, &a.DeliveryID, &a.AttemptNo, &a.StatusCode, &a.LatencyMS, &a.ErrorMessage, &a.AttemptedAt,
		); err != nil {
			return nil, fmt.Errorf("scan delivery attempt: %w", err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// --- Dead-letter queue ---

// ListDeadLetters returns DLQ entries for a tenant. When includeReplayed is false, only unreplayed entries are returned.
func (s *Store) ListDeadLetters(ctx context.Context, tenantID string, includeReplayed bool, limit, offset int) ([]DeadLetter, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, delivery_id, event_id, subscriber_id, tenant_id,
		       reason, last_status_code, last_error, replayed_at, created_at
		FROM dead_letters
		WHERE tenant_id = $1
		  AND ($2 OR replayed_at IS NULL)
		ORDER BY created_at DESC
		LIMIT $3 OFFSET $4
	`, tenantID, includeReplayed, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list dead letters: %w", err)
	}
	defer rows.Close()

	var out []DeadLetter
	for rows.Next() {
		var dl DeadLetter
		if err := rows.Scan(
			&dl.ID, &dl.DeliveryID, &dl.EventID, &dl.SubscriberID, &dl.TenantID,
			&dl.Reason, &dl.LastStatusCode, &dl.LastError, &dl.ReplayedAt, &dl.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan dead letter: %w", err)
		}
		out = append(out, dl)
	}
	return out, rows.Err()
}

// GetDeadLetter retrieves a single DLQ entry scoped to tenantID.
func (s *Store) GetDeadLetter(ctx context.Context, tenantID string, dlqID uuid.UUID) (DeadLetter, error) {
	var dl DeadLetter
	err := s.pool.QueryRow(ctx, `
		SELECT id, delivery_id, event_id, subscriber_id, tenant_id,
		       reason, last_status_code, last_error, replayed_at, created_at
		FROM dead_letters
		WHERE id = $1 AND tenant_id = $2
	`, dlqID, tenantID).Scan(
		&dl.ID, &dl.DeliveryID, &dl.EventID, &dl.SubscriberID, &dl.TenantID,
		&dl.Reason, &dl.LastStatusCode, &dl.LastError, &dl.ReplayedAt, &dl.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeadLetter{}, ErrNotFound
	}
	if err != nil {
		return DeadLetter{}, fmt.Errorf("get dead letter: %w", err)
	}
	return dl, nil
}

// ReplayDeadLetter resets the referenced delivery to pending (attempt_count=0, next_retry_at=NOW())
// and sets dead_letters.replayed_at=NOW() in a single transaction.
func (s *Store) ReplayDeadLetter(ctx context.Context, tenantID string, dlqID uuid.UUID) (DeadLetter, error) {
	var dl DeadLetter
	err := s.WithTx(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			UPDATE dead_letters
			SET replayed_at = NOW()
			WHERE id = $1 AND tenant_id = $2 AND replayed_at IS NULL
			RETURNING id, delivery_id, event_id, subscriber_id, tenant_id,
			          reason, last_status_code, last_error, replayed_at, created_at
		`, dlqID, tenantID).Scan(
			&dl.ID, &dl.DeliveryID, &dl.EventID, &dl.SubscriberID, &dl.TenantID,
			&dl.Reason, &dl.LastStatusCode, &dl.LastError, &dl.ReplayedAt, &dl.CreatedAt,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("mark dead letter replayed: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE deliveries
			SET status        = 'pending',
			    attempt_count = 0,
			    next_retry_at = NOW(),
			    lease_owner   = NULL,
			    lease_until   = NULL,
			    updated_at    = NOW()
			WHERE id = $1 AND tenant_id = $2 AND status = 'dead'
		`, dl.DeliveryID, tenantID); err != nil {
			return fmt.Errorf("reset delivery for replay: %w", err)
		}
		return nil
	})
	return dl, err
}

// ReplayAllDeadLetters replays all unreplayed dead letters for tenantID atomically.
func (s *Store) ReplayAllDeadLetters(ctx context.Context, tenantID string) (int64, error) {
	var replayed int64
	err := s.WithTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			UPDATE dead_letters
			SET replayed_at = NOW()
			WHERE tenant_id = $1 AND replayed_at IS NULL
			RETURNING delivery_id
		`, tenantID)
		if err != nil {
			return fmt.Errorf("mark dead letters replayed: %w", err)
		}
		var deliveryIDs []uuid.UUID
		for rows.Next() {
			var id uuid.UUID
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			deliveryIDs = append(deliveryIDs, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(deliveryIDs) == 0 {
			return nil
		}

		tag, err := tx.Exec(ctx, `
			UPDATE deliveries
			SET status        = 'pending',
			    attempt_count = 0,
			    next_retry_at = NOW(),
			    lease_owner   = NULL,
			    lease_until   = NULL,
			    updated_at    = NOW()
			WHERE id = ANY($1) AND tenant_id = $2 AND status = 'dead'
		`, deliveryIDs, tenantID)
		if err != nil {
			return fmt.Errorf("reset deliveries for bulk replay: %w", err)
		}
		replayed = tag.RowsAffected()
		return nil
	})
	return replayed, err
}

// GetStats returns global (or tenant-scoped when tenantID != "") operational counts.
func (s *Store) GetStats(ctx context.Context, tenantID string) (Stats, error) {
	var st Stats
	if tenantID == "" {
		err := s.pool.QueryRow(ctx, `
			SELECT
				(SELECT COUNT(*) FROM events),
				(SELECT COUNT(*) FROM outbox WHERE status = 'pending'),
				(SELECT COUNT(*) FROM outbox WHERE status = 'processing'),
				(SELECT COUNT(*) FROM deliveries WHERE status = 'pending'),
				(SELECT COUNT(*) FROM deliveries WHERE status = 'in_flight'),
				(SELECT COUNT(*) FROM deliveries WHERE status = 'delivered'),
				(SELECT COUNT(*) FROM deliveries WHERE status = 'dead'),
				(SELECT COUNT(*) FROM dead_letters WHERE replayed_at IS NULL),
				(SELECT COUNT(*) FROM subscribers WHERE active = TRUE)
		`).Scan(
			&st.EventsTotal, &st.OutboxPending, &st.OutboxProcessing,
			&st.DeliveriesPending, &st.DeliveriesInFlight, &st.DeliveriesDelivered,
			&st.DeliveriesDead, &st.DLQUnreplayed, &st.ActiveSubscribers,
		)
		return st, err
	}
	err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM events WHERE tenant_id = $1),
			(SELECT COUNT(*) FROM outbox WHERE tenant_id = $1 AND status = 'pending'),
			(SELECT COUNT(*) FROM outbox WHERE tenant_id = $1 AND status = 'processing'),
			(SELECT COUNT(*) FROM deliveries WHERE tenant_id = $1 AND status = 'pending'),
			(SELECT COUNT(*) FROM deliveries WHERE tenant_id = $1 AND status = 'in_flight'),
			(SELECT COUNT(*) FROM deliveries WHERE tenant_id = $1 AND status = 'delivered'),
			(SELECT COUNT(*) FROM deliveries WHERE tenant_id = $1 AND status = 'dead'),
			(SELECT COUNT(*) FROM dead_letters WHERE tenant_id = $1 AND replayed_at IS NULL),
			(SELECT COUNT(*) FROM subscribers WHERE tenant_id = $1 AND active = TRUE)
	`, tenantID).Scan(
		&st.EventsTotal, &st.OutboxPending, &st.OutboxProcessing,
		&st.DeliveriesPending, &st.DeliveriesInFlight, &st.DeliveriesDelivered,
		&st.DeliveriesDead, &st.DLQUnreplayed, &st.ActiveSubscribers,
	)
	return st, err
}

// CountUnreplayedDLQ returns the global count of unreplayed dead-letter entries.
func (s *Store) CountUnreplayedDLQ(ctx context.Context) (int64, error) {
	var count int64
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM dead_letters WHERE replayed_at IS NULL`).Scan(&count)
	return count, err
}
