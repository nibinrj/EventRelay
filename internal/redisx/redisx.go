package redisx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"eventrelay/internal/db"
)

const (
	statusChannelPrefix = "events:status:"
	subCacheKeyPrefix   = "subscribers:active:"
	inFlightKeyPrefix   = "inflight:subscriber:"
	rateLimitKeyPrefix  = "ratelimit:"
)

// Client wraps a go-redis client with EventRelay Lua scripts, caching, and Pub/Sub helpers.
type Client struct {
	rdb *redis.Client
}

// Connect creates a Redis client and verifies reachability with Ping.
func Connect(ctx context.Context, addr, password string, dbNum int) (*Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           dbNum,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		DialTimeout:  5 * time.Second,
	})
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis %s: %w", addr, err)
	}
	return &Client{rdb: rdb}, nil
}

// NewClient wraps an existing *redis.Client.
func NewClient(rdb *redis.Client) *Client {
	return &Client{rdb: rdb}
}

// Raw returns the underlying *redis.Client.
func (c *Client) Raw() *redis.Client {
	return c.rdb
}

// Close closes the Redis connection.
func (c *Client) Close() error {
	if c.rdb == nil {
		return nil
	}
	return c.rdb.Close()
}

// Ping verifies Redis connectivity.
func (c *Client) Ping(ctx context.Context) error {
	return c.rdb.Ping(ctx).Err()
}

// --- Lua Token Bucket Rate Limiter ---

// Uses Redis server TIME (microseconds) so clock skew between API replicas cannot distort rate limiting.
var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = 1

local t = redis.call('TIME')
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)

local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local last_ts = tonumber(state[2])

if tokens == nil or last_ts == nil then
    tokens = burst
    last_ts = now
else
    local elapsed = math.max(0, now - last_ts)
    tokens = math.min(burst, tokens + (elapsed * rate))
    last_ts = now
end

local allowed = 0
local retry_after_ms = 0

if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    local deficit = cost - tokens
    retry_after_ms = math.ceil((deficit / rate) * 1000.0)
end

local ttl_sec = math.max(10, math.ceil((burst / rate) * 2))
redis.call('HSET', key, 'tokens', string.format('%.6f', tokens), 'ts', string.format('%.6f', last_ts))
redis.call('EXPIRE', key, ttl_sec)

return {allowed, math.floor(tokens), retry_after_ms}
`)

// RateLimitResult reports the outcome of a token bucket check.
type RateLimitResult struct {
	Allowed    bool
	Remaining  int64
	RetryAfter time.Duration
}

// AllowRateLimit consumes one token from the Redis Lua token bucket for key.
func (c *Client) AllowRateLimit(ctx context.Context, key string, ratePerSec float64, burst int) (RateLimitResult, error) {
	if ratePerSec <= 0 {
		ratePerSec = 1
	}
	if burst <= 0 {
		burst = 1
	}
	redisKey := rateLimitKeyPrefix + key
	raw, err := tokenBucketScript.Run(ctx, c.rdb, []string{redisKey}, ratePerSec, burst).Slice()
	if err != nil {
		return RateLimitResult{}, fmt.Errorf("run token bucket script: %w", err)
	}
	if len(raw) != 3 {
		return RateLimitResult{}, fmt.Errorf("unexpected token bucket response length: %d", len(raw))
	}
	allowed, _ := raw[0].(int64)
	remaining, _ := raw[1].(int64)
	retryMs, _ := raw[2].(int64)

	return RateLimitResult{
		Allowed:    allowed == 1,
		Remaining:  remaining,
		RetryAfter: time.Duration(retryMs) * time.Millisecond,
	}, nil
}

// --- Lua Per-Subscriber In-Flight Semaphore ---

// Sorted set scored by lease expiry timestamp (ms from Redis TIME).
// Expired entries are pruned atomically on every acquire so SIGKILLed workers never leak slots.
var acquireInFlightScript = redis.NewScript(`
local key = KEYS[1]
local member = ARGV[1]
local cap = tonumber(ARGV[2])
local lease_ms = tonumber(ARGV[3])

local t = redis.call('TIME')
local now_ms = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms)

local existing = redis.call('ZSCORE', key, member)
if existing then
    local expire_at = now_ms + lease_ms
    redis.call('ZADD', key, expire_at, member)
    redis.call('PEXPIRE', key, math.max(lease_ms * 2, 60000))
    return 1
end

local current = redis.call('ZCARD', key)
if current >= cap then
    return 0
end

local expire_at = now_ms + lease_ms
redis.call('ZADD', key, expire_at, member)
redis.call('PEXPIRE', key, math.max(lease_ms * 2, 60000))
return 1
`)

// AcquireInFlight reserves a concurrency slot for deliveryID against subscriberID's cap.
// Expired slots are automatically pruned using Redis TIME.
func (c *Client) AcquireInFlight(ctx context.Context, subscriberID, deliveryID string, cap int, lease time.Duration) (bool, error) {
	if cap <= 0 {
		cap = 16
	}
	leaseMs := lease.Milliseconds()
	if leaseMs <= 0 {
		leaseMs = 30000
	}
	key := inFlightKeyPrefix + subscriberID
	res, err := acquireInFlightScript.Run(ctx, c.rdb, []string{key}, deliveryID, cap, leaseMs).Int64()
	if err != nil {
		return false, fmt.Errorf("acquire in-flight semaphore: %w", err)
	}
	return res == 1, nil
}

// ReleaseInFlight removes deliveryID from subscriberID's in-flight semaphore set.
func (c *Client) ReleaseInFlight(ctx context.Context, subscriberID, deliveryID string) error {
	key := inFlightKeyPrefix + subscriberID
	if err := c.rdb.ZRem(ctx, key, deliveryID).Err(); err != nil {
		return fmt.Errorf("release in-flight semaphore: %w", err)
	}
	return nil
}

// CountInFlight returns the current number of active (unexpired) in-flight deliveries for subscriberID.
func (c *Client) CountInFlight(ctx context.Context, subscriberID string) (int64, error) {
	key := inFlightKeyPrefix + subscriberID
	t, err := c.rdb.Time(ctx).Result()
	if err != nil {
		return 0, err
	}
	nowMs := t.UnixMilli()
	_ = c.rdb.ZRemRangeByScore(ctx, key, "-inf", strconv.FormatInt(nowMs, 10)).Err()
	return c.rdb.ZCard(ctx, key).Result()
}

// --- Subscriber Config Cache (encrypted secrets ONLY) ---

// GetCachedSubscribers returns the cached active subscribers for tenantID, or (nil, false, nil) on cache miss.
func (c *Client) GetCachedSubscribers(ctx context.Context, tenantID string) ([]db.Subscriber, bool, error) {
	key := subCacheKeyPrefix + tenantID
	data, err := c.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("get cached subscribers: %w", err)
	}
	var subs []db.Subscriber
	if err := json.Unmarshal(data, &subs); err != nil {
		return nil, false, fmt.Errorf("unmarshal cached subscribers: %w", err)
	}
	return subs, true, nil
}

// SetCachedSubscribers caches active subscribers (storing ONLY encrypted secret blobs) for tenantID.
func (c *Client) SetCachedSubscribers(ctx context.Context, tenantID string, subs []db.Subscriber, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	if subs == nil {
		subs = []db.Subscriber{}
	}
	payload, err := json.Marshal(subs)
	if err != nil {
		return fmt.Errorf("marshal subscribers for cache: %w", err)
	}
	key := subCacheKeyPrefix + tenantID
	if err := c.rdb.Set(ctx, key, payload, ttl).Err(); err != nil {
		return fmt.Errorf("set cached subscribers: %w", err)
	}
	return nil
}

// InvalidateSubscribers deletes the cached active subscriber list for tenantID.
func (c *Client) InvalidateSubscribers(ctx context.Context, tenantID string) error {
	key := subCacheKeyPrefix + tenantID
	if err := c.rdb.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("invalidate subscriber cache: %w", err)
	}
	return nil
}

// --- Live Status Pub/Sub ---

// StatusEvent is broadcast on Redis channel `events:status:<tenant_id>` for live WebSocket clients.
type StatusEvent struct {
	Type         string    `json:"type"` // event_ingested | delivery_pending | delivery_succeeded | delivery_retry | retrying | delivery_dead | dlq_replayed
	TenantID     string    `json:"tenant_id"`
	EventID      string    `json:"event_id,omitempty"`
	DeliveryID   string    `json:"delivery_id,omitempty"`
	SubscriberID string    `json:"subscriber_id,omitempty"`
	Status       string    `json:"status,omitempty"`
	Attempt      int       `json:"attempt,omitempty"`
	StatusCode   int       `json:"status_code,omitempty"`
	LatencyMS    int       `json:"latency_ms,omitempty"`
	Error        string    `json:"error,omitempty"`
	Timestamp    time.Time `json:"timestamp"`
}

// StatusChannel returns the Redis Pub/Sub channel name for tenantID.
func StatusChannel(tenantID string) string {
	return statusChannelPrefix + tenantID
}

// PublishStatus publishes a StatusEvent to the tenant's live status channel.
func (c *Client) PublishStatus(ctx context.Context, ev StatusEvent) error {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal status event: %w", err)
	}
	if err := c.rdb.Publish(ctx, StatusChannel(ev.TenantID), data).Err(); err != nil {
		return fmt.Errorf("publish status event: %w", err)
	}
	return nil
}

// SubscribeStatus subscribes to live status events for tenantID. Caller must call Close() on the returned PubSub.
func (c *Client) SubscribeStatus(ctx context.Context, tenantID string) *redis.PubSub {
	return c.rdb.Subscribe(ctx, StatusChannel(tenantID))
}
