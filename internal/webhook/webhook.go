package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	HeaderEventID    = "X-EventRelay-Event-Id"
	HeaderDeliveryID = "X-EventRelay-Delivery-Id"
	HeaderAttempt    = "X-EventRelay-Attempt"
	HeaderTimestamp  = "X-EventRelay-Timestamp"
	HeaderSignature  = "X-EventRelay-Signature"
	HeaderTrace      = "traceparent"
	SignaturePrefix  = "v1="
)

// Outcome classifies the result of a webhook HTTP delivery attempt.
type Outcome string

const (
	OutcomeSuccess   Outcome = "success"
	OutcomeRetryable Outcome = "retryable"
	OutcomePermanent Outcome = "permanent"
)

// MatchEventType reports whether eventType matches pattern.
// Supported wildcards:
//   - "*" matches any event type (one or more segments).
//   - Exact match: "order.created" matches "order.created".
//   - Dot-delimited segment wildcard: "order.*" matches "order.created" and "order.items.updated".
//   - Segment-level "*" inside a pattern: "order.*.failed" matches "order.payment.failed".
func MatchEventType(pattern, eventType string) bool {
	pattern = strings.TrimSpace(pattern)
	eventType = strings.TrimSpace(eventType)
	if pattern == "" || eventType == "" {
		return false
	}
	if pattern == "*" || pattern == eventType {
		return true
	}

	pParts := strings.Split(pattern, ".")
	eParts := strings.Split(eventType, ".")
	return matchSegments(pParts, eParts)
}

func matchSegments(p, e []string) bool {
	if len(p) == 0 {
		return len(e) == 0
	}
	// Trailing "*" matches one or more remaining segments (so "order.*" matches "order.a" and "order.a.b").
	if p[0] == "*" && len(p) == 1 {
		return len(e) >= 1
	}
	if len(e) == 0 {
		return false
	}
	if p[0] == "*" || p[0] == e[0] {
		return matchSegments(p[1:], e[1:])
	}
	return false
}

// MatchAnyPattern reports whether eventType matches any pattern in patterns.
func MatchAnyPattern(patterns []string, eventType string) bool {
	for _, p := range patterns {
		if MatchEventType(p, eventType) {
			return true
		}
	}
	return false
}

// CanonicalRequestHash computes the SHA-256 digest of the canonical JSON representation of
// {event_type, payload}. Go's encoding/json sorts map keys lexicographically, so decoding
// the payload into a generic value produces a deterministic hash across key orderings.
func CanonicalRequestHash(eventType string, payload json.RawMessage) ([]byte, error) {
	var decoded any
	if len(bytes.TrimSpace(payload)) == 0 {
		decoded = nil
	} else {
		dec := json.NewDecoder(bytes.NewReader(payload))
		dec.UseNumber()
		if err := dec.Decode(&decoded); err != nil {
			return nil, fmt.Errorf("decode payload for hash: %w", err)
		}
	}

	canonical := struct {
		EventType string `json:"event_type"`
		Payload   any    `json:"payload"`
	}{
		EventType: eventType,
		Payload:   decoded,
	}

	encoded, err := json.Marshal(canonical)
	if err != nil {
		return nil, fmt.Errorf("marshal canonical request: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return sum[:], nil
}

// SignPayload computes a single v1 HMAC-SHA256 signature over "<unixTimestamp>.<body>".
func SignPayload(secret string, timestamp int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return SignaturePrefix + hex.EncodeToString(mac.Sum(nil))
}

// BuildSignatureHeader produces the X-EventRelay-Timestamp and X-EventRelay-Signature header values.
// When previousSecret is non-empty and previousExpiresAt is non-nil and after ts, the header
// contains both signatures: "v1=<current>,v1=<previous>".
func BuildSignatureHeader(currentSecret, previousSecret string, previousExpiresAt *time.Time, ts time.Time, body []byte) (timestampHeader, signatureHeader string) {
	unix := ts.UTC().Unix()
	timestampHeader = strconv.FormatInt(unix, 10)
	sig := SignPayload(currentSecret, unix, body)
	if previousSecret != "" && previousExpiresAt != nil && previousExpiresAt.After(ts) {
		prevSig := SignPayload(previousSecret, unix, body)
		signatureHeader = sig + "," + prevSig
	} else {
		signatureHeader = sig
	}
	return timestampHeader, signatureHeader
}

// VerifySignature checks whether signatureHeader contains a valid v1 HMAC-SHA256 signature
// matching secret and timestampHeader over body. Supports comma-separated dual signatures.
// If maxAge > 0, rejects timestamps drifting more than maxAge from now.
func VerifySignature(secret, timestampHeader, signatureHeader string, body []byte, now time.Time, maxAge time.Duration) bool {
	if secret == "" || timestampHeader == "" || signatureHeader == "" {
		return false
	}
	ts, err := strconv.ParseInt(strings.TrimSpace(timestampHeader), 10, 64)
	if err != nil {
		return false
	}
	if maxAge > 0 {
		diff := now.UTC().Sub(time.Unix(ts, 0).UTC())
		if diff < 0 {
			diff = -diff
		}
		if diff > maxAge {
			return false
		}
	}

	expected := SignPayload(secret, ts, body)
	for _, part := range strings.Split(signatureHeader, ",") {
		candidate := strings.TrimSpace(part)
		if !strings.HasPrefix(candidate, SignaturePrefix) {
			continue
		}
		if hmac.Equal([]byte(expected), []byte(candidate)) {
			return true
		}
	}
	return false
}

// ClassifyStatus maps an HTTP response status code (or transport error) to an Outcome.
//   - 2xx: success
//   - 408, 429, 5xx, network error (statusCode == 0): retryable
//   - other 4xx (and unexpected codes): permanent
func ClassifyStatus(statusCode int, err error) Outcome {
	if err != nil {
		return OutcomeRetryable
	}
	switch {
	case statusCode >= 200 && statusCode < 300:
		return OutcomeSuccess
	case statusCode == http.StatusRequestTimeout || statusCode == http.StatusTooManyRequests || statusCode >= 500:
		return OutcomeRetryable
	case statusCode >= 400 && statusCode < 500:
		return OutcomePermanent
	default:
		return OutcomeRetryable
	}
}

// BackoffWithJitter computes exponential backoff with full jitter:
// random duration in [0, min(maxBackoff, baseBackoff * 2^(attempt-1))].
func BackoffWithJitter(attempt int, baseBackoff, maxBackoff time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if baseBackoff <= 0 {
		baseBackoff = time.Second
	}
	if maxBackoff < baseBackoff {
		maxBackoff = baseBackoff
	}
	exp := math.Pow(2, float64(attempt-1))
	capDuration := float64(baseBackoff) * exp
	if capDuration > float64(maxBackoff) || math.IsInf(capDuration, 0) || math.IsNaN(capDuration) {
		capDuration = float64(maxBackoff)
	}
	upper := int64(capDuration)
	if upper <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(upper + 1))
}

// DeliveryRequest describes a single outbound webhook HTTP delivery attempt.
type DeliveryRequest struct {
	EventID           string
	DeliveryID        string
	Attempt           int
	URL               string
	Body              []byte
	CurrentSecret     string
	PreviousSecret    string
	PreviousExpiresAt *time.Time
	Traceparent       string
	Timeout           time.Duration
}

// DeliveryResult captures the outcome and metadata of an outbound webhook attempt.
type DeliveryResult struct {
	StatusCode int
	Latency    time.Duration
	Outcome    Outcome
	Err        error
}

// Client delivers signed webhook HTTP requests.
type Client struct {
	httpClient     *http.Client
	defaultTimeout time.Duration
}

// NewClient creates a webhook HTTP delivery client with OpenTelemetry transport instrumentation.
// Per-request timeouts are applied via context so subscriber timeout_ms values larger than
// defaultTimeout are honored instead of being truncated by http.Client.Timeout.
func NewClient(defaultTimeout time.Duration) *Client {
	if defaultTimeout <= 0 {
		defaultTimeout = 5 * time.Second
	}
	base := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
	}
	return &Client{
		defaultTimeout: defaultTimeout,
		httpClient: &http.Client{
			Transport: otelhttp.NewTransport(base),
		},
	}
}

// Deliver sends the signed POST request to req.URL and classifies the response.
func (c *Client) Deliver(ctx context.Context, req DeliveryRequest) DeliveryResult {
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = c.defaultTimeout
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, req.URL, bytes.NewReader(req.Body))
	if err != nil {
		return DeliveryResult{
			Outcome: OutcomePermanent,
			Err:     fmt.Errorf("build request: %w", err),
		}
	}

	tsHeader, sigHeader := BuildSignatureHeader(
		req.CurrentSecret,
		req.PreviousSecret,
		req.PreviousExpiresAt,
		time.Now().UTC(),
		req.Body,
	)

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("User-Agent", "EventRelay-Webhook/1.0")
	httpReq.Header.Set(HeaderEventID, req.EventID)
	httpReq.Header.Set(HeaderDeliveryID, req.DeliveryID)
	httpReq.Header.Set(HeaderAttempt, strconv.Itoa(req.Attempt))
	httpReq.Header.Set(HeaderTimestamp, tsHeader)
	httpReq.Header.Set(HeaderSignature, sigHeader)
	if req.Traceparent != "" {
		httpReq.Header.Set(HeaderTrace, req.Traceparent)
	}

	start := time.Now()
	resp, err := c.httpClient.Do(httpReq)
	latency := time.Since(start)
	if err != nil {
		return DeliveryResult{
			Latency: latency,
			Outcome: ClassifyStatus(0, err),
			Err:     err,
		}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	outcome := ClassifyStatus(resp.StatusCode, nil)
	var deliveryErr error
	if outcome != OutcomeSuccess {
		deliveryErr = errors.New(http.StatusText(resp.StatusCode))
		if deliveryErr.Error() == "" {
			deliveryErr = fmt.Errorf("unexpected status %d", resp.StatusCode)
		} else {
			deliveryErr = fmt.Errorf("http %d: %s", resp.StatusCode, deliveryErr.Error())
		}
	}

	return DeliveryResult{
		StatusCode: resp.StatusCode,
		Latency:    latency,
		Outcome:    outcome,
		Err:        deliveryErr,
	}
}
