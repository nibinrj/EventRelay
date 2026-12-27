package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMatchEventType(t *testing.T) {
	cases := []struct {
		pattern   string
		eventType string
		want      bool
	}{
		{"*", "order.created", true},
		{"*", "anything", true},
		{"order.created", "order.created", true},
		{"order.created", "order.updated", false},
		{"order.*", "order.created", true},
		{"order.*", "order.items.updated", true},
		{"order.*", "order", false},
		{"order.*", "payment.created", false},
		{"order.*.failed", "order.payment.failed", true},
		{"order.*.failed", "order.payment.succeeded", false},
		{"order.*.failed", "order.a.b.failed", false},
		{"", "order.created", false},
		{"order.*", "", false},
	}
	for _, tc := range cases {
		if got := MatchEventType(tc.pattern, tc.eventType); got != tc.want {
			t.Errorf("MatchEventType(%q, %q) = %v, want %v", tc.pattern, tc.eventType, got, tc.want)
		}
	}
}

func TestCanonicalRequestHashDeterministic(t *testing.T) {
	p1 := json.RawMessage(`{"b":2,"a":1,"nested":{"y":true,"x":"ok"}}`)
	p2 := json.RawMessage(`{ "nested": { "x": "ok", "y": true }, "a": 1, "b": 2 }`)
	p3 := json.RawMessage(`{"a":1,"b":3,"nested":{"x":"ok","y":true}}`)

	h1, err := CanonicalRequestHash("order.created", p1)
	if err != nil {
		t.Fatalf("hash p1: %v", err)
	}
	h2, err := CanonicalRequestHash("order.created", p2)
	if err != nil {
		t.Fatalf("hash p2: %v", err)
	}
	h3, err := CanonicalRequestHash("order.created", p3)
	if err != nil {
		t.Fatalf("hash p3: %v", err)
	}
	h4, err := CanonicalRequestHash("order.updated", p1)
	if err != nil {
		t.Fatalf("hash p4: %v", err)
	}

	if !bytes.Equal(h1, h2) {
		t.Fatalf("expected identical hash for differently formatted equivalent JSON")
	}
	if bytes.Equal(h1, h3) {
		t.Fatalf("expected different hash for different payload")
	}
	if bytes.Equal(h1, h4) {
		t.Fatalf("expected different hash for different event_type")
	}
	if len(h1) != 32 {
		t.Fatalf("expected SHA-256 32-byte digest, got %d", len(h1))
	}
}

func TestDualSignatureBuildAndVerify(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	graceFuture := now.Add(time.Hour)
	gracePast := now.Add(-time.Second)
	body := []byte(`{"event":"order.created","amount":42}`)

	// Within grace window: dual signature
	tsH, sigH := BuildSignatureHeader("whsec_new", "whsec_old", &graceFuture, now, body)
	if strings.Count(sigH, "v1=") != 2 {
		t.Fatalf("expected dual signature header, got %q", sigH)
	}
	if !VerifySignature("whsec_new", tsH, sigH, body, now, 5*time.Minute) {
		t.Fatalf("expected new secret to verify dual signature")
	}
	if !VerifySignature("whsec_old", tsH, sigH, body, now, 5*time.Minute) {
		t.Fatalf("expected previous secret within grace window to verify dual signature")
	}
	if VerifySignature("whsec_wrong", tsH, sigH, body, now, 5*time.Minute) {
		t.Fatalf("expected wrong secret to fail verification")
	}
	if VerifySignature("whsec_new", tsH, sigH, []byte(`tampered`), now, 5*time.Minute) {
		t.Fatalf("expected tampered body to fail verification")
	}
	if VerifySignature("whsec_new", tsH, sigH, body, now.Add(10*time.Minute), 5*time.Minute) {
		t.Fatalf("expected stale timestamp to fail verification")
	}

	// Expired grace window: single signature only
	tsH2, sigH2 := BuildSignatureHeader("whsec_new", "whsec_old", &gracePast, now, body)
	if strings.Count(sigH2, "v1=") != 1 {
		t.Fatalf("expected single signature after grace expiry, got %q", sigH2)
	}
	if !VerifySignature("whsec_new", tsH2, sigH2, body, now, 5*time.Minute) {
		t.Fatalf("expected new secret to verify")
	}
	if VerifySignature("whsec_old", tsH2, sigH2, body, now, 5*time.Minute) {
		t.Fatalf("expected expired previous secret to be rejected")
	}
}

func TestClassifyStatus(t *testing.T) {
	cases := []struct {
		code int
		err  error
		want Outcome
	}{
		{200, nil, OutcomeSuccess},
		{201, nil, OutcomeSuccess},
		{204, nil, OutcomeSuccess},
		{400, nil, OutcomePermanent},
		{401, nil, OutcomePermanent},
		{403, nil, OutcomePermanent},
		{404, nil, OutcomePermanent},
		{408, nil, OutcomeRetryable},
		{422, nil, OutcomePermanent},
		{429, nil, OutcomeRetryable},
		{500, nil, OutcomeRetryable},
		{502, nil, OutcomeRetryable},
		{503, nil, OutcomeRetryable},
		{504, nil, OutcomeRetryable},
		{0, context.DeadlineExceeded, OutcomeRetryable},
	}
	for _, tc := range cases {
		if got := ClassifyStatus(tc.code, tc.err); got != tc.want {
			t.Errorf("ClassifyStatus(%d, %v) = %q, want %q", tc.code, tc.err, got, tc.want)
		}
	}
}

func TestBackoffWithJitterBounds(t *testing.T) {
	base := time.Second
	max := 16 * time.Second
	for attempt := 1; attempt <= 10; attempt++ {
		expectedCap := base * (1 << (attempt - 1))
		if expectedCap > max || expectedCap <= 0 {
			expectedCap = max
		}
		for i := 0; i < 50; i++ {
			d := BackoffWithJitter(attempt, base, max)
			if d < 0 || d > expectedCap {
				t.Fatalf("attempt %d: backoff %v outside [0, %v]", attempt, d, expectedCap)
			}
		}
	}
}

func TestClientDeliverSetsHeadersAndTraceparent(t *testing.T) {
	var gotHeaders http.Header
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		gotBody = buf.Bytes()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	grace := time.Now().Add(time.Hour)
	client := NewClient(2 * time.Second)
	res := client.Deliver(context.Background(), DeliveryRequest{
		EventID:           "evt-1",
		DeliveryID:        "del-1",
		Attempt:           2,
		URL:               srv.URL,
		Body:              []byte(`{"hello":"world"}`),
		CurrentSecret:     "whsec_cur",
		PreviousSecret:    "whsec_prev",
		PreviousExpiresAt: &grace,
		Traceparent:       "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	})
	if res.Outcome != OutcomeSuccess || res.StatusCode != 200 || res.Err != nil {
		t.Fatalf("unexpected delivery result: %+v", res)
	}
	if gotHeaders.Get(HeaderEventID) != "evt-1" || gotHeaders.Get(HeaderDeliveryID) != "del-1" || gotHeaders.Get(HeaderAttempt) != "2" {
		t.Fatalf("missing eventrelay headers: %+v", gotHeaders)
	}
	if gotHeaders.Get(HeaderTrace) != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("traceparent not propagated: %q", gotHeaders.Get(HeaderTrace))
	}
	if !VerifySignature("whsec_cur", gotHeaders.Get(HeaderTimestamp), gotHeaders.Get(HeaderSignature), gotBody, time.Now(), time.Minute) {
		t.Fatalf("current signature did not verify")
	}
	if !VerifySignature("whsec_prev", gotHeaders.Get(HeaderTimestamp), gotHeaders.Get(HeaderSignature), gotBody, time.Now(), time.Minute) {
		t.Fatalf("previous signature did not verify")
	}
}

func TestClientDeliverHonorsPerRequestTimeoutAboveDefault(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(120 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// defaultTimeout (40ms) is shorter than server latency (120ms),
	// while per-request timeout (500ms) is longer and must not be truncated.
	client := NewClient(40 * time.Millisecond)
	res := client.Deliver(context.Background(), DeliveryRequest{
		EventID:       "evt-timeout",
		DeliveryID:    "del-timeout",
		Attempt:       1,
		URL:           srv.URL,
		Body:          []byte(`{"ok":true}`),
		CurrentSecret: "whsec_cur",
		Timeout:       500 * time.Millisecond,
	})
	if res.Outcome != OutcomeSuccess || res.StatusCode != 200 || res.Err != nil {
		t.Fatalf("expected per-request timeout to succeed, got %+v", res)
	}

	// Default timeout should still apply when req.Timeout is zero.
	resDefault := client.Deliver(context.Background(), DeliveryRequest{
		EventID:       "evt-timeout-default",
		DeliveryID:    "del-timeout-default",
		Attempt:       1,
		URL:           srv.URL,
		Body:          []byte(`{"ok":true}`),
		CurrentSecret: "whsec_cur",
	})
	if resDefault.Outcome != OutcomeRetryable || resDefault.Err == nil {
		t.Fatalf("expected default timeout to abort slow request as retryable, got %+v", resDefault)
	}
}
