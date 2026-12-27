package ws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"eventrelay/internal/telemetry"
)

func TestDashboardHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
	rec := httptest.NewRecorder()
	DashboardHandler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("expected text/html content-type, got %q", ct)
	}
	body := rec.Body.String()
	for _, want := range []string{"EventRelay", "/ws?token=", "/stats", "/events", "/subscribers", "/dlq"} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard HTML missing %q", want)
		}
	}
}

func TestHubTenantIsolationAndGauge(t *testing.T) {
	metrics := telemetry.NewMetrics("test-api")
	hub := NewHub(nil, nil, metrics)
	defer hub.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		hub.ServeWS(w, r, r.URL.Query().Get("tenant"))
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	wsBase := "ws" + strings.TrimPrefix(ts.URL, "http")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cA, _, err := websocket.Dial(ctx, wsBase+"/ws?tenant=tenant-a", nil)
	if err != nil {
		t.Fatalf("dial tenant-a: %v", err)
	}
	defer cA.CloseNow()

	cB, _, err := websocket.Dial(ctx, wsBase+"/ws?tenant=tenant-b", nil)
	if err != nil {
		t.Fatalf("dial tenant-b: %v", err)
	}
	defer cB.CloseNow()

	deadline := time.Now().Add(2 * time.Second)
	for hub.ClientCount() != 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := hub.ClientCount(); got != 2 {
		t.Fatalf("expected 2 clients, got %d", got)
	}
	if got := hub.TenantSubscriptionCount(); got != 2 {
		t.Fatalf("expected 2 tenant rooms, got %d", got)
	}

	// Broadcast only to tenant-a
	msgA := `{"type":"delivery_succeeded","tenant_id":"tenant-a","status":"delivered"}`
	hub.Broadcast("tenant-a", []byte(msgA))

	typ, gotA, err := cA.Read(ctx)
	if err != nil {
		t.Fatalf("tenant-a read: %v", err)
	}
	if typ != websocket.MessageText || string(gotA) != msgA {
		t.Fatalf("tenant-a got (%v, %q), want %q", typ, gotA, msgA)
	}

	// Ensure tenant-b did NOT receive tenant-a's message
	readCtx, rCancel := context.WithTimeout(ctx, 120*time.Millisecond)
	_, gotB, err := cB.Read(readCtx)
	rCancel()
	if err == nil {
		t.Fatalf("tenant-b unexpectedly received message: %q", gotB)
	}

	// Close all connections and verify clean room/client cleanup
	hub.Close()
	if got := hub.ClientCount(); got != 0 {
		t.Fatalf("expected 0 clients after Close, got %d", got)
	}
	if got := hub.TenantSubscriptionCount(); got != 0 {
		t.Fatalf("expected 0 tenant rooms after Close, got %d", got)
	}
}
