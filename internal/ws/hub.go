package ws

import (
	"context"
	_ "embed"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"

	"eventrelay/internal/telemetry"
)

//go:embed dashboard.html
var dashboardHTML []byte

const (
	defaultPingInterval  = 25 * time.Second
	defaultPingTimeout   = 10 * time.Second
	defaultWriteTimeout  = 10 * time.Second
	defaultClientBufSize = 64
)

// StatusSubscriber is satisfied by *redisx.Client and enables cross-instance fan-out.
type StatusSubscriber interface {
	SubscribeStatus(ctx context.Context, tenantID string) *redis.PubSub
}

// Hub manages tenant-scoped WebSocket connections and fans out Redis Pub/Sub status events.
// It subscribes to `events:status:<tenant_id>` only while >=1 client is connected for that tenant
// and unsubscribes as soon as the last client disconnects.
type Hub struct {
	sub          StatusSubscriber
	logger       *slog.Logger
	metrics      *telemetry.Metrics
	pingInterval time.Duration
	pingTimeout  time.Duration
	writeTimeout time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu           sync.Mutex
	closed       bool
	tenants      map[string]*tenantRoom
	totalClients int
}

type tenantRoom struct {
	tenantID string
	clients  map[*client]struct{}
	cancel   context.CancelFunc
	mu       sync.Mutex
	pubsub   *redis.PubSub
	stopped  bool
}

func (r *tenantRoom) setPubSub(ps *redis.PubSub) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return false
	}
	r.pubsub = ps
	return true
}

func (r *tenantRoom) stop() {
	r.cancel()
	r.mu.Lock()
	r.stopped = true
	ps := r.pubsub
	r.pubsub = nil
	r.mu.Unlock()
	if ps != nil {
		_ = ps.Close()
	}
}

type client struct {
	tenantID string
	conn     *websocket.Conn
	send     chan []byte
	mu       sync.Mutex
	closed   bool
}

func (c *client) trySend(msg []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	select {
	case c.send <- msg:
		return true
	default:
		return false
	}
}

func (c *client) closeSend() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.send)
	}
}

// NewHub constructs a tenant-scoped WebSocket hub.
func NewHub(sub StatusSubscriber, logger *slog.Logger, metrics *telemetry.Metrics) *Hub {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Hub{
		sub:          sub,
		logger:       logger,
		metrics:      metrics,
		pingInterval: defaultPingInterval,
		pingTimeout:  defaultPingTimeout,
		writeTimeout: defaultWriteTimeout,
		ctx:          ctx,
		cancel:       cancel,
		tenants:      make(map[string]*tenantRoom),
	}
}

// DashboardHandler serves the embedded live HTML/JS monitoring dashboard.
func DashboardHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(dashboardHTML)
	})
}

// ServeWS upgrades an authenticated HTTP request to a WebSocket scoped strictly to tenantID.
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request, tenantID string) {
	if tenantID == "" {
		http.Error(w, `{"error":"missing tenant_id"}`, http.StatusUnauthorized)
		return
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"*"},
	})
	if err != nil {
		h.logger.Warn("websocket accept failed", "tenant_id", tenantID, "err", err)
		return
	}
	conn.SetReadLimit(4096)

	c := &client{
		tenantID: tenantID,
		conn:     conn,
		send:     make(chan []byte, defaultClientBufSize),
	}

	if !h.register(c) {
		_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
		return
	}
	defer func() {
		h.unregister(c)
		_ = conn.CloseNow()
	}()

	connCtx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// Ensure hub shutdown cancels this connection's loops.
	stopWatch := context.AfterFunc(h.ctx, cancel)
	defer stopWatch()

	var loops sync.WaitGroup
	loops.Add(2)

	// Writer goroutine serializes outbound frames and keeps broadcast non-blocking.
	go func() {
		defer loops.Done()
		defer cancel()
		for {
			select {
			case <-connCtx.Done():
				return
			case msg, ok := <-c.send:
				if !ok {
					_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
					return
				}
				writeCtx, wCancel := context.WithTimeout(connCtx, h.writeTimeout)
				err := conn.Write(writeCtx, websocket.MessageText, msg)
				wCancel()
				if err != nil {
					return
				}
			}
		}
	}()

	// Heartbeat ping goroutine detects dead TCP peers promptly.
	go func() {
		defer loops.Done()
		defer cancel()
		ticker := time.NewTicker(h.pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-connCtx.Done():
				return
			case <-ticker.C:
				pingCtx, pCancel := context.WithTimeout(connCtx, h.pingTimeout)
				err := conn.Ping(pingCtx)
				pCancel()
				if err != nil {
					return
				}
			}
		}
	}()

	// Reader loop handles close/pong control frames until peer disconnects.
	for {
		if _, _, err := conn.Read(connCtx); err != nil {
			break
		}
	}

	cancel()
	loops.Wait()
}

// Broadcast delivers a raw JSON payload to all currently connected clients of tenantID on this instance.
func (h *Hub) Broadcast(tenantID string, payload []byte) {
	h.mu.Lock()
	room := h.tenants[tenantID]
	if room == nil {
		h.mu.Unlock()
		return
	}
	clients := make([]*client, 0, len(room.clients))
	for c := range room.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()

	for _, c := range clients {
		if !c.trySend(payload) {
			// Slow or closing client: drop frame rather than blocking other tenant subscribers.
			h.logger.Debug("dropped ws message for slow client", "tenant_id", tenantID)
		}
	}
}

// ClientCount returns the number of active WebSocket clients (all tenants).
func (h *Hub) ClientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.totalClients
}

// TenantSubscriptionCount returns the number of tenants with active rooms/subscriptions.
func (h *Hub) TenantSubscriptionCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.tenants)
}

// Close shuts down the hub, closes all active Redis subscriptions and WebSocket clients,
// and waits for background subscription goroutines to exit.
func (h *Hub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	h.cancel()

	rooms := make([]*tenantRoom, 0, len(h.tenants))
	clients := make([]*client, 0, h.totalClients)
	for tenantID, room := range h.tenants {
		rooms = append(rooms, room)
		for c := range room.clients {
			clients = append(clients, c)
		}
		delete(h.tenants, tenantID)
	}
	h.totalClients = 0
	h.setGauge(0)
	h.mu.Unlock()

	for _, c := range clients {
		c.closeSend()
		_ = c.conn.Close(websocket.StatusGoingAway, "server shutting down")
	}
	for _, r := range rooms {
		r.stop()
	}
	h.wg.Wait()
}

func (h *Hub) register(c *client) bool {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return false
	}

	room := h.tenants[c.tenantID]
	startSub := false
	if room == nil {
		roomCtx, roomCancel := context.WithCancel(h.ctx)
		room = &tenantRoom{
			tenantID: c.tenantID,
			clients:  make(map[*client]struct{}),
			cancel:   roomCancel,
		}
		h.tenants[c.tenantID] = room
		if h.sub != nil {
			startSub = true
			h.wg.Add(1)
			go h.subscribeLoop(roomCtx, room)
		}
	}

	room.clients[c] = struct{}{}
	h.totalClients++
	count := h.totalClients
	h.setGauge(count)
	h.mu.Unlock()

	if startSub {
		h.logger.Info("subscribed to redis status channel", "tenant_id", c.tenantID)
	}
	return true
}

func (h *Hub) unregister(c *client) {
	h.mu.Lock()
	room := h.tenants[c.tenantID]
	if room == nil {
		h.mu.Unlock()
		return
	}
	if _, ok := room.clients[c]; !ok {
		h.mu.Unlock()
		return
	}
	delete(room.clients, c)
	c.closeSend()
	h.totalClients--
	h.setGauge(h.totalClients)

	var emptyRoom *tenantRoom
	if len(room.clients) == 0 {
		delete(h.tenants, c.tenantID)
		emptyRoom = room
	}
	h.mu.Unlock()

	if emptyRoom != nil {
		emptyRoom.stop()
		if h.sub != nil {
			h.logger.Info("unsubscribed from redis status channel", "tenant_id", c.tenantID)
		}
	}
}

func (h *Hub) subscribeLoop(ctx context.Context, room *tenantRoom) {
	defer h.wg.Done()
	backoff := 200 * time.Millisecond
	const maxBackoff = 2 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}

		pubsub := h.sub.SubscribeStatus(ctx, room.tenantID)
		if !room.setPubSub(pubsub) {
			_ = pubsub.Close()
			return
		}

		// Ensure the initial subscription handshake succeeds before reading.
		if _, err := pubsub.ReceiveTimeout(ctx, 5*time.Second); err != nil {
			_ = pubsub.Close()
			if ctx.Err() != nil {
				return
			}
			h.logger.Warn("redis status subscribe failed, retrying", "tenant_id", room.tenantID, "err", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = 200 * time.Millisecond

		for {
			msg, err := pubsub.ReceiveMessage(ctx)
			if err != nil {
				_ = pubsub.Close()
				if ctx.Err() != nil || errors.Is(err, redis.ErrClosed) {
					return
				}
				h.logger.Warn("redis status receive error, reconnecting", "tenant_id", room.tenantID, "err", err)
				if !sleepCtx(ctx, backoff) {
					return
				}
				backoff = min(backoff*2, maxBackoff)
				break
			}
			h.Broadcast(room.tenantID, []byte(msg.Payload))
		}
	}
}

func (h *Hub) setGauge(n int) {
	if h.metrics != nil && h.metrics.WebSocketClientsGauge != nil {
		h.metrics.WebSocketClientsGauge.Set(float64(n))
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
