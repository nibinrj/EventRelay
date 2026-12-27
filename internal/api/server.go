package api

import (
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"eventrelay/internal/auth"
	"eventrelay/internal/config"
	"eventrelay/internal/crypto"
	"eventrelay/internal/telemetry"
	"eventrelay/internal/ws"
)

// Server serves EventRelay's HTTP REST API, WebSocket stream, metrics, health, and live dashboard.
type Server struct {
	cfg       config.APIConfig
	store     Store
	redis     RedisClient
	encryptor *crypto.Encryptor
	hub       WSHub
	logger    *slog.Logger
	metrics   *telemetry.Metrics

	httpRequestsTotal   *prometheus.CounterVec
	httpRequestDuration *prometheus.HistogramVec
	handler             http.Handler
}

// NewServer builds the HTTP router and middleware chain.
func NewServer(
	cfg config.APIConfig,
	store Store,
	redisClient RedisClient,
	encryptor *crypto.Encryptor,
	hub WSHub,
	logger *slog.Logger,
	metrics *telemetry.Metrics,
) *Server {
	if logger == nil {
		logger = telemetry.NewLogger("eventrelay-api", "info")
	}
	s := &Server{
		cfg:       cfg,
		store:     store,
		redis:     redisClient,
		encryptor: encryptor,
		hub:       hub,
		logger:    logger,
		metrics:   metrics,
	}

	if metrics != nil && metrics.Registry != nil {
		s.httpRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventrelay_http_requests_total",
			Help: "Total HTTP requests handled by the API server.",
		}, []string{"method", "route", "status"})
		s.httpRequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "eventrelay_http_request_duration_seconds",
			Help:    "HTTP request latency distribution in seconds.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"method", "route"})
		metrics.Registry.MustRegister(s.httpRequestsTotal, s.httpRequestDuration)
	}

	s.handler = s.buildHandler()
	return s
}

// Handler returns the fully wrapped http.Handler.
func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) buildHandler() http.Handler {
	mux := http.NewServeMux()

	// Public endpoints
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	if s.metrics != nil && s.metrics.Registry != nil {
		mux.Handle("GET /metrics", promhttp.HandlerFor(s.metrics.Registry, promhttp.HandlerOpts{}))
	} else {
		mux.Handle("GET /metrics", promhttp.Handler())
	}
	mux.Handle("GET /dashboard", ws.DashboardHandler())

	authMW := auth.Middleware(s.cfg.JWTSecret)

	// WebSocket endpoint: JWT from Authorization header OR ?token= query param; no rate limit consumption.
	mux.Handle("GET /ws", authMW(http.HandlerFunc(s.handleWS)))

	// Helper to wrap protected REST endpoints with JWT auth + per-api_key_id Redis Lua rate limiter.
	protect := func(h http.HandlerFunc) http.Handler {
		return authMW(s.rateLimitMiddleware(h))
	}

	// Events
	mux.Handle("POST /events", protect(s.handleCreateEvent))
	mux.Handle("GET /events", protect(s.handleListEvents))
	mux.Handle("GET /events/{id}", protect(s.handleGetEvent))

	// Deliveries & Attempts
	mux.Handle("GET /deliveries", protect(s.handleListDeliveries))
	mux.Handle("GET /deliveries/{id}/attempts", protect(s.handleListDeliveryAttempts))

	// Stats
	mux.Handle("GET /stats", protect(s.handleGetStats))

	// Subscribers
	mux.Handle("POST /subscribers", protect(s.handleCreateSubscriber))
	mux.Handle("GET /subscribers", protect(s.handleListSubscribers))
	mux.Handle("GET /subscribers/{id}", protect(s.handleGetSubscriber))
	mux.Handle("PUT /subscribers/{id}", protect(s.handleUpdateSubscriber))
	mux.Handle("DELETE /subscribers/{id}", protect(s.handleDeleteSubscriber))
	mux.Handle("POST /subscribers/{id}/rotate-secret", protect(s.handleRotateSubscriberSecret))

	// Dead-letter queue
	mux.Handle("GET /dlq", protect(s.handleListDLQ))
	mux.Handle("GET /dlq/{id}", protect(s.handleGetDLQ))
	mux.Handle("POST /dlq/replay-all", protect(s.handleReplayAllDLQ))
	mux.Handle("POST /dlq/{id}/replay", protect(s.handleReplayDLQ))

	// Middleware order (outer -> inner): panic recovery -> CORS -> otelhttp -> logging/metrics -> mux
	var h http.Handler = mux
	h = loggingAndMetricsMiddleware(s.logger, s.httpRequestsTotal, s.httpRequestDuration)(h)
	h = otelhttp.NewHandler(h, "eventrelay-api",
		otelhttp.WithFilter(func(r *http.Request) bool {
			return r.URL.Path != "/healthz" && r.URL.Path != "/metrics"
		}),
	)
	h = corsMiddleware()(h)
	h = recoveryMiddleware(s.logger)(h)
	return h
}
