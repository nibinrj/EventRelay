package api

import (
	"bufio"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"eventrelay/internal/auth"
)

// statusRecorder captures the HTTP status code while preserving http.Hijacker/http.Flusher
// so WebSocket upgrades and streaming handlers continue to work seamlessly.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(p []byte) (int, error) {
	n, err := sr.ResponseWriter.Write(p)
	sr.bytes += n
	return n, err
}

func (sr *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := sr.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("underlying ResponseWriter does not implement http.Hijacker")
	}
	return hj.Hijack()
}

func (sr *statusRecorder) Flush() {
	if fl, ok := sr.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

func recoveryMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					logger.Error("http handler panic",
						"method", r.Method,
						"path", r.URL.Path,
						"panic", fmt.Sprint(rec),
						"stack", string(debug.Stack()),
					)
					writeJSONError(w, http.StatusInternalServerError, "internal server error")
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

func corsMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, traceparent")
			w.Header().Set("Access-Control-Expose-Headers", "Idempotent-Replayed, Retry-After, X-RateLimit-Remaining")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func loggingAndMetricsMiddleware(
	logger *slog.Logger,
	reqTotal *prometheus.CounterVec,
	reqDuration *prometheus.HistogramVec,
) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)
			dur := time.Since(start)

			// Use Go 1.22+ ServeMux matched pattern to keep metric label cardinality bounded.
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			statusStr := strconv.Itoa(rec.status)

			if reqTotal != nil {
				reqTotal.WithLabelValues(r.Method, route, statusStr).Inc()
			}
			if reqDuration != nil {
				reqDuration.WithLabelValues(r.Method, route).Observe(dur.Seconds())
			}

			// Avoid drowning logs in WebSocket upgrades or health probes.
			if r.URL.Path != "/healthz" && r.URL.Path != "/metrics" {
				logger.Info("http request",
					"method", r.Method,
					"path", r.URL.Path,
					"status", rec.status,
					"bytes", rec.bytes,
					"duration_ms", dur.Milliseconds(),
					"remote_addr", r.RemoteAddr,
				)
			}
		})
	}
}

// rateLimitMiddleware enforces a per-api_key_id Redis Lua token bucket after JWT auth.
func (s *Server) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}

		rateKey := claims.APIKeyID
		if rateKey == "" {
			rateKey = "tenant:" + claims.TenantID
		}

		res, err := s.redis.AllowRateLimit(r.Context(), rateKey, s.cfg.RateLimitRPS, s.cfg.RateLimitBurst)
		if err != nil {
			s.logger.Error("rate limiter error", "api_key_id", rateKey, "tenant_id", claims.TenantID, "err", err)
			writeJSONError(w, http.StatusServiceUnavailable, "rate limiter unavailable")
			return
		}

		w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(res.Remaining, 10))
		if !res.Allowed {
			if s.metrics != nil && s.metrics.RateLimitTotal != nil {
				s.metrics.RateLimitTotal.WithLabelValues("denied").Inc()
			}
			retrySec := int(math.Ceil(res.RetryAfter.Seconds()))
			if retrySec < 1 {
				retrySec = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(retrySec))
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"error":          "rate limit exceeded",
				"retry_after_ms": res.RetryAfter.Milliseconds(),
			})
			return
		}

		if s.metrics != nil && s.metrics.RateLimitTotal != nil {
			s.metrics.RateLimitTotal.WithLabelValues("allowed").Inc()
		}
		next.ServeHTTP(w, r)
	})
}
