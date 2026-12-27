package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"eventrelay/internal/webhook"
)

const maxTrackedEventIDs = 500_000
const maxDetailedEventCounts = 10_000

type receiverConfig struct {
	StatusCode   int     `json:"status_code"`
	FailRate     float64 `json:"fail_rate"`
	DelayMS      int     `json:"delay_ms"`
	FailFirstN   int64   `json:"fail_first_n"`
	VerifySecret string  `json:"verify_secret,omitempty"`
}

type configUpdate struct {
	StatusCode   *int     `json:"status_code"`
	FailRate     *float64 `json:"fail_rate"`
	DelayMS      *int     `json:"delay_ms"`
	LatencyMS    *int     `json:"latency_ms"`
	FailFirstN   *int64   `json:"fail_first_n"`
	VerifySecret *string  `json:"verify_secret"`
}

type receiver struct {
	logger *slog.Logger

	cfgMu sync.RWMutex
	cfg   receiverConfig

	totalRequests      atomic.Int64
	succeededResponses atomic.Int64
	failedResponses    atomic.Int64
	signatureFailures  atomic.Int64
	failFirstRemaining atomic.Int64
	firstReceivedMS    atomic.Int64
	lastReceivedMS     atomic.Int64

	eventsMu       sync.Mutex
	seenEvents     map[string]int64
	uniqueEvents   int64
	duplicateCount int64
	overflowEvents int64

	latMu       sync.Mutex
	latencySum  int64
	latencyCnt  int64
	lastLatency int64
}

func newReceiver(logger *slog.Logger) *receiver {
	return &receiver{
		logger: logger,
		cfg: receiverConfig{
			StatusCode: http.StatusOK,
		},
		seenEvents: make(map[string]int64, 1024),
	}
}

func (r *receiver) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", r.handleWebhook)
	mux.HandleFunc("GET /stats", r.handleStats)
	mux.HandleFunc("POST /reset", r.handleReset)
	mux.HandleFunc("GET /config", r.handleGetConfig)
	mux.HandleFunc("POST /config", r.handleSetConfig)
	mux.HandleFunc("GET /healthz", r.handleHealthz)
	return mux
}

func (r *receiver) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (r *receiver) handleWebhook(w http.ResponseWriter, req *http.Request) {
	start := time.Now()
	nowMS := start.UnixMilli()

	// Record first & last arrival timestamps atomically.
	r.firstReceivedMS.CompareAndSwap(0, nowMS)
	for {
		cur := r.lastReceivedMS.Load()
		if nowMS <= cur || r.lastReceivedMS.CompareAndSwap(cur, nowMS) {
			break
		}
	}

	reqNum := r.totalRequests.Add(1)

	body, err := io.ReadAll(io.LimitReader(req.Body, 4<<20))
	if err != nil {
		r.failedResponses.Add(1)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body failed"})
		return
	}

	eventID := strings.TrimSpace(req.Header.Get(webhook.HeaderEventID))
	tsHeader := req.Header.Get(webhook.HeaderTimestamp)
	sigHeader := req.Header.Get(webhook.HeaderSignature)

	r.cfgMu.RLock()
	cfg := r.cfg
	r.cfgMu.RUnlock()

	if cfg.DelayMS > 0 {
		select {
		case <-time.After(time.Duration(cfg.DelayMS) * time.Millisecond):
		case <-req.Context().Done():
			r.failedResponses.Add(1)
			return
		}
	}

	// Track unique vs duplicate event IDs.
	if eventID != "" {
		r.eventsMu.Lock()
		if cnt, exists := r.seenEvents[eventID]; exists {
			r.seenEvents[eventID] = cnt + 1
			r.duplicateCount++
		} else if len(r.seenEvents) < maxTrackedEventIDs {
			r.seenEvents[eventID] = 1
			r.uniqueEvents++
		} else {
			r.overflowEvents++
		}
		r.eventsMu.Unlock()
	}

	// Optional HMAC verification.
	if cfg.VerifySecret != "" {
		if !webhook.VerifySignature(cfg.VerifySecret, tsHeader, sigHeader, body, time.Now().UTC(), 5*time.Minute) {
			r.signatureFailures.Add(1)
			r.failedResponses.Add(1)
			r.recordLatency(time.Since(start))
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error":    "invalid signature",
				"event_id": eventID,
			})
			return
		}
	}

	status := cfg.StatusCode
	if status == 0 {
		status = http.StatusOK
	}

	// Fail first N requests if configured.
	if r.consumeFailFirst() {
		failStatus := status
		if failStatus >= 200 && failStatus < 300 {
			failStatus = http.StatusInternalServerError
		}
		r.failedResponses.Add(1)
		r.recordLatency(time.Since(start))
		writeJSON(w, failStatus, map[string]any{
			"status":   "injected_failure",
			"reason":   "fail_first_n",
			"request":  reqNum,
			"event_id": eventID,
		})
		return
	}

	// Probabilistic failure rate injection.
	if cfg.FailRate > 0 && rand.Float64() < cfg.FailRate {
		failStatus := status
		if failStatus >= 200 && failStatus < 300 {
			failStatus = http.StatusInternalServerError
		}
		r.failedResponses.Add(1)
		r.recordLatency(time.Since(start))
		writeJSON(w, failStatus, map[string]any{
			"status":   "injected_failure",
			"reason":   "fail_rate",
			"event_id": eventID,
		})
		return
	}

	if status >= 200 && status < 300 {
		r.succeededResponses.Add(1)
	} else {
		r.failedResponses.Add(1)
	}

	r.recordLatency(time.Since(start))
	writeJSON(w, status, map[string]any{
		"status":      "received",
		"event_id":    eventID,
		"delivery_id": req.Header.Get(webhook.HeaderDeliveryID),
		"attempt":     req.Header.Get(webhook.HeaderAttempt),
	})
}

func (r *receiver) consumeFailFirst() bool {
	for {
		rem := r.failFirstRemaining.Load()
		if rem <= 0 {
			return false
		}
		if r.failFirstRemaining.CompareAndSwap(rem, rem-1) {
			return true
		}
	}
}

func (r *receiver) recordLatency(d time.Duration) {
	ms := d.Milliseconds()
	r.latMu.Lock()
	r.latencySum += ms
	r.latencyCnt++
	r.lastLatency = ms
	r.latMu.Unlock()
}

func (r *receiver) handleStats(w http.ResponseWriter, req *http.Request) {
	includeDetails := strings.EqualFold(req.URL.Query().Get("details"), "true")

	total := r.totalRequests.Load()
	succeeded := r.succeededResponses.Load()
	failed := r.failedResponses.Load()
	sigFails := r.signatureFailures.Load()
	firstMS := r.firstReceivedMS.Load()
	lastMS := r.lastReceivedMS.Load()

	var elapsedMS int64
	var dps float64
	if firstMS > 0 && lastMS >= firstMS {
		elapsedMS = lastMS - firstMS
		if elapsedMS > 0 {
			dps = float64(total) / (float64(elapsedMS) / 1000.0)
		} else {
			dps = float64(total)
		}
	}

	r.eventsMu.Lock()
	unique := r.uniqueEvents
	duplicates := r.duplicateCount
	overflow := r.overflowEvents
	var perEvent map[string]int64
	if includeDetails {
		limit := len(r.seenEvents)
		if limit > maxDetailedEventCounts {
			limit = maxDetailedEventCounts
		}
		perEvent = make(map[string]int64, limit)
		n := 0
		for k, v := range r.seenEvents {
			if n >= limit {
				break
			}
			perEvent[k] = v
			n++
		}
	}
	r.eventsMu.Unlock()

	r.latMu.Lock()
	var avgLatMS float64
	if r.latencyCnt > 0 {
		avgLatMS = float64(r.latencySum) / float64(r.latencyCnt)
	}
	lastLatMS := r.lastLatency
	r.latMu.Unlock()

	resp := map[string]any{
		"total_requests":         total,
		"total_received":         total,
		"unique_events":          unique,
		"unique_event_ids":       unique,
		"duplicate_events":       duplicates,
		"duplicate_event_ids":    duplicates,
		"duplicate_deliveries":   duplicates,
		"overflow_untracked":     overflow,
		"succeeded_responses":    succeeded,
		"failed_responses":       failed,
		"signature_failures":     sigFails,
		"first_received_unix_ms": firstMS,
		"last_received_unix_ms":  lastMS,
		"elapsed_ms":             elapsedMS,
		"deliveries_per_sec":     dps,
		"avg_latency_ms":         avgLatMS,
		"last_latency_ms":        lastLatMS,
	}
	if includeDetails {
		resp["per_event_counts"] = perEvent
	}

	writeJSON(w, http.StatusOK, resp)
}

func (r *receiver) handleReset(w http.ResponseWriter, _ *http.Request) {
	r.totalRequests.Store(0)
	r.succeededResponses.Store(0)
	r.failedResponses.Store(0)
	r.signatureFailures.Store(0)
	r.firstReceivedMS.Store(0)
	r.lastReceivedMS.Store(0)

	r.cfgMu.RLock()
	resetFailN := r.cfg.FailFirstN
	r.cfgMu.RUnlock()
	r.failFirstRemaining.Store(resetFailN)

	r.eventsMu.Lock()
	r.seenEvents = make(map[string]int64, 1024)
	r.uniqueEvents = 0
	r.duplicateCount = 0
	r.overflowEvents = 0
	r.eventsMu.Unlock()

	r.latMu.Lock()
	r.latencySum = 0
	r.latencyCnt = 0
	r.lastLatency = 0
	r.latMu.Unlock()

	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (r *receiver) handleGetConfig(w http.ResponseWriter, _ *http.Request) {
	r.cfgMu.RLock()
	cfg := r.cfg
	r.cfgMu.RUnlock()
	// Redact secret value while showing whether verification is active.
	out := map[string]any{
		"status_code":       cfg.StatusCode,
		"fail_rate":         cfg.FailRate,
		"delay_ms":          cfg.DelayMS,
		"fail_first_n":      cfg.FailFirstN,
		"fail_first_remain": r.failFirstRemaining.Load(),
		"verifying_hmac":    cfg.VerifySecret != "",
	}
	writeJSON(w, http.StatusOK, out)
}

func (r *receiver) handleSetConfig(w http.ResponseWriter, req *http.Request) {
	var upd configUpdate
	if err := json.NewDecoder(io.LimitReader(req.Body, 1<<20)).Decode(&upd); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json: " + err.Error()})
		return
	}

	r.cfgMu.Lock()
	if upd.StatusCode != nil {
		r.cfg.StatusCode = *upd.StatusCode
	}
	if upd.FailRate != nil {
		fr := *upd.FailRate
		if fr < 0 {
			fr = 0
		}
		if fr > 1 {
			fr = 1
		}
		r.cfg.FailRate = fr
	}
	if upd.DelayMS != nil {
		d := *upd.DelayMS
		if d < 0 {
			d = 0
		}
		r.cfg.DelayMS = d
	} else if upd.LatencyMS != nil {
		d := *upd.LatencyMS
		if d < 0 {
			d = 0
		}
		r.cfg.DelayMS = d
	}
	if upd.FailFirstN != nil {
		n := *upd.FailFirstN
		if n < 0 {
			n = 0
		}
		r.cfg.FailFirstN = n
		r.failFirstRemaining.Store(n)
	}
	if upd.VerifySecret != nil {
		r.cfg.VerifySecret = *upd.VerifySecret
	}
	cfg := r.cfg
	r.cfgMu.Unlock()

	r.logger.Info("mockreceiver config updated",
		"status_code", cfg.StatusCode,
		"fail_rate", cfg.FailRate,
		"delay_ms", cfg.DelayMS,
		"fail_first_n", cfg.FailFirstN,
		"verifying_hmac", cfg.VerifySecret != "",
	)

	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "updated",
		"status_code":    cfg.StatusCode,
		"fail_rate":      cfg.FailRate,
		"delay_ms":       cfg.DelayMS,
		"fail_first_n":   cfg.FailFirstN,
		"verifying_hmac": cfg.VerifySecret != "",
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func main() {
	addr := strings.TrimSpace(os.Getenv("HTTP_ADDR"))
	if addr == "" {
		addr = ":8090"
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "eventrelay-mockreceiver")

	recv := newReceiver(logger)
	srv := &http.Server{
		Addr:              addr,
		Handler:           recv.handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("mockreceiver listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("mockreceiver server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	logger.Info("mockreceiver stopped")
}
