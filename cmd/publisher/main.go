package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"eventrelay/internal/config"
	"eventrelay/internal/db"
	"eventrelay/internal/kafka"
	"eventrelay/internal/publisher"
	"eventrelay/internal/telemetry"
)

func main() {
	cfg, err := config.LoadPublisherConfig()
	if err != nil {
		logger := telemetry.NewLogger("eventrelay-publisher", "error")
		logger.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}

	logger := telemetry.NewLogger(cfg.ServiceName, cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := telemetry.InitTracer(ctx, cfg.ServiceName, cfg.OTLPEndpoint)
	if err != nil {
		logger.Error("failed to initialize tracer", "error", err)
		os.Exit(1)
	}
	defer func() {
		tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracer(tCtx)
	}()

	metrics := telemetry.NewMetrics(cfg.ServiceName)

	store, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("failed to connect to postgres", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	producer, err := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopic)
	if err != nil {
		logger.Error("failed to create kafka producer", "error", err)
		os.Exit(1)
	}
	defer producer.Close()

	pub := publisher.New(cfg, store, producer, logger, metrics)

	httpSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           pub.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("publisher metrics server listening", "addr", cfg.MetricsAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	runDone := make(chan error, 1)
	go func() {
		runDone <- pub.Run(ctx)
	}()

	select {
	case err := <-errCh:
		logger.Error("metrics server failed", "error", err)
		stop()
		<-runDone
	case <-ctx.Done():
		logger.Info("shutdown signal received")
		<-runDone
	}

	httpShutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := httpSrv.Shutdown(httpShutdownCtx); err != nil {
		logger.Warn("metrics server shutdown error", "error", err)
	}
	logger.Info("publisher stopped cleanly")
}
