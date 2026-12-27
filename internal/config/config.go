package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultKafkaTopic            = "eventrelay.events"
	DefaultMaxAttempts           = 5
	DefaultBaseBackoff           = 1 * time.Second
	DefaultMaxBackoff            = 60 * time.Second
	DefaultHTTPTimeout           = 5 * time.Second
	DefaultLeaseTTL              = 30 * time.Second
	DefaultSecretRotationGrace   = 24 * time.Hour
	DefaultSubscriberCacheEnable = true
	DefaultSubscriberCacheTTL    = 60 * time.Second
	DefaultRateLimitRPS          = 100.0
	DefaultRateLimitBurst        = 200
	DefaultWorkerConcurrency     = 16
	DefaultSubscriberInFlightCap = 16
	DefaultOutboxPollInterval    = 100 * time.Millisecond
	DefaultDeliveryPollInterval  = 100 * time.Millisecond
	DefaultOutboxBatchSize       = 100
	DefaultDeliveryBatchSize     = 50
	DefaultDatabaseURL           = "postgres://eventrelay:eventrelay@localhost:5432/eventrelay?sslmode=disable"
	DefaultRedisAddr             = "localhost:6379"
	DefaultKafkaBrokers          = "localhost:19092"
	DefaultConsumerGroup         = "eventrelay-workers"
	DefaultHTTPAddr              = ":8080"
	DefaultPublisherMetricsAddr  = ":9101"
	DefaultWorkerMetricsAddr     = ":9102"
)

// CommonConfig holds configuration shared across EventRelay services.
type CommonConfig struct {
	DatabaseURL            string
	RedisAddr              string
	RedisPassword          string
	RedisDB                int
	KafkaBrokers           []string
	KafkaTopic             string
	OTLPEndpoint           string
	InstanceID             string
	ServiceName            string
	LogLevel               string
	EncryptionKey          string
	JWTSecret              string
	MaxAttempts            int
	BaseBackoff            time.Duration
	MaxBackoff             time.Duration
	HTTPTimeout            time.Duration
	LeaseTTL               time.Duration
	SecretRotationGrace    time.Duration
	SubscriberCacheEnabled bool
	SubscriberCacheTTL     time.Duration
	SubscriberInFlightCap  int
	RateLimitRPS           float64
	RateLimitBurst         int
	WorkerConcurrency      int
	OutboxPollInterval     time.Duration
	DeliveryPollInterval   time.Duration
	OutboxBatchSize        int
	DeliveryBatchSize      int
	ConsumerGroup          string
	ShutdownTimeout        time.Duration
}

// APIConfig configures the ingest, management, WebSocket, and dashboard API service.
type APIConfig struct {
	CommonConfig
	HTTPAddr string
}

// PublisherConfig configures the transactional outbox-to-Kafka publisher service.
type PublisherConfig struct {
	CommonConfig
	MetricsAddr string
}

// WorkerConfig configures the Kafka consumer and webhook delivery worker service.
type WorkerConfig struct {
	CommonConfig
	MetricsAddr string
}

// CLIConfig configures the eventrelay CLI utility.
type CLIConfig struct {
	BaseURL   string
	JWTSecret string
	TenantID  string
	APIKeyID  string
	Token     string
	Timeout   time.Duration
}

func loadCommon(serviceName string) CommonConfig {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = serviceName
	}
	return CommonConfig{
		DatabaseURL:            getEnv("DATABASE_URL", DefaultDatabaseURL),
		RedisAddr:              getEnv("REDIS_ADDR", DefaultRedisAddr),
		RedisPassword:          getEnv("REDIS_PASSWORD", ""),
		RedisDB:                getEnvInt("REDIS_DB", 0),
		KafkaBrokers:           getEnvCSV("KAFKA_BROKERS", DefaultKafkaBrokers),
		KafkaTopic:             getEnv("KAFKA_TOPIC", DefaultKafkaTopic),
		OTLPEndpoint:           getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		InstanceID:             getEnv("INSTANCE_ID", hostname),
		ServiceName:            getEnv("OTEL_SERVICE_NAME", serviceName),
		LogLevel:               getEnv("LOG_LEVEL", "info"),
		EncryptionKey:          getEnv("ENCRYPTION_KEY", ""),
		JWTSecret:              getEnv("JWT_SECRET", ""),
		MaxAttempts:            getEnvInt("MAX_ATTEMPTS", DefaultMaxAttempts),
		BaseBackoff:            getEnvDuration("BASE_BACKOFF", DefaultBaseBackoff),
		MaxBackoff:             getEnvDuration("MAX_BACKOFF", DefaultMaxBackoff),
		HTTPTimeout:            getEnvDuration("WEBHOOK_TIMEOUT", getEnvDuration("HTTP_TIMEOUT", DefaultHTTPTimeout)),
		LeaseTTL:               getEnvDuration("LEASE_TTL", DefaultLeaseTTL),
		SecretRotationGrace:    getEnvDuration("SECRET_ROTATION_GRACE", DefaultSecretRotationGrace),
		SubscriberCacheEnabled: getEnvBool("SUBSCRIBER_CACHE_ENABLED", DefaultSubscriberCacheEnable),
		SubscriberCacheTTL:     getEnvDuration("SUBSCRIBER_CACHE_TTL", DefaultSubscriberCacheTTL),
		SubscriberInFlightCap:  getEnvInt("SUBSCRIBER_INFLIGHT_CAP", DefaultSubscriberInFlightCap),
		RateLimitRPS:           getEnvFloat("RATE_LIMIT_RPS", DefaultRateLimitRPS),
		RateLimitBurst:         getEnvInt("RATE_LIMIT_BURST", DefaultRateLimitBurst),
		WorkerConcurrency:      getEnvInt("WORKER_CONCURRENCY", DefaultWorkerConcurrency),
		OutboxPollInterval:     getEnvDuration("OUTBOX_POLL_INTERVAL", DefaultOutboxPollInterval),
		DeliveryPollInterval:   getEnvDuration("DELIVERY_POLL_INTERVAL", DefaultDeliveryPollInterval),
		OutboxBatchSize:        getEnvInt("OUTBOX_BATCH_SIZE", DefaultOutboxBatchSize),
		DeliveryBatchSize:      getEnvInt("DELIVERY_BATCH_SIZE", DefaultDeliveryBatchSize),
		ConsumerGroup:          getEnv("KAFKA_CONSUMER_GROUP", DefaultConsumerGroup),
		ShutdownTimeout:        getEnvDuration("SHUTDOWN_TIMEOUT", 15*time.Second),
	}
}

// LoadAPIConfig loads APIConfig from environment variables.
func LoadAPIConfig() (APIConfig, error) {
	cfg := APIConfig{
		CommonConfig: loadCommon("eventrelay-api"),
		HTTPAddr:     getEnv("HTTP_ADDR", DefaultHTTPAddr),
	}
	if err := cfg.Validate(); err != nil {
		return APIConfig{}, err
	}
	return cfg, nil
}

// Validate checks required API fields.
func (c APIConfig) Validate() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.EncryptionKey == "" {
		return fmt.Errorf("ENCRYPTION_KEY is required")
	}
	if c.JWTSecret == "" {
		return fmt.Errorf("JWT_SECRET is required")
	}
	if c.HTTPAddr == "" {
		return fmt.Errorf("HTTP_ADDR is required")
	}
	if c.RateLimitRPS <= 0 {
		return fmt.Errorf("RATE_LIMIT_RPS must be > 0")
	}
	if c.RateLimitBurst <= 0 {
		return fmt.Errorf("RATE_LIMIT_BURST must be > 0")
	}
	if c.SecretRotationGrace <= 0 {
		return fmt.Errorf("SECRET_ROTATION_GRACE must be > 0")
	}
	return nil
}

// LoadPublisherConfig loads PublisherConfig from environment variables.
func LoadPublisherConfig() (PublisherConfig, error) {
	cfg := PublisherConfig{
		CommonConfig: loadCommon("eventrelay-publisher"),
		MetricsAddr:  getEnv("METRICS_ADDR", DefaultPublisherMetricsAddr),
	}
	if err := cfg.Validate(); err != nil {
		return PublisherConfig{}, err
	}
	return cfg, nil
}

// Validate checks required publisher fields.
func (c PublisherConfig) Validate() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if len(c.KafkaBrokers) == 0 {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}
	if c.KafkaTopic == "" {
		return fmt.Errorf("KAFKA_TOPIC is required")
	}
	if c.OutboxPollInterval <= 0 {
		return fmt.Errorf("OUTBOX_POLL_INTERVAL must be > 0")
	}
	if c.OutboxBatchSize <= 0 {
		return fmt.Errorf("OUTBOX_BATCH_SIZE must be > 0")
	}
	return nil
}

// LoadWorkerConfig loads WorkerConfig from environment variables.
func LoadWorkerConfig() (WorkerConfig, error) {
	cfg := WorkerConfig{
		CommonConfig: loadCommon("eventrelay-worker"),
		MetricsAddr:  getEnv("METRICS_ADDR", DefaultWorkerMetricsAddr),
	}
	if err := cfg.Validate(); err != nil {
		return WorkerConfig{}, err
	}
	return cfg, nil
}

// Validate checks required worker fields.
func (c WorkerConfig) Validate() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.EncryptionKey == "" {
		return fmt.Errorf("ENCRYPTION_KEY is required")
	}
	if len(c.KafkaBrokers) == 0 {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}
	if c.KafkaTopic == "" {
		return fmt.Errorf("KAFKA_TOPIC is required")
	}
	if c.WorkerConcurrency <= 0 {
		return fmt.Errorf("WORKER_CONCURRENCY must be > 0")
	}
	if c.MaxAttempts <= 0 {
		return fmt.Errorf("MAX_ATTEMPTS must be > 0")
	}
	if c.LeaseTTL <= 0 {
		return fmt.Errorf("LEASE_TTL must be > 0")
	}
	if c.DeliveryPollInterval <= 0 {
		return fmt.Errorf("DELIVERY_POLL_INTERVAL must be > 0")
	}
	return nil
}

// LoadCLIConfig loads CLIConfig from environment variables.
func LoadCLIConfig() CLIConfig {
	return CLIConfig{
		BaseURL:   strings.TrimRight(getEnv("EVENTRELAY_URL", "http://localhost:8080"), "/"),
		JWTSecret: getEnv("JWT_SECRET", ""),
		TenantID:  getEnv("EVENTRELAY_TENANT_ID", "demo-tenant"),
		APIKeyID:  getEnv("EVENTRELAY_API_KEY_ID", "cli-key"),
		Token:     getEnv("EVENTRELAY_TOKEN", ""),
		Timeout:   getEnvDuration("EVENTRELAY_CLI_TIMEOUT", 15*time.Second),
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return strings.TrimSpace(v)
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return n
}

func getEnvFloat(key string, fallback float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		return fallback
	}
	return f
}

func getEnvBool(key string, fallback bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return b
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return d
}

func getEnvCSV(key, fallback string) []string {
	raw := getEnv(key, fallback)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
