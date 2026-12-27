//go:build integration

package integration

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"eventrelay/internal/db"
	"eventrelay/internal/redisx"
)

type testEnv struct {
	DatabaseURL  string
	RedisAddr    string
	KafkaBrokers []string

	pgContainer    testcontainers.Container
	redisContainer testcontainers.Container
	kafkaContainer testcontainers.Container

	store *db.Store
	redis *redisx.Client
}

func requireDocker(t *testing.T) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Skipf("docker provider unavailable (panic): %v", r)
		}
	}()
	provider, err := testcontainers.NewDockerProvider()
	if err != nil {
		t.Skipf("docker provider unavailable: %v", err)
	}
	defer func() { _ = provider.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := provider.DaemonHost(ctx); err != nil {
		t.Skipf("docker daemon host unavailable: %v", err)
	}
	if _, err := provider.Client().Ping(ctx); err != nil {
		t.Skipf("docker daemon unreachable: %v", err)
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to resolve caller path")
	}
	// tests/integration/containers_test.go -> repo root
	return filepath.Clean(filepath.Join(filepath.Dir(filename), "..", ".."))
}

func setupTestEnv(t *testing.T) *testEnv {
	t.Helper()
	requireDocker(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	env := &testEnv{}

	// 1. PostgreSQL 16-alpine
	pgReq := testcontainers.ContainerRequest{
		Image:        "postgres:16-alpine",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "eventrelay",
			"POSTGRES_PASSWORD": "eventrelay",
			"POSTGRES_DB":       "eventrelay",
		},
		WaitingFor: wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).
			WithStartupTimeout(60 * time.Second),
	}
	pgC, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: pgReq,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	env.pgContainer = pgC
	t.Cleanup(func() {
		_ = pgC.Terminate(context.Background())
	})

	pgHost, err := pgC.Host(ctx)
	if err != nil {
		t.Fatalf("postgres host: %v", err)
	}
	pgPort, err := pgC.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatalf("postgres port: %v", err)
	}
	env.DatabaseURL = fmt.Sprintf("postgresql://eventrelay:eventrelay@%s:%s/eventrelay?sslmode=disable", pgHost, pgPort.Port())

	// Retry connect briefly in case port mapping lags just behind readiness log.
	var store *db.Store
	for i := 0; i < 20; i++ {
		store, err = db.Connect(ctx, env.DatabaseURL)
		if err == nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	env.store = store
	t.Cleanup(func() {
		store.Close()
	})

	applyMigrations(t, ctx, store)

	// 2. Redis 7-alpine
	redisReq := testcontainers.ContainerRequest{
		Image:        "redis:7-alpine",
		ExposedPorts: []string{"6379/tcp"},
		Cmd:          []string{"redis-server", "--appendonly", "yes"},
		WaitingFor:   wait.ForLog("Ready to accept connections").WithStartupTimeout(30 * time.Second),
	}
	redisC, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: redisReq,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start redis container: %v", err)
	}
	env.redisContainer = redisC
	t.Cleanup(func() {
		_ = redisC.Terminate(context.Background())
	})

	redisHost, err := redisC.Host(ctx)
	if err != nil {
		t.Fatalf("redis host: %v", err)
	}
	redisPort, err := redisC.MappedPort(ctx, "6379/tcp")
	if err != nil {
		t.Fatalf("redis port: %v", err)
	}
	env.RedisAddr = fmt.Sprintf("%s:%s", redisHost, redisPort.Port())

	redisClient, err := redisx.Connect(ctx, env.RedisAddr, "", 0)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	env.redis = redisClient
	t.Cleanup(func() {
		_ = redisClient.Close()
	})

	// 3. Apache Kafka 3.9.0 (KRaft mode matching docker-compose.yml)
	// Defer Kafka startup until we inject the dynamically mapped host:port into KAFKA_ADVERTISED_LISTENERS.
	kafkaReq := testcontainers.ContainerRequest{
		Image:        "apache/kafka:3.9.0",
		ExposedPorts: []string{"19092/tcp"},
		Entrypoint:   []string{"/bin/sh", "-c"},
		Cmd: []string{
			"while [ ! -f /tmp/kafka-ready.env ]; do sleep 0.2; done; set -a; . /tmp/kafka-ready.env; set +a; exec /etc/kafka/docker/run",
		},
		Env: map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "INTERNAL://:29092,EXTERNAL://:19092,CONTROLLER://:9093",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "INTERNAL",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@127.0.0.1:9093",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
			"KAFKA_NUM_PARTITIONS":                           "6",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"KAFKA_LOG_DIRS":                                 "/tmp/kraft-combined-logs",
			"CLUSTER_ID":                                     "MkU3OEVBNTcwNTJENDM2Qk",
		},
	}
	kafkaC, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: kafkaReq,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}
	env.kafkaContainer = kafkaC
	t.Cleanup(func() {
		_ = kafkaC.Terminate(context.Background())
	})

	kafkaHost, err := kafkaC.Host(ctx)
	if err != nil {
		t.Fatalf("kafka host: %v", err)
	}
	kafkaPort, err := kafkaC.MappedPort(ctx, "19092/tcp")
	if err != nil {
		t.Fatalf("kafka port: %v", err)
	}
	externalBroker := fmt.Sprintf("%s:%s", kafkaHost, kafkaPort.Port())
	env.KafkaBrokers = []string{externalBroker}

	envFile := fmt.Sprintf("KAFKA_ADVERTISED_LISTENERS=INTERNAL://127.0.0.1:29092,EXTERNAL://%s\n", externalBroker)
	if err := kafkaC.CopyToContainer(ctx, []byte(envFile), "/tmp/kafka-ready.env", 0o644); err != nil {
		t.Fatalf("copy kafka advertised listener config: %v", err)
	}

	waitForKafka(t, ctx, kafkaC)
	return env
}

func waitForKafka(t *testing.T, ctx context.Context, c testcontainers.Container) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		code, _, err := c.Exec(ctx, []string{
			"/opt/kafka/bin/kafka-broker-api-versions.sh",
			"--bootstrap-server", "127.0.0.1:29092",
		})
		if err == nil && code == 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for kafka: %v", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	logs, _ := c.Logs(ctx)
	var buf bytes.Buffer
	if logs != nil {
		_, _ = buf.ReadFrom(logs)
		_ = logs.Close()
	}
	t.Fatalf("kafka did not become ready in time; logs:\n%s", buf.String())
}

func (e *testEnv) createKafkaTopic(t *testing.T, ctx context.Context, topic string, partitions int) {
	t.Helper()
	code, out, err := e.kafkaContainer.Exec(ctx, []string{
		"/opt/kafka/bin/kafka-topics.sh",
		"--bootstrap-server", "127.0.0.1:29092",
		"--create", "--if-not-exists",
		"--topic", topic,
		"--partitions", fmt.Sprintf("%d", partitions),
		"--replication-factor", "1",
	})
	var buf bytes.Buffer
	if out != nil {
		_, _ = buf.ReadFrom(out)
	}
	if err != nil || code != 0 {
		t.Fatalf("create kafka topic %q failed (code=%d, err=%v): %s", topic, code, err, strings.TrimSpace(buf.String()))
	}
}

func applyMigrations(t *testing.T, ctx context.Context, store *db.Store) {
	t.Helper()
	root := repoRoot(t)
	files := []string{
		filepath.Join(root, "migrations", "V1__init_schema.sql"),
		filepath.Join(root, "migrations", "V2__indexes_and_dlq.sql"),
	}
	for _, f := range files {
		sqlBytes, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read migration %s: %v", f, err)
		}
		if _, err := store.Pool().Exec(ctx, string(sqlBytes)); err != nil {
			t.Fatalf("apply migration %s: %v", f, err)
		}
	}
}
