package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const TraceparentHeader = "traceparent"

// EventEnvelope is the JSON payload carried on Kafka topic `eventrelay.events`.
type EventEnvelope struct {
	EventID     string          `json:"event_id"`
	TenantID    string          `json:"tenant_id"`
	EventType   string          `json:"event_type"`
	Payload     json.RawMessage `json:"payload"`
	Traceparent string          `json:"traceparent,omitempty"`
	CreatedAt   string          `json:"created_at,omitempty"`
}

// Producer wraps a franz-go client configured for durable event publishing.
type Producer struct {
	client *kgo.Client
	topic  string
}

// NewProducer creates a Kafka producer targeting defaultTopic.
func NewProducer(brokers []string, defaultTopic string) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers must not be empty")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
		kgo.RecordRetries(5),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.AllowAutoTopicCreation(),
	}
	if defaultTopic != "" {
		opts = append(opts, kgo.DefaultProduceTopic(defaultTopic))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return &Producer{client: cl, topic: defaultTopic}, nil
}

// PublishEvent synchronously publishes a Kafka record ALWAYS keyed by eventID
// to ensure deterministic per-event partitioning, propagating W3C traceparent as a record header.
func (p *Producer) PublishEvent(ctx context.Context, topic, eventID string, value []byte, traceparent string) error {
	if eventID == "" {
		return errors.New("eventID must not be empty (required as Kafka partition key)")
	}
	if topic == "" {
		topic = p.topic
	}
	rec := &kgo.Record{
		Topic: topic,
		Key:   []byte(eventID),
		Value: value,
	}
	if traceparent != "" {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{
			Key:   TraceparentHeader,
			Value: []byte(traceparent),
		})
	}
	return p.client.ProduceSync(ctx, rec).FirstErr()
}

// Ping verifies broker reachability.
func (p *Producer) Ping(ctx context.Context) error {
	return p.client.Ping(ctx)
}

// Close flushes and closes the producer client.
func (p *Producer) Close() {
	if p.client != nil {
		p.client.Close()
	}
}

// Consumer wraps a franz-go consumer group client with manual offset commit after processing.
type Consumer struct {
	client *kgo.Client
	topic  string
}

// NewConsumer creates a Kafka consumer group client with auto-commit disabled.
func NewConsumer(brokers []string, group, topic string) (*Consumer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers must not be empty")
	}
	if group == "" {
		return nil, errors.New("kafka consumer group must not be empty")
	}
	if topic == "" {
		return nil, errors.New("kafka topic must not be empty")
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	return &Consumer{client: cl, topic: topic}, nil
}

// MessageHandler processes a single decoded EventEnvelope. Offsets are committed only if it returns nil.
type MessageHandler func(ctx context.Context, env EventEnvelope, traceparent string) error

// Run polls Kafka records and invokes handler for each record, committing offsets manually
// only after handler succeeds. Blocks until ctx is canceled.
func (c *Consumer) Run(ctx context.Context, handler MessageHandler) error {
	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if errors.Is(fe.Err, context.Canceled) {
					return fe.Err
				}
			}
			// Transient broker/network error; brief pause and retry polling.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}

		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			var env EventEnvelope
			if err := json.Unmarshal(rec.Value, &env); err != nil {
				// Malformed record cannot succeed on retry; log and commit to avoid poison-pill stall.
				slog.Default().Error("skipping malformed kafka record",
					"topic", rec.Topic,
					"partition", rec.Partition,
					"offset", rec.Offset,
					"error", err,
				)
				_ = c.client.CommitRecords(ctx, rec)
				continue
			}
			tp := env.Traceparent
			for _, h := range rec.Headers {
				if h.Key == TraceparentHeader && len(h.Value) > 0 {
					tp = string(h.Value)
					break
				}
			}
			if env.EventID == "" && len(rec.Key) > 0 {
				env.EventID = string(rec.Key)
			}

			// Retry the current record in-place with backoff so franz-go never advances
			// past an uncommitted record and commits a later offset over it.
			backoff := 200 * time.Millisecond
			for {
				err := handler(ctx, env, tp)
				if err == nil {
					break
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				slog.Default().Error("kafka message handler failed; retrying in-place",
					"event_id", env.EventID,
					"topic", rec.Topic,
					"partition", rec.Partition,
					"offset", rec.Offset,
					"backoff", backoff.String(),
					"error", err,
				)
				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
				if backoff < 5*time.Second {
					backoff *= 2
					if backoff > 5*time.Second {
						backoff = 5 * time.Second
					}
				}
			}
			if err := c.client.CommitRecords(ctx, rec); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return fmt.Errorf("commit record offset for event %s: %w", env.EventID, err)
			}
		}
	}
}

// Ping verifies broker reachability.
func (c *Consumer) Ping(ctx context.Context) error {
	return c.client.Ping(ctx)
}

// Close closes the consumer client.
func (c *Consumer) Close() {
	if c.client != nil {
		c.client.Close()
	}
}
