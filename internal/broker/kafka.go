// Package broker adapts the Kafka protocol (Redpanda) to the interfaces the
// rest of the system depends on. Only this package imports kafka-go, so the
// broker choice stays swappable.
package broker

import (
	"context"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/segmentio/kafka-go"
)

// Publisher is a kafka-go writer that satisfies outbox.Publisher. The Hash
// balancer sends all messages with the same key to the same partition, which is
// how per-aggregate ordering is preserved.
type Publisher struct {
	writer *kafka.Writer
}

func NewPublisher(brokers []string, topic string) *Publisher {
	return &Publisher{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  topic,
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
			BatchTimeout:           10 * time.Millisecond,
		},
	}
}

func (p *Publisher) Publish(ctx context.Context, msgs []outbox.Message) error {
	km := make([]kafka.Message, len(msgs))
	for i, m := range msgs {
		km[i] = kafka.Message{Key: []byte(m.Key), Value: m.Value}
	}
	return p.writer.WriteMessages(ctx, km...)
}

func (p *Publisher) Close() error { return p.writer.Close() }

// NewReader builds a consumer-group reader for one topic. CommitInterval is 0 so
// offsets are committed explicitly after an event is processed (at-least-once).
func NewReader(brokers []string, topic, group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		MinBytes:       1,
		MaxBytes:       10 << 20,
		CommitInterval: 0,
		MaxWait:        500 * time.Millisecond,
	})
}

// EnsureTopic creates the topic with the requested partitions if it does not
// exist. Partitions bound the parallelism of each consumer group.
func EnsureTopic(ctx context.Context, brokers []string, topic string, partitions int) error {
	conn, err := kafka.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: 1,
	})
}
