// Package broker adapts the Kafka protocol (Redpanda) to the interfaces the
// rest of the system depends on. Only this package imports kafka-go, so the
// broker choice stays swappable.
package broker

import (
	"context"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/consumer"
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

// kafkaSource adapts a kafka-go Reader to consumer.Source. Fetch reads the next
// message and Ack commits its offset (at-least-once: a crash before Ack
// redelivers the message to the group).
type kafkaSource struct{ reader *kafka.Reader }

// NewSource returns a consumer.Source backed by a Kafka consumer-group reader.
func NewSource(brokers []string, topic, group string) consumer.Source {
	return &kafkaSource{reader: NewReader(brokers, topic, group)}
}

func (s *kafkaSource) Fetch(ctx context.Context) (consumer.Delivery, error) {
	msg, err := s.reader.FetchMessage(ctx)
	if err != nil {
		return consumer.Delivery{}, err
	}
	return consumer.Delivery{
		Value: msg.Value,
		Ack:   func(ctx context.Context) error { return s.reader.CommitMessages(ctx, msg) },
	}, nil
}

func (s *kafkaSource) Close() error { return s.reader.Close() }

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
