// Package redisstream adapts Redis Streams to the broker interfaces the rest of
// the system depends on (outbox.Publisher and consumer.Source). It exists so the
// event backbone can run on the same free Redis that already backs rate limiting
// and caching — no separate Kafka/Redpanda cluster required — while keeping the
// outbox pattern, per-aggregate ordering, idempotent consumers, replay and a
// dead-letter path exactly as they are with Kafka.
//
// Guarantees it provides:
//   - Ordering: a single stream is a total order, so events for one aggregate are
//     delivered in the order the relay published them (the relay drains the
//     outbox in id order). A consumer group with one live consumer preserves that
//     order end to end; with several consumers the monotonic version guards in
//     the projection keep it correct regardless of interleaving.
//   - At-least-once: XREADGROUP adds an entry to the consumer's Pending Entries
//     List (PEL); it leaves the PEL only on XACK, which the Runner calls after the
//     effect is durable. A crash before XACK leaves the entry pending, and it is
//     redelivered — on the same consumer via its own PEL on restart, or to another
//     consumer via XAUTOCLAIM after it goes idle. This is what the chaos test
//     exercises.
package redisstream

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/consumer"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/redis/go-redis/v9"
)

// defaultMaxLen bounds the stream so a long-running flash sale cannot grow Redis
// memory without limit. It is an approximate (~) trim, which is cheap. Acked
// entries still count until trimmed, so this is sized well above the working set.
const defaultMaxLen = 100_000

// Broker is a Redis Streams event backbone bound to one stream.
type Broker struct {
	rdb    *redis.Client
	stream string
	maxLen int64
	log    *slog.Logger
}

// New builds a Broker over an existing Redis client and stream name.
func New(rdb *redis.Client, stream string, log *slog.Logger) *Broker {
	return &Broker{rdb: rdb, stream: stream, maxLen: defaultMaxLen, log: log}
}

// Publisher returns an outbox.Publisher that appends messages to the stream.
func (b *Broker) Publisher() outbox.Publisher { return &publisher{b: b} }

type publisher struct{ b *Broker }

// Publish appends each message to the stream in order. The aggregate key is
// stored alongside the payload for debuggability; ordering comes from the single
// stream, not from the key (Redis Streams have no per-key partitions).
func (p *publisher) Publish(ctx context.Context, msgs []outbox.Message) error {
	pipe := p.b.rdb.Pipeline()
	for _, m := range msgs {
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: p.b.stream,
			Approx: true,
			MaxLen: p.b.maxLen,
			Values: map[string]any{"key": m.Key, "value": string(m.Value)},
		})
	}
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("xadd: %w", err)
	}
	return nil
}

// reclaimMinIdle is how long an entry must sit unacked in another consumer's PEL
// before this consumer may steal it via XAUTOCLAIM. It must be comfortably longer
// than normal processing so a healthy peer is never robbed mid-flight.
const reclaimMinIdle = 30 * time.Second

// Source creates (idempotently) the consumer group and returns a consumer.Source
// reading from it. The group is created at the start of the stream ("0") so a
// brand-new group reprocesses retained history — which, with the idempotent
// consumers, is exactly how a read model is rebuilt from events.
func (b *Broker) Source(ctx context.Context, group string) (consumer.Source, error) {
	// MKSTREAM creates the stream if it does not exist yet. BUSYGROUP means the
	// group already exists (a restart), which is fine — it resumes where it was.
	if err := b.rdb.XGroupCreateMkStream(ctx, b.stream, group, "0").Err(); err != nil &&
		err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return nil, fmt.Errorf("create group %q: %w", group, err)
	}
	host, _ := os.Hostname()
	return &source{
		b:        b,
		group:    group,
		consumer: group + ":" + host, // stable across a restart on the same host
		recovery: true,
	}, nil
}

// source reads one consumer group. It first drains its own Pending Entries List
// (messages delivered but not acked before a crash), then switches to new
// messages, with XAUTOCLAIM to recover entries stranded by a dead peer.
type source struct {
	b        *Broker
	group    string
	consumer string
	recovery bool // still draining our own PEL from a previous life
	buf      []consumer.Delivery
}

func (s *source) Fetch(ctx context.Context) (consumer.Delivery, error) {
	for len(s.buf) == 0 {
		if ctx.Err() != nil {
			return consumer.Delivery{}, ctx.Err()
		}
		if err := s.fill(ctx); err != nil {
			if ctx.Err() != nil {
				return consumer.Delivery{}, ctx.Err()
			}
			return consumer.Delivery{}, err
		}
	}
	d := s.buf[0]
	s.buf = s.buf[1:]
	return d, nil
}

func (s *source) fill(ctx context.Context) error {
	// Phase 1: drain this consumer's own pending entries (crash recovery). Reading
	// id "0" returns our PEL from the start; when empty, recovery is complete.
	if s.recovery {
		res, err := s.b.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: s.group, Consumer: s.consumer,
			Streams: []string{s.b.stream, "0"}, Count: 128,
		}).Result()
		if err != nil && err != redis.Nil {
			return err
		}
		if n := s.enqueue(res); n > 0 {
			return nil
		}
		s.recovery = false // own PEL drained
	}

	// Phase 2: recover entries abandoned by a dead peer (idle beyond the grace
	// period). This is the cross-instance half of at-least-once recovery.
	msgs, _, err := s.b.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: s.b.stream, Group: s.group, Consumer: s.consumer,
		MinIdle: reclaimMinIdle, Start: "0", Count: 128,
	}).Result()
	if err != nil && err != redis.Nil {
		return err
	}
	if n := s.enqueueMsgs(msgs); n > 0 {
		return nil
	}

	// Phase 3: block for new, never-delivered messages.
	res, err := s.b.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: s.group, Consumer: s.consumer,
		Streams: []string{s.b.stream, ">"}, Count: 64, Block: 2 * time.Second,
	}).Result()
	if err != nil {
		if err == redis.Nil {
			return nil // block timed out; caller loops
		}
		return err
	}
	s.enqueue(res)
	return nil
}

func (s *source) enqueue(streams []redis.XStream) int {
	n := 0
	for _, st := range streams {
		n += s.enqueueMsgs(st.Messages)
	}
	return n
}

func (s *source) enqueueMsgs(msgs []redis.XMessage) int {
	for _, m := range msgs {
		id := m.ID
		val, _ := m.Values["value"].(string)
		s.buf = append(s.buf, consumer.Delivery{
			Value: []byte(val),
			Ack: func(ctx context.Context) error {
				return s.b.rdb.XAck(ctx, s.b.stream, s.group, id).Err()
			},
		})
	}
	return len(msgs)
}

func (s *source) Close() error { return nil } // the Redis client is owned elsewhere
