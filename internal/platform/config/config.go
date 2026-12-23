// Package config loads runtime configuration from the environment. Secrets are
// never defaulted to real values; callers decide whether a missing secret is fatal.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Port            string
	DatabaseURL     string
	RedisURL        string
	JWTSecret       string
	WebhookSecret   string
	ServiceToken    string // shared secret for internal/service-to-service calls
	EvalEnabled     bool
	ReservationTTL  time.Duration
	PaymentBaseURL  string // where the mock provider calls our webhook
	MaxBodyBytes    int64
	RequestTimeout  time.Duration
	Env             string
	UnitPriceCents  int64
	RunExpiryWorker bool
	ExpiryInterval  time.Duration
	ExpiryBatch     int

	// BrokerKind selects the event backbone: "kafka", "redis", or "auto"
	// (default). "auto" prefers Kafka when KAFKA_BROKERS is set, otherwise falls
	// back to Redis Streams when REDIS_URL is set. This lets the same binary run
	// the full event path on free infrastructure (Redis) in the cloud and against
	// Redpanda locally, with no code change.
	BrokerKind      string
	KafkaBrokers    []string
	KafkaTopic      string
	KafkaPartitions int
	RedisStream     string
	RunRelay        bool
	RelayInterval   time.Duration
	RelayBatch      int
	RunConsumers    bool

	ReserveRate     int
	ReserveBurst    int
	CheckoutRate    int
	CheckoutBurst   int
	WaitingRoomMax  int
	WaitingRoomHold time.Duration
	MaxInflight     int
	CatalogCacheTTL time.Duration
}

func Load() (Config, error) {
	c := Config{
		Port:           getenv("PORT", "8080"),
		DatabaseURL:    os.Getenv("DATABASE_URL"),
		RedisURL:       os.Getenv("REDIS_URL"),
		JWTSecret:      os.Getenv("JWT_SECRET"),
		WebhookSecret:  os.Getenv("WEBHOOK_SECRET"),
		ServiceToken:   os.Getenv("SERVICE_TOKEN"),
		EvalEnabled:    getbool("EVAL_ENABLED", false),
		ReservationTTL: getdur("RESERVATION_TTL", 2*time.Minute),
		// On Render, RENDER_EXTERNAL_URL is the service's public https URL; the
		// mock provider uses it to call our own webhook back.
		PaymentBaseURL:  getenv("PAYMENT_BASE_URL", getenv("RENDER_EXTERNAL_URL", "http://localhost:8080")),
		MaxBodyBytes:    int64(getint("MAX_BODY_BYTES", 1<<20)),
		RequestTimeout:  getdur("REQUEST_TIMEOUT", 10*time.Second),
		Env:             getenv("ENV", "development"),
		UnitPriceCents:  int64(getint("UNIT_PRICE_CENTS", 999)),
		RunExpiryWorker: getbool("RUN_EXPIRY_WORKER", true),
		ExpiryInterval:  getdur("EXPIRY_INTERVAL", 5*time.Second),
		ExpiryBatch:     getint("EXPIRY_BATCH", 500),
		BrokerKind:      strings.ToLower(getenv("BROKER", "auto")),
		KafkaBrokers:    splitCSV(getenv("KAFKA_BROKERS", "")),
		KafkaTopic:      getenv("KAFKA_TOPIC", "blinkut.events"),
		KafkaPartitions: getint("KAFKA_PARTITIONS", 6),
		RedisStream:     getenv("REDIS_STREAM", "blinkut.events"),
		RunRelay:        getbool("RUN_RELAY", true),
		RelayInterval:   getdur("RELAY_INTERVAL", 1*time.Second),
		RelayBatch:      getint("RELAY_BATCH", 200),
		RunConsumers:    getbool("RUN_CONSUMERS", true),
		ReserveRate:     getint("RESERVE_RATE", 5),
		ReserveBurst:    getint("RESERVE_BURST", 10),
		CheckoutRate:    getint("CHECKOUT_RATE", 5),
		CheckoutBurst:   getint("CHECKOUT_BURST", 10),
		WaitingRoomMax:  getint("WAITING_ROOM_MAX", 100),
		WaitingRoomHold: getdur("WAITING_ROOM_HOLD", 5*time.Second),
		MaxInflight:     getint("MAX_INFLIGHT", 500),
		CatalogCacheTTL: getdur("CATALOG_CACHE_TTL", 2*time.Second),
	}
	// Event plumbing is optional: with no broker available the relay and
	// consumers stay off and the core transactional path runs unchanged. With a
	// broker (Kafka or Redis Streams) they run and the read model syncs live.
	if c.ActiveBroker() == "" {
		c.RunRelay = false
		c.RunConsumers = false
	}
	if c.DatabaseURL == "" {
		return c, fmt.Errorf("DATABASE_URL is required")
	}
	if c.JWTSecret == "" {
		return c, fmt.Errorf("JWT_SECRET is required")
	}
	if c.WebhookSecret == "" {
		return c, fmt.Errorf("WEBHOOK_SECRET is required")
	}
	return c, nil
}

// ActiveBroker resolves BrokerKind against what is actually configured and
// returns "kafka", "redis", or "" (no event backbone). "auto" prefers Kafka when
// brokers are set, else Redis Streams when a Redis URL is set.
func (c Config) ActiveBroker() string {
	switch c.BrokerKind {
	case "kafka":
		if len(c.KafkaBrokers) > 0 {
			return "kafka"
		}
	case "redis":
		if c.RedisURL != "" {
			return "redis"
		}
	default: // "auto" or anything unrecognised
		if len(c.KafkaBrokers) > 0 {
			return "kafka"
		}
		if c.RedisURL != "" {
			return "redis"
		}
	}
	return ""
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func getbool(k string, def bool) bool {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func getint(k string, def int) int {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getdur(k string, def time.Duration) time.Duration {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}
