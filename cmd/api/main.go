// Command api is the Blinkut HTTP entry point. It runs every bounded context in
// one process (a modular monolith): each context keeps its own tables and talks
// to others only through interfaces, so the seams are real and the deployment is
// simple. The reservation expiry worker runs in-process by default and can also
// be run as a separate binary (cmd/expiry-worker) for horizontal scaling.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/admin"
	"github.com/bobby-nandigam/blinkut/internal/aiops"
	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/broker"
	"github.com/bobby-nandigam/blinkut/internal/catalog"
	"github.com/bobby-nandigam/blinkut/internal/checkout"
	"github.com/bobby-nandigam/blinkut/internal/consumer"
	"github.com/bobby-nandigam/blinkut/internal/eval"
	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/notification"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/bobby-nandigam/blinkut/internal/payment"
	"github.com/bobby-nandigam/blinkut/internal/platform/config"
	"github.com/bobby-nandigam/blinkut/internal/platform/db"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/bobby-nandigam/blinkut/internal/platform/metrics"
	"github.com/bobby-nandigam/blinkut/internal/platform/redisx"
	"github.com/bobby-nandigam/blinkut/internal/ratelimit"
	"github.com/bobby-nandigam/blinkut/internal/redisstream"
	"github.com/bobby-nandigam/blinkut/internal/restock"
	"github.com/bobby-nandigam/blinkut/internal/waitingroom"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	cfg, err := config.Load()
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(rootCtx, cfg.DatabaseURL)
	if err != nil {
		log.Error("database connect", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := db.Migrate(rootCtx, pool); err != nil {
		log.Error("migrate", "error", err)
		os.Exit(1)
	}
	log.Info("migrations applied")

	// --- wire bounded contexts ---
	authn := auth.New([]byte(cfg.JWTSecret), cfg.ServiceToken)

	invRepo := inventory.NewPostgresRepo(pool)
	invSvc := inventory.NewService(invRepo, int(cfg.ReservationTTL.Seconds()))

	payRepo := payment.NewPostgresRepo(pool)
	provider := payment.NewProvider(cfg.PaymentBaseURL+"/api/payments/webhook", []byte(cfg.WebhookSecret), log)
	paySvc := payment.NewService(payRepo, provider, defaultOutcome())

	coRepo := checkout.NewPostgresRepo(pool)
	coSvc := checkout.NewService(coRepo, invSvc, paySvc, []byte(cfg.WebhookSecret), cfg.UnitPriceCents, log)

	catSvc := catalog.NewService(pool)

	// --- Redis-backed spike protection (optional; degrades to pass-through) ---
	var rdb *redis.Client
	if cfg.RedisURL != "" {
		rdb, err = redisx.Connect(rootCtx, cfg.RedisURL)
		if err != nil {
			log.Warn("redis unavailable; rate limiting, waiting room and caching disabled", "error", err)
			rdb = nil
		} else {
			defer rdb.Close()
			catSvc = catSvc.WithCache(rdb, cfg.CatalogCacheTTL)
			log.Info("redis connected: rate limiting, waiting room and catalog cache enabled")
		}
	}
	limiter := ratelimit.New(rdb)
	room := waitingroom.New(rdb, cfg.WaitingRoomMax, cfg.WaitingRoomHold)
	reserveMW := limiter.Wrapper(ratelimit.Rule{Name: "reserve", Rate: cfg.ReserveRate, Capacity: cfg.ReserveBurst, Key: ratelimit.PerUser})
	checkoutMW := limiter.Wrapper(ratelimit.Rule{Name: "checkout", Rate: cfg.CheckoutRate, Capacity: cfg.CheckoutBurst, Key: ratelimit.PerUser})

	// --- event plumbing (transactional outbox -> broker -> consumers) ---
	// The backbone is Kafka/Redpanda when configured, else Redis Streams over the
	// Redis client above — so the full event path (M4) runs on free infra in the
	// cloud with no separate cluster. publisher is nil only when neither exists.
	var publisher outbox.Publisher
	var newSource func(context.Context, string) (consumer.Source, error)
	switch cfg.ActiveBroker() {
	case "kafka":
		if err := broker.EnsureTopic(rootCtx, cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaPartitions); err != nil {
			log.Warn("ensure topic (continuing; may already exist)", "error", err)
		}
		kp := broker.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
		defer kp.Close()
		publisher = kp
		newSource = func(_ context.Context, group string) (consumer.Source, error) {
			return broker.NewSource(cfg.KafkaBrokers, cfg.KafkaTopic, group), nil
		}
		log.Info("event backbone: kafka", "topic", cfg.KafkaTopic)
	case "redis":
		if rdb == nil {
			log.Warn("broker=redis but Redis is unavailable; event path disabled")
			break
		}
		rs := redisstream.New(rdb, cfg.RedisStream, log)
		publisher = rs.Publisher()
		newSource = func(ctx context.Context, group string) (consumer.Source, error) {
			return rs.Source(ctx, group)
		}
		log.Info("event backbone: redis streams", "stream", cfg.RedisStream)
	}

	// --- routing ---
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", root) // exact "/" only
	mux.HandleFunc("GET /healthz", health)
	mux.HandleFunc("GET /readyz", readiness(pool))
	mux.Handle("GET /metrics", metrics.Handler())

	catSvc.Register(mux)
	inventory.NewHandler(invSvc, authn, room, reserveMW).Register(mux)
	checkout.NewHandler(coSvc, authn, checkoutMW).Register(mux)
	admin.NewHandler(pool, publisher, authn).Register(mux)

	// AI-ops copilot: off the transaction path, reads telemetry only.
	errRecorder := aiops.NewRecorder(8192)
	aiops.NewHandler(aiops.NewDiagnoser(pool, errRecorder), authn).Register(mux)

	// Restock suggestions from sales velocity (bonus): internal, read-only.
	restock.New(pool, authn).Register(mux)

	if cfg.EvalEnabled {
		eval.NewService(pool, invSvc, catSvc, authn, cfg.UnitPriceCents).Register(mux)
		log.Warn("eval endpoints ENABLED (POST /api/eval/setup)")
	}

	// Middleware chain, inner -> outer. metrics.Middleware wraps the mux directly
	// so it can read the matched route (Request.Pattern) that routing sets.
	var handler http.Handler = mux
	handler = metrics.Middleware(handler)
	handler = aiops.AccessLog(errRecorder, log, handler)
	handler = httpx.Middleware(cfg.MaxBodyBytes, handler)
	// Backpressure (outermost): shed excess load with 429 before it queues.
	handler = httpx.Concurrency(cfg.MaxInflight, handler)
	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       cfg.RequestTimeout,
		WriteTimeout:      cfg.RequestTimeout + 5*time.Second,
		IdleTimeout:       60 * time.Second,
	}

	if cfg.RunExpiryWorker {
		go inventory.RunExpiryWorker(rootCtx, invSvc, cfg.ExpiryInterval, cfg.ExpiryBatch, log)
		log.Info("in-process expiry worker started", "interval", cfg.ExpiryInterval.String())
	}
	go sampleActiveReservations(rootCtx, pool)

	if cfg.RunRelay && publisher != nil {
		go outbox.NewRelay(pool, publisher, cfg.RelayBatch, log).Run(rootCtx, cfg.RelayInterval)
		log.Info("in-process outbox relay started", "interval", cfg.RelayInterval.String())
	}
	if cfg.RunConsumers && newSource != nil {
		startConsumers(rootCtx, pool, catSvc, newSource, log)
		log.Info("in-process consumers started", "broker", cfg.ActiveBroker())
	}

	go func() {
		log.Info("listening", "port", cfg.Port, "env", cfg.Env)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("server", "error", err)
			stop()
		}
	}()

	<-rootCtx.Done()
	log.Info("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

// startConsumers launches the catalog projection and notification consumers,
// each in its own consumer group over the active broker. A group that cannot be
// created is logged and skipped rather than crashing the API.
func startConsumers(ctx context.Context, pool *pgxpool.Pool, cat *catalog.Service,
	newSource func(context.Context, string) (consumer.Source, error), log *slog.Logger) {
	start := func(name string, handle consumer.Handler) {
		src, err := newSource(ctx, name)
		if err != nil {
			log.Error("consumer source", "consumer", name, "error", err)
			return
		}
		go consumer.NewRunner(name, src, pool, handle, log).Run(ctx)
	}
	notif := notification.New(pool, log)
	start(notification.ConsumerName, notif.Handle)
	start(catalog.ConsumerName, cat.Project)
}

// sampleActiveReservations keeps the active-reservations gauge current without
// adding write-path overhead: it polls a cheap COUNT on a short interval.
func sampleActiveReservations(ctx context.Context, pool *pgxpool.Pool) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var n int
			if err := pool.QueryRow(ctx,
				`SELECT count(*) FROM reservations WHERE status='ACTIVE'`).Scan(&n); err == nil {
				metrics.ReservationsActive.Set(float64(n))
			}
		}
	}
}

func health(w http.ResponseWriter, _ *http.Request) {
	httpx.JSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// root is a human-facing landing page so the live link shows the service is up
// (and how to use it) when opened in a browser, instead of a 404.
func root(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(`<!doctype html><html><head><meta charset="utf-8">
<title>Blinkut Flash-Sale API</title>
<style>body{font:15px/1.5 system-ui,sans-serif;max-width:46rem;margin:3rem auto;padding:0 1rem;color:#111}
code{background:#f2f2f2;padding:.1rem .3rem;border-radius:3px}h1{margin-bottom:.2rem}a{color:#06c}</style></head>
<body><h1>Blinkut</h1><p>Flash-sale backend &mdash; live and healthy. This is a JSON API, not a UI.</p>
<p>Health: <a href="/healthz">/healthz</a> &middot; Readiness: <a href="/readyz">/readyz</a> &middot; Metrics: <a href="/metrics">/metrics</a></p>
<h3>Try it</h3><pre><code>curl -XPOST $URL/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"product-1","stock":100,"users":1}'
# then use a returned token:
curl $URL/api/stores/store-1/products
curl -XPOST $URL/api/cart/reserve -H "Authorization: Bearer &lt;token&gt;" \
  -H 'Content-Type: application/json' -d '{"store_id":"store-1","product_id":"product-1","qty":2}'</code></pre>
<p>Contracts in <code>openapi.yaml</code>; design in <code>ARCHITECTURE.md</code>.</p></body></html>`))
}

func readiness(pool interface {
	Ping(context.Context) error
}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(ctx); err != nil {
			httpx.Fail(w, http.StatusServiceUnavailable, "not_ready", "database unavailable")
			return
		}
		httpx.JSON(w, http.StatusOK, map[string]string{"status": "ready"})
	}
}

// defaultOutcome controls the mock provider. PAYMENT_FORCE_OUTCOME=fail makes
// every charge fail (useful for exercising the release/compensation path in a
// live demo); the default is success after a short delay.
func defaultOutcome() payment.Outcome {
	o := payment.Outcome{Result: payment.StatusSucceeded, Delay: payment.DelayShort}
	switch strings.ToLower(os.Getenv("PAYMENT_FORCE_OUTCOME")) {
	case "fail", "failed":
		o.Result = payment.StatusFailed
	}
	if strings.EqualFold(os.Getenv("PAYMENT_FORCE_DELAY"), "long") {
		o.Delay = payment.DelayLong
	}
	return o
}
