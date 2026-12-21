// Package metrics exposes Prometheus RED metrics (rate, errors, duration) for
// HTTP and business metrics for the flash sale. It is observation only: nothing
// here is on a correctness path.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	httpRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "blinkut_http_requests_total",
		Help: "HTTP requests by route and status.",
	}, []string{"method", "route", "status"})

	httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "blinkut_http_request_duration_seconds",
		Help:    "HTTP request duration by route.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	}, []string{"route"})

	Reservations = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "blinkut_reservations_total",
		Help: "Reservation attempts by result (success, insufficient, shed, error).",
	}, []string{"result"})

	ReservationsActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "blinkut_reservations_active",
		Help: "Reservations currently in ACTIVE state (sampled).",
	})

	ReservationsExpired = promauto.NewCounter(prometheus.CounterOpts{
		Name: "blinkut_reservations_expired_total",
		Help: "Reservations expired by the TTL worker.",
	})

	Payments = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "blinkut_payments_total",
		Help: "Payment webhook outcomes by result (succeeded, failed).",
	}, []string{"result"})

	Checkouts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "blinkut_checkout_total",
		Help: "Checkout outcomes by result.",
	}, []string{"result"})

	OrderConfirmSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "blinkut_order_confirmation_seconds",
		Help:    "Latency from order creation to CONFIRMED.",
		Buckets: []float64{.05, .1, .25, .5, 1, 2, 5, 10, 30},
	})
)

// Handler serves the Prometheus exposition endpoint.
func Handler() http.Handler { return promhttp.Handler() }

// Middleware records RED metrics. It reads the matched route pattern after the
// handler runs (Go 1.22+ sets Request.Pattern during ServeMux routing), so
// labels stay bounded to real routes instead of raw paths.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(sw, r)

		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		httpRequests.WithLabelValues(r.Method, route, strconv.Itoa(sw.status)).Inc()
		httpDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
	})
}

type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.wroteHeader = true
	return w.ResponseWriter.Write(b)
}

// Flush supports streaming handlers if any are added later.
func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
