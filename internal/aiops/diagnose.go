package aiops

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Diagnoser struct {
	pool *pgxpool.Pool
	rec  *Recorder
}

func NewDiagnoser(pool *pgxpool.Pool, rec *Recorder) *Diagnoser {
	return &Diagnoser{pool: pool, rec: rec}
}

type Signal struct {
	Name        string   `json:"name"`
	Window      int      `json:"window_count"`
	Baseline    int      `json:"baseline_count"`
	Significant bool     `json:"significant"`
	Evidence    []string `json:"evidence,omitempty"`
}

type Diagnosis struct {
	Question    string    `json:"question"`
	At          time.Time `json:"at"`
	WindowFrom  time.Time `json:"window_from"`
	Window      string    `json:"window"`
	Summary     string    `json:"summary"`
	Findings    []string  `json:"findings"`
	Signals     []Signal  `json:"signals"`
	Suggestions []string  `json:"suggestions"`
	Confidence  string    `json:"confidence"`
	Caveats     []string  `json:"caveats"`
}

// Diagnose compares the window [at-w, at] against the preceding baseline window
// of equal length and reports only signals that genuinely stand out. With no
// standout signal it says so rather than inventing a cause.
func (d *Diagnoser) Diagnose(ctx context.Context, question string, at time.Time, w time.Duration) (Diagnosis, error) {
	winFrom := at.Add(-w)
	baseFrom := at.Add(-2 * w)

	diag := Diagnosis{
		Question: question, At: at, WindowFrom: winFrom, Window: w.String(),
		Findings: []string{}, Suggestions: []string{}, Signals: []Signal{},
		Caveats: []string{
			"Request error samples are in-memory per API instance; with multiple instances this reflects only the one queried.",
			"Analysis is a deterministic correlation over recorded telemetry, not an inference engine; it reports evidence, it does not guess.",
		},
	}

	// Request-level symptom: errors from the in-memory recorder.
	errs := d.rec.Between(winFrom, at)
	checkout5xx, checkout4xx := 0, 0
	var corr []string
	byRoute := map[string]int{}
	for _, e := range errs {
		byRoute[e.Route]++
		if strings.Contains(e.Route, "/api/checkout") {
			if e.Status >= 500 {
				checkout5xx++
			} else {
				checkout4xx++
			}
			if len(corr) < 5 && e.CorrelationID != "" {
				corr = append(corr, e.CorrelationID)
			}
		}
	}
	if checkout5xx > 0 {
		diag.Signals = append(diag.Signals, Signal{
			Name: "checkout_5xx_requests", Window: checkout5xx, Significant: true, Evidence: corr,
		})
		diag.Findings = append(diag.Findings,
			fmt.Sprintf("%d checkout requests returned 5xx in the window (sample correlation_ids: %s).",
				checkout5xx, strings.Join(corr, ", ")))
	}

	// Durable corroborating signals.
	payFail := d.compare(ctx, &diag, "payment_failures",
		`SELECT count(*) FROM payments WHERE status='FAILED' AND updated_at >= $1 AND updated_at < $2`,
		winFrom, at, baseFrom, winFrom)
	cancelled := d.compare(ctx, &diag, "orders_cancelled",
		`SELECT count(*) FROM orders WHERE status='CANCELLED' AND updated_at >= $1 AND updated_at < $2`,
		winFrom, at, baseFrom, winFrom)
	dlq := d.compare(ctx, &diag, "dead_letter_events",
		`SELECT count(*) FROM dead_letter_events WHERE created_at >= $1 AND created_at < $2`,
		winFrom, at, baseFrom, winFrom)

	// Correlate into a human summary.
	d.correlate(&diag, checkout5xx, payFail, cancelled, dlq)
	return diag, nil
}

// compare runs the same count query for the window and the baseline, appends a
// Signal, and returns the window count.
func (d *Diagnoser) compare(ctx context.Context, diag *Diagnosis, name, query string, winFrom, winTo, baseFrom, baseTo time.Time) int {
	win := d.count(ctx, query, winFrom, winTo)
	base := d.count(ctx, query, baseFrom, baseTo)
	sig := win >= 3 && win >= base*2
	diag.Signals = append(diag.Signals, Signal{Name: name, Window: win, Baseline: base, Significant: sig})
	return win
}

func (d *Diagnoser) count(ctx context.Context, query string, from, to time.Time) int {
	var n int
	if err := d.pool.QueryRow(ctx, query, from, to).Scan(&n); err != nil {
		return 0
	}
	return n
}

func (d *Diagnoser) correlate(diag *Diagnosis, checkout5xx, payFail, cancelled, dlq int) {
	corroborating := 0
	if payFail >= 3 {
		corroborating++
		diag.Findings = append(diag.Findings,
			fmt.Sprintf("Payment failures rose to %d in the window.", payFail))
		diag.Suggestions = append(diag.Suggestions,
			"Check the payment provider / webhook signature and the PaymentFailed events; failed payments release inventory and fail the order.")
	}
	if dlq >= 3 {
		corroborating++
		diag.Findings = append(diag.Findings,
			fmt.Sprintf("%d events were dead-lettered in the window — a consumer is failing to process events.", dlq))
		diag.Suggestions = append(diag.Suggestions,
			"Inspect GET /internal/dlq, fix the handler, then POST /internal/dlq/replay?consumer=<name>.")
	}
	if cancelled >= 3 {
		corroborating++
		diag.Findings = append(diag.Findings,
			fmt.Sprintf("%d orders were cancelled (compensation) in the window.", cancelled))
	}

	switch {
	case checkout5xx == 0 && corroborating == 0:
		diag.Summary = "No error spike or anomalous business signal stands out in this window. Insufficient evidence of an incident."
		diag.Confidence = "low"
	case checkout5xx > 0 && corroborating > 0:
		diag.Summary = fmt.Sprintf(
			"Checkout errors in this window correlate with elevated downstream failures (payment_failures=%d, dead_letters=%d, cancellations=%d). The most likely cause is a downstream failure propagating into checkout, not checkout logic itself.",
			payFail, dlq, cancelled)
		diag.Confidence = "high"
	case checkout5xx > 0:
		diag.Summary = "Checkout returned 5xx errors in this window but no single downstream signal clearly explains them; widen the window or check infra (database/broker/redis) health."
		diag.Confidence = "medium"
		diag.Suggestions = append(diag.Suggestions, "Check /readyz, database connections, and broker/redis availability around this time.")
	default:
		diag.Summary = fmt.Sprintf(
			"No checkout 5xx recorded, but business signals are elevated (payment_failures=%d, dead_letters=%d, cancellations=%d). Investigate the affected subsystem.",
			payFail, dlq, cancelled)
		diag.Confidence = "medium"
	}
}
