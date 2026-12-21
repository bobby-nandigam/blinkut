package aiops_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/aiops"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
)

func TestDiagnoseFlagsPaymentFailureSpike(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	// A valid order to attach payments to (FK).
	_, _ = pool.Exec(ctx, `INSERT INTO inventory(store_id,product_id,total,available) VALUES('s','p',10,10)`)
	var resID, orderID string
	_ = pool.QueryRow(ctx, `INSERT INTO reservations(store_id,product_id,qty,status,expires_at)
		VALUES('s','p',1,'RELEASED', now()+interval '1 hour') RETURNING id`).Scan(&resID)
	_ = pool.QueryRow(ctx, `INSERT INTO orders(reservation_id,store_id,product_id,qty,status)
		VALUES($1,'s','p',1,'PAYMENT_FAILED') RETURNING id`, resID).Scan(&orderID)

	// Six FAILED payments "now" (in the window), none in the baseline.
	for i := 0; i < 6; i++ {
		_, err := pool.Exec(ctx, `INSERT INTO payments(order_id,provider_ref,status,amount_cents,updated_at)
			VALUES($1,$2,'FAILED',100, now())`, orderID, "ref-"+time.Now().Format("150405.000000")+string(rune('a'+i)))
		if err != nil {
			t.Fatal(err)
		}
	}

	d := aiops.NewDiagnoser(pool, aiops.NewRecorder(16))
	diag, err := d.Diagnose(ctx, "why?", time.Now().Add(time.Second), 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	var found bool
	for _, s := range diag.Signals {
		if s.Name == "payment_failures" {
			found = true
			if !s.Significant || s.Window < 6 {
				t.Fatalf("payment_failures signal not flagged: %+v", s)
			}
		}
	}
	if !found {
		t.Fatal("expected a payment_failures signal")
	}
	if !strings.Contains(diag.Summary, "payment_failures=6") {
		t.Fatalf("summary should cite the evidence, got: %s", diag.Summary)
	}
}

func TestDiagnoseQuietWindowIsHonest(t *testing.T) {
	pool := testdb.New(t)
	d := aiops.NewDiagnoser(pool, aiops.NewRecorder(16))
	diag, err := d.Diagnose(context.Background(), "why?", time.Now(), 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.ToLower(diag.Summary), "insufficient evidence") {
		t.Fatalf("quiet window must not fabricate a cause, got: %s", diag.Summary)
	}
	if diag.Confidence != "low" {
		t.Fatalf("quiet window confidence should be low, got %s", diag.Confidence)
	}
}
