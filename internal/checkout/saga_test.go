package checkout_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/checkout"
	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/payment"
	"github.com/bobby-nandigam/blinkut/internal/platform/uuidx"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
)

var secret = []byte("whsec_test_secret")

// fakePayments stands in for the payment context so tests drive the webhook
// timing deterministically instead of waiting on the async mock provider.
type fakePayments struct {
	mu            sync.Mutex
	orderByRef    map[string]string
	refByOrder    map[string]string
	initiateCalls int64
	failInitiate  bool
}

func newFakePayments() *fakePayments {
	return &fakePayments{orderByRef: map[string]string{}, refByOrder: map[string]string{}}
}

func (f *fakePayments) Initiate(_ context.Context, orderID string, _ int64) (string, error) {
	atomic.AddInt64(&f.initiateCalls, 1)
	if f.failInitiate {
		return "", io.ErrUnexpectedEOF
	}
	ref := "pay_" + uuidx.New()
	f.mu.Lock()
	f.orderByRef[ref] = orderID
	f.refByOrder[orderID] = ref
	f.mu.Unlock()
	return ref, nil
}

func (f *fakePayments) Settle(context.Context, string, payment.Status) (bool, error) {
	return true, nil
}

func (f *fakePayments) OrderID(_ context.Context, ref string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.orderByRef[ref], nil
}

func (f *fakePayments) refFor(orderID string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refByOrder[orderID]
}

func setup(t *testing.T, ttl int, pay checkout.PaymentPort) (*checkout.Service, *inventory.Service, context.Context) {
	pool := testdb.New(t)
	inv := inventory.NewService(inventory.NewPostgresRepo(pool), ttl)
	co := checkout.NewService(checkout.NewPostgresRepo(pool), inv, pay, secret, 999, slog.Default())
	ctx := context.Background()
	if err := inv.Seed(ctx, "store-1", "product-1", 10); err != nil {
		t.Fatal(err)
	}
	return co, inv, ctx
}

func reserve(t *testing.T, inv *inventory.Service, ctx context.Context, user string, qty int) string {
	t.Helper()
	res, err := inv.Reserve(ctx, "store-1", "product-1", user, qty)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	return res.ID
}

func signedWebhook(t *testing.T, p payment.WebhookPayload) ([]byte, string) {
	t.Helper()
	body, _ := json.Marshal(p)
	return body, payment.Sign(secret, time.Now(), body)
}

func TestCheckoutIdempotentSameKey(t *testing.T) {
	co, inv, ctx := setup(t, 120, newFakePayments())
	resID := reserve(t, inv, ctx, "u1", 1)

	o1, code1, err := co.Checkout(ctx, resID, "key-1", "u1")
	if err != nil || code1 != 201 {
		t.Fatalf("first checkout: code=%d err=%v", code1, err)
	}
	o2, code2, err := co.Checkout(ctx, resID, "key-1", "u1")
	if err != nil {
		t.Fatalf("replay checkout: %v", err)
	}
	if o2.ID != o1.ID {
		t.Fatalf("replay returned a different order: %s vs %s", o2.ID, o1.ID)
	}
	// Idempotent replay returns the ORIGINAL result, including its 201 status.
	if code2 != 201 {
		t.Fatalf("expected replay to return original status 201, got %d", code2)
	}
}

func TestCheckoutKeyReuseDifferentPayload(t *testing.T) {
	co, inv, ctx := setup(t, 120, newFakePayments())
	res1 := reserve(t, inv, ctx, "u1", 1)
	res2 := reserve(t, inv, ctx, "u1", 1)

	if _, _, err := co.Checkout(ctx, res1, "key-1", "u1"); err != nil {
		t.Fatal(err)
	}
	_, _, err := co.Checkout(ctx, res2, "key-1", "u1")
	if err != checkout.ErrIdempotencyConflict {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}
}

func TestConcurrentCheckoutSameReservationOneOrder(t *testing.T) {
	pay := newFakePayments()
	co, inv, ctx := setup(t, 120, pay)
	resID := reserve(t, inv, ctx, "u1", 1)

	const n = 20
	ids := make([]string, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			// Different idempotency keys, same reservation.
			o, _, err := co.Checkout(ctx, resID, uuidx.New(), "u1")
			if err == nil {
				ids[i] = o.ID
			}
		}(i)
	}
	close(start)
	wg.Wait()

	first := ""
	for _, id := range ids {
		if id == "" {
			continue
		}
		if first == "" {
			first = id
		} else if id != first {
			t.Fatalf("multiple distinct orders for one reservation: %s vs %s", first, id)
		}
	}
	if pay.initiateCalls != 1 {
		t.Fatalf("payment initiated %d times; expected exactly once", pay.initiateCalls)
	}
}

func TestWebhookSuccessConfirms(t *testing.T) {
	pay := newFakePayments()
	co, inv, ctx := setup(t, 120, pay)
	resID := reserve(t, inv, ctx, "u1", 2)
	order, _, err := co.Checkout(ctx, resID, "key-1", "u1")
	if err != nil {
		t.Fatal(err)
	}

	body, sig := signedWebhook(t, payment.WebhookPayload{
		EventID: "evt-1", ProviderRef: pay.refFor(order.ID), OrderID: order.ID,
		Status: payment.StatusSucceeded, AmountCents: order.AmountCents,
	})
	if status, err := co.HandleWebhook(ctx, body, sig); status != 200 || err != nil {
		t.Fatalf("webhook: status=%d err=%v", status, err)
	}

	got, _ := co.GetOrder(ctx, order.ID)
	if got.Status != checkout.StatusConfirmed {
		t.Fatalf("expected CONFIRMED, got %s", got.Status)
	}
	s, _ := inv.Stock(ctx, "store-1", "product-1")
	if s.Confirmed != 2 || s.Reserved != 0 {
		t.Fatalf("inventory not confirmed correctly: %+v", s)
	}
}

// Regression: a checkout retried with the same key AFTER the order is already
// CONFIRMED must replay the original order, not fail on the now-inactive
// reservation.
func TestReplayAfterConfirmation(t *testing.T) {
	pay := newFakePayments()
	co, inv, ctx := setup(t, 120, pay)
	resID := reserve(t, inv, ctx, "u1", 1)
	order, _, _ := co.Checkout(ctx, resID, "key-1", "u1")

	body, sig := signedWebhook(t, payment.WebhookPayload{
		EventID: "evt-ok", ProviderRef: pay.refFor(order.ID), OrderID: order.ID,
		Status: payment.StatusSucceeded, AmountCents: order.AmountCents,
	})
	co.HandleWebhook(ctx, body, sig)

	replay, _, err := co.Checkout(ctx, resID, "key-1", "u1")
	if err != nil {
		t.Fatalf("replay after confirmation failed: %v", err)
	}
	if replay.ID != order.ID || replay.Status != checkout.StatusConfirmed {
		t.Fatalf("expected replay to return confirmed original order, got %+v", replay)
	}
}

func TestWebhookDuplicateConfirmsOnce(t *testing.T) {
	pay := newFakePayments()
	co, inv, ctx := setup(t, 120, pay)
	resID := reserve(t, inv, ctx, "u1", 2)
	order, _, _ := co.Checkout(ctx, resID, "key-1", "u1")

	body, sig := signedWebhook(t, payment.WebhookPayload{
		EventID: "evt-dup", ProviderRef: pay.refFor(order.ID), OrderID: order.ID,
		Status: payment.StatusSucceeded, AmountCents: order.AmountCents,
	})
	for i := 0; i < 3; i++ {
		if status, err := co.HandleWebhook(ctx, body, sig); status != 200 || err != nil {
			t.Fatalf("delivery %d: status=%d err=%v", i, status, err)
		}
	}
	s, _ := inv.Stock(ctx, "store-1", "product-1")
	if s.Confirmed != 2 {
		t.Fatalf("duplicate webhooks double-confirmed: confirmed=%d", s.Confirmed)
	}
}

func TestWebhookFailureReleases(t *testing.T) {
	pay := newFakePayments()
	co, inv, ctx := setup(t, 120, pay)
	resID := reserve(t, inv, ctx, "u1", 3)
	order, _, _ := co.Checkout(ctx, resID, "key-1", "u1")

	body, sig := signedWebhook(t, payment.WebhookPayload{
		EventID: "evt-fail", ProviderRef: pay.refFor(order.ID), OrderID: order.ID,
		Status: payment.StatusFailed, AmountCents: order.AmountCents,
	})
	if status, err := co.HandleWebhook(ctx, body, sig); status != 200 || err != nil {
		t.Fatalf("webhook: status=%d err=%v", status, err)
	}

	got, _ := co.GetOrder(ctx, order.ID)
	if got.Status != checkout.StatusPaymentFailed {
		t.Fatalf("expected PAYMENT_FAILED, got %s", got.Status)
	}
	s, _ := inv.Stock(ctx, "store-1", "product-1")
	if s.Available != 10 || s.Reserved != 0 {
		t.Fatalf("stock not released on failure: %+v", s)
	}
}

func TestWebhookBadSignatureRejected(t *testing.T) {
	pay := newFakePayments()
	co, inv, ctx := setup(t, 120, pay)
	resID := reserve(t, inv, ctx, "u1", 1)
	order, _, _ := co.Checkout(ctx, resID, "key-1", "u1")

	body, _ := json.Marshal(payment.WebhookPayload{
		EventID: "evt-x", ProviderRef: pay.refFor(order.ID), OrderID: order.ID,
		Status: payment.StatusSucceeded,
	})
	status, err := co.HandleWebhook(ctx, body, "t=1,v1=deadbeef")
	if status != 400 || err == nil {
		t.Fatalf("expected 400 on bad signature, got status=%d err=%v", status, err)
	}
}

func TestPaymentCapturedForLapsedReservationCancels(t *testing.T) {
	pay := newFakePayments()
	co, inv, ctx := setup(t, 120, pay)
	resID := reserve(t, inv, ctx, "u1", 1)
	order, _, _ := co.Checkout(ctx, resID, "key-1", "u1")

	// Simulate the reservation lapsing (payment delayed beyond TTL): expire it.
	if _, err := inv.Release(ctx, resID); err != nil {
		t.Fatal(err)
	}

	body, sig := signedWebhook(t, payment.WebhookPayload{
		EventID: "evt-late", ProviderRef: pay.refFor(order.ID), OrderID: order.ID,
		Status: payment.StatusSucceeded, AmountCents: order.AmountCents,
	})
	if status, err := co.HandleWebhook(ctx, body, sig); status != 200 || err != nil {
		t.Fatalf("webhook: status=%d err=%v", status, err)
	}

	got, _ := co.GetOrder(ctx, order.ID)
	if got.Status != checkout.StatusCancelled {
		t.Fatalf("expected CANCELLED for lapsed reservation, got %s", got.Status)
	}
	// Stock must not be confirmed: it was released.
	s, _ := inv.Stock(ctx, "store-1", "product-1")
	if s.Confirmed != 0 {
		t.Fatalf("confirmed stock for a lapsed reservation: %+v", s)
	}
}
