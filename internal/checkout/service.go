package checkout

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/payment"
	"github.com/bobby-nandigam/blinkut/internal/platform/metrics"
)

type Service struct {
	repo          *PostgresRepo
	inv           InventoryPort
	pay           PaymentPort
	webhookSecret []byte
	unitPrice     int64
	log           *slog.Logger
}

func NewService(repo *PostgresRepo, inv InventoryPort, pay PaymentPort, webhookSecret []byte, unitPriceCents int64, log *slog.Logger) *Service {
	return &Service{
		repo:          repo,
		inv:           inv,
		pay:           pay,
		webhookSecret: webhookSecret,
		unitPrice:     unitPriceCents,
		log:           log,
	}
}

// Checkout runs the saga up to payment initiation. It is idempotent on the
// Idempotency-Key and, independently, on the reservation (one order per
// reservation). It returns the order and the HTTP status the handler should use.
func (s *Service) Checkout(ctx context.Context, reservationID, idemKey, userID string) (Order, int, error) {
	// Idempotency is checked first: a retried request with the same key must
	// return the original result regardless of the reservation's current state
	// (it may already be CONFIRMED by the time the client retries).
	hash := requestHash(reservationID)
	claim, err := s.repo.ClaimIdempotency(ctx, idemKey, hash)
	if err != nil {
		return Order{}, 0, err
	}
	switch {
	case claim.Conflict:
		return Order{}, 0, ErrIdempotencyConflict
	case claim.InProgress:
		return Order{}, 0, ErrInProgress
	case claim.Replay:
		o, err := s.repo.GetOrder(ctx, claim.OrderID)
		if err != nil {
			return Order{}, 0, err
		}
		return o, claim.ResponseCode, nil
	}

	// New key: we own the work. Any failure past here releases the claim so the
	// key never dangles in the in-progress state.
	order, status, err := s.validateCreateAndPay(ctx, reservationID, userID, idemKey)
	if err != nil {
		_ = s.repo.ReleaseIdempotency(ctx, idemKey)
		return Order{}, 0, err
	}
	return order, status, nil
}

func (s *Service) validateCreateAndPay(ctx context.Context, reservationID, userID, idemKey string) (Order, int, error) {
	res, err := s.inv.Get(ctx, reservationID)
	if errors.Is(err, inventory.ErrNotFound) {
		return Order{}, 0, ErrReservationNotFound
	}
	if err != nil {
		return Order{}, 0, err
	}
	if res.Status != inventory.StatusActive {
		return Order{}, 0, ErrReservationNotActive
	}
	if userID != "" && res.UserID != "" && res.UserID != userID {
		return Order{}, 0, ErrForbidden
	}
	return s.createAndPay(ctx, res, userID, idemKey)
}

func (s *Service) createAndPay(ctx context.Context, res inventory.Reservation, userID, idemKey string) (Order, int, error) {
	amount := int64(res.Qty) * s.unitPrice
	order, err := s.repo.CreateOrder(ctx, Order{
		ReservationID: res.ID,
		StoreID:       res.StoreID,
		ProductID:     res.ProductID,
		Qty:           res.Qty,
		UserID:        userID,
		AmountCents:   amount,
	})
	if errors.Is(err, ErrDuplicateReservationOrder) {
		// Another checkout already created the order for this reservation.
		// Return it without charging again.
		existing, gerr := s.repo.GetOrderByReservation(ctx, res.ID)
		if gerr != nil {
			return Order{}, 0, gerr
		}
		s.storeResponse(ctx, idemKey, existing, 200)
		return existing, 200, nil
	}
	if err != nil {
		return Order{}, 0, err
	}

	if _, err := s.pay.Initiate(ctx, order.ID, amount); err != nil {
		// Compensating action: undo the reservation and cancel the order so no
		// stock stays locked behind a payment that never started.
		s.compensate(ctx, order)
		order.Status = StatusCancelled
		s.storeResponse(ctx, idemKey, order, 502)
		return Order{}, 0, ErrPaymentUnavailable
	}

	s.storeResponse(ctx, idemKey, order, 201)
	return order, 201, nil
}

func (s *Service) compensate(ctx context.Context, order Order) {
	if _, err := s.inv.Release(ctx, order.ReservationID); err != nil &&
		!errors.Is(err, inventory.ErrNotReservable) {
		s.log.Error("compensate: release reservation", "order_id", order.ID, "error", err)
	}
	if _, err := s.repo.TransitionOrder(ctx, order.ID, StatusCancelled, events.OrderCancelled, StatusPaymentPending); err != nil {
		s.log.Error("compensate: cancel order", "order_id", order.ID, "error", err)
	}
}

func (s *Service) storeResponse(ctx context.Context, key string, order Order, code int) {
	body, _ := json.Marshal(order)
	if err := s.repo.SaveIdempotencyResponse(ctx, key, order.ID, code, body); err != nil {
		s.log.Error("store idempotency response", "key", key, "error", err)
	}
}

func (s *Service) GetOrder(ctx context.Context, id string) (Order, error) {
	return s.repo.GetOrder(ctx, id)
}

// HandleWebhook verifies and applies a payment webhook. Every effect is
// idempotent, so at-least-once delivery and redelivery after a crash converge
// to the same state. Returns the HTTP status to reply with.
func (s *Service) HandleWebhook(ctx context.Context, rawBody []byte, sigHeader string) (int, error) {
	if err := payment.Verify(s.webhookSecret, sigHeader, rawBody, time.Now(), payment.DefaultTolerance); err != nil {
		return 400, err
	}

	var evt payment.WebhookPayload
	if err := json.Unmarshal(rawBody, &evt); err != nil {
		return 400, err
	}
	if evt.EventID == "" || evt.ProviderRef == "" || evt.OrderID == "" {
		return 400, errors.New("incomplete webhook payload")
	}

	seen, err := s.repo.WebhookSeen(ctx, evt.EventID)
	if err != nil {
		return 500, err
	}
	if seen {
		return 200, nil // duplicate delivery: already applied
	}

	if err := s.applyWebhook(ctx, evt); err != nil {
		return 500, err
	}

	if _, err := s.repo.MarkWebhookProcessed(ctx, evt.EventID); err != nil {
		return 500, err
	}
	return 200, nil
}

func (s *Service) applyWebhook(ctx context.Context, evt payment.WebhookPayload) error {
	if _, err := s.pay.Settle(ctx, evt.ProviderRef, evt.Status); err != nil {
		return err
	}
	order, err := s.repo.GetOrder(ctx, evt.OrderID)
	if err != nil {
		return err
	}

	switch evt.Status {
	case payment.StatusSucceeded:
		metrics.Payments.WithLabelValues("succeeded").Inc()
		_, cerr := s.inv.Confirm(ctx, order.ReservationID)
		if errors.Is(cerr, inventory.ErrNotReservable) {
			// Payment captured but the reservation lapsed (TTL) before the
			// webhook arrived. We cannot fulfil: cancel and flag for refund.
			// Checkout must never confirm inventory it no longer holds.
			_, _ = s.repo.TransitionOrder(ctx, order.ID, StatusCancelled, events.OrderCancelled,
				StatusPaymentPending, StatusCreated)
			s.log.Warn("payment captured for lapsed reservation; refund required",
				"order_id", order.ID, "provider_ref", evt.ProviderRef)
			return nil
		}
		if cerr != nil {
			return cerr
		}
		transitioned, err := s.repo.TransitionOrder(ctx, order.ID, StatusConfirmed, events.OrderConfirmed,
			StatusPaymentPending, StatusCreated)
		if transitioned {
			metrics.OrderConfirmSeconds.Observe(time.Since(order.CreatedAt).Seconds())
		}
		return err

	case payment.StatusFailed:
		metrics.Payments.WithLabelValues("failed").Inc()
		if _, rerr := s.inv.Release(ctx, order.ReservationID); rerr != nil &&
			!errors.Is(rerr, inventory.ErrNotReservable) {
			return rerr
		}
		// No order event here: the PaymentFailed event (from the payment service)
		// is what the notification worker reacts to for a failed payment.
		_, err = s.repo.TransitionOrder(ctx, order.ID, StatusPaymentFailed, "", StatusPaymentPending)
		return err

	default:
		return errors.New("unsupported payment status: " + string(evt.Status))
	}
}

func requestHash(payload string) string {
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}
