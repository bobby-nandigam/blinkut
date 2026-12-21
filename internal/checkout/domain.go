// Package checkout orchestrates the purchase saga: it validates a reservation,
// creates an order, drives payment, and confirms or releases inventory based on
// the payment outcome. It owns the orders and idempotency_keys tables and talks
// to inventory and payment only through narrow ports.
package checkout

import (
	"errors"
	"time"
)

type OrderStatus string

const (
	StatusCreated        OrderStatus = "CREATED"
	StatusPaymentPending OrderStatus = "PAYMENT_PENDING"
	StatusConfirmed      OrderStatus = "CONFIRMED"
	StatusPaymentFailed  OrderStatus = "PAYMENT_FAILED"
	StatusCancelled      OrderStatus = "CANCELLED"
)

type Order struct {
	ID            string      `json:"id"`
	ReservationID string      `json:"reservation_id"`
	StoreID       string      `json:"store_id"`
	ProductID     string      `json:"product_id"`
	Qty           int         `json:"qty"`
	UserID        string      `json:"-"`
	Status        OrderStatus `json:"status"`
	AmountCents   int64       `json:"amount_cents"`
	CreatedAt     time.Time   `json:"created_at"`
}

var (
	ErrReservationNotActive = errors.New("reservation is not active")
	ErrReservationNotFound  = errors.New("reservation not found")
	ErrForbidden            = errors.New("reservation does not belong to caller")
	ErrOrderNotFound        = errors.New("order not found")
	ErrIdempotencyConflict  = errors.New("idempotency key reused with a different payload")
	ErrInProgress           = errors.New("an identical request is still being processed")
	ErrPaymentUnavailable   = errors.New("payment provider unavailable")
)
