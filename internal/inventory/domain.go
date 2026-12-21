// Package inventory is the authoritative owner of stock for every
// (store_id, product_id) pair. No other package may write its tables.
package inventory

import (
	"errors"
	"time"
)

type Status string

const (
	StatusActive    Status = "ACTIVE"
	StatusConfirmed Status = "CONFIRMED"
	StatusReleased  Status = "RELEASED"
	StatusExpired   Status = "EXPIRED"
)

type Reservation struct {
	ID        string
	StoreID   string
	ProductID string
	Qty       int
	Status    Status
	UserID    string
	CreatedAt time.Time
	ExpiresAt time.Time
}

type Stock struct {
	StoreID   string
	ProductID string
	Total     int
	Available int
	Reserved  int
	Confirmed int
	Version   int64
}

var (
	// ErrInsufficientStock means the atomic reservation matched no row: not
	// enough available units. This maps to HTTP 409.
	ErrInsufficientStock = errors.New("insufficient stock")
	// ErrNotFound is returned when a reservation or stock row does not exist.
	ErrNotFound = errors.New("not found")
	// ErrNotReservable means the reservation is not in a state that allows the
	// requested transition (already confirmed/released/expired, or lapsed TTL).
	ErrNotReservable = errors.New("reservation not in a transitionable state")
)
