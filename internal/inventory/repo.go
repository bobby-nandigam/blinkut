package inventory

import "context"

// Repo is the persistence boundary for inventory. Every method that changes
// stock does so through an atomic, conditional SQL statement so that no
// read-modify-write race can oversell.
type Repo interface {
	// Reserve atomically decrements available and inserts an ACTIVE reservation.
	// Returns ErrInsufficientStock when available < qty.
	Reserve(ctx context.Context, storeID, productID, userID string, qty int, ttlSeconds int) (Reservation, error)

	// Confirm moves ACTIVE -> CONFIRMED and moves stock reserved -> confirmed.
	// Fails with ErrNotReservable if the reservation is not ACTIVE or has lapsed.
	Confirm(ctx context.Context, reservationID string) (Reservation, error)

	// Release moves ACTIVE -> RELEASED and restores reserved -> available.
	Release(ctx context.Context, reservationID string) (Reservation, error)

	// ExpireDue flips ACTIVE reservations past their deadline to EXPIRED and
	// restores their stock, in bounded batches. Returns the number expired.
	ExpireDue(ctx context.Context, limit int) (int, error)

	GetReservation(ctx context.Context, reservationID string) (Reservation, error)
	GetStock(ctx context.Context, storeID, productID string) (Stock, error)

	// ReserveNearest reserves at the origin store, else the nearest store with
	// stock, returning the reservation and the fulfilling store id.
	ReserveNearest(ctx context.Context, originStore, productID, userID string, qty, ttlSeconds, maxCandidates int) (Reservation, string, error)

	// Seed sets absolute stock for a product (used by eval setup only).
	Seed(ctx context.Context, storeID, productID string, total int) error

	// UpsertStore records store coordinates for nearest-store fulfilment.
	UpsertStore(ctx context.Context, storeID, name string, lat, lon float64) error
}
