package checkout

import (
	"context"

	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/payment"
)

// InventoryPort is the slice of the inventory context checkout depends on.
// Defining it here (consumer-side) keeps the dependency pointing inward.
type InventoryPort interface {
	Get(ctx context.Context, reservationID string) (inventory.Reservation, error)
	Confirm(ctx context.Context, reservationID string) (inventory.Reservation, error)
	Release(ctx context.Context, reservationID string) (inventory.Reservation, error)
}

type PaymentPort interface {
	Initiate(ctx context.Context, orderID string, amountCents int64) (providerRef string, err error)
	Settle(ctx context.Context, providerRef string, status payment.Status) (bool, error)
	OrderID(ctx context.Context, providerRef string) (string, error)
}
