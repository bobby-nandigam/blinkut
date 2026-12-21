package inventory

import (
	"context"
	"fmt"
)

// Service is the public API of the inventory bounded context. Other contexts
// (checkout) depend on this interface, never on the SQL.
type Service struct {
	repo       Repo
	ttlSeconds int
}

func NewService(repo Repo, ttlSeconds int) *Service {
	return &Service{repo: repo, ttlSeconds: ttlSeconds}
}

func (s *Service) Reserve(ctx context.Context, storeID, productID, userID string, qty int) (Reservation, error) {
	if qty <= 0 {
		return Reservation{}, fmt.Errorf("qty must be positive")
	}
	return s.repo.Reserve(ctx, storeID, productID, userID, qty, s.ttlSeconds)
}

func (s *Service) Confirm(ctx context.Context, reservationID string) (Reservation, error) {
	return s.repo.Confirm(ctx, reservationID)
}

func (s *Service) Release(ctx context.Context, reservationID string) (Reservation, error) {
	return s.repo.Release(ctx, reservationID)
}

func (s *Service) Get(ctx context.Context, reservationID string) (Reservation, error) {
	return s.repo.GetReservation(ctx, reservationID)
}

func (s *Service) Stock(ctx context.Context, storeID, productID string) (Stock, error) {
	return s.repo.GetStock(ctx, storeID, productID)
}

func (s *Service) ExpireDue(ctx context.Context, limit int) (int, error) {
	return s.repo.ExpireDue(ctx, limit)
}

func (s *Service) Seed(ctx context.Context, storeID, productID string, total int) error {
	return s.repo.Seed(ctx, storeID, productID, total)
}
