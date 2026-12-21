package payment

import (
	"context"

	"github.com/bobby-nandigam/blinkut/internal/platform/uuidx"
)

type Service struct {
	repo         *PostgresRepo
	provider     *Provider
	forceOutcome Outcome
}

// NewService wires the mock provider. defaultOutcome is what a normal charge
// does; a deployment can force failures/delays for demos via config.
func NewService(repo *PostgresRepo, provider *Provider, defaultOutcome Outcome) *Service {
	return &Service{repo: repo, provider: provider, forceOutcome: defaultOutcome}
}

// Initiate records an INITIATED payment and asks the provider to process it.
// A successful return means the charge was *started*, never that it completed.
func (s *Service) Initiate(ctx context.Context, orderID string, amountCents int64) (string, error) {
	providerRef := "pay_" + uuidx.New()
	if err := s.repo.Create(ctx, orderID, providerRef, amountCents); err != nil {
		return "", err
	}
	s.provider.Dispatch(providerRef, orderID, amountCents, s.forceOutcome)
	return providerRef, nil
}

// Settle records the terminal payment status idempotently. Returns true when
// this call was the one that transitioned the payment (first webhook wins).
func (s *Service) Settle(ctx context.Context, providerRef string, status Status) (bool, error) {
	return s.repo.Settle(ctx, providerRef, status)
}

func (s *Service) OrderID(ctx context.Context, providerRef string) (string, error) {
	return s.repo.OrderID(ctx, providerRef)
}
