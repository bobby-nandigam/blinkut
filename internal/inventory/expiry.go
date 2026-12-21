package inventory

import (
	"context"
	"log/slog"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/metrics"
)

// RunExpiryWorker periodically expires reservations past their TTL and restores
// their stock. It is safe to run several instances: ExpireDue uses FOR UPDATE
// SKIP LOCKED, so workers never double-restore a reservation. PostgreSQL, not a
// Redis TTL, is the authority on expiry.
func RunExpiryWorker(ctx context.Context, svc *Service, interval time.Duration, batch int, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Drain in batches so a large backlog cannot hold one long transaction.
			for {
				n, err := svc.ExpireDue(ctx, batch)
				if err != nil {
					log.Error("expiry worker", "error", err)
					break
				}
				if n > 0 {
					metrics.ReservationsExpired.Add(float64(n))
					log.Info("expired reservations", "count", n)
				}
				if n < batch {
					break
				}
			}
		}
	}
}
