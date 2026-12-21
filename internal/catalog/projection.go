package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/bobby-nandigam/blinkut/internal/events"
)

// ConsumerName identifies the catalog projection consumer group and dedup scope.
const ConsumerName = "catalog-projection"

// Project updates the read model's advisory availability from inventory events.
// This is why a listing never has to call inventory synchronously: the number
// shown is refreshed asynchronously and explicitly labelled as cached, not
// authoritative. Unknown event types are ignored.
func (s *Service) Project(ctx context.Context, env events.Envelope) error {
	if !strings.HasPrefix(env.EventType, "Inventory") {
		return nil
	}
	var inv events.InventoryChanged
	if err := json.Unmarshal(env.Payload, &inv); err != nil {
		return fmt.Errorf("decode inventory event: %w", err)
	}
	// Guard with cached_version so an out-of-order delivery cannot roll the
	// cached value backwards.
	_, err := s.pool.Exec(ctx, `
		UPDATE catalog_products
		   SET available_cached = $3, cached_version = $4, updated_at = now()
		 WHERE store_id = $1 AND product_id = $2 AND $4 >= cached_version`,
		inv.StoreID, inv.ProductID, inv.Available, env.AggregateVersion)
	if err != nil {
		return fmt.Errorf("project catalog availability: %w", err)
	}
	s.invalidate(ctx, inv.StoreID)
	return nil
}
