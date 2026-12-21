package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/uuidx"
)

// Provider simulates an external PSP that processes a charge and then calls our
// webhook out-of-band. Real providers are asynchronous and unreliable, so this
// mock is too: it delays, can deliver twice, and runs off the request path.
type Provider struct {
	client     *http.Client
	webhookURL string
	secret     []byte
	log        *slog.Logger
}

func NewProvider(webhookURL string, secret []byte, log *slog.Logger) *Provider {
	return &Provider{
		client:     &http.Client{Timeout: 10 * time.Second},
		webhookURL: webhookURL,
		secret:     secret,
		log:        log,
	}
}

// Dispatch schedules the webhook callback(s). It returns immediately; delivery
// happens on a background goroutine with its own lifetime, independent of the
// originating HTTP request.
func (p *Provider) Dispatch(providerRef, orderID string, amountCents int64, outcome Outcome) {
	payload := WebhookPayload{
		EventID:     uuidx.New(),
		ProviderRef: providerRef,
		OrderID:     orderID,
		Status:      outcome.Result,
		AmountCents: amountCents,
		OccurredAt:  time.Now().UTC().Format(time.RFC3339),
	}
	body, _ := json.Marshal(payload)

	go func() {
		time.Sleep(delayDuration(outcome.Delay))
		p.deliver(body)
		if outcome.Duplicate {
			time.Sleep(50 * time.Millisecond)
			p.deliver(body) // same event_id: consumer must dedup
		}
	}()
}

func (p *Provider) deliver(body []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	sig := Sign(p.secret, time.Now(), body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.webhookURL, bytes.NewReader(body))
	if err != nil {
		p.log.Error("provider: build webhook request", "error", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", sig)

	resp, err := p.client.Do(req)
	if err != nil {
		p.log.Error("provider: deliver webhook", "error", err)
		return
	}
	resp.Body.Close()
}

func delayDuration(d Delay) time.Duration {
	switch d {
	case DelayShort:
		return 200 * time.Millisecond
	case DelayLong:
		return 3 * time.Minute
	default:
		return 0
	}
}
