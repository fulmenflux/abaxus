package webhooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/abaxus/abaxus-api/internal/encryption"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

const (
	deliveryPollInterval = 5 * time.Second
	deliveryBatchSize    = 50
	deliveryHTTPTimeout  = 10 * time.Second
	backoffBase          = 30 * time.Second
	backoffMax           = time.Hour
)

// DeliveryWorker claims due webhook_deliveries rows and attempts HTTP
// delivery, retrying failures with exponential backoff up to each
// delivery's max_attempts before moving it to the terminal 'dead_letter'
// state. Takes explicit dependencies (not *container.App) so this package
// never imports internal/container — container.App holds a *Writer field,
// and a reverse import would cycle.
type DeliveryWorker struct {
	repo       WebhookRepository
	encKey     string
	log        zerolog.Logger
	httpClient *http.Client
}

// NewDeliveryWorker constructs a DeliveryWorker. encKey is the same
// AES-256-GCM key (cfg.Security.EncryptionKey) used to decrypt subscription
// secrets at delivery time.
func NewDeliveryWorker(db *pgxpool.Pool, encKey string, log zerolog.Logger) *DeliveryWorker {
	return &DeliveryWorker{
		repo:       NewPostgresRepository(db),
		encKey:     encKey,
		log:        log,
		httpClient: &http.Client{Timeout: deliveryHTTPTimeout},
	}
}

// Start polls for due deliveries until ctx is cancelled.
func (w *DeliveryWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(deliveryPollInterval)
	defer ticker.Stop()

	w.log.Info().Msg("webhook delivery worker started")
	for {
		select {
		case <-ctx.Done():
			w.log.Info().Msg("webhook delivery worker stopped")
			return
		case <-ticker.C:
			for w.processBatch(ctx) > 0 {
			}
		}
	}
}

func (w *DeliveryWorker) processBatch(ctx context.Context) int {
	claims, err := w.repo.ClaimDueDeliveries(ctx, deliveryBatchSize)
	if err != nil || len(claims) == 0 {
		return 0
	}
	for _, c := range claims {
		w.deliver(ctx, c)
	}
	return len(claims)
}

func (w *DeliveryWorker) deliver(ctx context.Context, c DeliveryClaim) {
	secret, err := encryption.Decrypt(w.encKey, c.SecretEnc)
	if err != nil {
		w.fail(ctx, c, "failed to decrypt subscription secret: "+err.Error())
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(c.Payload))
	if err != nil {
		w.fail(ctx, c, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Abaxus-Event", c.EventType)
	req.Header.Set("X-Abaxus-Delivery-Id", strconv.FormatInt(c.ID, 10))
	req.Header.Set("X-Abaxus-Signature", "sha256="+signBody(secret, c.Payload))

	resp, err := w.httpClient.Do(req)
	if err != nil {
		w.fail(ctx, c, err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := w.repo.MarkDelivered(ctx, c.ID); err != nil {
			w.log.Error().Err(err).Int64("delivery_id", c.ID).Msg("mark delivered failed")
		}
		return
	}
	w.fail(ctx, c, fmt.Sprintf("unexpected status %d", resp.StatusCode))
}

func (w *DeliveryWorker) fail(ctx context.Context, c DeliveryClaim, reason string) {
	nextAttempt := c.AttemptCount + 1
	deadLetter := nextAttempt >= c.MaxAttempts
	if err := w.repo.MarkFailed(ctx, c.ID, time.Now().Add(backoffFor(nextAttempt)), reason, deadLetter); err != nil {
		w.log.Error().Err(err).Int64("delivery_id", c.ID).Msg("mark failed update failed")
	}
}

// backoffFor returns the delay before retry number attempt: 30s, 60s, 120s,
// … doubling each time, capped at 1h.
func backoffFor(attempt int) time.Duration {
	d := backoffBase
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= backoffMax {
			return backoffMax
		}
	}
	return d
}

func signBody(secret []byte, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}
