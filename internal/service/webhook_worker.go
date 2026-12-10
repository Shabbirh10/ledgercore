package service

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type WebhookWorker struct {
	reader      *kafka.Reader
	webhookRepo domain.WebhookRepository
	publisher   domain.EventPublisher
	httpClient  *http.Client
	maxAttempts int
	backoffBase time.Duration
	logger      *slog.Logger
}

func NewWebhookWorker(
	brokers []string,
	topic string,
	groupID string,
	webhookRepo domain.WebhookRepository,
	publisher domain.EventPublisher,
	maxAttempts int,
	backoffBase time.Duration,
	logger *slog.Logger,
) *WebhookWorker {
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	if backoffBase <= 0 {
		backoffBase = 500 * time.Millisecond
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        500 * time.Millisecond,
		CommitInterval: time.Second,
	})

	return &WebhookWorker{
		reader:      reader,
		webhookRepo: webhookRepo,
		publisher:   publisher,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
		maxAttempts: maxAttempts,
		backoffBase: backoffBase,
		logger:      logger,
	}
}

// SignPayload generates a deterministic HMAC-SHA256 signature header value.
func SignPayload(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// Run consumes transaction.completed events until ctx is cancelled.
func (w *WebhookWorker) Run(ctx context.Context) error {
	defer w.reader.Close()
	w.logger.Info("webhook worker started")

	for {
		msg, err := w.reader.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				w.logger.Info("webhook worker stopping cleanly")
				return nil
			}
			w.logger.Error("kafka read error", slog.Any("error", err))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}

		if err := w.ProcessMessage(ctx, msg.Value); err != nil {
			w.logger.Error("failed processing webhook event", slog.Any("error", err))
		}
	}
}

// ProcessMessage dispatches a raw event payload to all active registered merchant webhooks.
func (w *WebhookWorker) ProcessMessage(ctx context.Context, rawPayload []byte) error {
	var evt domain.TransactionCompletedEvent
	if err := json.Unmarshal(rawPayload, &evt); err != nil {
		return fmt.Errorf("unmarshal transaction.completed event: %w", err)
	}

	webhooks, err := w.webhookRepo.ListActiveWebhooks(ctx)
	if err != nil {
		return fmt.Errorf("list active webhooks: %w", err)
	}
	if len(webhooks) == 0 {
		return nil
	}

	for _, wh := range webhooks {
		w.deliverWithRetry(ctx, evt, rawPayload, wh)
	}
	return nil
}

func (w *WebhookWorker) deliverWithRetry(
	ctx context.Context,
	evt domain.TransactionCompletedEvent,
	payload []byte,
	wh domain.Webhook,
) {
	var lastErr string
	deliveryID := uuid.NewString()
	signature := SignPayload(wh.Secret, payload)

	for attempt := 1; attempt <= w.maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return
		}

		err := w.sendOnce(ctx, wh.URL, deliveryID, signature, payload)
		if err == nil {
			if recErr := w.webhookRepo.RecordDelivery(ctx, domain.WebhookDelivery{
				EventID:       evt.EventID,
				WebhookID:     &wh.ID,
				TransactionID: &evt.TransactionID,
				TargetURL:     wh.URL,
				Payload:       json.RawMessage(payload),
				Attempts:      attempt,
				Status:        "DELIVERED",
				LastError:     "",
			}); recErr != nil {
				w.logger.Error("failed recording delivered webhook", slog.Any("error", recErr))
			}
			return
		}

		lastErr = err.Error()
		w.logger.Warn("webhook delivery attempt failed",
			slog.String("webhook_id", wh.ID.String()),
			slog.String("url", wh.URL),
			slog.Int("attempt", attempt),
			slog.String("error", lastErr),
		)

		if attempt < w.maxAttempts {
			backoff := w.backoffBase * time.Duration(1<<(attempt-1))
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}

	// Exhausted retries: persist DLQ record and publish to DLQ Kafka topic.
	if recErr := w.webhookRepo.RecordDelivery(ctx, domain.WebhookDelivery{
		EventID:       evt.EventID,
		WebhookID:     &wh.ID,
		TransactionID: &evt.TransactionID,
		TargetURL:     wh.URL,
		Payload:       json.RawMessage(payload),
		Attempts:      w.maxAttempts,
		Status:        "DLQ",
		LastError:     lastErr,
	}); recErr != nil {
		w.logger.Error("failed recording DLQ webhook delivery", slog.Any("error", recErr))
	}

	if w.publisher != nil {
		dlqEnvelope, _ := json.Marshal(map[string]any{
			"event_id":       evt.EventID,
			"transaction_id": evt.TransactionID,
			"webhook_id":     wh.ID,
			"target_url":     wh.URL,
			"attempts":       w.maxAttempts,
			"last_error":     lastErr,
			"payload":        json.RawMessage(payload),
			"failed_at":      time.Now().UTC(),
		})
		if pubErr := w.publisher.PublishDLQ(ctx, evt.TransactionID.String(), dlqEnvelope); pubErr != nil {
			w.logger.Error("failed publishing to webhook DLQ topic", slog.Any("error", pubErr))
		}
	}
}

func (w *WebhookWorker) sendOnce(
	ctx context.Context,
	targetURL, deliveryID, signature string,
	payload []byte,
) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Ledger-Event", "transaction.completed")
	req.Header.Set("X-Ledger-Delivery-ID", deliveryID)
	req.Header.Set("X-Ledger-Signature", signature)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("http post failed: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected webhook status code: %d", resp.StatusCode)
	}
	return nil
}
