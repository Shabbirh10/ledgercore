package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type PostgresWebhookRepository struct {
	pool *pgxpool.Pool
}

func NewWebhookRepository(pool *pgxpool.Pool) *PostgresWebhookRepository {
	return &PostgresWebhookRepository{pool: pool}
}

func (r *PostgresWebhookRepository) CreateWebhook(
	ctx context.Context,
	merchantID, targetURL, secret string,
) (domain.Webhook, error) {
	const q = `
		INSERT INTO webhooks (merchant_id, url, secret, active)
		VALUES ($1, $2, $3, TRUE)
		RETURNING id, merchant_id, url, secret, active, created_at`

	var w domain.Webhook
	err := r.pool.QueryRow(ctx, q, merchantID, targetURL, secret).Scan(
		&w.ID,
		&w.MerchantID,
		&w.URL,
		&w.Secret,
		&w.Active,
		&w.CreatedAt,
	)
	if err != nil {
		return domain.Webhook{}, fmt.Errorf("insert webhook: %w", err)
	}
	return w, nil
}

func (r *PostgresWebhookRepository) ListActiveWebhooks(ctx context.Context) ([]domain.Webhook, error) {
	const q = `
		SELECT id, merchant_id, url, secret, active, created_at
		FROM webhooks
		WHERE active = TRUE
		ORDER BY created_at ASC`

	rows, err := r.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("list active webhooks: %w", err)
	}
	defer rows.Close()

	webhooks := make([]domain.Webhook, 0)
	for rows.Next() {
		var w domain.Webhook
		if err := rows.Scan(&w.ID, &w.MerchantID, &w.URL, &w.Secret, &w.Active, &w.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan webhook: %w", err)
		}
		webhooks = append(webhooks, w)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate webhooks: %w", err)
	}
	return webhooks, nil
}

func (r *PostgresWebhookRepository) ListRecentDeliveries(ctx context.Context, limit int) ([]domain.WebhookDelivery, error) {
	if limit <= 0 {
		limit = 25
	}
	const q = `
		SELECT id, event_id, webhook_id, transaction_id, target_url, payload, attempts, status, last_error, created_at, updated_at
		FROM webhook_deliveries
		ORDER BY created_at DESC
		LIMIT $1`

	rows, err := r.pool.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("list recent webhook deliveries: %w", err)
	}
	defer rows.Close()

	deliveries := make([]domain.WebhookDelivery, 0)
	for rows.Next() {
		var d domain.WebhookDelivery
		if err := rows.Scan(
			&d.ID,
			&d.EventID,
			&d.WebhookID,
			&d.TransactionID,
			&d.TargetURL,
			&d.Payload,
			&d.Attempts,
			&d.Status,
			&d.LastError,
			&d.CreatedAt,
			&d.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan webhook delivery: %w", err)
		}
		deliveries = append(deliveries, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate webhook deliveries: %w", err)
	}
	return deliveries, nil
}

func (r *PostgresWebhookRepository) RecordDelivery(ctx context.Context, d domain.WebhookDelivery) error {
	const q = `
		INSERT INTO webhook_deliveries (event_id, webhook_id, transaction_id, target_url, payload, attempts, status, last_error)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`

	_, err := r.pool.Exec(ctx, q,
		d.EventID,
		d.WebhookID,
		d.TransactionID,
		d.TargetURL,
		[]byte(d.Payload),
		d.Attempts,
		d.Status,
		d.LastError,
	)
	if err != nil {
		return fmt.Errorf("insert webhook delivery: %w", err)
	}
	return nil
}
