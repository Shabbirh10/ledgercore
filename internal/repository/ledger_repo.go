package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type PostgresLedgerRepository struct {
	pool *pgxpool.Pool
}

func NewLedgerRepository(pool *pgxpool.Pool) *PostgresLedgerRepository {
	return &PostgresLedgerRepository{pool: pool}
}

func (r *PostgresLedgerRepository) CreateTransaction(
	ctx context.Context,
	tx pgx.Tx,
	idempotencyKey string,
	txType domain.TransactionType,
	status domain.TransactionStatus,
	metadata map[string]any,
) (domain.Transaction, error) {
	if metadata == nil {
		metadata = map[string]any{}
	}
	metaJSON, err := json.Marshal(metadata)
	if err != nil {
		return domain.Transaction{}, fmt.Errorf("marshal metadata: %w", err)
	}

	const q = `
		INSERT INTO transactions (idempotency_key, type, status, metadata)
		VALUES ($1, $2, $3, $4)
		RETURNING id, idempotency_key, type, status, metadata, created_at`

	var t domain.Transaction
	var rawMeta []byte
	err = tx.QueryRow(ctx, q, idempotencyKey, string(txType), string(status), metaJSON).Scan(
		&t.ID,
		&t.IdempotencyKey,
		&t.Type,
		&t.Status,
		&rawMeta,
		&t.CreatedAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return domain.Transaction{}, domain.ErrDuplicateIdempotency
		}
		return domain.Transaction{}, fmt.Errorf("insert transaction: %w", err)
	}
	if len(rawMeta) > 0 {
		_ = json.Unmarshal(rawMeta, &t.Metadata)
	}
	return t, nil
}

func (r *PostgresLedgerRepository) CreateLedgerEntries(
	ctx context.Context,
	tx pgx.Tx,
	entries []domain.LedgerEntry,
) error {
	if len(entries) == 0 {
		return errors.New("cannot create empty ledger entries")
	}

	const q = `
		INSERT INTO ledger_entries (transaction_id, account_id, amount)
		VALUES ($1, $2, $3)`

	batch := &pgx.Batch{}
	for _, entry := range entries {
		batch.Queue(q, entry.TransactionID, entry.AccountID, entry.Amount)
	}

	results := tx.SendBatch(ctx, batch)
	defer results.Close()

	for range entries {
		if _, err := results.Exec(); err != nil {
			return fmt.Errorf("insert ledger entry: %w", err)
		}
	}
	return nil
}

func (r *PostgresLedgerRepository) GetAuditTrail(
	ctx context.Context,
	accountID uuid.UUID,
	limit int,
) ([]domain.AuditTrailEntry, error) {
	if limit <= 0 {
		limit = 50
	}

	const q = `
		SELECT
			le.id,
			le.transaction_id,
			t.type,
			t.status,
			le.amount,
			t.idempotency_key,
			t.metadata,
			le.created_at
		FROM ledger_entries le
		JOIN transactions t ON t.id = le.transaction_id
		WHERE le.account_id = $1
		ORDER BY le.created_at DESC, le.id DESC
		LIMIT $2`

	rows, err := r.pool.Query(ctx, q, accountID, limit)
	if err != nil {
		return nil, fmt.Errorf("query audit trail: %w", err)
	}
	defer rows.Close()

	trail := make([]domain.AuditTrailEntry, 0)
	for rows.Next() {
		var item domain.AuditTrailEntry
		var rawMeta []byte
		if err := rows.Scan(
			&item.EntryID,
			&item.TransactionID,
			&item.TransactionType,
			&item.Status,
			&item.Amount,
			&item.IdempotencyKey,
			&rawMeta,
			&item.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan audit trail row: %w", err)
		}
		item.AmountFormatted = domain.FormatMinorUnits(item.Amount)
		if len(rawMeta) > 0 {
			_ = json.Unmarshal(rawMeta, &item.Metadata)
		}
		trail = append(trail, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate audit trail rows: %w", err)
	}
	return trail, nil
}

func (r *PostgresLedgerRepository) GetCurrencyConservation(ctx context.Context) (map[domain.Currency]int64, error) {
	const q = `
		SELECT a.currency, COALESCE(SUM(le.amount), 0) AS net_entries
		FROM accounts a
		LEFT JOIN ledger_entries le ON le.account_id = a.id
		GROUP BY a.currency`

	rows, err := r.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query currency conservation: %w", err)
	}
	defer rows.Close()

	result := make(map[domain.Currency]int64)
	for rows.Next() {
		var curr domain.Currency
		var net int64
		if err := rows.Scan(&curr, &net); err != nil {
			return nil, fmt.Errorf("scan currency conservation: %w", err)
		}
		result[curr] = net
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate currency conservation: %w", err)
	}
	return result, nil
}
