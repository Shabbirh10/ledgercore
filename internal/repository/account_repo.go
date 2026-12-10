package repository

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type PostgresAccountRepository struct {
	pool *pgxpool.Pool
}

func NewAccountRepository(pool *pgxpool.Pool) *PostgresAccountRepository {
	return &PostgresAccountRepository{pool: pool}
}

func (r *PostgresAccountRepository) Create(
	ctx context.Context,
	tx pgx.Tx,
	userID string,
	currency domain.Currency,
	accountType domain.AccountType,
) (domain.Account, error) {
	const q = `
		INSERT INTO accounts (user_id, currency, account_type, balance, version)
		VALUES ($1, $2, $3, 0, 1)
		RETURNING id, user_id, currency, account_type, balance, version, created_at, updated_at`

	var acc domain.Account
	err := tx.QueryRow(ctx, q, userID, string(currency), string(accountType)).Scan(
		&acc.ID,
		&acc.UserID,
		&acc.Currency,
		&acc.AccountType,
		&acc.Balance,
		&acc.Version,
		&acc.CreatedAt,
		&acc.UpdatedAt,
	)
	if err != nil {
		return domain.Account{}, fmt.Errorf("insert account: %w", err)
	}
	acc.BalanceFormatted = domain.FormatMinorUnits(acc.Balance)
	return acc, nil
}

func (r *PostgresAccountRepository) GetByID(ctx context.Context, id uuid.UUID) (domain.Account, error) {
	const q = `
		SELECT id, user_id, currency, account_type, balance, version, created_at, updated_at
		FROM accounts
		WHERE id = $1`

	var acc domain.Account
	err := r.pool.QueryRow(ctx, q, id).Scan(
		&acc.ID,
		&acc.UserID,
		&acc.Currency,
		&acc.AccountType,
		&acc.Balance,
		&acc.Version,
		&acc.CreatedAt,
		&acc.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Account{}, domain.ErrAccountNotFound
		}
		return domain.Account{}, fmt.Errorf("get account by id: %w", err)
	}
	acc.BalanceFormatted = domain.FormatMinorUnits(acc.Balance)
	return acc, nil
}

func (r *PostgresAccountRepository) List(ctx context.Context, limit int) ([]domain.Account, error) {
	if limit <= 0 {
		limit = 100
	}
	const q = `
		SELECT id, user_id, currency, account_type, balance, version, created_at, updated_at
		FROM accounts
		ORDER BY CASE account_type WHEN 'USER' THEN 0 WHEN 'TREASURY' THEN 1 ELSE 2 END, created_at DESC
		LIMIT $1`

	rows, err := r.pool.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("list accounts: %w", err)
	}
	defer rows.Close()

	accounts := make([]domain.Account, 0)
	for rows.Next() {
		var acc domain.Account
		if err := rows.Scan(
			&acc.ID,
			&acc.UserID,
			&acc.Currency,
			&acc.AccountType,
			&acc.Balance,
			&acc.Version,
			&acc.CreatedAt,
			&acc.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan account: %w", err)
		}
		acc.BalanceFormatted = domain.FormatMinorUnits(acc.Balance)
		accounts = append(accounts, acc)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate accounts: %w", err)
	}
	return accounts, nil
}

func (r *PostgresAccountRepository) GetSystemAccount(
	ctx context.Context,
	tx pgx.Tx,
	currency domain.Currency,
	accountType domain.AccountType,
) (domain.Account, error) {
	const q = `
		SELECT id, user_id, currency, account_type, balance, version, created_at, updated_at
		FROM accounts
		WHERE currency = $1 AND account_type = $2
		LIMIT 1`

	var acc domain.Account
	err := tx.QueryRow(ctx, q, string(currency), string(accountType)).Scan(
		&acc.ID,
		&acc.UserID,
		&acc.Currency,
		&acc.AccountType,
		&acc.Balance,
		&acc.Version,
		&acc.CreatedAt,
		&acc.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Account{}, domain.ErrAccountNotFound
		}
		return domain.Account{}, fmt.Errorf("get system account (%s/%s): %w", currency, accountType, err)
	}
	acc.BalanceFormatted = domain.FormatMinorUnits(acc.Balance)
	return acc, nil
}

// LockAccountsOrdered deduplicates account IDs, sorts them lexicographically ascending,
// and acquires row-level FOR UPDATE locks sequentially in that deterministic order
// to prevent circular-wait deadlocks under concurrent bidirectional transfers.
func (r *PostgresAccountRepository) LockAccountsOrdered(
	ctx context.Context,
	tx pgx.Tx,
	ids []uuid.UUID,
) (map[uuid.UUID]domain.Account, error) {
	unique := make(map[uuid.UUID]struct{}, len(ids))
	sortedIDs := make([]uuid.UUID, 0, len(ids))
	for _, id := range ids {
		if _, exists := unique[id]; !exists {
			unique[id] = struct{}{}
			sortedIDs = append(sortedIDs, id)
		}
	}

	sort.Slice(sortedIDs, func(i, j int) bool {
		return sortedIDs[i].String() < sortedIDs[j].String()
	})

	const q = `
		SELECT id, user_id, currency, account_type, balance, version, created_at, updated_at
		FROM accounts
		WHERE id = $1
		FOR UPDATE`

	locked := make(map[uuid.UUID]domain.Account, len(sortedIDs))
	for _, id := range sortedIDs {
		var acc domain.Account
		err := tx.QueryRow(ctx, q, id).Scan(
			&acc.ID,
			&acc.UserID,
			&acc.Currency,
			&acc.AccountType,
			&acc.Balance,
			&acc.Version,
			&acc.CreatedAt,
			&acc.UpdatedAt,
		)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("%w: %s", domain.ErrAccountNotFound, id)
			}
			return nil, fmt.Errorf("lock account %s: %w", id, err)
		}
		acc.BalanceFormatted = domain.FormatMinorUnits(acc.Balance)
		locked[acc.ID] = acc
	}
	return locked, nil
}

func (r *PostgresAccountRepository) UpdateBalance(
	ctx context.Context,
	tx pgx.Tx,
	id uuid.UUID,
	delta int64,
) (domain.Account, error) {
	const q = `
		UPDATE accounts
		SET balance = balance + $1,
		    version = version + 1,
		    updated_at = NOW()
		WHERE id = $2
		RETURNING id, user_id, currency, account_type, balance, version, created_at, updated_at`

	var acc domain.Account
	err := tx.QueryRow(ctx, q, delta, id).Scan(
		&acc.ID,
		&acc.UserID,
		&acc.Currency,
		&acc.AccountType,
		&acc.Balance,
		&acc.Version,
		&acc.CreatedAt,
		&acc.UpdatedAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23514" {
			return domain.Account{}, domain.ErrInsufficientFunds
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Account{}, domain.ErrAccountNotFound
		}
		return domain.Account{}, fmt.Errorf("update balance for %s: %w", id, err)
	}
	acc.BalanceFormatted = domain.FormatMinorUnits(acc.Balance)
	return acc, nil
}
