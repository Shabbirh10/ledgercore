package service

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
	"github.com/shabbir/multi-currency-ledger/internal/repository"
)

type LedgerService struct {
	pool        *pgxpool.Pool
	accountRepo domain.AccountRepository
	ledgerRepo  domain.LedgerRepository
	fxProvider  domain.FXRateProvider
	publisher   domain.EventPublisher
	logger      *slog.Logger
}

func NewLedgerService(
	pool *pgxpool.Pool,
	accountRepo domain.AccountRepository,
	ledgerRepo domain.LedgerRepository,
	fxProvider domain.FXRateProvider,
	publisher domain.EventPublisher,
	logger *slog.Logger,
) *LedgerService {
	return &LedgerService{
		pool:        pool,
		accountRepo: accountRepo,
		ledgerRepo:  ledgerRepo,
		fxProvider:  fxProvider,
		publisher:   publisher,
		logger:      logger,
	}
}

func (s *LedgerService) CreateAccount(ctx context.Context, req domain.CreateAccountRequest) (domain.Account, error) {
	req.UserID = strings.TrimSpace(req.UserID)
	req.Currency = domain.Currency(strings.ToUpper(strings.TrimSpace(string(req.Currency))))
	if req.UserID == "" {
		return domain.Account{}, fmt.Errorf("user_id is required")
	}
	if !req.Currency.IsValid() {
		return domain.Account{}, domain.ErrInvalidCurrency
	}
	if req.InitialBalance < 0 {
		return domain.Account{}, domain.ErrInvalidAmount
	}

	var created domain.Account
	var depositTx domain.Transaction
	var clearingID uuid.UUID

	err := repository.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		acc, err := s.accountRepo.Create(ctx, tx, req.UserID, req.Currency, domain.AccountTypeUSER)
		if err != nil {
			return err
		}
		created = acc

		if req.InitialBalance == 0 {
			return nil
		}

		clearing, err := s.accountRepo.GetSystemAccount(ctx, tx, req.Currency, domain.AccountTypeCLEARING)
		if err != nil {
			return err
		}
		clearingID = clearing.ID

		if _, err := s.accountRepo.LockAccountsOrdered(ctx, tx, []uuid.UUID{clearing.ID, acc.ID}); err != nil {
			return err
		}

		meta := copyMetadata(req.Metadata)
		meta["currency"] = string(req.Currency)
		meta["initial_deposit"] = req.InitialBalance

		t, err := s.ledgerRepo.CreateTransaction(
			ctx,
			tx,
			"deposit-"+uuid.NewString(),
			domain.TxTypeDeposit,
			domain.TxStatusCompleted,
			meta,
		)
		if err != nil {
			return err
		}
		depositTx = t

		entries := []domain.LedgerEntry{
			{TransactionID: t.ID, AccountID: clearing.ID, Amount: -req.InitialBalance},
			{TransactionID: t.ID, AccountID: acc.ID, Amount: req.InitialBalance},
		}
		if err := s.ledgerRepo.CreateLedgerEntries(ctx, tx, entries); err != nil {
			return err
		}

		if _, err := s.accountRepo.UpdateBalance(ctx, tx, clearing.ID, -req.InitialBalance); err != nil {
			return err
		}
		updatedAcc, err := s.accountRepo.UpdateBalance(ctx, tx, acc.ID, req.InitialBalance)
		if err != nil {
			return err
		}
		created = updatedAcc
		return nil
	})
	if err != nil {
		return domain.Account{}, err
	}

	if req.InitialBalance > 0 && s.publisher != nil {
		s.emitEvent(ctx, domain.TransactionCompletedEvent{
			EventID:              uuid.New(),
			EventType:            "transaction.completed",
			TransactionID:        depositTx.ID,
			TransactionType:      depositTx.Type,
			IdempotencyKey:       depositTx.IdempotencyKey,
			SourceAccountID:      clearingID,
			DestinationAccountID: created.ID,
			SourceCurrency:       created.Currency,
			TargetCurrency:       created.Currency,
			SourceAmount:         req.InitialBalance,
			TargetAmount:         req.InitialBalance,
			OccurredAt:           time.Now().UTC(),
			Metadata:             depositTx.Metadata,
		})
	}

	return created, nil
}

func (s *LedgerService) GetAccountBalance(ctx context.Context, accountID uuid.UUID, limit int) (domain.AccountBalanceResponse, error) {
	acc, err := s.accountRepo.GetByID(ctx, accountID)
	if err != nil {
		return domain.AccountBalanceResponse{}, err
	}
	trail, err := s.ledgerRepo.GetAuditTrail(ctx, accountID, limit)
	if err != nil {
		return domain.AccountBalanceResponse{}, err
	}
	return domain.AccountBalanceResponse{
		Account:    acc,
		AuditTrail: trail,
	}, nil
}

func (s *LedgerService) ListAccounts(ctx context.Context, limit int) ([]domain.Account, error) {
	return s.accountRepo.List(ctx, limit)
}

func (s *LedgerService) GetConservation(ctx context.Context) (map[domain.Currency]int64, error) {
	return s.ledgerRepo.GetCurrencyConservation(ctx)
}

func (s *LedgerService) GetFXRates() map[domain.Currency]string {
	return s.fxProvider.Rates()
}

func (s *LedgerService) Transfer(ctx context.Context, idempotencyKey string, req domain.TransferRequest) (domain.TransferResponse, error) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return domain.TransferResponse{}, domain.ErrMissingIdempotencyKey
	}
	if req.Amount <= 0 {
		return domain.TransferResponse{}, domain.ErrInvalidAmount
	}
	if req.SourceAccountID == req.DestinationAccountID {
		return domain.TransferResponse{}, domain.ErrSameAccountTransfer
	}

	var resp domain.TransferResponse

	err := repository.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		locked, err := s.accountRepo.LockAccountsOrdered(ctx, tx, []uuid.UUID{
			req.SourceAccountID,
			req.DestinationAccountID,
		})
		if err != nil {
			return err
		}

		src := locked[req.SourceAccountID]
		dst := locked[req.DestinationAccountID]

		if src.Currency != dst.Currency {
			return domain.ErrCurrencyMismatch
		}
		if src.AccountType != domain.AccountTypeCLEARING && src.Balance < req.Amount {
			return domain.ErrInsufficientFunds
		}

		meta := copyMetadata(req.Metadata)
		meta["currency"] = string(src.Currency)
		meta["source_account_id"] = src.ID.String()
		meta["destination_account_id"] = dst.ID.String()

		createdTx, err := s.ledgerRepo.CreateTransaction(
			ctx,
			tx,
			idempotencyKey,
			domain.TxTypeTransfer,
			domain.TxStatusCompleted,
			meta,
		)
		if err != nil {
			return err
		}

		entries := []domain.LedgerEntry{
			{TransactionID: createdTx.ID, AccountID: src.ID, Amount: -req.Amount},
			{TransactionID: createdTx.ID, AccountID: dst.ID, Amount: req.Amount},
		}
		if err := s.ledgerRepo.CreateLedgerEntries(ctx, tx, entries); err != nil {
			return err
		}

		if _, err := s.accountRepo.UpdateBalance(ctx, tx, src.ID, -req.Amount); err != nil {
			return err
		}
		if _, err := s.accountRepo.UpdateBalance(ctx, tx, dst.ID, req.Amount); err != nil {
			return err
		}

		resp = domain.TransferResponse{
			Transaction:  createdTx,
			SourceID:     src.ID,
			DestID:       dst.ID,
			SourceAmount: req.Amount,
			TargetAmount: req.Amount,
			SourceCurr:   src.Currency,
			TargetCurr:   dst.Currency,
		}
		return nil
	})
	if err != nil {
		return domain.TransferResponse{}, err
	}

	if s.publisher != nil {
		s.emitEvent(ctx, domain.TransactionCompletedEvent{
			EventID:              uuid.New(),
			EventType:            "transaction.completed",
			TransactionID:        resp.Transaction.ID,
			TransactionType:      resp.Transaction.Type,
			IdempotencyKey:       resp.Transaction.IdempotencyKey,
			SourceAccountID:      resp.SourceID,
			DestinationAccountID: resp.DestID,
			SourceCurrency:       resp.SourceCurr,
			TargetCurrency:       resp.TargetCurr,
			SourceAmount:         resp.SourceAmount,
			TargetAmount:         resp.TargetAmount,
			OccurredAt:           time.Now().UTC(),
			Metadata:             resp.Transaction.Metadata,
		})
	}

	return resp, nil
}

func (s *LedgerService) FXConvert(ctx context.Context, idempotencyKey string, req domain.FXConvertRequest) (domain.TransferResponse, error) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return domain.TransferResponse{}, domain.ErrMissingIdempotencyKey
	}
	if req.Amount <= 0 {
		return domain.TransferResponse{}, domain.ErrInvalidAmount
	}
	if req.SourceAccountID == req.DestinationAccountID {
		return domain.TransferResponse{}, domain.ErrSameAccountTransfer
	}

	// Read accounts without locks first solely to discover currencies & system treasury IDs,
	// then lock all 4 accounts (2 user + 2 treasury) together in deterministic ascending UUID order.
	srcInitial, err := s.accountRepo.GetByID(ctx, req.SourceAccountID)
	if err != nil {
		return domain.TransferResponse{}, err
	}
	dstInitial, err := s.accountRepo.GetByID(ctx, req.DestinationAccountID)
	if err != nil {
		return domain.TransferResponse{}, err
	}
	if srcInitial.Currency == dstInitial.Currency {
		return domain.TransferResponse{}, domain.ErrSameCurrencyFX
	}

	quote, err := s.fxProvider.Quote(srcInitial.Currency, dstInitial.Currency, req.Amount)
	if err != nil {
		return domain.TransferResponse{}, err
	}

	var resp domain.TransferResponse

	err = repository.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		treasurySrc, err := s.accountRepo.GetSystemAccount(ctx, tx, srcInitial.Currency, domain.AccountTypeTREASURY)
		if err != nil {
			return err
		}
		treasuryDst, err := s.accountRepo.GetSystemAccount(ctx, tx, dstInitial.Currency, domain.AccountTypeTREASURY)
		if err != nil {
			return err
		}

		locked, err := s.accountRepo.LockAccountsOrdered(ctx, tx, []uuid.UUID{
			req.SourceAccountID,
			req.DestinationAccountID,
			treasurySrc.ID,
			treasuryDst.ID,
		})
		if err != nil {
			return err
		}

		src := locked[req.SourceAccountID]
		dst := locked[req.DestinationAccountID]
		tSrc := locked[treasurySrc.ID]
		tDst := locked[treasuryDst.ID]

		if src.Currency != quote.SourceCurrency || dst.Currency != quote.TargetCurrency {
			return domain.ErrCurrencyMismatch
		}
		if src.Balance < quote.SourceAmount {
			return domain.ErrInsufficientFunds
		}
		if tDst.Balance < quote.TargetAmount {
			return fmt.Errorf("%w: treasury liquidity exhausted for %s", domain.ErrInsufficientFunds, tDst.Currency)
		}

		meta := copyMetadata(req.Metadata)
		meta["source_currency"] = string(quote.SourceCurrency)
		meta["target_currency"] = string(quote.TargetCurrency)
		meta["source_amount"] = quote.SourceAmount
		meta["target_amount"] = quote.TargetAmount
		meta["fx_rate"] = quote.Rate.String()
		meta["treasury_source_id"] = tSrc.ID.String()
		meta["treasury_target_id"] = tDst.ID.String()

		createdTx, err := s.ledgerRepo.CreateTransaction(
			ctx,
			tx,
			idempotencyKey,
			domain.TxTypeFXSwap,
			domain.TxStatusCompleted,
			meta,
		)
		if err != nil {
			return err
		}

		// Two strictly balanced legs: source currency leg sums to 0, target currency leg sums to 0.
		entries := []domain.LedgerEntry{
			{TransactionID: createdTx.ID, AccountID: src.ID, Amount: -quote.SourceAmount},
			{TransactionID: createdTx.ID, AccountID: tSrc.ID, Amount: quote.SourceAmount},
			{TransactionID: createdTx.ID, AccountID: tDst.ID, Amount: -quote.TargetAmount},
			{TransactionID: createdTx.ID, AccountID: dst.ID, Amount: quote.TargetAmount},
		}
		if err := s.ledgerRepo.CreateLedgerEntries(ctx, tx, entries); err != nil {
			return err
		}

		if _, err := s.accountRepo.UpdateBalance(ctx, tx, src.ID, -quote.SourceAmount); err != nil {
			return err
		}
		if _, err := s.accountRepo.UpdateBalance(ctx, tx, tSrc.ID, quote.SourceAmount); err != nil {
			return err
		}
		if _, err := s.accountRepo.UpdateBalance(ctx, tx, tDst.ID, -quote.TargetAmount); err != nil {
			return err
		}
		if _, err := s.accountRepo.UpdateBalance(ctx, tx, dst.ID, quote.TargetAmount); err != nil {
			return err
		}

		resp = domain.TransferResponse{
			Transaction:  createdTx,
			SourceID:     src.ID,
			DestID:       dst.ID,
			SourceAmount: quote.SourceAmount,
			TargetAmount: quote.TargetAmount,
			SourceCurr:   quote.SourceCurrency,
			TargetCurr:   quote.TargetCurrency,
			FXRate:       quote.Rate.String(),
		}
		return nil
	})
	if err != nil {
		return domain.TransferResponse{}, err
	}

	if s.publisher != nil {
		s.emitEvent(ctx, domain.TransactionCompletedEvent{
			EventID:              uuid.New(),
			EventType:            "transaction.completed",
			TransactionID:        resp.Transaction.ID,
			TransactionType:      resp.Transaction.Type,
			IdempotencyKey:       resp.Transaction.IdempotencyKey,
			SourceAccountID:      resp.SourceID,
			DestinationAccountID: resp.DestID,
			SourceCurrency:       resp.SourceCurr,
			TargetCurrency:       resp.TargetCurr,
			SourceAmount:         resp.SourceAmount,
			TargetAmount:         resp.TargetAmount,
			FXRate:               resp.FXRate,
			OccurredAt:           time.Now().UTC(),
			Metadata:             resp.Transaction.Metadata,
		})
	}

	return resp, nil
}

func (s *LedgerService) emitEvent(ctx context.Context, evt domain.TransactionCompletedEvent) {
	pubCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := s.publisher.PublishCompleted(pubCtx, evt); err != nil && s.logger != nil {
		s.logger.Error("failed to publish transaction.completed event",
			slog.String("transaction_id", evt.TransactionID.String()),
			slog.Any("error", err),
		)
	}
}

func copyMetadata(src map[string]any) map[string]any {
	out := make(map[string]any, len(src)+4)
	for k, v := range src {
		out[k] = v
	}
	return out
}
