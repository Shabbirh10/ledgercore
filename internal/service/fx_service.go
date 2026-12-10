package service

import (
	"fmt"

	"github.com/shopspring/decimal"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

// SimulatedFXService computes deterministic cross-currency quotes using shopspring/decimal.
// No float32 or float64 arithmetic is used anywhere.
type SimulatedFXService struct {
	// usdRates stores units of currency per 1.00 USD.
	usdRates map[domain.Currency]decimal.Decimal
}

func NewSimulatedFXService() *SimulatedFXService {
	return &SimulatedFXService{
		usdRates: map[domain.Currency]decimal.Decimal{
			domain.CurrencyUSD: decimal.RequireFromString("1.000000"),
			domain.CurrencyAED: decimal.RequireFromString("3.672500"),
			domain.CurrencyEUR: decimal.RequireFromString("0.920000"),
			domain.CurrencyINR: decimal.RequireFromString("84.500000"),
		},
	}
}

func (s *SimulatedFXService) Quote(from, to domain.Currency, sourceAmount int64) (domain.FXQuote, error) {
	if !from.IsValid() || !to.IsValid() {
		return domain.FXQuote{}, domain.ErrInvalidCurrency
	}
	if sourceAmount <= 0 {
		return domain.FXQuote{}, domain.ErrInvalidAmount
	}
	if from == to {
		return domain.FXQuote{}, domain.ErrSameCurrencyFX
	}

	fromPerUSD, ok := s.usdRates[from]
	if !ok {
		return domain.FXQuote{}, fmt.Errorf("%w: %s", domain.ErrInvalidCurrency, from)
	}
	toPerUSD, ok := s.usdRates[to]
	if !ok {
		return domain.FXQuote{}, fmt.Errorf("%w: %s", domain.ErrInvalidCurrency, to)
	}

	// Cross rate = (target per USD) / (source per USD), rounded to 8 decimal places.
	rate := toPerUSD.DivRound(fromPerUSD, 8)
	// Convert minor units (all supported currencies have 2 decimal minor units).
	targetDecimal := decimal.NewFromInt(sourceAmount).Mul(rate).Round(0)
	targetAmount := targetDecimal.IntPart()
	if targetAmount <= 0 {
		return domain.FXQuote{}, domain.ErrConvertedAmountZero
	}

	return domain.FXQuote{
		SourceCurrency: from,
		TargetCurrency: to,
		Rate:           rate,
		SourceAmount:   sourceAmount,
		TargetAmount:   targetAmount,
	}, nil
}

func (s *SimulatedFXService) Rates() map[domain.Currency]string {
	out := make(map[domain.Currency]string, len(s.usdRates))
	for curr, rate := range s.usdRates {
		out[curr] = rate.String()
	}
	return out
}
