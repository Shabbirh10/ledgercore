package service

import (
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

func TestSimulatedFXService_Quote(t *testing.T) {
	fx := NewSimulatedFXService()

	t.Run("AED to USD exact decimal conversion", func(t *testing.T) {
		quote, err := fx.Quote(domain.CurrencyAED, domain.CurrencyUSD, 10000) // 100.00 AED
		require.NoError(t, err)
		require.Equal(t, int64(10000), quote.SourceAmount)

		expectedRate := decimal.RequireFromString("1.000000").DivRound(decimal.RequireFromString("3.672500"), 8)
		require.True(t, quote.Rate.Equal(expectedRate))
		require.Equal(t, int64(2723), quote.TargetAmount) // $27.23
	})

	t.Run("USD to INR conversion", func(t *testing.T) {
		quote, err := fx.Quote(domain.CurrencyUSD, domain.CurrencyINR, 1000) // $10.00
		require.NoError(t, err)
		require.Equal(t, int64(84500), quote.TargetAmount) // INR 845.00
	})

	t.Run("same currency rejected", func(t *testing.T) {
		_, err := fx.Quote(domain.CurrencyUSD, domain.CurrencyUSD, 500)
		require.ErrorIs(t, err, domain.ErrSameCurrencyFX)
	})

	t.Run("non-positive amount rejected", func(t *testing.T) {
		_, err := fx.Quote(domain.CurrencyUSD, domain.CurrencyEUR, 0)
		require.ErrorIs(t, err, domain.ErrInvalidAmount)
	})

	t.Run("format minor units without float", func(t *testing.T) {
		require.Equal(t, "123.45", domain.FormatMinorUnits(12345))
		require.Equal(t, "-50.00", domain.FormatMinorUnits(-5000))
		require.Equal(t, "0.05", domain.FormatMinorUnits(5))
	})
}
