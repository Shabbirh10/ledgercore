package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
	"github.com/shabbir/multi-currency-ledger/internal/service"
)

type TransferHandler struct {
	ledger *service.LedgerService
}

func NewTransferHandler(ledger *service.LedgerService) *TransferHandler {
	return &TransferHandler{ledger: ledger}
}

func (h *TransferHandler) Transfer(c *gin.Context) {
	var req domain.TransferRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	idempKey := c.GetHeader(idempotencyKeyHeader)
	resp, err := h.ledger.Transfer(c.Request.Context(), idempKey, req)
	if err != nil {
		respondDomainError(c, err)
		return
	}

	c.JSON(http.StatusCreated, resp)
}

func (h *TransferHandler) FXConvert(c *gin.Context) {
	var req domain.FXConvertRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	idempKey := c.GetHeader(idempotencyKeyHeader)
	resp, err := h.ledger.FXConvert(c.Request.Context(), idempKey, req)
	if err != nil {
		respondDomainError(c, err)
		return
	}

	c.JSON(http.StatusCreated, resp)
}

func (h *TransferHandler) FXRates(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"base":  "USD",
		"rates": h.ledger.GetFXRates(),
	})
}
