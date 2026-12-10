package handler

import (
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type WebhookHandler struct {
	repo domain.WebhookRepository
}

func NewWebhookHandler(repo domain.WebhookRepository) *WebhookHandler {
	return &WebhookHandler{repo: repo}
}

func (h *WebhookHandler) Register(c *gin.Context) {
	var req domain.RegisterWebhookRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	parsed, err := url.ParseRequestURI(strings.TrimSpace(req.URL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		respondDomainError(c, domain.ErrInvalidWebhook)
		return
	}

	wh, err := h.repo.CreateWebhook(
		c.Request.Context(),
		strings.TrimSpace(req.MerchantID),
		strings.TrimSpace(req.URL),
		req.Secret,
	)
	if err != nil {
		respondDomainError(c, err)
		return
	}

	c.JSON(http.StatusCreated, wh)
}

func (h *WebhookHandler) List(c *gin.Context) {
	webhooks, err := h.repo.ListActiveWebhooks(c.Request.Context())
	if err != nil {
		respondDomainError(c, err)
		return
	}
	deliveries, err := h.repo.ListRecentDeliveries(c.Request.Context(), 25)
	if err != nil {
		respondDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"webhooks":   webhooks,
		"deliveries": deliveries,
	})
}

func (h *WebhookHandler) DemoSink(c *gin.Context) {
	_, _ = io.Copy(io.Discard, io.LimitReader(c.Request.Body, 64*1024))
	c.JSON(http.StatusOK, gin.H{
		"received":  true,
		"signature": c.GetHeader("X-Ledger-Signature"),
	})
}

func (h *WebhookHandler) DemoFail(c *gin.Context) {
	_, _ = io.Copy(io.Discard, io.LimitReader(c.Request.Body, 64*1024))
	c.JSON(http.StatusInternalServerError, gin.H{
		"error": "simulated merchant downstream failure for DLQ testing",
	})
}
