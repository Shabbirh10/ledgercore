package handler

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type RouterDependencies struct {
	AccountHandler  *AccountHandler
	TransferHandler *TransferHandler
	WebhookHandler  *WebhookHandler
	HealthHandler   *HealthHandler
	Idempotency     domain.IdempotencyStore
	RateLimiter     domain.RateLimiter
	IdempotencyTTL  time.Duration
}

func NewRouter(deps RouterDependencies) *gin.Engine {
	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery())

	r.GET("/", func(c *gin.Context) {
		if strings.Contains(c.GetHeader("Accept"), "text/html") {
			ServeDashboard(c)
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"service":              "multi-currency-ledger",
			"status":               "running",
			"dashboard":            "/dashboard",
			"supported_currencies": []string{"AED", "USD", "EUR", "INR"},
			"endpoints": []string{
				"GET /dashboard",
				"GET /health",
				"GET /v1/accounts",
				"POST /v1/accounts",
				"GET /v1/accounts/:id/balance",
				"GET /v1/conservation",
				"GET /v1/fx-rates",
				"POST /v1/transfers",
				"POST /v1/fx-convert",
				"GET /v1/webhooks",
				"POST /v1/webhooks",
			},
		})
	})

	r.GET("/dashboard", ServeDashboard)
	r.GET("/health", deps.HealthHandler.Check)

	// Built-in demo webhook receivers used by the interactive dashboard (outside rate limiter).
	r.POST("/v1/webhooks/demo-sink", deps.WebhookHandler.DemoSink)
	r.POST("/v1/webhooks/demo-fail", deps.WebhookHandler.DemoFail)

	v1 := r.Group("/v1")
	v1.Use(RateLimitMiddleware(deps.RateLimiter))
	{
		v1.GET("/accounts", deps.AccountHandler.List)
		v1.POST("/accounts", deps.AccountHandler.Create)
		v1.GET("/accounts/:id/balance", deps.AccountHandler.GetBalance)
		v1.GET("/conservation", deps.AccountHandler.Conservation)
		v1.GET("/fx-rates", deps.TransferHandler.FXRates)
		v1.GET("/webhooks", deps.WebhookHandler.List)
		v1.POST("/webhooks", deps.WebhookHandler.Register)

		idemp := IdempotencyMiddleware(deps.Idempotency, deps.IdempotencyTTL)
		v1.POST("/transfers", idemp, deps.TransferHandler.Transfer)
		v1.POST("/fx-convert", idemp, deps.TransferHandler.FXConvert)
	}

	return r
}
