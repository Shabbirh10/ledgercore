package handler

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

const idempotencyKeyHeader = "Idempotency-Key"

// RateLimitMiddleware enforces per-client/account rate limiting via Redis.
func RateLimitMiddleware(limiter domain.RateLimiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if limiter == nil {
			c.Next()
			return
		}

		identifier := strings.TrimSpace(c.GetHeader("X-Client-ID"))
		if identifier == "" {
			identifier = c.ClientIP()
		}

		allowed, remaining, retryAfter, err := limiter.Allow(c.Request.Context(), identifier)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
				"error": "rate limiter unavailable",
			})
			return
		}

		c.Header("X-RateLimit-Remaining", strconv.Itoa(remaining))
		if !allowed {
			retrySec := int(retryAfter.Seconds())
			if retrySec < 1 {
				retrySec = 1
			}
			c.Header("Retry-After", strconv.Itoa(retrySec))
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": domain.ErrRateLimitExceeded.Error(),
			})
			return
		}

		c.Next()
	}
}

type responseCaptureWriter struct {
	gin.ResponseWriter
	body       *bytes.Buffer
	statusCode int
}

func (w *responseCaptureWriter) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *responseCaptureWriter) Write(b []byte) (int, error) {
	w.body.Write(b)
	return w.ResponseWriter.Write(b)
}

func (w *responseCaptureWriter) WriteString(s string) (int, error) {
	w.body.WriteString(s)
	return w.ResponseWriter.WriteString(s)
}

// IdempotencyMiddleware enforces Idempotency-Key presence, 24h response replay,
// and 409 Conflict when a key is reused with a different request payload.
func IdempotencyMiddleware(store domain.IdempotencyStore, ttl time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		idempKey := strings.TrimSpace(c.GetHeader(idempotencyKeyHeader))
		if idempKey == "" {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": domain.ErrMissingIdempotencyKey.Error(),
			})
			return
		}

		rawBody, err := io.ReadAll(c.Request.Body)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "failed to read request body",
			})
			return
		}
		c.Request.Body = io.NopCloser(bytes.NewReader(rawBody))

		reqHash := hashRequest(c.Request.Method, c.FullPath(), rawBody)
		redisKey := fmt.Sprintf("idemp:%s:%s", c.FullPath(), idempKey)

		cached, err := store.Acquire(c.Request.Context(), redisKey, reqHash, 30*time.Second)
		if err != nil {
			switch {
			case errors.Is(err, domain.ErrIdempotencyConflict), errors.Is(err, domain.ErrIdempotencyInFlight):
				c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": err.Error()})
			default:
				c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "idempotency store unavailable"})
			}
			return
		}

		if cached != nil {
			ct := cached.ContentType
			if ct == "" {
				ct = "application/json; charset=utf-8"
			}
			c.Header("X-Idempotent-Replayed", "true")
			c.Data(cached.StatusCode, ct, []byte(cached.Body))
			c.Abort()
			return
		}

		cw := &responseCaptureWriter{
			ResponseWriter: c.Writer,
			body:           &bytes.Buffer{},
			statusCode:     http.StatusOK,
		}
		c.Writer = cw

		c.Next()

		status := cw.statusCode
		if status == 0 {
			status = c.Writer.Status()
		}

		if status >= 500 || len(c.Errors) > 0 {
			_ = store.Release(c.Request.Context(), redisKey)
			return
		}

		ct := cw.Header().Get("Content-Type")
		_ = store.SaveResponse(c.Request.Context(), redisKey, domain.CachedHTTPResponse{
			RequestHash: reqHash,
			StatusCode:  status,
			ContentType: ct,
			Body:        cw.body.String(),
		}, ttl)
	}
}

func hashRequest(method, path string, body []byte) string {
	var compacted bytes.Buffer
	payload := body
	if len(body) > 0 && json.Compact(&compacted, body) == nil {
		payload = compacted.Bytes()
	}

	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte("|"))
	h.Write([]byte(path))
	h.Write([]byte("|"))
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}
