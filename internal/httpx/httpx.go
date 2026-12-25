package httpx

import (
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/platform/ids"
	"tomato-live/internal/platform/metrics"
	"tomato-live/internal/platform/redisx"
)

const (
	MaxBodyBytes = 1 << 20 // 1 MiB

	CtxRequestIDKey = "request_id"
	CtxActorIDKey   = "actor_id"
	CtxActorRoleKey = "actor_role"
)

// Error codes used across the API.
const (
	ErrInvalidInput          = "INVALID_INPUT"
	ErrUnauthorized          = "UNAUTHORIZED"
	ErrInvalidSignature      = "INVALID_SIGNATURE"
	ErrForbidden             = "FORBIDDEN"
	ErrNotFound              = "NOT_FOUND"
	ErrMethodNotAllowed      = "METHOD_NOT_ALLOWED"
	ErrInvalidTransition     = "INVALID_TRANSITION"
	ErrPaymentRequired       = "PAYMENT_REQUIRED"
	ErrPaymentAlreadyPaid    = "PAYMENT_ALREADY_CAPTURED"
	ErrPaymentAmountMismatch = "PAYMENT_AMOUNT_MISMATCH"
	ErrWebhookReplay         = "WEBHOOK_REPLAY"
	ErrIdempotencyRequired   = "IDEMPOTENCY_KEY_REQUIRED"
	ErrIdempotencyConflict   = "IDEMPOTENCY_CONFLICT"
	ErrOfferExpired          = "OFFER_EXPIRED"
	ErrOrderAlreadyAssigned  = "ORDER_ALREADY_ASSIGNED"
	ErrRiderAtCapacity       = "RIDER_AT_CAPACITY"
	ErrRiderOffline          = "RIDER_OFFLINE"
	ErrBatchIncompatible     = "BATCH_INCOMPATIBLE"
	ErrConflict              = "CONFLICT"
	ErrRateLimited           = "RATE_LIMITED"
	ErrPayloadTooLarge       = "PAYLOAD_TOO_LARGE"
	ErrServiceUnavailable    = "SERVICE_UNAVAILABLE"
	ErrInternal              = "INTERNAL_ERROR"
)

// APIErrorEnvelope is the single consistent error format returned by all endpoints.
type APIErrorEnvelope struct {
	Error APIError `json:"error"`
}

// APIError represents the structured error payload.
type APIError struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details"`
}

// WriteError writes a standardized JSON error response and aborts the Gin context.
func WriteError(c *gin.Context, status int, code, message string, details map[string]any) {
	if details == nil {
		details = map[string]any{}
	}
	c.AbortWithStatusJSON(status, APIErrorEnvelope{
		Error: APIError{
			Code:    code,
			Message: message,
			Details: details,
		},
	})
}

// RequestIDMiddleware attaches or preserves an X-Request-ID header.
func RequestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := strings.TrimSpace(c.GetHeader("X-Request-ID"))
		if reqID == "" || len(reqID) > 128 {
			reqID = ids.New()
		}
		c.Set(CtxRequestIDKey, reqID)
		c.Writer.Header().Set("X-Request-ID", reqID)
		c.Next()
	}
}

// SecurityHeadersMiddleware sets basic API hardening headers.
func SecurityHeadersMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Writer.Header().Set("X-Content-Type-Options", "nosniff")
		c.Writer.Header().Set("X-Frame-Options", "DENY")
		c.Writer.Header().Set("Referrer-Policy", "no-referrer")
		c.Next()
	}
}

// BodyLimitMiddleware caps incoming request bodies to maxBytes.
func BodyLimitMiddleware(maxBytes int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.ContentLength > maxBytes {
			WriteError(c, http.StatusRequestEntityTooLarge, ErrPayloadTooLarge, "request body exceeds maximum allowed size", map[string]any{"max_bytes": maxBytes})
			return
		}
		if c.Request.Body != nil {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBytes)
		}
		c.Next()
	}
}

// RecoveryMiddleware catches panics and returns the consistent JSON 500 error envelope.
func RecoveryMiddleware(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Error("http panic recovered",
					"request_id", c.GetString(CtxRequestIDKey),
					"method", c.Request.Method,
					"path", c.FullPath(),
					"panic", fmt.Sprint(rec),
					"stack", string(debug.Stack()),
				)
				WriteError(c, http.StatusInternalServerError, ErrInternal, "internal server error", nil)
			}
		}()
		c.Next()
	}
}

// AccessLogMiddleware emits structured request logs without secrets, bodies, or raw coordinates.
func AccessLogMiddleware(log *slog.Logger, m *metrics.Registry) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		status := c.Writer.Status()
		if m != nil {
			m.HTTPRequests.Add(1)
			if status >= 500 {
				m.HTTPErrors.Add(1)
			}
		}
		path := c.FullPath()
		if path == "" {
			path = c.Request.URL.Path
		}
		log.Info("http_request",
			"request_id", c.GetString(CtxRequestIDKey),
			"method", c.Request.Method,
			"route", path,
			"status", status,
			"latency_ms", float64(time.Since(start).Microseconds())/1000.0,
			"actor_id", c.GetString(CtxActorIDKey),
			"actor_role", c.GetString(CtxActorRoleKey),
		)
	}
}

// RateLimiter applies an atomic Redis token bucket keyed by actor+bucket or client IP+bucket.
type RateLimiter struct {
	rdb      *redis.Client
	enabled  bool
	failMode string
	log      *slog.Logger
	metrics  *metrics.Registry
}

// NewRateLimiter creates a RateLimiter instance.
func NewRateLimiter(rdb *redis.Client, enabled bool, failMode string, log *slog.Logger, m *metrics.Registry) *RateLimiter {
	return &RateLimiter{
		rdb:      rdb,
		enabled:  enabled,
		failMode: failMode,
		log:      log,
		metrics:  m,
	}
}

// Limit returns Gin middleware enforcing limitPerMin requests per minute (with burst = max(5, limitPerMin/6) capped sensibly).
func (rl *RateLimiter) Limit(bucket string, limitPerMin int, burst int) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !rl.enabled || limitPerMin <= 0 {
			c.Next()
			return
		}
		if burst < 1 {
			burst = limitPerMin
		}
		subject := c.GetString(CtxActorIDKey)
		if subject == "" {
			subject = "ip:" + c.ClientIP()
		} else {
			subject = "actor:" + subject
		}
		key := fmt.Sprintf("rl:%s:%s", bucket, subject)
		refillPerMs := float64(limitPerMin) / 60000.0
		ttlSec := 120

		res, err := redisx.TokenBucketScript.Run(c.Request.Context(), rl.rdb, []string{key}, burst, refillPerMs, 1, ttlSec).Int64Slice()
		if err != nil {
			if rl.metrics != nil {
				rl.metrics.RateLimitErrors.Add(1)
			}
			rl.log.Warn("rate limiter redis error", "bucket", bucket, "fail_mode", rl.failMode, "err", err)
			if rl.failMode == "fail_closed" {
				WriteError(c, http.StatusServiceUnavailable, ErrServiceUnavailable, "rate limit backend unavailable", nil)
				return
			}
			c.Next()
			return
		}
		if len(res) < 3 {
			c.Next()
			return
		}
		allowed := res[0] == 1
		remaining := res[1]
		retryAfterMs := res[2]
		c.Writer.Header().Set("X-RateLimit-Limit", strconv.Itoa(limitPerMin))
		c.Writer.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))
		if !allowed {
			if rl.metrics != nil {
				rl.metrics.RateLimitRejected.Add(1)
			}
			retrySec := int(math.Ceil(float64(retryAfterMs) / 1000.0))
			if retrySec < 1 {
				retrySec = 1
			}
			c.Writer.Header().Set("Retry-After", strconv.Itoa(retrySec))
			WriteError(c, http.StatusTooManyRequests, ErrRateLimited, "rate limit exceeded; retry after indicated delay", map[string]any{
				"bucket":              bucket,
				"retry_after_seconds": retrySec,
			})
			return
		}
		c.Next()
	}
}
