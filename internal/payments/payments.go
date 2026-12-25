package payments

import (
	"bytes"
	"crypto/hmac"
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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/httpx"
	"tomato-live/internal/orders"
	"tomato-live/internal/platform/db"
	"tomato-live/internal/platform/ids"
	"tomato-live/internal/platform/metrics"
	"tomato-live/internal/platform/money"
)

// Service verifies signed payment webhooks and applies payment state idempotently.
type Service struct {
	pool         *pgxpool.Pool
	secret       []byte
	tolerance    time.Duration
	replayStatus int
	notifier     orders.EventNotifier
	metrics      *metrics.Registry
	nowFn        func() time.Time
}

// NewService constructs a payments Service.
func NewService(pool *pgxpool.Pool, secret string, tolerance time.Duration, replayStatus int, notifier orders.EventNotifier, m *metrics.Registry) *Service {
	return &Service{
		pool:         pool,
		secret:       []byte(secret),
		tolerance:    tolerance,
		replayStatus: replayStatus,
		notifier:     notifier,
		metrics:      m,
		nowFn:        time.Now,
	}
}

type webhookEvent struct {
	ID   string          `json:"id"`
	Type string          `json:"type"`
	Data webhookDataBody `json:"data"`
}

type webhookDataBody struct {
	OrderID string          `json:"order_id"`
	Amount  json.RawMessage `json:"amount"`
}

// ComputeSignature computes the exact X-Signature value: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw>")>.
func ComputeSignature(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(strconv.FormatInt(ts, 10)))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

// VerifySignature strictly validates the X-Signature header against rawBody bytes using hmac.Equal.
func VerifySignature(header string, secret []byte, rawBody []byte, now time.Time, tolerance time.Duration) error {
	header = strings.TrimSpace(header)
	if header == "" {
		return errors.New("missing X-Signature header")
	}
	parts := strings.Split(header, ",")
	var tsStr, v1Str string
	seenT, seenV1 := false, false
	for _, p := range parts {
		kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
		if len(kv) != 2 {
			return errors.New("malformed X-Signature component")
		}
		k := strings.TrimSpace(kv[0])
		v := strings.TrimSpace(kv[1])
		switch k {
		case "t":
			if seenT {
				return errors.New("duplicate timestamp in X-Signature")
			}
			tsStr = v
			seenT = true
		case "v1":
			if seenV1 {
				return errors.New("duplicate v1 signature in X-Signature")
			}
			v1Str = v
			seenV1 = true
		default:
			return errors.New("unsupported X-Signature parameter")
		}
	}
	if !seenT || !seenV1 || tsStr == "" || v1Str == "" {
		return errors.New("X-Signature must contain t and v1")
	}
	if strings.HasPrefix(tsStr, "+") || strings.HasPrefix(tsStr, "-") {
		return errors.New("invalid timestamp format")
	}
	ts, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil || ts <= 0 {
		return errors.New("invalid timestamp value")
	}
	if len(v1Str) != 64 {
		return errors.New("invalid v1 signature length")
	}
	sigBytes, err := hex.DecodeString(v1Str)
	if err != nil {
		return errors.New("invalid v1 signature hex")
	}

	diff := now.UTC().Sub(time.Unix(ts, 0).UTC())
	if diff < 0 {
		diff = -diff
	}
	if tolerance > 0 && diff > tolerance {
		return errors.New("webhook timestamp outside allowed tolerance")
	}

	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(tsStr))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(rawBody)
	expected := mac.Sum(nil)

	if !hmac.Equal(expected, sigBytes) {
		return errors.New("webhook signature mismatch")
	}
	return nil
}

// HandleWebhook handles POST /api/payments/webhook.
func (s *Service) HandleWebhook(c *gin.Context) {
	// Read raw unmodified bytes (max 1 MiB).
	limited := io.LimitReader(c.Request.Body, httpx.MaxBodyBytes+1)
	rawBody, err := io.ReadAll(limited)
	if err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "failed to read webhook body", nil)
		return
	}
	if len(rawBody) > httpx.MaxBodyBytes {
		httpx.WriteError(c, http.StatusRequestEntityTooLarge, httpx.ErrPayloadTooLarge, "webhook payload exceeds 1 MiB", nil)
		return
	}

	// Verify HMAC signature strictly BEFORE unmarshalling JSON.
	sigHeader := c.GetHeader("X-Signature")
	if err := VerifySignature(sigHeader, s.secret, rawBody, s.nowFn(), s.tolerance); err != nil {
		if s.metrics != nil {
			s.metrics.WebhookForged.Add(1)
		}
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrInvalidSignature, err.Error(), nil)
		return
	}

	var ev webhookEvent
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()
	if err := dec.Decode(&ev); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid webhook JSON payload", nil)
		return
	}
	ev.ID = strings.TrimSpace(ev.ID)
	ev.Type = strings.TrimSpace(ev.Type)
	ev.Data.OrderID = strings.TrimSpace(ev.Data.OrderID)
	if ev.ID == "" || len(ev.ID) > 128 {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "webhook event id is required (max 128 chars)", nil)
		return
	}
	if ev.Type != "payment.succeeded" && ev.Type != "payment.failed" {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "unsupported webhook event type", map[string]any{"type": ev.Type})
		return
	}
	if !ids.IsValid(ev.Data.OrderID) {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "valid data.order_id is required", nil)
		return
	}
	amountMinor, err := money.ParseMinorFromRaw(ev.Data.Amount)
	if err != nil || amountMinor <= 0 {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "data.amount must be a positive number with at most 2 decimal places", nil)
		return
	}

	rawHashBytes := sha256.Sum256(rawBody)
	rawHash := hex.EncodeToString(rawHashBytes[:])

	var (
		outcome        string
		isReplay       bool
		orderNotFound  bool
		amountMismatch bool
		alreadyPaid    bool
		finalPayStatus string
		orderStatus    string
		emittedEventID int64
		emittedPayload map[string]any
	)

	err = db.WithTx(c.Request.Context(), s.pool, func(tx pgx.Tx) error {
		// Serialize concurrent webhooks for the same order using the order row lock.
		var totalMinor int64
		var eventSeq int64
		err := tx.QueryRow(c.Request.Context(), `
			SELECT status, payment_status, total_minor, event_seq
			FROM orders
			WHERE id = $1
			FOR UPDATE
		`, ev.Data.OrderID).Scan(&orderStatus, &finalPayStatus, &totalMinor, &eventSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			orderNotFound = true
			return nil
		}
		if err != nil {
			return err
		}

		// Idempotency check on provider_event_id under unique constraint.
		var insertedID int64
		err = tx.QueryRow(c.Request.Context(), `
			INSERT INTO payment_events (provider_event_id, order_id, event_type, amount_minor, outcome, raw_sha256)
			VALUES ($1, $2, $3, $4, 'IGNORED', $5)
			ON CONFLICT (provider_event_id) DO NOTHING
			RETURNING id
		`, ev.ID, ev.Data.OrderID, ev.Type, amountMinor, rawHash).Scan(&insertedID)
		if errors.Is(err, pgx.ErrNoRows) {
			isReplay = true
			return nil
		}
		if err != nil {
			return err
		}

		if amountMinor != totalMinor {
			amountMismatch = true
			outcome = "REJECTED"
			detailsBytes, _ := json.Marshal(map[string]any{"expected_minor": totalMinor, "received_minor": amountMinor})
			_, err = tx.Exec(c.Request.Context(), `
				UPDATE payment_events SET outcome = 'REJECTED', details = $2 WHERE id = $1
			`, insertedID, detailsBytes)
			return err
		}

		switch ev.Type {
		case "payment.succeeded":
			if finalPayStatus == orders.PaymentPaid || finalPayStatus == orders.PaymentRefundReview {
				alreadyPaid = true
				outcome = "IGNORED"
				detailsBytes, _ := json.Marshal(map[string]any{"reason": "DUPLICATE_CAPTURE_PREVENTED"})
				_, err = tx.Exec(c.Request.Context(), `
					UPDATE payment_events SET outcome = 'IGNORED', details = $2 WHERE id = $1
				`, insertedID, detailsBytes)
				return err
			}
			if orderStatus == orders.StatusCancelled {
				// Cancellation raced payment capture: preserve CANCELLED and flag for refund review.
				finalPayStatus = orders.PaymentRefundReview
				outcome = "REFUND_REVIEW"
			} else {
				finalPayStatus = orders.PaymentPaid
				outcome = "CAPTURED"
			}

		case "payment.failed":
			if finalPayStatus == orders.PaymentPaid || finalPayStatus == orders.PaymentRefundReview {
				// Delayed failure MUST NOT downgrade a confirmed payment capture.
				outcome = "IGNORED"
				detailsBytes, _ := json.Marshal(map[string]any{"reason": "DELAYED_FAILURE_IGNORED"})
				_, err = tx.Exec(c.Request.Context(), `
					UPDATE payment_events SET outcome = 'IGNORED', details = $2 WHERE id = $1
				`, insertedID, detailsBytes)
				return err
			}
			finalPayStatus = orders.PaymentFailed
			outcome = "FAILED"
		}

		if _, err := tx.Exec(c.Request.Context(), `
			UPDATE payment_events SET outcome = $2 WHERE id = $1
		`, insertedID, outcome); err != nil {
			return err
		}

		newSeq := eventSeq + 1
		if _, err := tx.Exec(c.Request.Context(), `
			UPDATE orders
			SET payment_status = $2, version = version + 1, event_seq = $3, updated_at = clock_timestamp()
			WHERE id = $1
		`, ev.Data.OrderID, finalPayStatus, newSeq); err != nil {
			return err
		}

		emittedPayload = map[string]any{
			"order_id":       ev.Data.OrderID,
			"status":         orderStatus,
			"payment_status": finalPayStatus,
			"event_type":     ev.Type,
			"seq":            newSeq,
		}
		evBytes, _ := json.Marshal(emittedPayload)
		if err := tx.QueryRow(c.Request.Context(), `
			INSERT INTO order_events (order_id, seq, event_type, payload)
			VALUES ($1, $2, 'payment', $3)
			RETURNING id
		`, ev.Data.OrderID, newSeq, evBytes).Scan(&emittedEventID); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to process payment webhook", nil)
		return
	}

	if orderNotFound {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "order referenced by payment webhook not found", nil)
		return
	}
	if isReplay {
		if s.metrics != nil {
			s.metrics.WebhookReplays.Add(1)
		}
		if s.replayStatus == http.StatusOK {
			c.JSON(http.StatusOK, gin.H{
				"status":   "duplicate_ignored",
				"event_id": ev.ID,
				"order_id": ev.Data.OrderID,
			})
			return
		}
		httpx.WriteError(c, http.StatusConflict, httpx.ErrWebhookReplay, "webhook event has already been processed", map[string]any{"event_id": ev.ID})
		return
	}
	if amountMismatch {
		httpx.WriteError(c, http.StatusConflict, httpx.ErrPaymentAmountMismatch, "webhook amount does not match order total", nil)
		return
	}
	if alreadyPaid {
		if s.metrics != nil {
			s.metrics.WebhookReplays.Add(1)
		}
		httpx.WriteError(c, http.StatusConflict, httpx.ErrPaymentAlreadyPaid, "payment for this order has already been captured", map[string]any{"order_id": ev.Data.OrderID})
		return
	}

	if s.metrics != nil {
		s.metrics.WebhookVerified.Add(1)
	}
	if s.notifier != nil && emittedEventID > 0 {
		s.notifier.PublishOrderEvent(c.Request.Context(), ev.Data.OrderID, emittedEventID, "payment", emittedPayload)
	}

	c.JSON(http.StatusOK, gin.H{
		"status":         "processed",
		"outcome":        outcome,
		"event_id":       ev.ID,
		"order_id":       ev.Data.OrderID,
		"payment_status": finalPayStatus,
		"order_status":   orderStatus,
	})
}
