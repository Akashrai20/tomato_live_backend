package orders

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/httpx"
	"tomato-live/internal/platform/db"
	"tomato-live/internal/platform/geo"
	"tomato-live/internal/platform/ids"
	"tomato-live/internal/platform/money"
)

// Order status constants.
const (
	StatusPlaced    = "PLACED"
	StatusAccepted  = "ACCEPTED"
	StatusReady     = "READY"
	StatusPickedUp  = "PICKED_UP"
	StatusDelivered = "DELIVERED"
	StatusCancelled = "CANCELLED"
)

// Payment status constants.
const (
	PaymentUnpaid       = "UNPAID"
	PaymentPaid         = "PAID"
	PaymentFailed       = "FAILED"
	PaymentRefundReview = "REFUND_REVIEW"
)

// EventNotifier is called strictly AFTER DB commit to fan out tracking events and sync Redis active order sets.
type EventNotifier interface {
	PublishOrderEvent(ctx context.Context, orderID string, eventID int64, eventType string, payload map[string]any)
	SyncRiderActiveOrder(ctx context.Context, riderID, orderID string, active bool)
	NotifyOrderReady(ctx context.Context)
}

// RiderLocationReader retrieves fresh rider coordinates for computing ETA on order reads.
type RiderLocationReader interface {
	GetFreshLocation(ctx context.Context, riderID string) (loc geo.Point, online bool, ageMs int64, version int64, err error)
}

// Service handles order creation, idempotency, state transitions, and scoped reads.
type Service struct {
	pool     *pgxpool.Pool
	cfg      config.Config
	notifier EventNotifier
	locRead  RiderLocationReader
}

// NewService constructs an orders Service.
func NewService(pool *pgxpool.Pool, cfg config.Config, notifier EventNotifier, locRead RiderLocationReader) *Service {
	return &Service{
		pool:     pool,
		cfg:      cfg,
		notifier: notifier,
		locRead:  locRead,
	}
}

// ItemInput represents a line item in create-order JSON.
type ItemInput struct {
	Name       string          `json:"name"`
	Quantity   int             `json:"quantity"`
	PriceRaw   json.RawMessage `json:"price"`
	PriceMinor int64           `json:"-"`
}

// ItemOutput represents a validated stored line item.
type ItemOutput struct {
	Name       string      `json:"name"`
	Quantity   int         `json:"quantity"`
	Price      json.Number `json:"price"`
	PriceMinor int64       `json:"-"`
}

type createOrderRequest struct {
	RestaurantID string          `json:"restaurant_id"`
	Items        []ItemInput     `json:"items"`
	TotalRaw     json.RawMessage `json:"total"`
	Currency     string          `json:"currency"`
	Dropoff      *geo.Point      `json:"dropoff"`
	DropoffLat   *float64        `json:"dropoff_lat"`
	DropoffLng   *float64        `json:"dropoff_lng"`
}

// OrderResponse is returned at the top level for create, read, and status mutations.
type OrderResponse struct {
	ID            string       `json:"id"`
	Status        string       `json:"status"`
	PaymentStatus string       `json:"payment_status"`
	Total         json.Number  `json:"total"`
	Currency      string       `json:"currency"`
	CustomerID    string       `json:"customer_id"`
	RestaurantID  string       `json:"restaurant_id"`
	RiderID       *string      `json:"rider_id"`
	Items         []ItemOutput `json:"items"`
	Pickup        geo.Point    `json:"pickup"`
	Dropoff       geo.Point    `json:"dropoff"`
	AcceptedAt    *time.Time   `json:"accepted_at,omitempty"`
	ReadyAt       *time.Time   `json:"ready_at,omitempty"`
	AssignedAt    *time.Time   `json:"assigned_at,omitempty"`
	PickedUpAt    *time.Time   `json:"picked_up_at,omitempty"`
	DeliveredAt   *time.Time   `json:"delivered_at,omitempty"`
	CancelledAt   *time.Time   `json:"cancelled_at,omitempty"`
	CancelReason  *string      `json:"cancel_reason,omitempty"`
	IsBatched     bool         `json:"is_batched"`
	StopOrder     *int         `json:"stop_order,omitempty"`
	StopsAhead    *int         `json:"stops_ahead,omitempty"`
	ETASeconds    *int         `json:"eta_seconds"`
	ETAReason     string       `json:"eta_reason,omitempty"`
	LocationStale bool         `json:"location_stale,omitempty"`
	SurgeScore    float64      `json:"surge_score"`
	DispatchGen   int64        `json:"dispatch_generation"`
	EventSeq      int64        `json:"event_seq"`
	CreatedAt     time.Time    `json:"created_at"`
	UpdatedAt     time.Time    `json:"updated_at"`
}

type statusRequest struct {
	Status string `json:"status"`
	Reason string `json:"reason"`
}

// HandleCreateOrder handles POST /api/orders.
func (s *Service) HandleCreateOrder(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || claims.Role != auth.RoleCustomer {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "only customers may create orders", nil)
		return
	}

	idemKey := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	if idemKey == "" {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrIdempotencyRequired, "Idempotency-Key header is required", nil)
		return
	}
	if len(idemKey) > 128 || hasControlChars(idemKey) {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "Idempotency-Key must be 1..128 printable characters", nil)
		return
	}

	rawBody, err := io.ReadAll(c.Request.Body)
	if err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "failed to read request body", nil)
		return
	}
	var req createOrderRequest
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()
	if err := dec.Decode(&req); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid JSON payload", nil)
		return
	}
	if err := ensureEOF(dec); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "unexpected trailing data in JSON payload", nil)
		return
	}

	req.RestaurantID = strings.TrimSpace(req.RestaurantID)
	if !ids.IsValid(req.RestaurantID) {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "valid restaurant_id is required", nil)
		return
	}

	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if currency == "" {
		currency = s.cfg.DefaultCurrency
	}
	if len(currency) != 3 {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "currency must be a 3-letter code", nil)
		return
	}

	dropoff, err := resolveDropoff(req.Dropoff, req.DropoffLat, req.DropoffLng)
	if err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, err.Error(), nil)
		return
	}

	itemsOut, itemsTotalMinor, err := parseItems(req.Items)
	if err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, err.Error(), nil)
		return
	}

	hasTotal := len(bytes.TrimSpace(req.TotalRaw)) > 0 && string(bytes.TrimSpace(req.TotalRaw)) != "null"
	var totalMinor int64
	if hasTotal {
		totalMinor, err = money.ParseMinorFromRaw(req.TotalRaw)
		if err != nil || totalMinor <= 0 {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "total must be a positive number with at most 2 decimal places", nil)
			return
		}
		if len(itemsOut) > 0 && itemsTotalMinor != totalMinor {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "total conflicts with sum of line items", map[string]any{
				"total":       money.FormatJSONNumber(totalMinor),
				"items_total": money.FormatJSONNumber(itemsTotalMinor),
			})
			return
		}
	} else {
		if len(itemsOut) == 0 || itemsTotalMinor <= 0 {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "positive total or valid line items are required", nil)
			return
		}
		totalMinor = itemsTotalMinor
	}

	reqHash := hashCreateOrder(req.RestaurantID, currency, totalMinor, itemsOut, dropoff)

	var respStatus int
	var respBody []byte
	var isConflict bool
	var notFound bool
	var createdEventID int64
	var createdOrderID string
	var createdPayload map[string]any

	err = db.WithTx(c.Request.Context(), s.pool, func(tx pgx.Tx) error {
		lockKey := claims.Subject + ":CREATE_ORDER:" + idemKey
		if _, err := tx.Exec(c.Request.Context(), `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey); err != nil {
			return err
		}

		var existingHash string
		err := tx.QueryRow(c.Request.Context(), `
			SELECT request_hash, response_status, response_body
			FROM idempotency_keys
			WHERE customer_id = $1 AND operation = 'CREATE_ORDER' AND key = $2
		`, claims.Subject, idemKey).Scan(&existingHash, &respStatus, &respBody)
		if err == nil {
			if existingHash != reqHash {
				isConflict = true
				return nil
			}
			// Exact replay of original response, even if order has since progressed.
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		var pickupLat, pickupLng float64
		var isActive bool
		err = tx.QueryRow(c.Request.Context(), `
			SELECT lat, lng, is_active FROM restaurants WHERE id = $1
		`, req.RestaurantID).Scan(&pickupLat, &pickupLng, &isActive)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !isActive) {
			notFound = true
			return nil
		}
		if err != nil {
			return err
		}

		orderID := ids.Prefixed("ord")
		surgeCell := geo.CellKey(pickupLat, pickupLng, s.cfg.SurgeCellDegrees)
		itemsJSON, err := json.Marshal(itemsOut)
		if err != nil {
			return err
		}

		var createdAt, updatedAt time.Time
		err = tx.QueryRow(c.Request.Context(), `
			INSERT INTO orders (
				id, customer_id, restaurant_id, status, payment_status, currency, total_minor, items,
				pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, surge_cell, event_seq
			)
			VALUES ($1, $2, $3, 'PLACED', 'UNPAID', $4, $5, $6, $7, $8, $9, $10, $11, 1)
			RETURNING created_at, updated_at
		`, orderID, claims.Subject, req.RestaurantID, currency, totalMinor, itemsJSON, pickupLat, pickupLng, dropoff.Lat, dropoff.Lng, surgeCell).Scan(&createdAt, &updatedAt)
		if err != nil {
			return err
		}

		if _, err := tx.Exec(c.Request.Context(), `
			INSERT INTO order_status_logs (order_id, from_status, to_status, actor_id, actor_role, dispatch_generation)
			VALUES ($1, NULL, 'PLACED', $2, $3, 0)
		`, orderID, claims.Subject, claims.Role); err != nil {
			return err
		}

		createdPayload = map[string]any{
			"order_id":       orderID,
			"status":         StatusPlaced,
			"payment_status": PaymentUnpaid,
			"eta_seconds":    nil,
			"eta_reason":     "AWAITING_RIDER",
			"seq":            1,
		}
		evBytes, _ := json.Marshal(createdPayload)
		if err := tx.QueryRow(c.Request.Context(), `
			INSERT INTO order_events (order_id, seq, event_type, payload)
			VALUES ($1, 1, 'status', $2)
			RETURNING id
		`, orderID, evBytes).Scan(&createdEventID); err != nil {
			return err
		}
		createdOrderID = orderID

		orderResp := OrderResponse{
			ID:            orderID,
			Status:        StatusPlaced,
			PaymentStatus: PaymentUnpaid,
			Total:         money.FormatJSONNumber(totalMinor),
			Currency:      currency,
			CustomerID:    claims.Subject,
			RestaurantID:  req.RestaurantID,
			RiderID:       nil,
			Items:         itemsOut,
			Pickup:        geo.Point{Lat: pickupLat, Lng: pickupLng},
			Dropoff:       dropoff,
			IsBatched:     false,
			ETASeconds:    nil,
			ETAReason:     "AWAITING_RIDER",
			SurgeScore:    1.0,
			DispatchGen:   0,
			EventSeq:      1,
			CreatedAt:     createdAt,
			UpdatedAt:     updatedAt,
		}

		respStatus = http.StatusCreated
		respBody, err = json.Marshal(orderResp)
		if err != nil {
			return err
		}

		if _, err := tx.Exec(c.Request.Context(), `
			INSERT INTO idempotency_keys (customer_id, operation, key, request_hash, response_status, response_body, order_id)
			VALUES ($1, 'CREATE_ORDER', $2, $3, $4, $5, $6)
		`, claims.Subject, idemKey, reqHash, respStatus, respBody, orderID); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to create order", nil)
		return
	}
	if isConflict {
		httpx.WriteError(c, http.StatusConflict, httpx.ErrIdempotencyConflict, "Idempotency-Key was already used with a different request payload", nil)
		return
	}
	if notFound {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "restaurant not found", nil)
		return
	}

	if createdOrderID != "" && s.notifier != nil {
		s.notifier.PublishOrderEvent(c.Request.Context(), createdOrderID, createdEventID, "status", createdPayload)
	}
	c.Data(respStatus, "application/json; charset=utf-8", respBody)
}

// HandleGetOrder handles GET /api/orders/:id.
func (s *Service) HandleGetOrder(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok {
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "authentication required", nil)
		return
	}
	orderID := strings.TrimSpace(c.Param("id"))
	if !ids.IsValid(orderID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "order not found", nil)
		return
	}

	resp, err := s.GetOrderForActor(c.Request.Context(), orderID, claims)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "order not found", nil)
			return
		}
		if errors.Is(err, ErrForbidden) {
			httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "you are not authorized to access this order", nil)
			return
		}
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to fetch order", nil)
		return
	}
	c.JSON(http.StatusOK, resp)
}

// HandleListOrders handles GET /api/orders scoped to the authenticated actor.
func (s *Service) HandleListOrders(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok {
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "authentication required", nil)
		return
	}
	var query string
	var args []any
	switch claims.Role {
	case auth.RoleCustomer:
		query = `SELECT id FROM orders WHERE customer_id = $1 ORDER BY created_at DESC LIMIT 100`
		args = []any{claims.Subject}
	case auth.RoleRestaurant:
		query = `SELECT id FROM orders WHERE restaurant_id = $1 ORDER BY created_at DESC LIMIT 100`
		args = []any{claims.RestaurantID}
	case auth.RoleRider:
		query = `SELECT id FROM orders WHERE rider_id = $1 ORDER BY created_at DESC LIMIT 100`
		args = []any{claims.RiderID}
	case auth.RoleAdmin:
		query = `SELECT id FROM orders ORDER BY created_at DESC LIMIT 100`
	default:
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "invalid role", nil)
		return
	}

	rows, err := s.pool.Query(c.Request.Context(), query, args...)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to list orders", nil)
		return
	}
	defer rows.Close()

	var orderIDs []string
	for rows.Next() {
		var oid string
		if err := rows.Scan(&oid); err == nil {
			orderIDs = append(orderIDs, oid)
		}
	}

	out := make([]OrderResponse, 0, len(orderIDs))
	for _, oid := range orderIDs {
		resp, err := s.GetOrderForActor(c.Request.Context(), oid, claims)
		if err == nil {
			out = append(out, resp)
		}
	}
	c.JSON(http.StatusOK, gin.H{"orders": out})
}

// Sentinel domain errors.
var (
	ErrNotFound          = errors.New("order not found")
	ErrForbidden         = errors.New("forbidden")
	ErrInvalidTransition = errors.New("invalid transition")
	ErrPaymentRequired   = errors.New("payment required")
)

type transitionError struct {
	status  int
	code    string
	message string
}

func (e *transitionError) Error() string { return e.message }

// HandleUpdateStatus handles POST /api/orders/:id/status.
func (s *Service) HandleUpdateStatus(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok {
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "authentication required", nil)
		return
	}
	orderID := strings.TrimSpace(c.Param("id"))
	if !ids.IsValid(orderID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "order not found", nil)
		return
	}

	var req statusRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid JSON payload", nil)
		return
	}
	target := strings.ToUpper(strings.TrimSpace(req.Status))
	switch target {
	case StatusAccepted, StatusReady, StatusPickedUp, StatusDelivered, StatusCancelled:
	default:
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "status must be one of ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED", nil)
		return
	}
	reason := strings.TrimSpace(req.Reason)
	if len(reason) > 256 {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "reason must be at most 256 characters", nil)
		return
	}

	var emittedEventID int64
	var emittedPayload map[string]any
	var releasedRiderID string
	var becameReady bool

	err := db.WithTx(c.Request.Context(), s.pool, func(tx pgx.Tx) error {
		// Global lock order step 1: lock orders row first.
		var curStatus, payStatus, customerID, restID string
		var riderID *string
		var dispatchGen int64
		var dispatchCycle int
		var eventSeq int64
		var pickupLat, pickupLng, dropoffLat, dropoffLng float64
		var surgeScore float64
		var surgeCell *string

		err := tx.QueryRow(c.Request.Context(), `
			SELECT status, payment_status, customer_id, restaurant_id, rider_id,
			       dispatch_generation, dispatch_cycle, event_seq,
			       pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
			       surge_score, surge_cell
			FROM orders
			WHERE id = $1
			FOR UPDATE
		`, orderID).Scan(
			&curStatus, &payStatus, &customerID, &restID, &riderID,
			&dispatchGen, &dispatchCycle, &eventSeq,
			&pickupLat, &pickupLng, &dropoffLat, &dropoffLng,
			&surgeScore, &surgeCell,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return &transitionError{status: http.StatusNotFound, code: httpx.ErrNotFound, message: "order not found"}
		}
		if err != nil {
			return err
		}

		// Check authorization + legal transition rules.
		if err := authorizeAndValidateTransition(claims, curStatus, target, payStatus, customerID, restID, riderID); err != nil {
			return err
		}

		newSeq := eventSeq + 1
		newGen := dispatchGen

		switch target {
		case StatusAccepted:
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE orders
				SET status = 'ACCEPTED', accepted_at = clock_timestamp(), version = version + 1, event_seq = $2, updated_at = clock_timestamp()
				WHERE id = $1
			`, orderID, newSeq); err != nil {
				return err
			}

		case StatusReady:
			newGen = dispatchGen + 1
			if surgeCell == nil || *surgeCell == "" {
				cell := geo.CellKey(pickupLat, pickupLng, s.cfg.SurgeCellDegrees)
				surgeCell = &cell
			}
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE orders
				SET status = 'READY',
				    ready_at = clock_timestamp(),
				    dispatch_generation = $2,
				    dispatch_cycle = 0,
				    dispatch_exhausted = FALSE,
				    surge_cell = $3,
				    version = version + 1,
				    event_seq = $4,
				    updated_at = clock_timestamp()
				WHERE id = $1
			`, orderID, newGen, *surgeCell, newSeq); err != nil {
				return err
			}
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO dispatch_jobs (order_id, generation, cycle, status, next_run_at, surge_score)
				VALUES ($1, $2, 0, 'SCHEDULED', clock_timestamp(), $3)
			`, orderID, newGen, surgeScore); err != nil {
				return err
			}
			outboxPayload, _ := json.Marshal(map[string]any{
				"order_id":   orderID,
				"generation": newGen,
				"cycle":      0,
				"event_type": "order.ready",
			})
			logicalKey := fmt.Sprintf("dispatch:%s:gen:%d", orderID, newGen)
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO outbox (logical_key, stream_name, event_type, aggregate_id, payload)
				VALUES ($1, $2, 'order.ready', $3, $4)
			`, logicalKey, s.cfg.StreamName, orderID, outboxPayload); err != nil {
				return err
			}
			becameReady = true

		case StatusPickedUp:
			// Verify live assignment exists.
			var activeID int64
			err := tx.QueryRow(c.Request.Context(), `
				SELECT id FROM assignments WHERE order_id = $1 AND rider_id = $2 AND released_at IS NULL
			`, orderID, *riderID).Scan(&activeID)
			if err != nil {
				return &transitionError{status: http.StatusConflict, code: httpx.ErrInvalidTransition, message: "order does not have an active assignment for this rider"}
			}
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE orders
				SET status = 'PICKED_UP', picked_up_at = clock_timestamp(), version = version + 1, event_seq = $2, updated_at = clock_timestamp()
				WHERE id = $1
			`, orderID, newSeq); err != nil {
				return err
			}

		case StatusDelivered:
			// Global lock order: orders -> dispatch_offers -> riders.
			released, err := releaseAssignmentInTx(c.Request.Context(), tx, orderID, "DELIVERED")
			if err != nil {
				return err
			}
			if released == "" {
				return &transitionError{status: http.StatusConflict, code: httpx.ErrInvalidTransition, message: "order does not have an unreleased assignment"}
			}
			releasedRiderID = released
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE orders
				SET status = 'DELIVERED', delivered_at = clock_timestamp(), version = version + 1, event_seq = $2, updated_at = clock_timestamp()
				WHERE id = $1
			`, orderID, newSeq); err != nil {
				return err
			}

		case StatusCancelled:
			newGen = dispatchGen + 1
			// Cancel any pending offers (orders -> dispatch_offers).
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE dispatch_offers
				SET status = 'CANCELLED', responded_at = clock_timestamp()
				WHERE id IN (
					SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING' ORDER BY id FOR UPDATE
				)
			`, orderID); err != nil {
				return err
			}
			// Mark open dispatch jobs cancelled.
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE dispatch_jobs
				SET status = 'CANCELLED', updated_at = clock_timestamp()
				WHERE order_id = $1 AND status IN ('SCHEDULED', 'PROCESSING', 'OFFERED', 'RETRY_WAIT')
			`, orderID); err != nil {
				return err
			}
			// Release any active assignment (guarded UPDATE RETURNING -> decrement rider load once).
			released, err := releaseAssignmentInTx(c.Request.Context(), tx, orderID, "CANCELLED")
			if err != nil {
				return err
			}
			releasedRiderID = released
			var reasonPtr *string
			if reason != "" {
				reasonPtr = &reason
			}
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE orders
				SET status = 'CANCELLED',
				    cancelled_at = clock_timestamp(),
				    cancelled_by = $2,
				    cancel_reason = $3,
				    dispatch_generation = $4,
				    version = version + 1,
				    event_seq = $5,
				    updated_at = clock_timestamp()
				WHERE id = $1
			`, orderID, claims.Subject, reasonPtr, newGen, newSeq); err != nil {
				return err
			}
		}

		var reasonPtr *string
		if reason != "" {
			reasonPtr = &reason
		}
		if _, err := tx.Exec(c.Request.Context(), `
			INSERT INTO order_status_logs (order_id, from_status, to_status, actor_id, actor_role, reason, dispatch_generation)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`, orderID, curStatus, target, claims.Subject, claims.Role, reasonPtr, newGen); err != nil {
			return err
		}

		var etaVal any
		etaReason := "AWAITING_RIDER"
		if target == StatusDelivered {
			etaVal = 0
			etaReason = "DELIVERED"
		} else if target == StatusCancelled {
			etaVal = nil
			etaReason = "ORDER_CANCELLED"
		} else if target == StatusPickedUp && riderID != nil {
			etaReason = "EN_ROUTE_DROPOFF"
		} else if riderID != nil {
			etaReason = "EN_ROUTE_PICKUP"
		}

		emittedPayload = map[string]any{
			"order_id":       orderID,
			"status":         target,
			"from_status":    curStatus,
			"payment_status": payStatus,
			"rider_id":       riderID,
			"eta_seconds":    etaVal,
			"eta_reason":     etaReason,
			"seq":            newSeq,
		}
		if reason != "" {
			emittedPayload["reason"] = reason
		}
		evType := "status"
		if target == StatusDelivered || target == StatusCancelled {
			evType = "terminal"
		}
		evBytes, _ := json.Marshal(emittedPayload)
		if err := tx.QueryRow(c.Request.Context(), `
			INSERT INTO order_events (order_id, seq, event_type, payload)
			VALUES ($1, $2, $3, $4)
			RETURNING id
		`, orderID, newSeq, evType, evBytes).Scan(&emittedEventID); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		var te *transitionError
		if errors.As(err, &te) {
			httpx.WriteError(c, te.status, te.code, te.message, nil)
			return
		}
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to update order status", nil)
		return
	}

	if s.notifier != nil {
		if releasedRiderID != "" {
			s.notifier.SyncRiderActiveOrder(c.Request.Context(), releasedRiderID, orderID, false)
		}
		evType := "status"
		if target == StatusDelivered || target == StatusCancelled {
			evType = "terminal"
		}
		s.notifier.PublishOrderEvent(c.Request.Context(), orderID, emittedEventID, evType, emittedPayload)
		if becameReady {
			s.notifier.NotifyOrderReady(c.Request.Context())
		}
	}

	resp, err := s.GetOrderForActor(c.Request.Context(), orderID, claims)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "order updated but failed to reload", nil)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func releaseAssignmentInTx(ctx context.Context, tx pgx.Tx, orderID, reason string) (string, error) {
	// Check if there is an active assignment for this order before locking rider.
	var riderID string
	err := tx.QueryRow(ctx, `
		SELECT rider_id FROM assignments WHERE order_id = $1 AND released_at IS NULL
	`, orderID).Scan(&riderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}

	// Lock rider row after orders/offers per global lock order.
	var curLoad, capacity int
	if err := tx.QueryRow(ctx, `
		SELECT current_load, capacity FROM riders WHERE id = $1 FOR UPDATE
	`, riderID).Scan(&curLoad, &capacity); err != nil {
		return "", err
	}

	// Guarded release UPDATE RETURNING ensures each assignment can only decrement load once.
	var assignID int64
	err = tx.QueryRow(ctx, `
		UPDATE assignments
		SET released_at = clock_timestamp(), release_reason = $2
		WHERE order_id = $1 AND released_at IS NULL
		RETURNING id
	`, orderID, reason).Scan(&assignID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}

	var newLoad int
	err = tx.QueryRow(ctx, `
		UPDATE riders
		SET current_load = current_load - 1, version = version + 1, updated_at = clock_timestamp()
		WHERE id = $1 AND current_load > 0
		RETURNING current_load
	`, riderID).Scan(&newLoad)
	if err != nil {
		return "", fmt.Errorf("rider load decrement invariant failed for %s: %w", riderID, err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE assignments SET load_after_release = $2 WHERE id = $1
	`, assignID, newLoad); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO rider_load_events (rider_id, order_id, event_type, delta, load_after, capacity)
		VALUES ($1, $2, 'RELEASE', -1, $3, $4)
	`, riderID, orderID, newLoad, capacity); err != nil {
		return "", err
	}
	return riderID, nil
}

func authorizeAndValidateTransition(claims *auth.Claims, cur, target, payStatus, customerID, restID string, riderID *string) error {
	if cur == StatusDelivered || cur == StatusCancelled {
		return &transitionError{
			status:  http.StatusConflict,
			code:    httpx.ErrInvalidTransition,
			message: fmt.Sprintf("order is already in terminal status %s", cur),
		}
	}
	if cur == target {
		return &transitionError{
			status:  http.StatusConflict,
			code:    httpx.ErrInvalidTransition,
			message: fmt.Sprintf("order is already in status %s", cur),
		}
	}

	isAdmin := claims.Role == auth.RoleAdmin
	switch target {
	case StatusAccepted:
		if !isAdmin && (claims.Role != auth.RoleRestaurant || claims.RestaurantID != restID) {
			return &transitionError{status: http.StatusForbidden, code: httpx.ErrForbidden, message: "only the owning restaurant can accept an order"}
		}
		if cur != StatusPlaced {
			return &transitionError{status: http.StatusConflict, code: httpx.ErrInvalidTransition, message: fmt.Sprintf("cannot transition from %s to ACCEPTED", cur)}
		}
		if payStatus != PaymentPaid {
			return &transitionError{status: http.StatusConflict, code: httpx.ErrPaymentRequired, message: "order cannot be accepted until payment succeeds"}
		}
		return nil

	case StatusReady:
		if !isAdmin && (claims.Role != auth.RoleRestaurant || claims.RestaurantID != restID) {
			return &transitionError{status: http.StatusForbidden, code: httpx.ErrForbidden, message: "only the owning restaurant can mark an order READY"}
		}
		if cur != StatusAccepted {
			return &transitionError{status: http.StatusConflict, code: httpx.ErrInvalidTransition, message: fmt.Sprintf("cannot transition from %s to READY", cur)}
		}
		return nil

	case StatusPickedUp:
		if !isAdmin && (claims.Role != auth.RoleRider || riderID == nil || claims.RiderID != *riderID) {
			return &transitionError{status: http.StatusForbidden, code: httpx.ErrForbidden, message: "only the assigned rider can mark an order PICKED_UP"}
		}
		if cur != StatusReady {
			return &transitionError{status: http.StatusConflict, code: httpx.ErrInvalidTransition, message: fmt.Sprintf("cannot transition from %s to PICKED_UP", cur)}
		}
		return nil

	case StatusDelivered:
		if !isAdmin && (claims.Role != auth.RoleRider || riderID == nil || claims.RiderID != *riderID) {
			return &transitionError{status: http.StatusForbidden, code: httpx.ErrForbidden, message: "only the assigned rider can mark an order DELIVERED"}
		}
		if cur != StatusPickedUp {
			return &transitionError{status: http.StatusConflict, code: httpx.ErrInvalidTransition, message: fmt.Sprintf("cannot transition from %s to DELIVERED", cur)}
		}
		return nil

	case StatusCancelled:
		allowedActor := isAdmin ||
			(claims.Role == auth.RoleCustomer && claims.Subject == customerID) ||
			(claims.Role == auth.RoleRestaurant && claims.RestaurantID == restID)
		if !allowedActor {
			return &transitionError{status: http.StatusForbidden, code: httpx.ErrForbidden, message: "only the customer owner, owning restaurant, or admin can cancel before pickup"}
		}
		if cur != StatusPlaced && cur != StatusAccepted && cur != StatusReady {
			return &transitionError{status: http.StatusConflict, code: httpx.ErrInvalidTransition, message: fmt.Sprintf("cannot cancel order in status %s", cur)}
		}
		return nil
	}

	return &transitionError{status: http.StatusBadRequest, code: httpx.ErrInvalidInput, message: "unsupported target status"}
}

// GetOrderForActor fetches an order and enforces actor-level read authorization.
func (s *Service) GetOrderForActor(ctx context.Context, orderID string, claims *auth.Claims) (OrderResponse, error) {
	var resp OrderResponse
	var totalMinor int64
	var itemsJSON, routeJSON []byte
	var pickupLat, pickupLng, dropoffLat, dropoffLng float64

	err := s.pool.QueryRow(ctx, `
		SELECT id, status, payment_status, currency, total_minor, customer_id, restaurant_id, rider_id,
		       items, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
		       accepted_at, ready_at, assigned_at, picked_up_at, delivered_at, cancelled_at, cancel_reason,
		       is_batched, route_plan, surge_score, dispatch_generation, event_seq, created_at, updated_at
		FROM orders
		WHERE id = $1
	`, orderID).Scan(
		&resp.ID, &resp.Status, &resp.PaymentStatus, &resp.Currency, &totalMinor, &resp.CustomerID, &resp.RestaurantID, &resp.RiderID,
		&itemsJSON, &pickupLat, &pickupLng, &dropoffLat, &dropoffLng,
		&resp.AcceptedAt, &resp.ReadyAt, &resp.AssignedAt, &resp.PickedUpAt, &resp.DeliveredAt, &resp.CancelledAt, &resp.CancelReason,
		&resp.IsBatched, &routeJSON, &resp.SurgeScore, &resp.DispatchGen, &resp.EventSeq, &resp.CreatedAt, &resp.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return OrderResponse{}, ErrNotFound
	}
	if err != nil {
		return OrderResponse{}, err
	}

	authorized := claims.Role == auth.RoleAdmin ||
		(claims.Role == auth.RoleCustomer && claims.Subject == resp.CustomerID) ||
		(claims.Role == auth.RoleRestaurant && claims.RestaurantID == resp.RestaurantID) ||
		(claims.Role == auth.RoleRider && resp.RiderID != nil && claims.RiderID == *resp.RiderID)
	if !authorized {
		return OrderResponse{}, ErrForbidden
	}

	resp.Total = money.FormatJSONNumber(totalMinor)
	resp.Pickup = geo.Point{Lat: pickupLat, Lng: pickupLng}
	resp.Dropoff = geo.Point{Lat: dropoffLat, Lng: dropoffLng}
	if err := json.Unmarshal(itemsJSON, &resp.Items); err != nil || resp.Items == nil {
		resp.Items = []ItemOutput{}
	}

	eta, reason, stale, stopOrder, stopsAhead := s.ComputeETA(ctx, resp.ID, resp.Status, resp.RiderID, resp.Pickup, resp.Dropoff, routeJSON)
	resp.ETASeconds = eta
	resp.ETAReason = reason
	resp.LocationStale = stale
	resp.StopOrder = stopOrder
	resp.StopsAhead = stopsAhead
	return resp, nil
}

// ComputeETA computes a live, privacy-safe ETA for an order using fresh rider GPS and any active batch route.
func (s *Service) ComputeETA(
	ctx context.Context,
	orderID, status string,
	riderID *string,
	pickup, dropoff geo.Point,
	routeJSON []byte,
) (eta *int, reason string, stale bool, stopOrder *int, stopsAhead *int) {
	switch status {
	case StatusDelivered:
		z := 0
		return &z, "DELIVERED", false, nil, nil
	case StatusCancelled:
		return nil, "ORDER_CANCELLED", false, nil, nil
	}
	if riderID == nil || *riderID == "" {
		return nil, "AWAITING_RIDER", false, nil, nil
	}
	if s.locRead == nil {
		return nil, "LOCATION_UNAVAILABLE", true, nil, nil
	}
	loc, online, _, _, err := s.locRead.GetFreshLocation(ctx, *riderID)
	if err != nil || !online {
		return nil, "RIDER_LOCATION_STALE", true, nil, nil
	}

	if len(routeJSON) > 0 {
		var stops []geo.RouteStop
		if err := json.Unmarshal(routeJSON, &stops); err == nil && len(stops) > 0 {
			activeStatuses := s.loadActiveStatuses(ctx, stops)
			remaining := geo.FilterRemainingStops(stops, activeStatuses)
			if distKm, pos, ahead, ok := geo.RemainingDistanceForOrder(loc, remaining, orderID); ok {
				sec := geo.EstimateETASeconds(distKm, s.cfg.RoadFactor, s.cfg.CitySpeedKmh)
				p := pos
				a := ahead
				return &sec, "BATCHED_ROUTE", false, &p, &a
			}
		}
	}

	var distKm float64
	if status == StatusPickedUp {
		distKm = geo.HaversineKm(loc, dropoff)
		sec := geo.EstimateETASeconds(distKm, s.cfg.RoadFactor, s.cfg.CitySpeedKmh)
		return &sec, "EN_ROUTE_DROPOFF", false, nil, nil
	}
	distKm = geo.HaversineKm(loc, pickup) + geo.HaversineKm(pickup, dropoff)
	sec := geo.EstimateETASeconds(distKm, s.cfg.RoadFactor, s.cfg.CitySpeedKmh)
	return &sec, "EN_ROUTE_PICKUP", false, nil, nil
}

func (s *Service) loadActiveStatuses(ctx context.Context, stops []geo.RouteStop) map[string]string {
	seen := make(map[string]struct{}, len(stops))
	idsList := make([]string, 0, len(stops))
	for _, st := range stops {
		if _, ok := seen[st.OrderID]; !ok {
			seen[st.OrderID] = struct{}{}
			idsList = append(idsList, st.OrderID)
		}
	}
	out := make(map[string]string, len(idsList))
	if len(idsList) == 0 {
		return out
	}
	rows, err := s.pool.Query(ctx, `SELECT id, status FROM orders WHERE id = ANY($1)`, idsList)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var oid, st string
		if err := rows.Scan(&oid, &st); err == nil {
			out[oid] = st
		}
	}
	return out
}

func resolveDropoff(nested *geo.Point, flatLat, flatLng *float64) (geo.Point, error) {
	hasNested := nested != nil
	hasFlat := flatLat != nil || flatLng != nil
	if hasFlat && (flatLat == nil || flatLng == nil) {
		return geo.Point{}, errors.New("both dropoff_lat and dropoff_lng must be provided together")
	}
	if !hasNested && !hasFlat {
		return geo.Point{}, errors.New("dropoff coordinate is required (nested dropoff or dropoff_lat/dropoff_lng)")
	}
	if hasNested && hasFlat {
		if nested.Lat != *flatLat || nested.Lng != *flatLng {
			return geo.Point{}, errors.New("ambiguous coordinates: nested dropoff conflicts with dropoff_lat/dropoff_lng")
		}
	}
	var pt geo.Point
	if hasNested {
		pt = *nested
	} else {
		pt = geo.Point{Lat: *flatLat, Lng: *flatLng}
	}
	if err := geo.ValidateCoord(pt.Lat, pt.Lng); err != nil {
		return geo.Point{}, fmt.Errorf("invalid dropoff coordinate: %w", err)
	}
	return pt, nil
}

func parseItems(inputs []ItemInput) ([]ItemOutput, int64, error) {
	if len(inputs) > 100 {
		return nil, 0, errors.New("too many line items (max 100)")
	}
	out := make([]ItemOutput, 0, len(inputs))
	var sum int64
	for i, it := range inputs {
		name := strings.TrimSpace(it.Name)
		if name == "" || len(name) > 200 {
			return nil, 0, fmt.Errorf("items[%d].name is required (max 200 chars)", i)
		}
		if it.Quantity < 1 || it.Quantity > 1000 {
			return nil, 0, fmt.Errorf("items[%d].quantity must be between 1 and 1000", i)
		}
		priceMinor, err := money.ParseMinorFromRaw(it.PriceRaw)
		if err != nil || priceMinor <= 0 {
			return nil, 0, fmt.Errorf("items[%d].price must be a positive number with at most 2 decimal places", i)
		}
		line := priceMinor * int64(it.Quantity)
		sum += line
		out = append(out, ItemOutput{
			Name:       name,
			Quantity:   it.Quantity,
			Price:      money.FormatJSONNumber(priceMinor),
			PriceMinor: priceMinor,
		})
	}
	return out, sum, nil
}

func hashCreateOrder(restID, currency string, totalMinor int64, items []ItemOutput, dropoff geo.Point) string {
	type canonItem struct {
		Name       string `json:"name"`
		Quantity   int    `json:"quantity"`
		PriceMinor int64  `json:"price_minor"`
	}
	ci := make([]canonItem, len(items))
	for i, it := range items {
		ci[i] = canonItem{Name: it.Name, Quantity: it.Quantity, PriceMinor: it.PriceMinor}
	}
	canon := struct {
		RestaurantID string      `json:"restaurant_id"`
		Currency     string      `json:"currency"`
		TotalMinor   int64       `json:"total_minor"`
		Items        []canonItem `json:"items"`
		DropoffLat   float64     `json:"dropoff_lat"`
		DropoffLng   float64     `json:"dropoff_lng"`
	}{
		RestaurantID: restID,
		Currency:     currency,
		TotalMinor:   totalMinor,
		Items:        ci,
		DropoffLat:   dropoff.Lat,
		DropoffLng:   dropoff.Lng,
	}
	b, _ := json.Marshal(canon)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func ensureEOF(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("trailing content")
	}
	return nil
}

func hasControlChars(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}
