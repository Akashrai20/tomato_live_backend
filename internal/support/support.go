package support

import (
	"bytes"
	"context"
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
	"tomato-live/internal/orders"
	"tomato-live/internal/platform/geo"
	"tomato-live/internal/platform/ids"
	"tomato-live/internal/riders"
)

// Delay reason codes for grounded ops classification.
const (
	ReasonOrderDelivered  = "ORDER_DELIVERED"
	ReasonOrderCancelled  = "ORDER_CANCELLED"
	ReasonRefundReview    = "REFUND_REVIEW"
	ReasonPaymentFailed   = "PAYMENT_FAILED"
	ReasonPaymentPending  = "PAYMENT_PENDING"
	ReasonPrepDelayed     = "PREP_DELAYED"
	ReasonRiderOffline    = "RIDER_OFFLINE"
	ReasonRiderStationary = "RIDER_STATIONARY"
	ReasonDispatchTimeout = "DISPATCH_TIMEOUTS"
	ReasonNoSupply        = "DISPATCH_NO_SUPPLY"
	ReasonOnTrack         = "ON_TRACK"
	ReasonUnknown         = "UNKNOWN"
)

// Service implements authorized, grounded tool-calling AI support (M7).
type Service struct {
	pool       *pgxpool.Pool
	cfg        config.Config
	orderSvc   *orders.Service
	riderSvc   *riders.Service
	httpClient *http.Client
}

// NewService constructs a support Service.
func NewService(pool *pgxpool.Pool, cfg config.Config, orderSvc *orders.Service, riderSvc *riders.Service) *Service {
	timeout := cfg.LLMTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &Service{
		pool:       pool,
		cfg:        cfg,
		orderSvc:   orderSvc,
		riderSvc:   riderSvc,
		httpClient: &http.Client{Timeout: timeout},
	}
}

type askRequest struct {
	OrderID  string `json:"order_id"`
	Question string `json:"question"`
}

// ToolTraceEntry captures a verified read-only tool invocation performed on the server.
type ToolTraceEntry struct {
	Tool   string         `json:"tool"`
	Result map[string]any `json:"result"`
}

// OrderStatusData represents verified output of get_order_status.
type OrderStatusData struct {
	OrderID       string     `json:"order_id"`
	Status        string     `json:"status"`
	PaymentStatus string     `json:"payment_status"`
	RiderID       *string    `json:"rider_id"`
	CreatedAt     time.Time  `json:"created_at"`
	AcceptedAt    *time.Time `json:"accepted_at,omitempty"`
	ReadyAt       *time.Time `json:"ready_at,omitempty"`
	AssignedAt    *time.Time `json:"assigned_at,omitempty"`
	PickedUpAt    *time.Time `json:"picked_up_at,omitempty"`
	DeliveredAt   *time.Time `json:"delivered_at,omitempty"`
	CancelledAt   *time.Time `json:"cancelled_at,omitempty"`
	IsBatched     bool       `json:"is_batched"`
	Pickup        geo.Point  `json:"-"`
	Dropoff       geo.Point  `json:"-"`
	RouteJSON     []byte     `json:"-"`
	CustomerID    string     `json:"-"`
}

// DispatchSummaryData represents verified output of get_dispatch_summary.
type DispatchSummaryData struct {
	ActiveOfferCount     int        `json:"active_offer_count"`
	HasActiveAssignment  bool       `json:"has_active_assignment"`
	TimeoutCount         int        `json:"timeout_count"`
	RejectedCount        int        `json:"rejected_count"`
	LastSearchCompleted  bool       `json:"last_search_completed"`
	LastSearchAt         *time.Time `json:"last_search_at,omitempty"`
	LastSearchReason     *string    `json:"last_search_reason,omitempty"`
	LastSearchCandidates *int       `json:"last_search_candidates,omitempty"`
	DispatchExhausted    bool       `json:"dispatch_exhausted"`
}

// RiderProgressData represents verified output of get_rider_progress.
type RiderProgressData struct {
	Assigned          bool    `json:"assigned"`
	Online            bool    `json:"online"`
	LocationAvailable bool    `json:"location_available"`
	LocationAgeMs     int64   `json:"location_age_ms"`
	SamplesCount      int     `json:"samples_count"`
	HistorySpanSec    int64   `json:"history_span_seconds"`
	MovedMeters       float64 `json:"moved_meters"`
	IsStationary      bool    `json:"is_stationary"`
	ETASeconds        *int    `json:"eta_seconds"`
	ETAReason         string  `json:"eta_reason"`
}

// DelayClassification represents verified output of classify_delay.
type DelayClassification struct {
	Reason   string         `json:"reason"`
	Evidence map[string]any `json:"evidence"`
	AsOf     time.Time      `json:"as_of"`
}

// HandleAsk handles POST /api/support/ask.
func (s *Service) HandleAsk(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok {
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "authentication required", nil)
		return
	}
	var req askRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid JSON payload", nil)
		return
	}
	req.OrderID = strings.TrimSpace(req.OrderID)
	req.Question = strings.TrimSpace(req.Question)
	if !ids.IsValid(req.OrderID) {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "valid order_id is required", nil)
		return
	}
	if req.Question == "" || len(req.Question) > 1000 {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "question is required (max 1000 chars)", nil)
		return
	}

	// Strictly authorize the requested order BEFORE calling any tool or model.
	statusData, err := s.toolGetOrderStatus(c.Request.Context(), req.OrderID)
	if errors.Is(err, pgx.ErrNoRows) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "order not found", nil)
		return
	}
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load order data", nil)
		return
	}
	if claims.Role != auth.RoleAdmin && (claims.Role != auth.RoleCustomer || claims.Subject != statusData.CustomerID) {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "you are not authorized to ask support about this order", nil)
		return
	}

	// Bound read-only tool runner locked strictly to req.OrderID on the server.
	boundTools := &orderToolRunner{
		svc:        s,
		ctx:        c.Request.Context(),
		orderID:    req.OrderID,
		statusData: statusData,
	}

	asOf := time.Now().UTC()
	mode := "deterministic_fallback"
	modelProvider := "none"
	sanitized := false
	intent := detectIntent(req.Question)
	var toolTrace []ToolTraceEntry

	// Try configured real LLM tool-calling adapter when available.
	if s.cfg.LLMProvider != "none" && s.cfg.LLMProvider != "" && s.cfg.LLMAPIURL != "" && s.cfg.LLMModel != "" {
		llmIntent, trace, err := s.runOpenAICompatToolLoop(c.Request.Context(), req.Question, boundTools)
		if err == nil {
			mode = "llm"
			modelProvider = s.cfg.LLMProvider
			toolTrace = trace
			if llmIntent.claimedStatus != "" && !strings.EqualFold(llmIntent.claimedStatus, statusData.Status) {
				sanitized = true
			}
			if llmIntent.intent == "delay" || llmIntent.intent == "status" {
				intent = llmIntent.intent
			}
		} else {
			// Safe fallback on timeout, error, or invalid model output.
			sanitized = true
			toolTrace = nil
		}
	}

	// Ensure all authoritative tools have been executed for grounding.
	st := boundTools.getOrderStatus()
	ds := boundTools.getDispatchSummary()
	rp := boundTools.getRiderProgress()
	dc := boundTools.classifyDelay(asOf)

	if len(toolTrace) == 0 {
		toolTrace = boundTools.trace
	}

	// Always render authoritative factual response text from verified server-side tool results
	// so neither hallucinations nor prompt injection can invent a status, ETA, or blame.
	answer := renderGroundedAnswer(intent, st, ds, rp, dc)

	c.JSON(http.StatusOK, gin.H{
		"answer":                 answer,
		"order_id":               st.OrderID,
		"status":                 st.Status,
		"payment_status":         st.PaymentStatus,
		"delay_reason":           dc.Reason,
		"eta_seconds":            rp.ETASeconds,
		"eta_reason":             rp.ETAReason,
		"as_of":                  asOf,
		"mode":                   mode,
		"model_provider":         modelProvider,
		"model_output_sanitized": sanitized,
		"evidence":               dc.Evidence,
		"tool_trace":             toolTrace,
	})
}

// HandleAdminDelaySummary handles GET /api/admin/support/delay-summary (restricted ops breakdown).
func (s *Service) HandleAdminDelaySummary(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || claims.Role != auth.RoleAdmin {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "admin access required", nil)
		return
	}
	rows, err := s.pool.Query(c.Request.Context(), `
		SELECT id FROM orders ORDER BY updated_at DESC LIMIT 500
	`)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load orders", nil)
		return
	}
	var orderIDs []string
	for rows.Next() {
		var oid string
		if err := rows.Scan(&oid); err == nil {
			orderIDs = append(orderIDs, oid)
		}
	}
	rows.Close()

	now := time.Now().UTC()
	counts := map[string]int{}
	for _, oid := range orderIDs {
		st, err := s.toolGetOrderStatus(c.Request.Context(), oid)
		if err != nil {
			continue
		}
		ds, _ := s.toolGetDispatchSummary(c.Request.Context(), oid)
		rp := s.toolGetRiderProgress(c.Request.Context(), st)
		dc := s.evaluateDelay(st, ds, rp, now)
		counts[dc.Reason]++
	}
	c.JSON(http.StatusOK, gin.H{
		"as_of":         now,
		"orders_scored": len(orderIDs),
		"counts":        counts,
	})
}

type orderToolRunner struct {
	svc        *Service
	ctx        context.Context
	orderID    string
	statusData OrderStatusData

	gotDispatch bool
	dispatch    DispatchSummaryData
	gotRider    bool
	rider       RiderProgressData
	gotDelay    bool
	delay       DelayClassification

	trace []ToolTraceEntry
}

func (r *orderToolRunner) getOrderStatus() OrderStatusData {
	if !r.hasTrace("get_order_status") {
		r.trace = append(r.trace, ToolTraceEntry{
			Tool: "get_order_status",
			Result: map[string]any{
				"order_id":       r.statusData.OrderID,
				"status":         r.statusData.Status,
				"payment_status": r.statusData.PaymentStatus,
				"rider_id":       r.statusData.RiderID,
				"is_batched":     r.statusData.IsBatched,
			},
		})
	}
	return r.statusData
}

func (r *orderToolRunner) getDispatchSummary() DispatchSummaryData {
	if !r.gotDispatch {
		ds, err := r.svc.toolGetDispatchSummary(r.ctx, r.orderID)
		if err == nil {
			r.dispatch = ds
		}
		r.gotDispatch = true
		r.trace = append(r.trace, ToolTraceEntry{
			Tool: "get_dispatch_summary",
			Result: map[string]any{
				"active_offer_count":     r.dispatch.ActiveOfferCount,
				"has_active_assignment":  r.dispatch.HasActiveAssignment,
				"timeout_count":          r.dispatch.TimeoutCount,
				"rejected_count":         r.dispatch.RejectedCount,
				"last_search_completed":  r.dispatch.LastSearchCompleted,
				"last_search_reason":     r.dispatch.LastSearchReason,
				"last_search_candidates": r.dispatch.LastSearchCandidates,
				"dispatch_exhausted":     r.dispatch.DispatchExhausted,
			},
		})
	}
	return r.dispatch
}

func (r *orderToolRunner) getRiderProgress() RiderProgressData {
	if !r.gotRider {
		r.rider = r.svc.toolGetRiderProgress(r.ctx, r.statusData)
		r.gotRider = true
		r.trace = append(r.trace, ToolTraceEntry{
			Tool: "get_rider_progress",
			Result: map[string]any{
				"assigned":           r.rider.Assigned,
				"online":             r.rider.Online,
				"location_available": r.rider.LocationAvailable,
				"location_age_ms":    r.rider.LocationAgeMs,
				"samples_count":      r.rider.SamplesCount,
				"moved_meters":       r.rider.MovedMeters,
				"is_stationary":      r.rider.IsStationary,
				"eta_seconds":        r.rider.ETASeconds,
				"eta_reason":         r.rider.ETAReason,
			},
		})
	}
	return r.rider
}

func (r *orderToolRunner) classifyDelay(asOf time.Time) DelayClassification {
	if !r.gotDelay {
		st := r.getOrderStatus()
		ds := r.getDispatchSummary()
		rp := r.getRiderProgress()
		r.delay = r.svc.evaluateDelay(st, ds, rp, asOf)
		r.gotDelay = true
		r.trace = append(r.trace, ToolTraceEntry{
			Tool: "classify_delay",
			Result: map[string]any{
				"reason":   r.delay.Reason,
				"evidence": r.delay.Evidence,
				"as_of":    r.delay.AsOf,
			},
		})
	}
	return r.delay
}

func (r *orderToolRunner) hasTrace(name string) bool {
	for _, t := range r.trace {
		if t.Tool == name {
			return true
		}
	}
	return false
}

func (s *Service) toolGetOrderStatus(ctx context.Context, orderID string) (OrderStatusData, error) {
	var d OrderStatusData
	err := s.pool.QueryRow(ctx, `
		SELECT id, customer_id, status, payment_status, rider_id,
		       created_at, accepted_at, ready_at, assigned_at, picked_up_at, delivered_at, cancelled_at,
		       is_batched, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, route_plan
		FROM orders
		WHERE id = $1
	`, orderID).Scan(
		&d.OrderID, &d.CustomerID, &d.Status, &d.PaymentStatus, &d.RiderID,
		&d.CreatedAt, &d.AcceptedAt, &d.ReadyAt, &d.AssignedAt, &d.PickedUpAt, &d.DeliveredAt, &d.CancelledAt,
		&d.IsBatched, &d.Pickup.Lat, &d.Pickup.Lng, &d.Dropoff.Lat, &d.Dropoff.Lng, &d.RouteJSON,
	)
	return d, err
}

func (s *Service) toolGetDispatchSummary(ctx context.Context, orderID string) (DispatchSummaryData, error) {
	var ds DispatchSummaryData
	_ = s.pool.QueryRow(ctx, `
		SELECT count(*) FROM dispatch_offers
		WHERE order_id = $1 AND status = 'PENDING' AND expires_at > clock_timestamp()
	`, orderID).Scan(&ds.ActiveOfferCount)

	_ = s.pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM assignments WHERE order_id = $1 AND released_at IS NULL)
	`, orderID).Scan(&ds.HasActiveAssignment)

	_ = s.pool.QueryRow(ctx, `
		SELECT count(*) FROM dispatch_offers WHERE order_id = $1 AND status = 'EXPIRED'
	`, orderID).Scan(&ds.TimeoutCount)

	_ = s.pool.QueryRow(ctx, `
		SELECT count(*) FROM dispatch_offers WHERE order_id = $1 AND status = 'REJECTED'
	`, orderID).Scan(&ds.RejectedCount)

	err := s.pool.QueryRow(ctx, `
		SELECT last_search_at, last_search_reason, last_search_candidates, dispatch_exhausted
		FROM orders WHERE id = $1
	`, orderID).Scan(&ds.LastSearchAt, &ds.LastSearchReason, &ds.LastSearchCandidates, &ds.DispatchExhausted)
	if err == nil && ds.LastSearchAt != nil {
		ds.LastSearchCompleted = true
	}
	return ds, err
}

func (s *Service) toolGetRiderProgress(ctx context.Context, st OrderStatusData) RiderProgressData {
	eta, etaReason, stale, _, _ := s.orderSvc.ComputeETA(ctx, st.OrderID, st.Status, st.RiderID, st.Pickup, st.Dropoff, st.RouteJSON)
	if st.RiderID == nil || *st.RiderID == "" {
		return RiderProgressData{
			Assigned:   false,
			ETASeconds: eta,
			ETAReason:  etaReason,
		}
	}
	rp := RiderProgressData{
		Assigned:   true,
		ETASeconds: eta,
		ETAReason:  etaReason,
	}
	if s.riderSvc != nil {
		_, online, ageMs, _, err := s.riderSvc.GetFreshLocation(ctx, *st.RiderID)
		if err == nil {
			rp.Online = online && !stale
			rp.LocationAgeMs = ageMs
			rp.LocationAvailable = ageMs >= 0
		}
		hist, hErr := s.riderSvc.GetLocationHistory(ctx, *st.RiderID)
		if hErr == nil && len(hist) > 0 {
			rp.SamplesCount = len(hist)
			newest := hist[0]
			oldest := hist[len(hist)-1]
			if newest.TimestampMs > oldest.TimestampMs {
				rp.HistorySpanSec = (newest.TimestampMs - oldest.TimestampMs) / 1000
				maxDist := 0.0
				newestPt := geo.Point{Lat: newest.Lat, Lng: newest.Lng}
				for _, pt := range hist[1:] {
					d := geo.HaversineMeters(newestPt, geo.Point{Lat: pt.Lat, Lng: pt.Lng})
					if d > maxDist {
						maxDist = d
					}
				}
				rp.MovedMeters = maxDist
				if rp.Online && rp.HistorySpanSec >= int64(s.cfg.SupportStationary.Seconds()) && maxDist < s.cfg.SupportStationaryM {
					rp.IsStationary = true
				}
			}
		}
	}
	return rp
}

func (s *Service) evaluateDelay(st OrderStatusData, ds DispatchSummaryData, rp RiderProgressData, asOf time.Time) DelayClassification {
	ev := map[string]any{}
	switch st.Status {
	case orders.StatusDelivered:
		ev["delivered_at"] = st.DeliveredAt
		return DelayClassification{Reason: ReasonOrderDelivered, Evidence: ev, AsOf: asOf}
	case orders.StatusCancelled:
		ev["cancelled_at"] = st.CancelledAt
		return DelayClassification{Reason: ReasonOrderCancelled, Evidence: ev, AsOf: asOf}
	}

	if st.PaymentStatus == orders.PaymentRefundReview {
		return DelayClassification{Reason: ReasonRefundReview, Evidence: map[string]any{"payment_status": st.PaymentStatus}, AsOf: asOf}
	}
	if st.PaymentStatus == orders.PaymentFailed {
		return DelayClassification{Reason: ReasonPaymentFailed, Evidence: map[string]any{"payment_status": st.PaymentStatus}, AsOf: asOf}
	}
	if st.PaymentStatus != orders.PaymentPaid {
		return DelayClassification{Reason: ReasonPaymentPending, Evidence: map[string]any{"payment_status": st.PaymentStatus}, AsOf: asOf}
	}

	if st.Status == orders.StatusAccepted && st.AcceptedAt != nil {
		prepAge := asOf.Sub(*st.AcceptedAt)
		ev["prep_elapsed_seconds"] = int64(prepAge.Seconds())
		ev["prep_threshold_seconds"] = int64(s.cfg.SupportPrepDelay.Seconds())
		if prepAge >= s.cfg.SupportPrepDelay {
			return DelayClassification{Reason: ReasonPrepDelayed, Evidence: ev, AsOf: asOf}
		}
		return DelayClassification{Reason: ReasonOnTrack, Evidence: ev, AsOf: asOf}
	}

	if rp.Assigned {
		ev["online"] = rp.Online
		ev["location_age_ms"] = rp.LocationAgeMs
		ev["location_available"] = rp.LocationAvailable
		if !rp.Online {
			return DelayClassification{Reason: ReasonRiderOffline, Evidence: ev, AsOf: asOf}
		}
		if rp.IsStationary {
			ev["moved_meters"] = rp.MovedMeters
			ev["history_span_seconds"] = rp.HistorySpanSec
			return DelayClassification{Reason: ReasonRiderStationary, Evidence: ev, AsOf: asOf}
		}
		if !rp.LocationAvailable {
			return DelayClassification{Reason: ReasonUnknown, Evidence: map[string]any{"detail": "MISSING_RIDER_GPS"}, AsOf: asOf}
		}
		return DelayClassification{Reason: ReasonOnTrack, Evidence: ev, AsOf: asOf}
	}

	// Unassigned READY order: distinguish timeouts, confirmed no-supply search, and missing search.
	if st.Status == orders.StatusReady {
		ev["timeout_count"] = ds.TimeoutCount
		ev["active_offer_count"] = ds.ActiveOfferCount
		ev["last_search_completed"] = ds.LastSearchCompleted
		ev["last_search_reason"] = ds.LastSearchReason
		if ds.TimeoutCount >= s.cfg.SupportTimeoutCnt {
			return DelayClassification{Reason: ReasonDispatchTimeout, Evidence: ev, AsOf: asOf}
		}
		if ds.LastSearchCompleted && ds.LastSearchReason != nil {
			r := *ds.LastSearchReason
			if r == "NO_RIDERS_IN_RADIUS" || r == "ALL_RIDERS_OFFLINE" || r == "ALL_RIDERS_BUSY" || r == "BATCH_INCOMPATIBLE" {
				return DelayClassification{Reason: ReasonNoSupply, Evidence: ev, AsOf: asOf}
			}
			if r == "OFFER_SENT" && ds.ActiveOfferCount > 0 {
				return DelayClassification{Reason: ReasonOnTrack, Evidence: ev, AsOf: asOf}
			}
		}
		if !ds.LastSearchCompleted {
			return DelayClassification{Reason: ReasonUnknown, Evidence: map[string]any{"detail": "NO_COMPLETED_SEARCH_YET"}, AsOf: asOf}
		}
		return DelayClassification{Reason: ReasonUnknown, Evidence: ev, AsOf: asOf}
	}

	return DelayClassification{Reason: ReasonOnTrack, Evidence: ev, AsOf: asOf}
}

func detectIntent(question string) string {
	q := strings.ToLower(question)
	if strings.Contains(q, "late") || strings.Contains(q, "delay") || strings.Contains(q, "taking so long") ||
		strings.Contains(q, "slow") || strings.Contains(q, "why") {
		return "delay"
	}
	return "status"
}

func renderGroundedAnswer(intent string, st OrderStatusData, ds DispatchSummaryData, rp RiderProgressData, dc DelayClassification) string {
	etaPhrase := "ETA is currently unavailable"
	if rp.ETASeconds != nil {
		if *rp.ETASeconds == 0 {
			etaPhrase = "ETA is 0 seconds (delivered)"
		} else {
			mins := (*rp.ETASeconds + 59) / 60
			etaPhrase = fmt.Sprintf("estimated ETA is %d seconds (~%d min)", *rp.ETASeconds, mins)
		}
	} else if rp.ETAReason != "" {
		etaPhrase = fmt.Sprintf("ETA is unavailable (%s)", rp.ETAReason)
	}

	switch dc.Reason {
	case ReasonOrderDelivered:
		return fmt.Sprintf("Order %s is DELIVERED. %s.", st.OrderID, etaPhrase)
	case ReasonOrderCancelled:
		return fmt.Sprintf("Order %s is CANCELLED. Payment status is %s.", st.OrderID, st.PaymentStatus)
	case ReasonRefundReview:
		return fmt.Sprintf("Order %s is CANCELLED and payment status is REFUND_REVIEW.", st.OrderID)
	case ReasonPaymentPending:
		return fmt.Sprintf("Order %s is currently %s awaiting payment confirmation (payment_status: %s). The restaurant cannot accept it until payment succeeds.", st.OrderID, st.Status, st.PaymentStatus)
	case ReasonPaymentFailed:
		return fmt.Sprintf("Order %s is currently %s because payment failed (payment_status: FAILED).", st.OrderID, st.Status)
	case ReasonPrepDelayed:
		if intent == "status" {
			return fmt.Sprintf("Order %s is ACCEPTED and still being prepared by the restaurant (payment_status: %s). %s.", st.OrderID, st.PaymentStatus, etaPhrase)
		}
		return fmt.Sprintf("Order %s is ACCEPTED and has exceeded the preparation threshold without being marked READY (delay_reason: PREP_DELAYED). %s.", st.OrderID, etaPhrase)
	case ReasonRiderOffline:
		return fmt.Sprintf("Order %s is %s with an assigned rider whose live location is stale/offline (delay_reason: RIDER_OFFLINE, location_age_ms: %d). %s.", st.OrderID, st.Status, rp.LocationAgeMs, etaPhrase)
	case ReasonRiderStationary:
		return fmt.Sprintf("Order %s is %s with an online rider whose GPS shows less than %.0fm movement over the last %d seconds (delay_reason: RIDER_STATIONARY). %s.", st.OrderID, st.Status, rp.MovedMeters, rp.HistorySpanSec, etaPhrase)
	case ReasonDispatchTimeout:
		return fmt.Sprintf("Order %s is READY and awaiting a rider after %d timed-out offer(s) (delay_reason: DISPATCH_TIMEOUTS, active_offers: %d). %s.", st.OrderID, ds.TimeoutCount, ds.ActiveOfferCount, etaPhrase)
	case ReasonNoSupply:
		lastR := "UNKNOWN"
		if ds.LastSearchReason != nil {
			lastR = *ds.LastSearchReason
		}
		return fmt.Sprintf("Order %s is READY and waiting for an eligible rider. The last completed search returned %s (delay_reason: DISPATCH_NO_SUPPLY). %s.", st.OrderID, lastR, etaPhrase)
	case ReasonUnknown:
		return fmt.Sprintf("Order %s is currently %s (payment_status: %s). There is insufficient verified evidence to identify a specific delay cause (delay_reason: UNKNOWN). %s.", st.OrderID, st.Status, st.PaymentStatus, etaPhrase)
	default:
		if rp.Assigned {
			return fmt.Sprintf("Order %s is %s and assigned to a rider (online: %t); %s.", st.OrderID, st.Status, rp.Online, etaPhrase)
		}
		return fmt.Sprintf("Order %s is %s (payment_status: %s, active_offers: %d); %s.", st.OrderID, st.Status, st.PaymentStatus, ds.ActiveOfferCount, etaPhrase)
	}
}

type llmIntentResult struct {
	intent        string
	claimedStatus string
}

// runOpenAICompatToolLoop executes a bounded (max 4 rounds) OpenAI-compatible tool-calling loop
// where every tool is server-bound to the authorized order_id.
func (s *Service) runOpenAICompatToolLoop(ctx context.Context, question string, runner *orderToolRunner) (llmIntentResult, []ToolTraceEntry, error) {
	toolsDef := []map[string]any{
		toolSchema("get_order_status", "Read authoritative status, timestamps, and payment status for the authorized order."),
		toolSchema("get_dispatch_summary", "Read active offer count, assignment, timeout count, and last completed candidate search."),
		toolSchema("get_rider_progress", "Read permitted rider location age, movement history, and ETA."),
		toolSchema("classify_delay", "Classify verified delay reason code and evidence for ops."),
	}

	messages := []map[string]any{
		{
			"role":    "system",
			"content": "You are Tomato Live support assistant. Call the provided read-only tools before answering. Never invent statuses or blame traffic/restaurants without evidence. Return JSON: {\"intent\":\"status|delay\",\"claimed_status\":\"<status from tool>\"}.",
		},
		{
			"role":    "user",
			"content": question,
		},
	}

	endpoint := strings.TrimRight(s.cfg.LLMAPIURL, "/")
	if !strings.HasSuffix(endpoint, "/chat/completions") {
		endpoint += "/chat/completions"
	}

	for round := 0; round < 4; round++ {
		reqBody := map[string]any{
			"model":       s.cfg.LLMModel,
			"messages":    messages,
			"tools":       toolsDef,
			"tool_choice": "auto",
			"temperature": 0,
		}
		b, err := json.Marshal(reqBody)
		if err != nil {
			return llmIntentResult{}, nil, err
		}
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(b))
		if err != nil {
			return llmIntentResult{}, nil, err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if s.cfg.LLMAPIKey != "" {
			httpReq.Header.Set("Authorization", "Bearer "+s.cfg.LLMAPIKey)
		}

		resp, err := s.httpClient.Do(httpReq)
		if err != nil {
			return llmIntentResult{}, nil, err
		}
		respBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return llmIntentResult{}, nil, fmt.Errorf("llm call failed with status %d", resp.StatusCode)
		}

		var parsed struct {
			Choices []struct {
				Message struct {
					Role      string `json:"role"`
					Content   string `json:"content"`
					ToolCalls []struct {
						ID       string `json:"id"`
						Type     string `json:"type"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"message"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(respBytes, &parsed); err != nil || len(parsed.Choices) == 0 {
			return llmIntentResult{}, nil, errors.New("invalid llm response format")
		}
		msg := parsed.Choices[0].Message
		if len(msg.ToolCalls) == 0 {
			// Parse optional JSON selection; fall back cleanly while keeping verified tool trace.
			var sel struct {
				Intent        string `json:"intent"`
				ClaimedStatus string `json:"claimed_status"`
			}
			_ = json.Unmarshal([]byte(strings.TrimSpace(msg.Content)), &sel)
			return llmIntentResult{
				intent:        strings.ToLower(strings.TrimSpace(sel.Intent)),
				claimedStatus: strings.ToUpper(strings.TrimSpace(sel.ClaimedStatus)),
			}, runner.trace, nil
		}

		messages = append(messages, map[string]any{
			"role":       "assistant",
			"content":    msg.Content,
			"tool_calls": msg.ToolCalls,
		})
		for _, tc := range msg.ToolCalls {
			var out any
			switch tc.Function.Name {
			case "get_order_status":
				out = runner.getOrderStatus()
			case "get_dispatch_summary":
				out = runner.getDispatchSummary()
			case "get_rider_progress":
				out = runner.getRiderProgress()
			case "classify_delay":
				out = runner.classifyDelay(time.Now().UTC())
			default:
				out = map[string]any{"error": "unknown tool rejected by server"}
			}
			ob, _ := json.Marshal(out)
			messages = append(messages, map[string]any{
				"role":         "tool",
				"tool_call_id": tc.ID,
				"content":      string(ob),
			})
		}
	}
	return llmIntentResult{}, runner.trace, errors.New("llm exceeded max tool rounds")
}

func toolSchema(name, description string) map[string]any {
	return map[string]any{
		"type": "function",
		"function": map[string]any{
			"name":        name,
			"description": description,
			"parameters": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
	}
}
