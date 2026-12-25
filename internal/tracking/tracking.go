package tracking

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/httpx"
	"tomato-live/internal/orders"
	"tomato-live/internal/platform/geo"
	"tomato-live/internal/platform/ids"
	"tomato-live/internal/platform/metrics"
	"tomato-live/internal/platform/redisx"
)

// Hub fans out committed durable order events and transient rider coordinates over Redis Pub/Sub to SSE clients.
type Hub struct {
	pool     *pgxpool.Pool
	rdb      *redis.Client
	cfg      config.Config
	log      *slog.Logger
	metrics  *metrics.Registry
	orderSvc *orders.Service
	wakeCh   chan struct{}
}

// NewHub constructs a tracking Hub.
func NewHub(pool *pgxpool.Pool, rdb *redis.Client, cfg config.Config, log *slog.Logger, m *metrics.Registry) *Hub {
	return &Hub{
		pool:    pool,
		rdb:     rdb,
		cfg:     cfg,
		log:     log,
		metrics: m,
		wakeCh:  make(chan struct{}, 16),
	}
}

// SetOrderService attaches the orders service after wiring circular interfaces.
func (h *Hub) SetOrderService(svc *orders.Service) {
	h.orderSvc = svc
}

// WakeChan signals local dispatch relay workers immediately upon commit when available.
func (h *Hub) WakeChan() <-chan struct{} {
	return h.wakeCh
}

// NotifyOrderReady nudges the local outbox relay for lower dispatch latency while preserving DB durability.
func (h *Hub) NotifyOrderReady(_ context.Context) {
	select {
	case h.wakeCh <- struct{}{}:
	default:
	}
}

type pubsubMessage struct {
	Kind      string         `json:"kind"`       // "durable" or "location"
	EventID   int64          `json:"event_id"`   // durable order_events.id (0 for ephemeral location)
	EventType string         `json:"event_type"` // "status", "payment", "assigned", "location", "terminal"
	RiderID   string         `json:"rider_id,omitempty"`
	Lat       float64        `json:"lat,omitempty"`
	Lng       float64        `json:"lng,omitempty"`
	LocVer    int64          `json:"location_version,omitempty"`
	Recorded  *time.Time     `json:"recorded_at,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`
}

// PublishOrderEvent publishes a committed durable order event onto Redis Pub/Sub.
func (h *Hub) PublishOrderEvent(ctx context.Context, orderID string, eventID int64, eventType string, payload map[string]any) {
	msg := pubsubMessage{
		Kind:      "durable",
		EventID:   eventID,
		EventType: eventType,
		Payload:   payload,
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := h.rdb.Publish(pubCtx, redisx.KeyOrderTrackPrefix+orderID, b).Err(); err != nil {
		h.log.Warn("failed to publish order tracking event", "order_id", orderID, "err", err)
	}
}

// SyncRiderActiveOrder keeps the Redis set rider:active_orders:<riderID> up to date for fast GPS fan-out.
func (h *Hub) SyncRiderActiveOrder(ctx context.Context, riderID, orderID string, active bool) {
	if riderID == "" || orderID == "" {
		return
	}
	key := redisx.KeyRiderActiveOrd + riderID
	pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if active {
		_ = h.rdb.SAdd(pubCtx, key, orderID).Err()
		_ = h.rdb.Expire(pubCtx, key, 24*time.Hour).Err()
	} else {
		_ = h.rdb.SRem(pubCtx, key, orderID).Err()
	}
}

// PublishRiderLocation fans out a rider GPS update to every active order currently assigned to that rider.
func (h *Hub) PublishRiderLocation(ctx context.Context, riderID string, lat, lng float64, version int64, recordedAt time.Time) {
	orderIDs, err := h.rdb.SMembers(ctx, redisx.KeyRiderActiveOrd+riderID).Result()
	if err != nil || len(orderIDs) == 0 {
		// Rare fallback check if Redis restarted and cleared the transient rider:active_orders cache.
		rows, qErr := h.pool.Query(ctx, `
			SELECT order_id FROM assignments WHERE rider_id = $1 AND released_at IS NULL
		`, riderID)
		if qErr != nil {
			return
		}
		defer rows.Close()
		orderIDs = nil
		for rows.Next() {
			var oid string
			if err := rows.Scan(&oid); err == nil {
				orderIDs = append(orderIDs, oid)
				_ = h.rdb.SAdd(ctx, redisx.KeyRiderActiveOrd+riderID, oid).Err()
			}
		}
		if len(orderIDs) > 0 {
			_ = h.rdb.Expire(ctx, redisx.KeyRiderActiveOrd+riderID, 24*time.Hour).Err()
		}
	}
	if len(orderIDs) == 0 {
		return
	}

	ts := recordedAt.UTC()
	msg := pubsubMessage{
		Kind:      "location",
		EventType: "location",
		RiderID:   riderID,
		Lat:       lat,
		Lng:       lng,
		LocVer:    version,
		Recorded:  &ts,
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	for _, oid := range orderIDs {
		_ = h.rdb.Publish(ctx, redisx.KeyOrderTrackPrefix+oid, b).Err()
	}
}

type orderSnapshotState struct {
	ID         string
	CustomerID string
	Status     string
	PayStatus  string
	RiderID    *string
	Pickup     geo.Point
	Dropoff    geo.Point
	IsBatched  bool
	RouteJSON  []byte
	EventSeq   int64
}

// HandleTrackOrder handles GET /api/orders/:id/track (authenticated SSE stream).
func (h *Hub) HandleTrackOrder(c *gin.Context) {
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

	// Strictly authorize BEFORE subscribing or emitting any headers/bytes.
	ownerCheck, err := h.loadOrderState(c.Request.Context(), orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "order not found", nil)
		return
	}
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load order", nil)
		return
	}
	if claims.Role != auth.RoleAdmin && (claims.Role != auth.RoleCustomer || claims.Subject != ownerCheck.CustomerID) {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "only the owning customer or admin may track this order", nil)
		return
	}

	// Parse optional Last-Event-ID for durable replay on reconnect.
	var lastEventID int64
	if hdr := strings.TrimSpace(c.GetHeader("Last-Event-ID")); hdr != "" {
		if parsed, err := strconv.ParseInt(hdr, 10, 64); err == nil && parsed > 0 {
			lastEventID = parsed
		}
	}

	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "streaming unsupported", nil)
		return
	}

	// 1. Subscribe to order tracking channel BEFORE reading the snapshot so zero events are missed
	//    between connection and subscription (including a new rider assignment).
	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()

	pubsub := h.rdb.Subscribe(ctx, redisx.KeyOrderTrackPrefix+orderID)
	defer func() { _ = pubsub.Close() }()
	if _, err := pubsub.ReceiveTimeout(ctx, 3*time.Second); err != nil {
		httpx.WriteError(c, http.StatusServiceUnavailable, httpx.ErrServiceUnavailable, "tracking broker unavailable", nil)
		return
	}
	subCh := pubsub.Channel(redis.WithChannelSize(64))

	if h.metrics != nil {
		h.metrics.SSEActiveClients.Add(1)
		defer func() {
			h.metrics.SSEActiveClients.Add(-1)
			h.metrics.SSEDisconnects.Add(1)
		}()
	}

	// Disable proxy buffering and write SSE headers immediately.
	c.Writer.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	c.Writer.Header().Set("Cache-Control", "no-cache, no-transform")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.Header().Set("X-Accel-Buffering", "no")
	c.Writer.WriteHeader(http.StatusOK)

	// 2. Reload authoritative snapshot AFTER subscription is live.
	state, err := h.loadOrderState(ctx, orderID)
	if err != nil {
		return
	}
	if state.RiderID != nil && *state.RiderID != "" {
		h.SyncRiderActiveOrder(ctx, *state.RiderID, orderID, state.Status != orders.StatusDelivered && state.Status != orders.StatusCancelled)
	}

	// Keep track of emitted durable event IDs and ephemeral location versions for deduplication.
	highestDurableID := lastEventID
	var lastLocVersion int64

	// 3. Replay durable missed events if Last-Event-ID cursor is present and still available.
	replayed := false
	if lastEventID > 0 {
		events, err := h.loadDurableEventsSince(ctx, orderID, lastEventID)
		if err == nil && len(events) > 0 {
			for _, ev := range events {
				if err := writeSSEFrame(c.Writer, flusher, strconv.FormatInt(ev.ID, 10), ev.EventType, ev.Payload); err != nil {
					return
				}
				if ev.ID > highestDurableID {
					highestDurableID = ev.ID
				}
			}
			replayed = true
		}
	}

	// 4. Emit initial snapshot immediately (or fresh snapshot if reconnect cursor had no newer events).
	if !replayed {
		snapEventID, snapPayload := h.buildSnapshotPayload(ctx, state)
		if snapEventID > highestDurableID {
			highestDurableID = snapEventID
		}
		if err := writeSSEFrame(c.Writer, flusher, strconv.FormatInt(snapEventID, 10), "snapshot", snapPayload); err != nil {
			return
		}
	}

	// If order is already terminal, emit terminal event if needed and terminate cleanly.
	if state.Status == orders.StatusDelivered || state.Status == orders.StatusCancelled {
		if !replayed {
			termPayload := map[string]any{
				"order_id":    state.ID,
				"status":      state.Status,
				"eta_seconds": terminalETA(state.Status),
				"terminal":    true,
			}
			_ = writeSSEFrame(c.Writer, flusher, strconv.FormatInt(highestDurableID, 10), "terminal", termPayload)
		}
		return
	}

	// Bounded client buffers: coalesce GPS updates so slow clients always receive latest position.
	durableCh := make(chan pubsubMessage, 32)
	locCh := make(chan pubsubMessage, 1)

	go func() {
		defer close(durableCh)
		for {
			select {
			case <-ctx.Done():
				return
			case raw, ok := <-subCh:
				if !ok {
					return
				}
				var msg pubsubMessage
				if err := json.Unmarshal([]byte(raw.Payload), &msg); err != nil {
					continue
				}
				if msg.Kind == "location" {
					// Coalesce latest location in single-slot buffer.
					select {
					case locCh <- msg:
					default:
						select {
						case <-locCh:
						default:
						}
						select {
						case locCh <- msg:
						default:
						}
					}
					continue
				}
				select {
				case durableCh <- msg:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	heartbeat := time.NewTicker(h.cfg.SSEHeartbeatInterval)
	defer heartbeat.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-heartbeat.C:
			if err := writeSSEComment(c.Writer, flusher, "keepalive"); err != nil {
				return
			}

		case msg, ok := <-durableCh:
			if !ok {
				return
			}
			if msg.EventID > 0 && msg.EventID <= highestDurableID {
				continue
			}
			// Reload state so ETA, rider_id, and terminal flags reflect authoritative DB commit.
			fresh, err := h.loadOrderState(ctx, orderID)
			if err == nil {
				state = fresh
			}
			payload := msg.Payload
			if payload == nil {
				payload = map[string]any{}
			}
			payload["order_id"] = state.ID
			payload["status"] = state.Status
			payload["payment_status"] = state.PayStatus
			if state.RiderID != nil {
				payload["rider_id"] = *state.RiderID
			}
			if h.orderSvc != nil {
				eta, reason, stale, pos, ahead := h.orderSvc.ComputeETA(ctx, state.ID, state.Status, state.RiderID, state.Pickup, state.Dropoff, state.RouteJSON)
				payload["eta_seconds"] = eta
				payload["eta_reason"] = reason
				payload["location_stale"] = stale
				payload["is_batched"] = state.IsBatched
				if pos != nil {
					payload["stop_order"] = *pos
				}
				if ahead != nil {
					payload["stops_ahead"] = *ahead
				}
			}
			if err := writeSSEFrame(c.Writer, flusher, strconv.FormatInt(msg.EventID, 10), msg.EventType, payload); err != nil {
				return
			}
			if msg.EventID > highestDurableID {
				highestDurableID = msg.EventID
			}
			if msg.EventType == "terminal" || state.Status == orders.StatusDelivered || state.Status == orders.StatusCancelled {
				return
			}

		case loc := <-locCh:
			// Stop live coordinates after terminal status.
			if state.Status == orders.StatusDelivered || state.Status == orders.StatusCancelled {
				return
			}
			// Refresh order state if rider_id isn't known yet or rider mismatches.
			if state.RiderID == nil || *state.RiderID != loc.RiderID {
				if fresh, err := h.loadOrderState(ctx, orderID); err == nil {
					state = fresh
				}
			}
			if state.RiderID == nil || *state.RiderID != loc.RiderID {
				continue
			}
			if loc.LocVer > 0 && loc.LocVer <= lastLocVersion {
				continue
			}
			lastLocVersion = loc.LocVer

			etaVal, etaReason, stale, pos, ahead := computeLocationETA(ctx, h.orderSvc, state, geo.Point{Lat: loc.Lat, Lng: loc.Lng})
			frame := map[string]any{
				"order_id":         state.ID,
				"status":           state.Status,
				"rider_id":         loc.RiderID,
				"rider":            geo.Point{Lat: loc.Lat, Lng: loc.Lng},
				"location_version": loc.LocVer,
				"recorded_at":      loc.Recorded,
				"eta_seconds":      etaVal,
				"eta_reason":       etaReason,
				"location_stale":   stale,
				"is_batched":       state.IsBatched,
			}
			if pos != nil {
				frame["stop_order"] = *pos
			}
			if ahead != nil {
				frame["stops_ahead"] = *ahead
			}
			// Ephemeral GPS updates do not advance the durable Last-Event-ID cursor.
			if err := writeSSEFrame(c.Writer, flusher, "", "location", frame); err != nil {
				return
			}
		}
	}
}

func computeLocationETA(ctx context.Context, orderSvc *orders.Service, state orderSnapshotState, _ geo.Point) (*int, string, bool, *int, *int) {
	if orderSvc == nil {
		return nil, "UNAVAILABLE", false, nil, nil
	}
	return orderSvc.ComputeETA(ctx, state.ID, state.Status, state.RiderID, state.Pickup, state.Dropoff, state.RouteJSON)
}

func (h *Hub) loadOrderState(ctx context.Context, orderID string) (orderSnapshotState, error) {
	var st orderSnapshotState
	err := h.pool.QueryRow(ctx, `
		SELECT id, customer_id, status, payment_status, rider_id,
		       pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
		       is_batched, route_plan, event_seq
		FROM orders
		WHERE id = $1
	`, orderID).Scan(
		&st.ID, &st.CustomerID, &st.Status, &st.PayStatus, &st.RiderID,
		&st.Pickup.Lat, &st.Pickup.Lng, &st.Dropoff.Lat, &st.Dropoff.Lng,
		&st.IsBatched, &st.RouteJSON, &st.EventSeq,
	)
	return st, err
}

type durableEvent struct {
	ID        int64
	EventType string
	Payload   map[string]any
}

func (h *Hub) loadDurableEventsSince(ctx context.Context, orderID string, lastID int64) ([]durableEvent, error) {
	rows, err := h.pool.Query(ctx, `
		SELECT id, event_type, payload
		FROM order_events
		WHERE order_id = $1 AND id > $2
		ORDER BY id ASC
		LIMIT 200
	`, orderID, lastID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]durableEvent, 0)
	for rows.Next() {
		var ev durableEvent
		var raw []byte
		if err := rows.Scan(&ev.ID, &ev.EventType, &raw); err == nil {
			_ = json.Unmarshal(raw, &ev.Payload)
			out = append(out, ev)
		}
	}
	return out, nil
}

func (h *Hub) buildSnapshotPayload(ctx context.Context, state orderSnapshotState) (int64, map[string]any) {
	var latestID int64
	_ = h.pool.QueryRow(ctx, `SELECT COALESCE(MAX(id), 0) FROM order_events WHERE order_id = $1`, state.ID).Scan(&latestID)

	payload := map[string]any{
		"order_id":       state.ID,
		"status":         state.Status,
		"payment_status": state.PayStatus,
		"rider_id":       state.RiderID,
		"is_batched":     state.IsBatched,
		"as_of":          time.Now().UTC(),
	}
	if h.orderSvc != nil {
		eta, reason, stale, pos, ahead := h.orderSvc.ComputeETA(ctx, state.ID, state.Status, state.RiderID, state.Pickup, state.Dropoff, state.RouteJSON)
		payload["eta_seconds"] = eta
		payload["eta_reason"] = reason
		payload["location_stale"] = stale
		if pos != nil {
			payload["stop_order"] = *pos
		}
		if ahead != nil {
			payload["stops_ahead"] = *ahead
		}
	}
	// Include fresh rider coordinates if already assigned and not terminal.
	if state.RiderID != nil && state.Status != orders.StatusDelivered && state.Status != orders.StatusCancelled {
		vals, err := h.rdb.HMGet(ctx, redisx.KeyRiderLocPrefix+*state.RiderID, "lat", "lng", "version").Result()
		if err == nil && len(vals) == 3 {
			latS, _ := vals[0].(string)
			lngS, _ := vals[1].(string)
			verS, _ := vals[2].(string)
			if lat, e1 := strconv.ParseFloat(latS, 64); e1 == nil {
				if lng, e2 := strconv.ParseFloat(lngS, 64); e2 == nil {
					ver, _ := strconv.ParseInt(verS, 10, 64)
					if stale, ok := payload["location_stale"].(bool); ok && !stale {
						payload["rider"] = geo.Point{Lat: lat, Lng: lng}
						payload["location_version"] = ver
					}
				}
			}
		}
	}
	return latestID, payload
}

func terminalETA(status string) any {
	if status == orders.StatusDelivered {
		return 0
	}
	return nil
}

func writeSSEFrame(w http.ResponseWriter, flusher http.Flusher, id, event string, payload map[string]any) error {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))

	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	var b strings.Builder
	if id != "" {
		b.WriteString("id: ")
		b.WriteString(id)
		b.WriteByte('\n')
	}
	if event != "" {
		b.WriteString("event: ")
		b.WriteString(event)
		b.WriteByte('\n')
	}
	b.WriteString("data: ")
	b.Write(data)
	b.WriteString("\n\n")

	if _, err := fmt.Fprint(w, b.String()); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func writeSSEComment(w http.ResponseWriter, flusher http.Flusher, comment string) error {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := fmt.Fprintf(w, ": %s\n\n", comment); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}
