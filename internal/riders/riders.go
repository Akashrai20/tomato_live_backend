package riders

import (
	"context"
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
	"tomato-live/internal/platform/geo"
	"tomato-live/internal/platform/ids"
	"tomato-live/internal/platform/metrics"
	"tomato-live/internal/platform/redisx"
)

// LocationEventListener receives validated fresh rider location updates after Redis commit.
type LocationEventListener interface {
	PublishRiderLocation(ctx context.Context, riderID string, lat, lng float64, version int64, recordedAt time.Time)
}

// HistPoint represents a recent rider location sample for AI stationary detection.
type HistPoint struct {
	TimestampMs int64   `json:"ts_ms"`
	Lat         float64 `json:"lat"`
	Lng         float64 `json:"lng"`
	Version     int64   `json:"version"`
}

// Service manages high-frequency rider locations, freshness checks, and offer discovery.
type Service struct {
	pool     *pgxpool.Pool
	rdb      *redis.Client
	cfg      config.Config
	log      *slog.Logger
	metrics  *metrics.Registry
	listener LocationEventListener
}

// NewService constructs a riders Service.
func NewService(pool *pgxpool.Pool, rdb *redis.Client, cfg config.Config, log *slog.Logger, m *metrics.Registry, listener LocationEventListener) *Service {
	return &Service{
		pool:     pool,
		rdb:      rdb,
		cfg:      cfg,
		log:      log,
		metrics:  m,
		listener: listener,
	}
}

type locationRequest struct {
	Lat      *float64 `json:"lat"`
	Lng      *float64 `json:"lng"`
	Seq      *int64   `json:"seq"`
	ClientTS *int64   `json:"client_ts_ms"`
	SpeedMps *float64 `json:"speed_mps"`
	Heading  *float64 `json:"heading"`
}

// HandleLocationPing handles POST /api/riders/:id/location.
// Writes go solely to Redis via an atomic Lua script; Postgres snapshots are coalesced in batches asynchronously.
func (s *Service) HandleLocationPing(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || claims.Role != auth.RoleRider {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "only riders can update rider location", nil)
		return
	}
	riderID := strings.TrimSpace(c.Param("id"))
	if !ids.IsValid(riderID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "rider not found", nil)
		return
	}
	if claims.RiderID != riderID {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "riders may only update their own location", nil)
		return
	}

	var req locationRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid JSON payload", nil)
		return
	}
	if req.Lat == nil || req.Lng == nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "lat and lng are required", nil)
		return
	}
	if err := geo.ValidateCoord(*req.Lat, *req.Lng); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, err.Error(), nil)
		return
	}

	hasSeq, seqVal := "0", int64(0)
	if req.Seq != nil {
		if *req.Seq <= 0 {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "seq must be positive", nil)
			return
		}
		hasSeq, seqVal = "1", *req.Seq
	}
	hasTS, tsVal := "0", int64(0)
	if req.ClientTS != nil {
		if *req.ClientTS <= 0 {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "client_ts_ms must be positive unix milliseconds", nil)
			return
		}
		hasTS, tsVal = "1", *req.ClientTS
	}
	speedStr := ""
	if req.SpeedMps != nil {
		if *req.SpeedMps < 0 || *req.SpeedMps > 100 {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "speed_mps must be between 0 and 100", nil)
			return
		}
		speedStr = strconv.FormatFloat(*req.SpeedMps, 'f', 2, 64)
	}
	headingStr := ""
	if req.Heading != nil {
		if *req.Heading < 0 || *req.Heading > 360 {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "heading must be between 0 and 360", nil)
			return
		}
		headingStr = strconv.FormatFloat(*req.Heading, 'f', 1, 64)
	}

	keys := []string{
		redisx.KeyRidersGeo,
		redisx.KeyRidersLastSeen,
		redisx.KeyRiderLocPrefix + riderID,
		redisx.KeyRiderPresPrefix + riderID,
		redisx.KeyRiderHistPrefix + riderID,
		redisx.KeyRidersDirty,
	}

	start := time.Now()
	res, err := redisx.LocationPingScript.Run(
		c.Request.Context(),
		s.rdb,
		keys,
		riderID,
		strconv.FormatFloat(*req.Lng, 'f', 7, 64),
		strconv.FormatFloat(*req.Lat, 'f', 7, 64),
		s.cfg.RiderOfflineAfter.Milliseconds(),
		seqVal, hasSeq,
		tsVal, hasTS,
		speedStr, headingStr,
		redisx.ChannelRidersSupply,
		20,
		600,
	).Slice()
	if s.metrics != nil {
		s.metrics.RecordRedisLocLatency(float64(time.Since(start).Microseconds()) / 1000.0)
	}
	if err != nil {
		httpx.WriteError(c, http.StatusServiceUnavailable, httpx.ErrServiceUnavailable, "location store unavailable", nil)
		return
	}
	if len(res) < 5 {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "unexpected location script response", nil)
		return
	}

	accepted, _ := res[0].(int64)
	reason, _ := res[1].(string)
	version, _ := res[2].(int64)
	serverTsMs, _ := res[3].(int64)
	revived, _ := res[4].(int64)

	if accepted == 0 {
		if s.metrics != nil {
			s.metrics.LocationStaleDrop.Add(1)
		}
		httpx.WriteError(c, http.StatusConflict, httpx.ErrConflict, "out-of-order location update rejected", map[string]any{
			"reason":          reason,
			"current_version": version,
		})
		return
	}
	if s.metrics != nil {
		s.metrics.LocationPings.Add(1)
	}

	recordedAt := time.UnixMilli(serverTsMs).UTC()
	if s.listener != nil {
		s.listener.PublishRiderLocation(c.Request.Context(), riderID, *req.Lat, *req.Lng, version, recordedAt)
	}

	c.JSON(http.StatusOK, gin.H{
		"rider_id":    riderID,
		"lat":         *req.Lat,
		"lng":         *req.Lng,
		"version":     version,
		"recorded_at": recordedAt,
		"online":      true,
		"revived":     revived == 1,
	})
}

// GetFreshLocation checks rider online freshness using Redis server TIME. Fail-closed on Redis error or age >= 60s.
func (s *Service) GetFreshLocation(ctx context.Context, riderID string) (loc geo.Point, online bool, ageMs int64, version int64, err error) {
	keys := []string{
		redisx.KeyRidersLastSeen,
		redisx.KeyRiderPresPrefix + riderID,
		redisx.KeyRiderLocPrefix + riderID,
	}
	res, err := redisx.CheckRiderFreshScript.Run(ctx, s.rdb, keys, riderID, s.cfg.RiderOfflineAfter.Milliseconds()).Slice()
	if err != nil {
		return geo.Point{}, false, -1, 0, err
	}
	if len(res) < 5 {
		return geo.Point{}, false, -1, 0, errors.New("unexpected freshness script response")
	}
	onFlag, _ := res[0].(int64)
	ageMs, _ = res[1].(int64)
	latStr, _ := res[2].(string)
	lngStr, _ := res[3].(string)
	version, _ = res[4].(int64)
	if latStr != "" && lngStr != "" {
		lat, e1 := strconv.ParseFloat(latStr, 64)
		lng, e2 := strconv.ParseFloat(lngStr, 64)
		if e1 == nil && e2 == nil {
			loc = geo.Point{Lat: lat, Lng: lng}
		}
	}
	return loc, onFlag == 1, ageMs, version, nil
}

// GetLocationHistory returns recent location samples stored in Redis for stationary detection in AI support.
func (s *Service) GetLocationHistory(ctx context.Context, riderID string) ([]HistPoint, error) {
	vals, err := s.rdb.LRange(ctx, redisx.KeyRiderHistPrefix+riderID, 0, 19).Result()
	if err != nil {
		return nil, err
	}
	out := make([]HistPoint, 0, len(vals))
	for _, raw := range vals {
		parts := strings.Split(raw, ",")
		if len(parts) < 4 {
			continue
		}
		ts, e1 := strconv.ParseInt(parts[0], 10, 64)
		lat, e2 := strconv.ParseFloat(parts[1], 64)
		lng, e3 := strconv.ParseFloat(parts[2], 64)
		ver, e4 := strconv.ParseInt(parts[3], 10, 64)
		if e1 == nil && e2 == nil && e3 == nil && e4 == nil {
			out = append(out, HistPoint{TimestampMs: ts, Lat: lat, Lng: lng, Version: ver})
		}
	}
	return out, nil
}

type riderOfferDTO struct {
	OfferID    string    `json:"offer_id"`
	OrderID    string    `json:"order_id"`
	Status     string    `json:"status"`
	DistanceKm float64   `json:"distance_km"`
	IsBatched  bool      `json:"is_batched"`
	DetourKm   float64   `json:"detour_km"`
	SurgeScore float64   `json:"surge_score"`
	Pickup     geo.Point `json:"pickup"`
	Dropoff    geo.Point `json:"dropoff"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// HandleListOffers handles GET /api/riders/:id/offers.
// Filters strictly by status = 'PENDING' AND expires_at > clock_timestamp() even before sweeper runs.
func (s *Service) HandleListOffers(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || (claims.Role != auth.RoleRider && claims.Role != auth.RoleAdmin) {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "only the rider or admin may view rider offers", nil)
		return
	}
	riderID := strings.TrimSpace(c.Param("id"))
	if !ids.IsValid(riderID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "rider not found", nil)
		return
	}
	if claims.Role == auth.RoleRider && claims.RiderID != riderID {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "riders may only view their own offers", nil)
		return
	}

	rows, err := s.pool.Query(c.Request.Context(), `
		SELECT f.id, f.order_id, f.status, f.distance_km, f.is_batched, f.detour_km, f.surge_score,
		       o.pickup_lat, o.pickup_lng, o.dropoff_lat, o.dropoff_lng, f.expires_at
		FROM dispatch_offers f
		JOIN orders o ON o.id = f.order_id
		WHERE f.rider_id = $1
		  AND f.status = 'PENDING'
		  AND f.expires_at > clock_timestamp()
		  AND o.status = 'READY'
		  AND o.rider_id IS NULL
		ORDER BY f.expires_at ASC, f.id ASC
	`, riderID)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load rider offers", nil)
		return
	}
	defer rows.Close()

	offers := make([]riderOfferDTO, 0)
	for rows.Next() {
		var dto riderOfferDTO
		if err := rows.Scan(
			&dto.OfferID, &dto.OrderID, &dto.Status, &dto.DistanceKm,
			&dto.IsBatched, &dto.DetourKm, &dto.SurgeScore,
			&dto.Pickup.Lat, &dto.Pickup.Lng, &dto.Dropoff.Lat, &dto.Dropoff.Lng,
			&dto.ExpiresAt,
		); err != nil {
			httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to decode offer", nil)
			return
		}
		offers = append(offers, dto)
	}
	c.JSON(http.StatusOK, gin.H{"offers": offers})
}

// HandleGetRider handles GET /api/riders/:id.
func (s *Service) HandleGetRider(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok {
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "authentication required", nil)
		return
	}
	riderID := strings.TrimSpace(c.Param("id"))
	if !ids.IsValid(riderID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "rider not found", nil)
		return
	}
	if claims.Role != auth.RoleAdmin && (claims.Role != auth.RoleRider || claims.RiderID != riderID) {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "forbidden", nil)
		return
	}

	var capacity, currentLoad int
	var lastSeen *time.Time
	err := s.pool.QueryRow(c.Request.Context(), `
		SELECT capacity, current_load, last_seen_at FROM riders WHERE id = $1
	`, riderID).Scan(&capacity, &currentLoad, &lastSeen)
	if errors.Is(err, pgx.ErrNoRows) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "rider not found", nil)
		return
	}
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load rider", nil)
		return
	}

	loc, online, ageMs, version, locErr := s.GetFreshLocation(c.Request.Context(), riderID)
	status := "OFFLINE"
	if locErr == nil && online {
		status = "ONLINE"
	}
	c.JSON(http.StatusOK, gin.H{
		"id":               riderID,
		"capacity":         capacity,
		"current_load":     currentLoad,
		"online":           online && locErr == nil,
		"online_status":    status,
		"location":         loc,
		"location_age_ms":  ageMs,
		"location_version": version,
		"last_seen_at":     lastSeen,
	})
}

// RunPresenceSweeper removes riders silent >= RiderOfflineAfter from Redis GEO conditionally
// (only if their last_seen score has not advanced) and updates Postgres online_status snapshots.
func (s *Service) RunPresenceSweeper(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.PresenceSweepEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweepStaleRiders(ctx)
		}
	}
}

func (s *Service) sweepStaleRiders(ctx context.Context) {
	tRes, err := s.rdb.Time(ctx).Result()
	if err != nil {
		s.log.Warn("presence sweeper failed to read redis time", "err", err)
		return
	}
	cutoffMs := tRes.UnixMilli() - s.cfg.RiderOfflineAfter.Milliseconds()
	staleIDs, err := s.rdb.ZRangeByScore(ctx, redisx.KeyRidersLastSeen, &redis.ZRangeBy{
		Min:   "-inf",
		Max:   strconv.FormatInt(cutoffMs, 10),
		Count: 200,
	}).Result()
	if err != nil {
		return
	}

	var removed []string
	for _, rid := range staleIDs {
		keys := []string{
			redisx.KeyRidersGeo,
			redisx.KeyRidersLastSeen,
			redisx.KeyRiderPresPrefix + rid,
		}
		res, err := redisx.RemoveStaleGEOScript.Run(ctx, s.rdb, keys, rid, s.cfg.RiderOfflineAfter.Milliseconds()).Int64()
		if err == nil && res == 1 {
			removed = append(removed, rid)
		}
	}
	if len(removed) > 0 {
		_, _ = s.pool.Exec(ctx, `
			UPDATE riders SET online_status = 'OFFLINE', updated_at = clock_timestamp()
			WHERE id = ANY($1)
		`, removed)
	}
}

// RunSnapshotFlusher periodically coalesces dirty rider GPS updates into PostgreSQL in batches.
func (s *Service) RunSnapshotFlusher(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.LocationSnapshotEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.flushDirtySnapshots(ctx)
		}
	}
}

func (s *Service) flushDirtySnapshots(ctx context.Context) {
	members, err := s.rdb.SPopN(ctx, redisx.KeyRidersDirty, 200).Result()
	if err != nil || len(members) == 0 {
		return
	}
	type snap struct {
		id     string
		lat    float64
		lng    float64
		seq    int64
		seenAt time.Time
		online string
	}
	snaps := make([]snap, 0, len(members))
	for _, rid := range members {
		vals, err := s.rdb.HMGet(ctx, redisx.KeyRiderLocPrefix+rid, "lat", "lng", "ts_ms", "version").Result()
		if err != nil || len(vals) < 4 {
			continue
		}
		latS, _ := vals[0].(string)
		lngS, _ := vals[1].(string)
		tsS, _ := vals[2].(string)
		verS, _ := vals[3].(string)
		lat, e1 := strconv.ParseFloat(latS, 64)
		lng, e2 := strconv.ParseFloat(lngS, 64)
		tsMs, e3 := strconv.ParseInt(tsS, 10, 64)
		ver, _ := strconv.ParseInt(verS, 10, 64)
		if e1 != nil || e2 != nil || e3 != nil {
			continue
		}
		seenAt := time.UnixMilli(tsMs).UTC()
		status := "ONLINE"
		if time.Since(seenAt) >= s.cfg.RiderOfflineAfter {
			status = "OFFLINE"
		}
		snaps = append(snaps, snap{
			id:     rid,
			lat:    lat,
			lng:    lng,
			seq:    ver,
			seenAt: seenAt,
			online: status,
		})
	}
	if len(snaps) == 0 {
		return
	}
	batch := &pgx.Batch{}
	for _, sn := range snaps {
		batch.Queue(`
			UPDATE riders
			SET last_lat = $2,
			    last_lng = $3,
			    last_location_seq = GREATEST(last_location_seq, $4),
			    last_seen_at = GREATEST(COALESCE(last_seen_at, $5), $5),
			    online_status = $6,
			    updated_at = clock_timestamp()
			WHERE id = $1
		`, sn.id, sn.lat, sn.lng, sn.seq, sn.seenAt, sn.online)
	}
	br := s.pool.SendBatch(ctx, batch)
	defer br.Close()
	for range snaps {
		if _, err := br.Exec(); err != nil {
			s.log.Debug("snapshot batch update failed", "err", fmt.Sprint(err))
			break
		}
	}
}
