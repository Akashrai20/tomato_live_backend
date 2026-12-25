package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/httpx"
	"tomato-live/internal/orders"
	"tomato-live/internal/platform/db"
	"tomato-live/internal/platform/geo"
	"tomato-live/internal/platform/ids"
	"tomato-live/internal/platform/metrics"
	"tomato-live/internal/platform/redisx"
	"tomato-live/internal/riders"
)

// Service orchestrates the transactional outbox relay, Redis Streams dispatch workers,
// offer acceptance/rejection, timeout expiry sweeper, reconciliation, batching, and surge scoring.
type Service struct {
	pool     *pgxpool.Pool
	rdb      *redis.Client
	cfg      config.Config
	log      *slog.Logger
	metrics  *metrics.Registry
	riderSvc *riders.Service
	orderSvc *orders.Service
	notifier orders.EventNotifier
	wakeCh   <-chan struct{}

	supplyWake chan struct{}
	// Test-only failpoint hook (strictly disabled in production).
	beforeAcceptCommitHook atomic.Pointer[func(ctx context.Context, orderID, offerID, riderID string)]
}

// NewService constructs a dispatch Service.
func NewService(
	pool *pgxpool.Pool,
	rdb *redis.Client,
	cfg config.Config,
	log *slog.Logger,
	m *metrics.Registry,
	riderSvc *riders.Service,
	orderSvc *orders.Service,
	notifier orders.EventNotifier,
	wakeCh <-chan struct{},
) *Service {
	return &Service{
		pool:       pool,
		rdb:        rdb,
		cfg:        cfg,
		log:        log,
		metrics:    m,
		riderSvc:   riderSvc,
		orderSvc:   orderSvc,
		notifier:   notifier,
		wakeCh:     wakeCh,
		supplyWake: make(chan struct{}, 16),
	}
}

// SetBeforeAcceptCommitHook registers a test-only synchronization hook fired after locking offer in AcceptOffer.
// Ignored unless ENABLE_TEST_FAULT_HOOKS=true.
func (s *Service) SetBeforeAcceptCommitHook(fn func(ctx context.Context, orderID, offerID, riderID string)) {
	if !s.cfg.TestFaultHooks {
		return
	}
	if fn == nil {
		s.beforeAcceptCommitHook.Store(nil)
		return
	}
	s.beforeAcceptCommitHook.Store(&fn)
}

// EnsureStreamGroup creates the Redis Stream consumer group if absent (idempotent, recovers after Redis restart).
func (s *Service) EnsureStreamGroup(ctx context.Context) error {
	err := s.rdb.XGroupCreateMkStream(ctx, s.cfg.StreamName, s.cfg.StreamGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// RunOutboxRelay leases unpublished outbox rows using SKIP LOCKED, publishes to Redis Streams outside DB locks,
// and marks rows published guarded by the lease token.
func (s *Service) RunOutboxRelay(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.OutboxPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wakeCh:
			s.relayBatch(ctx)
		case <-ticker.C:
			s.relayBatch(ctx)
		}
	}
}

type outboxRow struct {
	id         int64
	logicalKey string
	streamName string
	eventType  string
	aggID      string
	payload    []byte
	attempts   int
	leaseToken string
}

func (s *Service) relayBatch(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	leaseToken := ids.Prefixed("lease")
	leaseSec := int(s.cfg.OutboxLeaseDuration.Seconds())
	if leaseSec < 2 {
		leaseSec = 2
	}

	var rows []outboxRow
	err := db.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		qRows, err := tx.Query(ctx, `
			WITH cte AS (
				SELECT id
				FROM outbox
				WHERE published_at IS NULL
				  AND next_attempt_at <= clock_timestamp()
				  AND (lease_until IS NULL OR lease_until <= clock_timestamp())
				ORDER BY id ASC
				LIMIT 64
				FOR UPDATE SKIP LOCKED
			)
			UPDATE outbox o
			SET lease_token = $1,
			    lease_until = clock_timestamp() + make_interval(secs => $2),
			    attempts = o.attempts + 1
			FROM cte
			WHERE o.id = cte.id
			RETURNING o.id, o.logical_key, o.stream_name, o.event_type, o.aggregate_id, o.payload, o.attempts
		`, leaseToken, leaseSec)
		if err != nil {
			return err
		}
		defer qRows.Close()
		for qRows.Next() {
			var r outboxRow
			r.leaseToken = leaseToken
			if err := qRows.Scan(&r.id, &r.logicalKey, &r.streamName, &r.eventType, &r.aggID, &r.payload, &r.attempts); err != nil {
				return err
			}
			rows = append(rows, r)
		}
		return qRows.Err()
	})
	if err != nil || len(rows) == 0 {
		return
	}

	for _, r := range rows {
		var p map[string]any
		_ = json.Unmarshal(r.payload, &p)
		streamID, pubErr := s.rdb.XAdd(ctx, &redis.XAddArgs{
			Stream: r.streamName,
			MaxLen: 200000,
			Approx: true,
			Values: map[string]any{
				"event_id":   r.logicalKey,
				"event_type": r.eventType,
				"order_id":   r.aggID,
				"generation": fmt.Sprint(p["generation"]),
				"cycle":      fmt.Sprint(p["cycle"]),
			},
		}).Result()
		if pubErr != nil {
			if s.metrics != nil {
				s.metrics.OutboxErrors.Add(1)
			}
			backoffMs := min(10000, 200*(1<<min(r.attempts, 6)))
			_, _ = s.pool.Exec(ctx, `
				UPDATE outbox
				SET lease_token = NULL,
				    lease_until = NULL,
				    last_error = $3,
				    next_attempt_at = clock_timestamp() + make_interval(secs => $4)
				WHERE id = $1 AND lease_token = $2
			`, r.id, r.leaseToken, pubErr.Error(), float64(backoffMs)/1000.0)
			continue
		}
		// Guarded completion by lease_token so an expired lease cannot overwrite another relay's update.
		_, _ = s.pool.Exec(ctx, `
			UPDATE outbox
			SET published_at = clock_timestamp(),
			    lease_token = NULL,
			    lease_until = NULL,
			    last_error = NULL
			WHERE id = $1 AND lease_token = $2
		`, r.id, r.leaseToken)
		if s.metrics != nil {
			s.metrics.OutboxPublished.Add(1)
		}
		s.log.Debug("outbox_published", "outbox_id", r.id, "logical_key", r.logicalKey, "stream_id", streamID)
	}
}

// RunWorkers spawns bounded Redis Streams dispatch worker goroutines plus a reclaim loop.
func (s *Service) RunWorkers(ctx context.Context) {
	if err := s.EnsureStreamGroup(ctx); err != nil {
		s.log.Warn("initial EnsureStreamGroup failed; will retry", "err", err)
	}
	var wg sync.WaitGroup
	// Dedicated supply listener wakes retries immediately when offline riders reconnect.
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.runSupplySubscriber(ctx)
	}()

	for i := 0; i < s.cfg.DispatchWorkerCount; i++ {
		wg.Add(1)
		consumer := fmt.Sprintf("%s-w%d", s.cfg.InstanceID, i)
		go func(name string) {
			defer wg.Done()
			s.workerLoop(ctx, name)
		}(consumer)
	}
	wg.Wait()
}

func (s *Service) runSupplySubscriber(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		ps := s.rdb.Subscribe(ctx, redisx.ChannelRidersSupply)
		ch := ps.Channel(redis.WithChannelSize(64))
		closed := false
		for !closed {
			select {
			case <-ctx.Done():
				_ = ps.Close()
				return
			case _, ok := <-ch:
				if !ok {
					closed = true
					break
				}
				select {
				case s.supplyWake <- struct{}{}:
				default:
				}
			}
		}
		_ = ps.Close()
		time.Sleep(500 * time.Millisecond)
	}
}

type streamMsg struct {
	streamID   string
	eventID    string
	orderID    string
	generation int64
	cycle      int
}

func (s *Service) workerLoop(ctx context.Context, consumer string) {
	reclaimTicker := time.NewTicker(3 * time.Second)
	defer reclaimTicker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-reclaimTicker.C:
			s.reclaimPending(ctx, consumer)
		default:
		}

		streams, err := s.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    s.cfg.StreamGroup,
			Consumer: consumer,
			Streams:  []string{s.cfg.StreamName, ">"},
			Count:    16,
			Block:    300 * time.Millisecond,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) || ctx.Err() != nil {
				continue
			}
			if strings.Contains(err.Error(), "NOGROUP") {
				_ = s.EnsureStreamGroup(ctx)
			} else {
				s.log.Warn("dispatch XReadGroup error", "consumer", consumer, "err", err)
			}
			time.Sleep(250 * time.Millisecond)
			continue
		}

		var batch []streamMsg
		for _, st := range streams {
			for _, xm := range st.Messages {
				batch = append(batch, parseStreamMessage(xm))
			}
		}
		if len(batch) == 0 {
			continue
		}
		// Bonus: surge-aware dispatch priority across competing orders in the pulled batch.
		if s.cfg.SurgeEnabled && len(batch) > 1 {
			batch = s.sortBatchBySurgeAndAge(ctx, batch)
		}
		for _, msg := range batch {
			if ctx.Err() != nil {
				return
			}
			if err := s.processDispatchMessage(ctx, msg); err != nil {
				s.log.Warn("dispatch message processing failed; leaving pending for reclaim",
					"consumer", consumer, "event_id", msg.eventID, "order_id", msg.orderID, "err", err)
				continue
			}
			_ = s.rdb.XAck(ctx, s.cfg.StreamName, s.cfg.StreamGroup, msg.streamID).Err()
		}
	}
}

func (s *Service) reclaimPending(ctx context.Context, consumer string) {
	msgs, _, err := s.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   s.cfg.StreamName,
		Group:    s.cfg.StreamGroup,
		Consumer: consumer,
		MinIdle:  5 * time.Second,
		Start:    "0-0",
		Count:    16,
	}).Result()
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") {
			_ = s.EnsureStreamGroup(ctx)
		}
		return
	}
	for _, xm := range msgs {
		msg := parseStreamMessage(xm)
		if err := s.processDispatchMessage(ctx, msg); err == nil {
			_ = s.rdb.XAck(ctx, s.cfg.StreamName, s.cfg.StreamGroup, msg.streamID).Err()
		}
	}
}

func parseStreamMessage(xm redis.XMessage) streamMsg {
	eventID := fmt.Sprint(xm.Values["event_id"])
	orderID := fmt.Sprint(xm.Values["order_id"])
	gen, _ := strconv.ParseInt(fmt.Sprint(xm.Values["generation"]), 10, 64)
	cycle, _ := strconv.Atoi(fmt.Sprint(xm.Values["cycle"]))
	return streamMsg{
		streamID:   xm.ID,
		eventID:    eventID,
		orderID:    orderID,
		generation: gen,
		cycle:      cycle,
	}
}

func (s *Service) sortBatchBySurgeAndAge(ctx context.Context, batch []streamMsg) []streamMsg {
	idsList := make([]string, 0, len(batch))
	for _, m := range batch {
		idsList = append(idsList, m.orderID)
	}
	type prioInfo struct {
		surge float64
		ageS  float64
	}
	infoMap := make(map[string]prioInfo, len(batch))
	rows, err := s.pool.Query(ctx, `
		SELECT id, surge_cell, EXTRACT(EPOCH FROM (clock_timestamp() - COALESCE(ready_at, created_at)))
		FROM orders WHERE id = ANY($1)
	`, idsList)
	if err != nil {
		return batch
	}
	cellCache := map[string]float64{}
	type ordRow struct {
		id   string
		cell string
		age  float64
	}
	var ordRows []ordRow
	for rows.Next() {
		var r ordRow
		var cell *string
		if err := rows.Scan(&r.id, &cell, &r.age); err == nil {
			if cell != nil {
				r.cell = *cell
			}
			ordRows = append(ordRows, r)
		}
	}
	rows.Close()

	for _, r := range ordRows {
		score := 1.0
		if r.cell != "" {
			if cached, ok := cellCache[r.cell]; ok {
				score = cached
			} else {
				sc, _, _, _ := s.computeSurgeScoreForCell(ctx, r.cell)
				cellCache[r.cell] = sc
				score = sc
			}
		}
		infoMap[r.id] = prioInfo{surge: score, ageS: r.age}
	}

	sort.SliceStable(batch, func(i, j int) bool {
		pi := infoMap[batch[i].orderID]
		pj := infoMap[batch[j].orderID]
		// Combine surge pressure with age safeguard (every 60s waiting adds +1.0 priority).
		wi := pi.surge + pi.ageS/60.0
		wj := pj.surge + pj.ageS/60.0
		if wi == wj {
			return batch[i].orderID < batch[j].orderID
		}
		return wi > wj
	})
	return batch
}

type riderCandidate struct {
	riderID    string
	distanceKm float64
	loc        geo.Point
}

func (s *Service) processDispatchMessage(ctx context.Context, msg streamMsg) error {
	if msg.orderID == "" || msg.eventID == "" {
		return nil
	}

	// Fast dedup check before external Redis GEO queries.
	var alreadyDone bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM consumer_receipts WHERE consumer = $1 AND event_id = $2)
	`, s.cfg.StreamGroup, msg.eventID).Scan(&alreadyDone); err != nil {
		return err
	}
	if alreadyDone {
		if s.metrics != nil {
			s.metrics.DispatchDuplicates.Add(1)
		}
		return nil
	}

	// Load read-only order snapshot outside SQL locks.
	var status, surgeCell string
	var riderID *string
	var curGen int64
	var curCycle int
	var pickupLat, pickupLng, dropoffLat, dropoffLng float64
	var readyAt *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT status, rider_id, dispatch_generation, dispatch_cycle,
		       pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
		       COALESCE(surge_cell, ''), ready_at
		FROM orders
		WHERE id = $1
	`, msg.orderID).Scan(
		&status, &riderID, &curGen, &curCycle,
		&pickupLat, &pickupLng, &dropoffLat, &dropoffLng,
		&surgeCell, &readyAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return s.markReceiptOnly(ctx, msg.eventID)
	}
	if err != nil {
		return err
	}

	// Stale generation or already assigned/terminal -> record receipt and ACK cleanly.
	if status != orders.StatusReady || riderID != nil || curGen != msg.generation {
		if s.metrics != nil {
			s.metrics.DispatchDuplicates.Add(1)
		}
		return s.markReceiptOnly(ctx, msg.eventID)
	}

	// Check riders already attempted in this cycle.
	attempted := map[string]bool{}
	aRows, err := s.pool.Query(ctx, `
		SELECT DISTINCT rider_id FROM dispatch_offers WHERE order_id = $1 AND dispatch_cycle = $2
	`, msg.orderID, curCycle)
	if err != nil {
		return err
	}
	for aRows.Next() {
		var rid string
		if err := aRows.Scan(&rid); err == nil {
			attempted[rid] = true
		}
	}
	aRows.Close()

	// Search Redis GEO outside SQL locks, expanding within configured max radius if inner ring yields nothing.
	pickup := geo.Point{Lat: pickupLat, Lng: pickupLng}
	dropoff := geo.Point{Lat: dropoffLat, Lng: dropoffLng}
	candidates, rawFound, offlineSkipped, err := s.searchFreshCandidates(ctx, pickup)
	if err != nil {
		// Fail closed: Redis unavailable must never authorize an offer from stale DB state.
		return err
	}

	surgeScore := 1.0
	if s.cfg.SurgeEnabled && surgeCell != "" {
		surgeScore, _, _, _ = s.computeSurgeScoreForCell(ctx, surgeCell)
	}

	anyAttemptedSkipped := false
	anyBusySkipped := false
	anyBatchIncompatible := false

	for _, cand := range candidates {
		if attempted[cand.riderID] {
			anyAttemptedSkipped = true
			continue
		}

		outcome, err := s.tryOfferToCandidate(ctx, msg, pickup, dropoff, cand, surgeScore, len(candidates))
		if err != nil {
			return err
		}
		switch outcome {
		case "OFFERED", "ALREADY_DONE", "ORDER_NOT_ELIGIBLE":
			if outcome == "OFFERED" && readyAt != nil && s.metrics != nil {
				s.metrics.DispatchOffers.Add(1)
				s.metrics.RecordDispatchLatency(float64(time.Since(*readyAt).Microseconds()) / 1000.0)
			}
			return nil
		case "BUSY":
			anyBusySkipped = true
		case "OFFLINE":
			offlineSkipped++
		case "BATCH_INCOMPATIBLE":
			anyBatchIncompatible = true
		}
	}

	// Determine precise search reason for ops & grounded AI support.
	reason := "NO_RIDERS_IN_RADIUS"
	if rawFound > 0 && len(candidates) == 0 && offlineSkipped > 0 {
		reason = "ALL_RIDERS_OFFLINE"
	} else if anyBatchIncompatible && !anyBusySkipped && !anyAttemptedSkipped {
		reason = "BATCH_INCOMPATIBLE"
	} else if anyBusySkipped {
		reason = "ALL_RIDERS_BUSY"
	} else if anyAttemptedSkipped {
		reason = "ALL_RIDERS_ATTEMPTED"
	} else if offlineSkipped > 0 {
		reason = "ALL_RIDERS_OFFLINE"
	}

	return s.scheduleRetryTx(ctx, msg, reason, len(candidates), surgeScore, anyAttemptedSkipped && !anyBusySkipped)
}

func (s *Service) searchFreshCandidates(ctx context.Context, pickup geo.Point) (fresh []riderCandidate, rawFound int, offlineSkipped int, err error) {
	radii := []float64{s.cfg.DispatchRadiusKm}
	if s.cfg.DispatchMaxRadiusKm > s.cfg.DispatchRadiusKm {
		mid := (s.cfg.DispatchRadiusKm + s.cfg.DispatchMaxRadiusKm) / 2.0
		if mid > s.cfg.DispatchRadiusKm && mid < s.cfg.DispatchMaxRadiusKm {
			radii = append(radii, mid)
		}
		radii = append(radii, s.cfg.DispatchMaxRadiusKm)
	}

	seen := map[string]bool{}
	for _, rKm := range radii {
		locs, qErr := s.rdb.GeoSearchLocation(ctx, redisx.KeyRidersGeo, &redis.GeoSearchLocationQuery{
			GeoSearchQuery: redis.GeoSearchQuery{
				Longitude:  pickup.Lng,
				Latitude:   pickup.Lat,
				Radius:     rKm,
				RadiusUnit: "km",
				Sort:       "ASC",
				Count:      s.cfg.DispatchCandidateCnt,
			},
			WithCoord: true,
			WithDist:  true,
		}).Result()
		if qErr != nil {
			return nil, 0, 0, qErr
		}
		for _, gl := range locs {
			if seen[gl.Name] {
				continue
			}
			seen[gl.Name] = true
			rawFound++
			freshLoc, online, _, _, fErr := s.riderSvc.GetFreshLocation(ctx, gl.Name)
			if fErr != nil {
				return nil, 0, 0, fErr
			}
			if !online {
				offlineSkipped++
				continue
			}
			// Recompute exact Haversine for deterministic tie-breaking.
			distKm := geo.HaversineKm(pickup, freshLoc)
			fresh = append(fresh, riderCandidate{
				riderID:    gl.Name,
				distanceKm: distKm,
				loc:        freshLoc,
			})
		}
		if len(fresh) >= 8 {
			break
		}
	}

	sort.Slice(fresh, func(i, j int) bool {
		if math.Abs(fresh[i].distanceKm-fresh[j].distanceKm) < 1e-9 {
			return fresh[i].riderID < fresh[j].riderID
		}
		return fresh[i].distanceKm < fresh[j].distanceKm
	})
	return fresh, rawFound, offlineSkipped, nil
}

func (s *Service) tryOfferToCandidate(
	ctx context.Context,
	msg streamMsg,
	pickup, dropoff geo.Point,
	cand riderCandidate,
	surgeScore float64,
	candidateCount int,
) (string, error) {
	// Pre-discover active orders held by this candidate (before acquiring ANY row lock)
	// so we can follow strict ascending orders -> offers -> riders lock ordering.
	activeOrderIDs, err := s.findRiderActiveOrderIDs(ctx, cand.riderID)
	if err != nil {
		return "", err
	}

	var outcome string
	var createdOfferID string
	var emittedEventID int64
	var emittedPayload map[string]any

	for retry := 0; retry < 3; retry++ {
		err = db.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			outcome = ""
			createdOfferID = ""
			emittedEventID = 0
			emittedPayload = nil

			// Check consumer receipt first inside tx.
			var exists bool
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS(SELECT 1 FROM consumer_receipts WHERE consumer = $1 AND event_id = $2)
			`, s.cfg.StreamGroup, msg.eventID).Scan(&exists); err != nil {
				return err
			}
			if exists {
				outcome = "ALREADY_DONE"
				return nil
			}

			// Lock all relevant orders in strictly ascending ID order.
			lockOrderIDs := uniqueSorted(append([]string{msg.orderID}, activeOrderIDs...))
			lockedOrders, err := lockOrdersAsc(ctx, tx, lockOrderIDs)
			if err != nil {
				return err
			}
			target, ok := lockedOrders[msg.orderID]
			if !ok || target.status != orders.StatusReady || target.riderID != nil || target.dispatchGen != msg.generation {
				_, _ = tx.Exec(ctx, `INSERT INTO consumer_receipts (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, s.cfg.StreamGroup, msg.eventID)
				outcome = "ORDER_NOT_ELIGIBLE"
				return nil
			}

			// Check no live pending offer already exists for this order.
			var pendingForOrder bool
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS(SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING')
			`, msg.orderID).Scan(&pendingForOrder); err != nil {
				return err
			}
			if pendingForOrder {
				_, _ = tx.Exec(ctx, `INSERT INTO consumer_receipts (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, s.cfg.StreamGroup, msg.eventID)
				outcome = "ORDER_NOT_ELIGIBLE"
				return nil
			}

			// Lock rider row AFTER orders per global lock order.
			var curLoad, capacity int
			if err := tx.QueryRow(ctx, `
				SELECT current_load, capacity FROM riders WHERE id = $1 FOR UPDATE
			`, cand.riderID).Scan(&curLoad, &capacity); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					outcome = "BUSY"
					return nil
				}
				return err
			}

			// Re-verify active assignments match what we locked; retry tx if changed concurrently.
			actualActive, err := txFindRiderActiveOrderIDs(ctx, tx, cand.riderID)
			if err != nil {
				return err
			}
			if !sameStringSet(activeOrderIDs, actualActive) {
				activeOrderIDs = actualActive
				outcome = "RETRY_LOCKSET"
				return nil
			}

			// Balance concurrent offers: unexpired pending offers count against available proposal slots
			// without incrementing current_load!
			var pendingForRider int
			if err := tx.QueryRow(ctx, `
				SELECT count(*) FROM dispatch_offers
				WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > clock_timestamp()
			`, cand.riderID).Scan(&pendingForRider); err != nil {
				return err
			}
			if curLoad+pendingForRider >= capacity {
				outcome = "BUSY"
				return nil
			}

			// Revalidate online freshness right before proposing offer (fail closed).
			freshLoc, online, _, _, fErr := s.riderSvc.GetFreshLocation(ctx, cand.riderID)
			if fErr != nil {
				return fErr
			}
			if !online {
				outcome = "OFFLINE"
				return nil
			}

			// Bonus: 2-order route batching check when rider already holds 1 active assignment.
			isBatched := false
			detourKm := 0.0
			var routePlanJSON []byte
			if curLoad >= 1 {
				if !s.cfg.BatchingEnabled || capacity < 2 || len(actualActive) != 1 {
					outcome = "BUSY"
					return nil
				}
				activeOrd := lockedOrders[actualActive[0]]
				res := geo.EvaluateTwoOrderBatch(
					freshLoc,
					geo.ActiveOrderRoute{
						OrderID: activeOrd.id,
						Status:  activeOrd.status,
						Pickup:  activeOrd.pickup,
						Dropoff: activeOrd.dropoff,
					},
					msg.orderID,
					pickup,
					dropoff,
					s.cfg.BatchMaxPickupKm,
					s.cfg.BatchMaxDropKm,
					s.cfg.BatchMaxDetourKm,
				)
				if !res.Eligible {
					outcome = "BATCH_INCOMPATIBLE"
					return nil
				}
				isBatched = true
				detourKm = res.DetourKm
				routePlanJSON, _ = json.Marshal(res.Stops)
			}

			// Insert pending offer with database-clock expiry (30s).
			offerID := ids.Prefixed("off")
			timeoutSec := int(s.cfg.OfferTimeout.Seconds())
			if timeoutSec < 1 {
				timeoutSec = 1
			}
			var expiresAt time.Time
			err = tx.QueryRow(ctx, `
				INSERT INTO dispatch_offers (
					id, order_id, rider_id, dispatch_generation, dispatch_cycle, status,
					distance_km, is_batched, detour_km, route_plan, surge_score, expires_at
				)
				VALUES ($1, $2, $3, $4, $5, 'PENDING', $6, $7, $8, $9, $10, clock_timestamp() + make_interval(secs => $11))
				RETURNING expires_at
			`, offerID, msg.orderID, cand.riderID, target.dispatchGen, target.dispatchCycle,
				geo.HaversineKm(pickup, freshLoc), isBatched, detourKm, routePlanJSON, surgeScore, timeoutSec).Scan(&expiresAt)
			if err != nil {
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) && pgErr.Code == "23505" {
					// Protected by one_pending_offer unique index.
					_, _ = tx.Exec(ctx, `INSERT INTO consumer_receipts (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, s.cfg.StreamGroup, msg.eventID)
					outcome = "ORDER_NOT_ELIGIBLE"
					return nil
				}
				return err
			}

			_, _ = tx.Exec(ctx, `
				UPDATE dispatch_jobs
				SET status = 'OFFERED', surge_score = $3, last_search_reason = 'OFFER_SENT', updated_at = clock_timestamp()
				WHERE order_id = $1 AND generation = $2
			`, msg.orderID, target.dispatchGen, surgeScore)

			newSeq := target.eventSeq + 1
			if _, err := tx.Exec(ctx, `
				UPDATE orders
				SET last_search_at = clock_timestamp(),
				    last_search_reason = 'OFFER_SENT',
				    last_search_candidates = $2,
				    surge_score = $3,
				    event_seq = $4,
				    updated_at = clock_timestamp()
				WHERE id = $1
			`, msg.orderID, candidateCount, surgeScore, newSeq); err != nil {
				return err
			}

			emittedPayload = map[string]any{
				"order_id":    msg.orderID,
				"status":      orders.StatusReady,
				"offer_id":    offerID,
				"is_batched":  isBatched,
				"surge_score": surgeScore,
				"expires_at":  expiresAt,
				"seq":         newSeq,
			}
			evBytes, _ := json.Marshal(emittedPayload)
			if err := tx.QueryRow(ctx, `
				INSERT INTO order_events (order_id, seq, event_type, payload)
				VALUES ($1, $2, 'offer', $3)
				RETURNING id
			`, msg.orderID, newSeq, evBytes).Scan(&emittedEventID); err != nil {
				return err
			}

			if _, err := tx.Exec(ctx, `
				INSERT INTO consumer_receipts (consumer, event_id) VALUES ($1, $2)
			`, s.cfg.StreamGroup, msg.eventID); err != nil {
				return err
			}
			createdOfferID = offerID
			outcome = "OFFERED"
			return nil
		})
		if err != nil {
			return "", err
		}
		if outcome != "RETRY_LOCKSET" {
			break
		}
	}

	if outcome == "OFFERED" && s.notifier != nil && emittedEventID > 0 {
		s.notifier.PublishOrderEvent(ctx, msg.orderID, emittedEventID, "offer", emittedPayload)
		s.log.Debug("offer_created", "order_id", msg.orderID, "offer_id", createdOfferID, "rider_id", cand.riderID)
	}
	return outcome, nil
}

func (s *Service) scheduleRetryTx(ctx context.Context, msg streamMsg, reason string, candidateCount int, surgeScore float64, cycleExhausted bool) error {
	return db.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM consumer_receipts WHERE consumer = $1 AND event_id = $2)
		`, s.cfg.StreamGroup, msg.eventID).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return nil
		}

		var status string
		var riderID *string
		var curGen int64
		var curCycle int
		err := tx.QueryRow(ctx, `
			SELECT status, rider_id, dispatch_generation, dispatch_cycle
			FROM orders WHERE id = $1 FOR UPDATE
		`, msg.orderID).Scan(&status, &riderID, &curGen, &curCycle)
		if err != nil || status != orders.StatusReady || riderID != nil || curGen != msg.generation {
			_, _ = tx.Exec(ctx, `INSERT INTO consumer_receipts (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, s.cfg.StreamGroup, msg.eventID)
			return nil
		}

		var attempts int
		_ = tx.QueryRow(ctx, `SELECT attempt_count FROM dispatch_jobs WHERE order_id = $1 AND generation = $2`, msg.orderID, curGen).Scan(&attempts)

		newCycle := curCycle
		delay := s.retryDelay(attempts)
		exhausted := false
		if cycleExhausted {
			newCycle++
			delay = s.cfg.DispatchCycleCooldown
		}
		if newCycle >= s.cfg.DispatchMaxCycles {
			exhausted = true
		}

		_, _ = tx.Exec(ctx, `
			UPDATE dispatch_jobs
			SET status = $3, last_search_reason = $4, surge_score = $5, updated_at = clock_timestamp()
			WHERE order_id = $1 AND generation = $2
		`, msg.orderID, curGen, boolStr(exhausted, "EXHAUSTED", "RETRY_WAIT"), reason, surgeScore)

		if exhausted {
			if _, err := tx.Exec(ctx, `
				UPDATE orders
				SET last_search_at = clock_timestamp(),
				    last_search_reason = $2,
				    last_search_candidates = $3,
				    dispatch_exhausted = TRUE,
				    surge_score = $4,
				    updated_at = clock_timestamp()
				WHERE id = $1
			`, msg.orderID, reason, candidateCount, surgeScore); err != nil {
				return err
			}
		} else {
			newGen := curGen + 1
			if _, err := tx.Exec(ctx, `
				UPDATE orders
				SET dispatch_generation = $2,
				    dispatch_cycle = $3,
				    last_search_at = clock_timestamp(),
				    last_search_reason = $4,
				    last_search_candidates = $5,
				    surge_score = $6,
				    updated_at = clock_timestamp()
				WHERE id = $1
			`, msg.orderID, newGen, newCycle, reason, candidateCount, surgeScore); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO dispatch_jobs (order_id, generation, cycle, status, attempt_count, next_run_at, last_search_reason, surge_score)
				VALUES ($1, $2, $3, 'SCHEDULED', $4, clock_timestamp() + make_interval(secs => $5), $6, $7)
			`, msg.orderID, newGen, newCycle, attempts+1, delay.Seconds(), reason, surgeScore); err != nil {
				return err
			}
			if s.metrics != nil {
				s.metrics.DispatchRetries.Add(1)
			}
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO consumer_receipts (consumer, event_id) VALUES ($1, $2)
		`, s.cfg.StreamGroup, msg.eventID)
		return err
	})
}

func (s *Service) retryDelay(attempts int) time.Duration {
	baseMs := s.cfg.DispatchRetryBase.Milliseconds()
	maxMs := s.cfg.DispatchRetryMax.Milliseconds()
	shift := min(attempts, 6)
	d := baseMs * (1 << shift)
	if d > maxMs {
		d = maxMs
	}
	// Bounded jitter (+/- 20%).
	jitter := rand.Int64N(max(1, d/5))
	return time.Duration(d+jitter) * time.Millisecond
}

func (s *Service) markReceiptOnly(ctx context.Context, eventID string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO consumer_receipts (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING
	`, s.cfg.StreamGroup, eventID)
	return err
}

// HandleAcceptOffer handles POST /api/riders/:id/offers/:offerId/accept.
// Supports empty request body. Implements strict lock order, late-accept expiry cleanup, and conditional load increment.
func (s *Service) HandleAcceptOffer(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || claims.Role != auth.RoleRider {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "only riders may accept offers", nil)
		return
	}
	riderID := strings.TrimSpace(c.Param("id"))
	offerID := strings.TrimSpace(c.Param("offerId"))
	if !ids.IsValid(riderID) || !ids.IsValid(offerID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "offer not found", nil)
		return
	}
	if claims.RiderID != riderID {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "riders may only accept their own offers", nil)
		return
	}

	var (
		orderID      string
		offerRiderID string
		err          error
	)
	err = s.pool.QueryRow(c.Request.Context(), `
		SELECT order_id, rider_id FROM dispatch_offers WHERE id = $1
	`, offerID).Scan(&orderID, &offerRiderID)
	if errors.Is(err, pgx.ErrNoRows) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "offer not found", nil)
		return
	}
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to resolve offer", nil)
		return
	}
	if offerRiderID != riderID {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "offer does not belong to this rider", nil)
		return
	}

	// Test-only failpoint to simulate a request arriving before expiry and waiting on a lock past expiry.
	if hookPtr := s.beforeAcceptCommitHook.Load(); hookPtr != nil && *hookPtr != nil {
		(*hookPtr)(c.Request.Context(), orderID, offerID, riderID)
	}

	activeOrderIDs, err := s.findRiderActiveOrderIDs(c.Request.Context(), riderID)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to inspect rider active orders", nil)
		return
	}

	type acceptResult struct {
		statusCode     int
		errCode        string
		errMsg         string
		body           map[string]any
		retryLockSet   bool
		emittedEventID int64
		emittedPayload map[string]any
		updatedBatchID string
		batchEvID      int64
		batchEvPayload map[string]any
		wakeOutbox     bool
	}
	var res acceptResult

	for retry := 0; retry < 3; retry++ {
		res = acceptResult{}
		err = db.WithTx(c.Request.Context(), s.pool, func(tx pgx.Tx) error {
			// Global lock order: orders (asc id) -> dispatch_offers (asc id) -> riders (asc id).
			lockIDs := uniqueSorted(append([]string{orderID}, activeOrderIDs...))
			lockedOrders, err := lockOrdersAsc(c.Request.Context(), tx, lockIDs)
			if err != nil {
				return err
			}
			ord, exists := lockedOrders[orderID]
			if !exists {
				res = acceptResult{statusCode: http.StatusNotFound, errCode: httpx.ErrNotFound, errMsg: "order not found"}
				return nil
			}

			var offOrderID, offRiderID, offStatus string
			var offGen int64
			var offCycle int
			var offExpires time.Time
			var isExpiredNow bool
			err = tx.QueryRow(c.Request.Context(), `
				SELECT order_id, rider_id, dispatch_generation, dispatch_cycle, status, expires_at,
				       (clock_timestamp() >= expires_at)
				FROM dispatch_offers
				WHERE id = $1
				FOR UPDATE
			`, offerID).Scan(&offOrderID, &offRiderID, &offGen, &offCycle, &offStatus, &offExpires, &isExpiredNow)
			if errors.Is(err, pgx.ErrNoRows) {
				res = acceptResult{statusCode: http.StatusNotFound, errCode: httpx.ErrNotFound, errMsg: "offer not found"}
				return nil
			}
			if err != nil {
				return err
			}
			if offRiderID != riderID || offOrderID != orderID {
				res = acceptResult{statusCode: http.StatusForbidden, errCode: httpx.ErrForbidden, errMsg: "offer ownership mismatch"}
				return nil
			}

			if offStatus != "PENDING" {
				if ord.riderID != nil {
					res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrOrderAlreadyAssigned, errMsg: "order is already assigned"}
					return nil
				}
				res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrOfferExpired, errMsg: fmt.Sprintf("offer is no longer active (%s)", offStatus)}
				return nil
			}

			if ord.riderID != nil {
				res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrOrderAlreadyAssigned, errMsg: "order is already assigned to a rider"}
				return nil
			}
			if ord.status != orders.StatusReady {
				res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrInvalidTransition, errMsg: fmt.Sprintf("order is in status %s and cannot be accepted", ord.status)}
				return nil
			}
			if ord.dispatchGen != offGen {
				res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrOfferExpired, errMsg: "offer belongs to a superseded dispatch generation"}
				return nil
			}

			// Critical late-acceptance check using authoritative database clock_timestamp() AFTER lock waits!
			if isExpiredNow {
				if _, err := s.expireOfferAndScheduleNextInTx(c.Request.Context(), tx, offerID, orderID, offGen, offCycle, ord.surgeScore); err != nil {
					return err
				}
				// Commit cleanup BEFORE returning 409 OFFER_EXPIRED!
				res = acceptResult{
					statusCode: http.StatusConflict,
					errCode:    httpx.ErrOfferExpired,
					errMsg:     "offer has expired; order is being offered to the next eligible rider",
					wakeOutbox: true,
				}
				return nil
			}

			// Lock rider row AFTER orders and offers.
			var curLoad, capacity int
			if err := tx.QueryRow(c.Request.Context(), `
				SELECT current_load, capacity FROM riders WHERE id = $1 FOR UPDATE
			`, riderID).Scan(&curLoad, &capacity); err != nil {
				return err
			}

			// Confirm active assignment set matches locked order rows (prevents deadlock & stale batch check).
			actualActive, err := txFindRiderActiveOrderIDs(c.Request.Context(), tx, riderID)
			if err != nil {
				return err
			}
			if !sameStringSet(activeOrderIDs, actualActive) {
				activeOrderIDs = actualActive
				res = acceptResult{retryLockSet: true}
				return nil
			}

			// Re-verify rider online freshness immediately before reserving capacity (fail closed).
			freshLoc, online, _, _, fErr := s.riderSvc.GetFreshLocation(c.Request.Context(), riderID)
			if fErr != nil {
				res = acceptResult{statusCode: http.StatusServiceUnavailable, errCode: httpx.ErrServiceUnavailable, errMsg: "location freshness service unavailable"}
				return nil
			}
			if !online {
				res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrRiderOffline, errMsg: "rider is offline; send a fresh location ping first"}
				return nil
			}

			// Check capacity before route evaluation.
			if curLoad >= capacity {
				res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrRiderAtCapacity, errMsg: "rider is already at maximum carrying capacity"}
				return nil
			}

			// Revalidate 2-order batch compatibility under the rider lock.
			isBatched := false
			var routePlanJSON []byte
			var routeStops []geo.RouteStop
			var batchedWithOrderID string
			if curLoad >= 1 {
				if !s.cfg.BatchingEnabled || capacity < 2 || len(actualActive) != 1 {
					res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrRiderAtCapacity, errMsg: "rider cannot accept an additional incompatible order"}
					return nil
				}
				activeOrd := lockedOrders[actualActive[0]]
				batchRes := geo.EvaluateTwoOrderBatch(
					freshLoc,
					geo.ActiveOrderRoute{
						OrderID: activeOrd.id,
						Status:  activeOrd.status,
						Pickup:  activeOrd.pickup,
						Dropoff: activeOrd.dropoff,
					},
					orderID,
					ord.pickup,
					ord.dropoff,
					s.cfg.BatchMaxPickupKm,
					s.cfg.BatchMaxDropKm,
					s.cfg.BatchMaxDetourKm,
				)
				if !batchRes.Eligible {
					// Cancel incompatible offer and re-dispatch order immediately (commit cleanup before returning 409).
					if _, err := s.expireOfferWithStatusInTx(c.Request.Context(), tx, offerID, orderID, offGen, offCycle, ord.surgeScore, "CANCELLED", batchRes.Reason); err != nil {
						return err
					}
					res = acceptResult{
						statusCode: http.StatusConflict,
						errCode:    httpx.ErrBatchIncompatible,
						errMsg:     "order is incompatible with rider's current active route",
						wakeOutbox: true,
					}
					return nil
				}
				isBatched = true
				batchedWithOrderID = activeOrd.id
				routeStops = batchRes.Stops
				routePlanJSON, _ = json.Marshal(routeStops)
			}

			// Conditional UPDATE ensures current_load < capacity atomically.
			var newLoad int
			err = tx.QueryRow(c.Request.Context(), `
				UPDATE riders
				SET current_load = current_load + 1,
				    version = version + 1,
				    updated_at = clock_timestamp()
				WHERE id = $1 AND current_load < capacity
				RETURNING current_load
			`, riderID).Scan(&newLoad)
			if errors.Is(err, pgx.ErrNoRows) {
				res = acceptResult{statusCode: http.StatusConflict, errCode: httpx.ErrRiderAtCapacity, errMsg: "rider is already at maximum capacity"}
				return nil
			}
			if err != nil {
				return err
			}

			// Mark offer accepted.
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE dispatch_offers
				SET status = 'ACCEPTED', is_batched = $2, route_plan = $3, responded_at = clock_timestamp()
				WHERE id = $1
			`, offerID, isBatched, routePlanJSON); err != nil {
				return err
			}

			// Record active assignment and immutable load audit event.
			var assignedAt time.Time
			err = tx.QueryRow(c.Request.Context(), `
				INSERT INTO assignments (order_id, rider_id, offer_id, rider_capacity, load_after_assign)
				VALUES ($1, $2, $3, $4, $5)
				RETURNING assigned_at
			`, orderID, riderID, offerID, capacity, newLoad).Scan(&assignedAt)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO rider_load_events (rider_id, order_id, event_type, delta, load_after, capacity)
				VALUES ($1, $2, 'ASSIGN', 1, $3, $4)
			`, riderID, orderID, newLoad, capacity); err != nil {
				return err
			}

			_, _ = tx.Exec(c.Request.Context(), `
				UPDATE dispatch_jobs SET status = 'ASSIGNED', updated_at = clock_timestamp()
				WHERE order_id = $1 AND generation = $2
			`, orderID, offGen)

			newSeq := ord.eventSeq + 1
			if _, err := tx.Exec(c.Request.Context(), `
				UPDATE orders
				SET rider_id = $2,
				    assigned_at = $3,
				    is_batched = $4,
				    route_plan = $5,
				    version = version + 1,
				    event_seq = $6,
				    updated_at = clock_timestamp()
				WHERE id = $1
			`, orderID, riderID, assignedAt, isBatched, routePlanJSON, newSeq); err != nil {
				return err
			}

			if batchedWithOrderID != "" {
				activeOrd := lockedOrders[batchedWithOrderID]
				aSeq := activeOrd.eventSeq + 1
				if _, err := tx.Exec(c.Request.Context(), `
					UPDATE orders
					SET is_batched = TRUE, route_plan = $2, version = version + 1, event_seq = $3, updated_at = clock_timestamp()
					WHERE id = $1
				`, batchedWithOrderID, routePlanJSON, aSeq); err != nil {
					return err
				}
				// Privacy-safe event for order A: never leak order B's ID, customer, or coordinates.
				bPayload := map[string]any{
					"order_id":   batchedWithOrderID,
					"status":     activeOrd.status,
					"rider_id":   riderID,
					"is_batched": true,
					"seq":        aSeq,
				}
				bpBytes, _ := json.Marshal(bPayload)
				var bEvID int64
				if err := tx.QueryRow(c.Request.Context(), `
					INSERT INTO order_events (order_id, seq, event_type, payload)
					VALUES ($1, $2, 'route_updated', $3)
					RETURNING id
				`, batchedWithOrderID, aSeq, bpBytes).Scan(&bEvID); err == nil {
					res.updatedBatchID = batchedWithOrderID
					res.batchEvID = bEvID
					res.batchEvPayload = bPayload
				}
			}

			var etaVal *int
			etaReason := "EN_ROUTE_PICKUP"
			if len(routeStops) > 0 {
				if distKm, _, _, ok := geo.RemainingDistanceForOrder(freshLoc, routeStops, orderID); ok {
					sec := geo.EstimateETASeconds(distKm, s.cfg.RoadFactor, s.cfg.CitySpeedKmh)
					etaVal = &sec
					etaReason = "BATCHED_ROUTE"
				}
			}
			if etaVal == nil {
				distKm := geo.HaversineKm(freshLoc, ord.pickup) + geo.HaversineKm(ord.pickup, ord.dropoff)
				sec := geo.EstimateETASeconds(distKm, s.cfg.RoadFactor, s.cfg.CitySpeedKmh)
				etaVal = &sec
			}
			stale := false
			var pos, ahead *int
			if len(routeStops) > 0 {
				if _, p, a, ok := geo.RemainingDistanceForOrder(freshLoc, routeStops, orderID); ok {
					pos = &p
					ahead = &a
				}
			}

			evPayload := map[string]any{
				"order_id":       orderID,
				"status":         orders.StatusReady,
				"rider_id":       riderID,
				"assigned_at":    assignedAt,
				"is_batched":     isBatched,
				"eta_seconds":    etaVal,
				"eta_reason":     etaReason,
				"location_stale": stale,
				"seq":            newSeq,
			}
			if pos != nil {
				evPayload["stop_order"] = *pos
			}
			if ahead != nil {
				evPayload["stops_ahead"] = *ahead
			}
			evBytes, _ := json.Marshal(evPayload)
			var evID int64
			if err := tx.QueryRow(c.Request.Context(), `
				INSERT INTO order_events (order_id, seq, event_type, payload)
				VALUES ($1, $2, 'assigned', $3)
				RETURNING id
			`, orderID, newSeq, evBytes).Scan(&evID); err != nil {
				return err
			}

			body := map[string]any{
				"offer_id":     offerID,
				"order_id":     orderID,
				"rider_id":     riderID,
				"status":       "ACCEPTED",
				"order_status": orders.StatusReady,
				"current_load": newLoad,
				"capacity":     capacity,
				"assigned_at":  assignedAt,
				"is_batched":   isBatched,
				"eta_seconds":  etaVal,
				"eta_reason":   etaReason,
			}
			if len(routeStops) > 0 {
				body["route_stops"] = routeStops
			}
			res = acceptResult{
				statusCode:     http.StatusOK,
				body:           body,
				emittedEventID: evID,
				emittedPayload: evPayload,
			}
			return nil
		})
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				httpx.WriteError(c, http.StatusConflict, httpx.ErrOrderAlreadyAssigned, "order is already assigned", nil)
				return
			}
			httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to accept offer", nil)
			return
		}
		if !res.retryLockSet {
			break
		}
	}

	if res.wakeOutbox && s.notifier != nil {
		s.notifier.NotifyOrderReady(c.Request.Context())
	}
	if res.errCode != "" {
		if res.errCode == httpx.ErrOfferExpired && s.metrics != nil {
			s.metrics.DispatchTimeouts.Add(1)
		}
		httpx.WriteError(c, res.statusCode, res.errCode, res.errMsg, nil)
		return
	}

	if s.metrics != nil {
		s.metrics.DispatchAssigns.Add(1)
	}
	if s.notifier != nil {
		s.notifier.SyncRiderActiveOrder(c.Request.Context(), riderID, orderID, true)
		if res.emittedEventID > 0 {
			s.notifier.PublishOrderEvent(c.Request.Context(), orderID, res.emittedEventID, "assigned", res.emittedPayload)
		}
		if res.updatedBatchID != "" && res.batchEvID > 0 {
			s.notifier.PublishOrderEvent(c.Request.Context(), res.updatedBatchID, res.batchEvID, "route_updated", res.batchEvPayload)
		}
	}
	c.JSON(res.statusCode, res.body)
}

// HandleRejectOffer handles POST /api/riders/:id/offers/:offerId/reject for immediate cascade to next rider.
func (s *Service) HandleRejectOffer(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || claims.Role != auth.RoleRider {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "only riders may reject offers", nil)
		return
	}
	riderID := strings.TrimSpace(c.Param("id"))
	offerID := strings.TrimSpace(c.Param("offerId"))
	if !ids.IsValid(riderID) || !ids.IsValid(offerID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "offer not found", nil)
		return
	}
	if claims.RiderID != riderID {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "riders may only reject their own offers", nil)
		return
	}

	var orderID, offerRiderID string
	if err := s.pool.QueryRow(c.Request.Context(), `
		SELECT order_id, rider_id FROM dispatch_offers WHERE id = $1
	`, offerID).Scan(&orderID, &offerRiderID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "offer not found", nil)
			return
		}
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load offer", nil)
		return
	}
	if offerRiderID != riderID {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "offer does not belong to this rider", nil)
		return
	}

	var (
		rejected  bool
		errCode   string
		errMsg    string
		errStatus int
	)
	err := db.WithTx(c.Request.Context(), s.pool, func(tx pgx.Tx) error {
		lockedOrders, err := lockOrdersAsc(c.Request.Context(), tx, []string{orderID})
		if err != nil {
			return err
		}
		ord, ok := lockedOrders[orderID]
		if !ok {
			errStatus, errCode, errMsg = http.StatusNotFound, httpx.ErrNotFound, "order not found"
			return nil
		}

		var offStatus string
		var offGen int64
		var offCycle int
		if err := tx.QueryRow(c.Request.Context(), `
			SELECT status, dispatch_generation, dispatch_cycle
			FROM dispatch_offers WHERE id = $1 FOR UPDATE
		`, offerID).Scan(&offStatus, &offGen, &offCycle); err != nil {
			errStatus, errCode, errMsg = http.StatusNotFound, httpx.ErrNotFound, "offer not found"
			return nil
		}
		if offStatus != "PENDING" {
			errStatus, errCode, errMsg = http.StatusConflict, httpx.ErrOfferExpired, fmt.Sprintf("offer is already %s", offStatus)
			return nil
		}
		if ord.status != orders.StatusReady || ord.riderID != nil {
			errStatus, errCode, errMsg = http.StatusConflict, httpx.ErrOrderAlreadyAssigned, "order is no longer awaiting dispatch"
			return nil
		}

		if _, err := s.expireOfferWithStatusInTx(c.Request.Context(), tx, offerID, orderID, offGen, offCycle, ord.surgeScore, "REJECTED", "RIDER_REJECTED"); err != nil {
			return err
		}
		rejected = true
		return nil
	})
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to reject offer", nil)
		return
	}
	if errCode != "" {
		httpx.WriteError(c, errStatus, errCode, errMsg, nil)
		return
	}
	if rejected {
		if s.metrics != nil {
			s.metrics.DispatchRejects.Add(1)
		}
		if s.notifier != nil {
			s.notifier.NotifyOrderReady(c.Request.Context())
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"offer_id": offerID,
		"order_id": orderID,
		"rider_id": riderID,
		"status":   "REJECTED",
	})
}

func (s *Service) expireOfferAndScheduleNextInTx(ctx context.Context, tx pgx.Tx, offerID, orderID string, gen int64, cycle int, surgeScore float64) (bool, error) {
	return s.expireOfferWithStatusInTx(ctx, tx, offerID, orderID, gen, cycle, surgeScore, "EXPIRED", "OFFER_TIMEOUT")
}

func (s *Service) expireOfferWithStatusInTx(ctx context.Context, tx pgx.Tx, offerID, orderID string, gen int64, cycle int, surgeScore float64, newOfferStatus, reason string) (bool, error) {
	// Exactly one guarded transition from PENDING -> EXPIRED/REJECTED/CANCELLED schedules the next generation.
	tag, err := tx.Exec(ctx, `
		UPDATE dispatch_offers
		SET status = $2, responded_at = clock_timestamp()
		WHERE id = $1 AND status = 'PENDING'
	`, offerID, newOfferStatus)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}

	_, _ = tx.Exec(ctx, `
		UPDATE dispatch_jobs
		SET status = 'RETRY_WAIT', last_search_reason = $3, updated_at = clock_timestamp()
		WHERE order_id = $1 AND generation = $2
	`, orderID, gen, reason)

	newGen := gen + 1
	if _, err := tx.Exec(ctx, `
		UPDATE orders
		SET dispatch_generation = $2, last_search_reason = $3, updated_at = clock_timestamp()
		WHERE id = $1 AND status = 'READY' AND rider_id IS NULL
	`, orderID, newGen, reason); err != nil {
		return false, err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO dispatch_jobs (order_id, generation, cycle, status, next_run_at, last_search_reason, surge_score)
		VALUES ($1, $2, $3, 'SCHEDULED', clock_timestamp(), $4, $5)
	`, orderID, newGen, cycle, reason, surgeScore); err != nil {
		return false, err
	}

	payload, _ := json.Marshal(map[string]any{
		"order_id":   orderID,
		"generation": newGen,
		"cycle":      cycle,
		"event_type": "offer.retry",
		"reason":     reason,
	})
	logicalKey := fmt.Sprintf("dispatch:%s:gen:%d", orderID, newGen)
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (logical_key, stream_name, event_type, aggregate_id, payload)
		VALUES ($1, $2, 'offer.retry', $3, $4)
		ON CONFLICT (logical_key) DO NOTHING
	`, logicalKey, s.cfg.StreamName, orderID, payload); err != nil {
		return false, err
	}
	return true, nil
}

// RunExpirySweeper expires overdue PENDING offers using parent-order-first SKIP LOCKED and cascades to next rider.
func (s *Service) RunExpirySweeper(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.ExpiryPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweepExpiredOffers(ctx)
		}
	}
}

func (s *Service) sweepExpiredOffers(ctx context.Context) {
	// Discover candidate order IDs first, then lock parent order row first with SKIP LOCKED.
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT order_id
		FROM dispatch_offers
		WHERE status = 'PENDING' AND expires_at <= clock_timestamp()
		ORDER BY order_id ASC
		LIMIT 64
	`)
	if err != nil {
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

	anyExpired := false
	for _, oid := range orderIDs {
		expired := false
		_ = db.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			var status string
			var riderID *string
			var curGen int64
			var curCycle int
			var surgeScore float64
			err := tx.QueryRow(ctx, `
				SELECT status, rider_id, dispatch_generation, dispatch_cycle, surge_score
				FROM orders
				WHERE id = $1
				FOR UPDATE SKIP LOCKED
			`, oid).Scan(&status, &riderID, &curGen, &curCycle, &surgeScore)
			if err != nil {
				return nil
			}
			var offID string
			var offGen int64
			var offCycle int
			err = tx.QueryRow(ctx, `
				SELECT id, dispatch_generation, dispatch_cycle
				FROM dispatch_offers
				WHERE order_id = $1 AND status = 'PENDING' AND expires_at <= clock_timestamp()
				ORDER BY id ASC
				FOR UPDATE
				LIMIT 1
			`, oid).Scan(&offID, &offGen, &offCycle)
			if err != nil {
				return nil
			}
			if status != orders.StatusReady || riderID != nil {
				_, _ = tx.Exec(ctx, `UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = clock_timestamp() WHERE id = $1 AND status = 'PENDING'`, offID)
				return nil
			}
			ok, err := s.expireOfferAndScheduleNextInTx(ctx, tx, offID, oid, curGen, offCycle, surgeScore)
			if err == nil && ok {
				expired = true
			}
			return err
		})
		if expired {
			anyExpired = true
			if s.metrics != nil {
				s.metrics.DispatchTimeouts.Add(1)
			}
		}
	}
	if anyExpired && s.notifier != nil {
		s.notifier.NotifyOrderReady(ctx)
	}
}

// RunReconciler dispatches due scheduled retry jobs AND recovers any READY unassigned order
// that lost its Redis Stream entry or missed an outbox event.
func (s *Service) RunReconciler(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.ReconcilePollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.supplyWake:
			// Fresh rider appeared online; accelerate waiting retries immediately.
			s.dispatchDueJobs(ctx, true)
		case <-ticker.C:
			s.dispatchDueJobs(ctx, false)
			s.reconcileOrphanReadyOrders(ctx)
		}
	}
}

func (s *Service) dispatchDueJobs(ctx context.Context, supplyEvent bool) {
	rows, err := s.pool.Query(ctx, `
		SELECT order_id, generation, cycle
		FROM dispatch_jobs
		WHERE status = 'SCHEDULED'
		  AND ($1::bool OR next_run_at <= clock_timestamp())
		ORDER BY surge_score DESC, next_run_at ASC, order_id ASC
		LIMIT 64
	`, supplyEvent)
	if err != nil {
		return
	}
	type jobRef struct {
		orderID string
		gen     int64
		cycle   int
	}
	var jobs []jobRef
	for rows.Next() {
		var j jobRef
		if err := rows.Scan(&j.orderID, &j.gen, &j.cycle); err == nil {
			jobs = append(jobs, j)
		}
	}
	rows.Close()

	anyQueued := false
	for _, j := range jobs {
		queued := false
		_ = db.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			var status string
			var riderID *string
			var curGen int64
			err := tx.QueryRow(ctx, `
				SELECT status, rider_id, dispatch_generation
				FROM orders WHERE id = $1 FOR UPDATE SKIP LOCKED
			`, j.orderID).Scan(&status, &riderID, &curGen)
			if err != nil || status != orders.StatusReady || riderID != nil || curGen != j.gen {
				return nil
			}
			// Guard against racing an active pending offer.
			var hasPending bool
			_ = tx.QueryRow(ctx, `
				SELECT EXISTS(SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING' AND expires_at > clock_timestamp())
			`, j.orderID).Scan(&hasPending)
			if hasPending {
				return nil
			}
			logicalKey := fmt.Sprintf("dispatch:%s:gen:%d", j.orderID, curGen)
			payload, _ := json.Marshal(map[string]any{
				"order_id":   j.orderID,
				"generation": curGen,
				"cycle":      j.cycle,
				"event_type": "offer.retry",
			})
			tag, err := tx.Exec(ctx, `
				INSERT INTO outbox (logical_key, stream_name, event_type, aggregate_id, payload)
				VALUES ($1, $2, 'offer.retry', $3, $4)
				ON CONFLICT (logical_key) DO NOTHING
			`, logicalKey, s.cfg.StreamName, j.orderID, payload)
			if err != nil {
				return err
			}
			if tag.RowsAffected() > 0 {
				_, _ = tx.Exec(ctx, `
					UPDATE dispatch_jobs SET status = 'PROCESSING', updated_at = clock_timestamp()
					WHERE order_id = $1 AND generation = $2 AND status = 'SCHEDULED'
				`, j.orderID, curGen)
				queued = true
			}
			return nil
		})
		if queued {
			anyQueued = true
		}
	}
	if anyQueued && s.notifier != nil {
		s.notifier.NotifyOrderReady(ctx)
	}
}

func (s *Service) reconcileOrphanReadyOrders(ctx context.Context) {
	rows, err := s.pool.Query(ctx, `
		SELECT o.id
		FROM orders o
		WHERE o.status = 'READY'
		  AND o.rider_id IS NULL
		  AND o.dispatch_exhausted = FALSE
		  AND o.updated_at <= clock_timestamp() - interval '3 seconds'
		  AND NOT EXISTS (
		      SELECT 1 FROM dispatch_offers f
		      WHERE f.order_id = o.id AND f.status = 'PENDING' AND f.expires_at > clock_timestamp()
		  )
		  AND NOT EXISTS (
		      SELECT 1 FROM outbox b
		      WHERE b.aggregate_id = o.id AND b.published_at IS NULL
		  )
		  AND NOT EXISTS (
		      SELECT 1 FROM dispatch_jobs j
		      WHERE j.order_id = o.id AND j.generation = o.dispatch_generation
		        AND j.status = 'SCHEDULED' AND j.next_run_at > clock_timestamp()
		  )
		ORDER BY o.updated_at ASC, o.id ASC
		LIMIT 64
	`)
	if err != nil {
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

	anyQueued := false
	for _, oid := range orderIDs {
		queued := false
		_ = db.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			var status string
			var riderID *string
			var curGen int64
			var curCycle int
			var surgeScore float64
			err := tx.QueryRow(ctx, `
				SELECT status, rider_id, dispatch_generation, dispatch_cycle, surge_score
				FROM orders WHERE id = $1 FOR UPDATE SKIP LOCKED
			`, oid).Scan(&status, &riderID, &curGen, &curCycle, &surgeScore)
			if err != nil || status != orders.StatusReady || riderID != nil {
				return nil
			}
			var hasLiveOffer bool
			_ = tx.QueryRow(ctx, `
				SELECT EXISTS(SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING' AND expires_at > clock_timestamp())
			`, oid).Scan(&hasLiveOffer)
			if hasLiveOffer {
				return nil
			}
			newGen := curGen + 1
			_, _ = tx.Exec(ctx, `
				UPDATE orders SET dispatch_generation = $2, updated_at = clock_timestamp() WHERE id = $1
			`, oid, newGen)
			_, _ = tx.Exec(ctx, `
				INSERT INTO dispatch_jobs (order_id, generation, cycle, status, next_run_at, last_search_reason, surge_score)
				VALUES ($1, $2, $3, 'SCHEDULED', clock_timestamp(), 'RECONCILED', $4)
			`, oid, newGen, curCycle, surgeScore)
			logicalKey := fmt.Sprintf("dispatch:%s:gen:%d", oid, newGen)
			payload, _ := json.Marshal(map[string]any{
				"order_id":   oid,
				"generation": newGen,
				"cycle":      curCycle,
				"event_type": "order.reconcile",
			})
			if _, err := tx.Exec(ctx, `
				INSERT INTO outbox (logical_key, stream_name, event_type, aggregate_id, payload)
				VALUES ($1, $2, 'order.reconcile', $3, $4)
				ON CONFLICT (logical_key) DO NOTHING
			`, logicalKey, s.cfg.StreamName, oid, payload); err != nil {
				return err
			}
			queued = true
			return nil
		})
		if queued {
			anyQueued = true
		}
	}
	if anyQueued && s.notifier != nil {
		s.notifier.NotifyOrderReady(ctx)
	}
}

// HandleAdminRedispatch handles POST /api/admin/orders/:id/redispatch (audited ops retry path).
func (s *Service) HandleAdminRedispatch(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || claims.Role != auth.RoleAdmin {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "admin access required", nil)
		return
	}
	orderID := strings.TrimSpace(c.Param("id"))
	if !ids.IsValid(orderID) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "order not found", nil)
		return
	}
	var newGen int64
	var errCode, errMsg string
	var errStatus int

	err := db.WithTx(c.Request.Context(), s.pool, func(tx pgx.Tx) error {
		var status string
		var riderID *string
		var curGen int64
		var curCycle int
		var surgeScore float64
		err := tx.QueryRow(c.Request.Context(), `
			SELECT status, rider_id, dispatch_generation, dispatch_cycle, surge_score
			FROM orders WHERE id = $1 FOR UPDATE
		`, orderID).Scan(&status, &riderID, &curGen, &curCycle, &surgeScore)
		if errors.Is(err, pgx.ErrNoRows) {
			errStatus, errCode, errMsg = http.StatusNotFound, httpx.ErrNotFound, "order not found"
			return nil
		}
		if err != nil {
			return err
		}
		if status != orders.StatusReady || riderID != nil {
			errStatus, errCode, errMsg = http.StatusConflict, httpx.ErrInvalidTransition, "only unassigned READY orders can be redispatched"
			return nil
		}
		_, _ = tx.Exec(c.Request.Context(), `
			UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = clock_timestamp()
			WHERE order_id = $1 AND status = 'PENDING'
		`, orderID)
		newGen = curGen + 1
		newCycle := curCycle + 1
		if _, err := tx.Exec(c.Request.Context(), `
			UPDATE orders
			SET dispatch_generation = $2, dispatch_cycle = $3, dispatch_exhausted = FALSE, updated_at = clock_timestamp()
			WHERE id = $1
		`, orderID, newGen, newCycle); err != nil {
			return err
		}
		_, _ = tx.Exec(c.Request.Context(), `
			INSERT INTO order_status_logs (order_id, from_status, to_status, actor_id, actor_role, reason, dispatch_generation)
			VALUES ($1, 'READY', 'READY', $2, 'admin', 'ADMIN_REDISPATCH', $3)
		`, orderID, claims.Subject, newGen)
		_, _ = tx.Exec(c.Request.Context(), `
			INSERT INTO dispatch_jobs (order_id, generation, cycle, status, next_run_at, last_search_reason, surge_score)
			VALUES ($1, $2, $3, 'SCHEDULED', clock_timestamp(), 'ADMIN_REDISPATCH', $4)
		`, orderID, newGen, newCycle, surgeScore)
		logicalKey := fmt.Sprintf("dispatch:%s:gen:%d", orderID, newGen)
		payload, _ := json.Marshal(map[string]any{
			"order_id":   orderID,
			"generation": newGen,
			"cycle":      newCycle,
			"event_type": "order.ready",
		})
		_, err = tx.Exec(c.Request.Context(), `
			INSERT INTO outbox (logical_key, stream_name, event_type, aggregate_id, payload)
			VALUES ($1, $2, 'order.ready', $3, $4)
		`, logicalKey, s.cfg.StreamName, orderID, payload)
		return err
	})
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to schedule redispatch", nil)
		return
	}
	if errCode != "" {
		httpx.WriteError(c, errStatus, errCode, errMsg, nil)
		return
	}
	if s.notifier != nil {
		s.notifier.NotifyOrderReady(c.Request.Context())
	}
	c.JSON(http.StatusOK, gin.H{"order_id": orderID, "dispatch_generation": newGen, "status": "REDISPATCH_SCHEDULED"})
}

// computeSurgeScoreForCell computes bounded surge pressure = READY demand / fresh available rider slots in cell.
// Explicitly handles zero supply without divide-by-zero. Never alters order prices.
func (s *Service) computeSurgeScoreForCell(ctx context.Context, cell string) (score float64, demand int, supplySlots int, supplyStatus string) {
	windowSec := int(s.cfg.SurgeWindow.Seconds())
	if windowSec < 60 {
		windowSec = 60
	}
	_ = s.pool.QueryRow(ctx, `
		SELECT count(*)
		FROM orders
		WHERE surge_cell = $1
		  AND status = 'READY'
		  AND rider_id IS NULL
		  AND COALESCE(ready_at, created_at) >= clock_timestamp() - make_interval(secs => $2)
	`, cell, windowSec).Scan(&demand)

	// Parse cell bounds for fresh supply counting.
	parts := strings.Split(cell, ":")
	if len(parts) == 2 {
		latIdx, e1 := strconv.ParseInt(parts[0], 10, 64)
		lngIdx, e2 := strconv.ParseInt(parts[1], 10, 64)
		if e1 == nil && e2 == nil {
			centerLat := (float64(latIdx) + 0.5) * s.cfg.SurgeCellDegrees
			centerLng := (float64(lngIdx) + 0.5) * s.cfg.SurgeCellDegrees
			searchRadius := math.Max(2.0, s.cfg.SurgeCellDegrees*111.32*0.8)
			locs, err := s.rdb.GeoSearchLocation(ctx, redisx.KeyRidersGeo, &redis.GeoSearchLocationQuery{
				GeoSearchQuery: redis.GeoSearchQuery{
					Longitude:  centerLng,
					Latitude:   centerLat,
					Radius:     searchRadius,
					RadiusUnit: "km",
					Count:      200,
				},
			}).Result()
			if err == nil && len(locs) > 0 {
				var onlineIDs []string
				for _, l := range locs {
					_, online, _, _, fe := s.riderSvc.GetFreshLocation(ctx, l.Name)
					if fe == nil && online {
						onlineIDs = append(onlineIDs, l.Name)
					}
				}
				if len(onlineIDs) > 0 {
					_ = s.pool.QueryRow(ctx, `
						SELECT COALESCE(SUM(GREATEST(r.capacity - r.current_load - COALESCE(p.cnt, 0), 0)), 0)
						FROM riders r
						LEFT JOIN (
							SELECT rider_id, count(*)::int AS cnt
							FROM dispatch_offers
							WHERE status = 'PENDING' AND expires_at > clock_timestamp()
							GROUP BY rider_id
						) p ON p.rider_id = r.id
						WHERE r.id = ANY($1)
					`, onlineIDs).Scan(&supplySlots)
				}
			}
		}
	}

	if supplySlots == 0 {
		if demand > 0 {
			return s.cfg.SurgeMaxScore, demand, 0, "NO_SUPPLY"
		}
		return 1.0, 0, 0, "IDLE_NO_SUPPLY"
	}
	ratio := float64(demand) / float64(supplySlots)
	score = math.Max(1.0, math.Min(s.cfg.SurgeMaxScore, ratio))
	return score, demand, supplySlots, "ACTIVE"
}

// HandleAdminSurge handles GET /api/admin/surge returning live per-cell surge metrics.
func (s *Service) HandleAdminSurge(c *gin.Context) {
	claims, ok := auth.GetClaims(c)
	if !ok || claims.Role != auth.RoleAdmin {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "admin access required", nil)
		return
	}
	rows, err := s.pool.Query(c.Request.Context(), `
		SELECT DISTINCT surge_cell FROM orders WHERE status = 'READY' AND rider_id IS NULL AND surge_cell IS NOT NULL
	`)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load surge cells", nil)
		return
	}
	var cells []string
	for rows.Next() {
		var cell string
		if err := rows.Scan(&cell); err == nil {
			cells = append(cells, cell)
		}
	}
	rows.Close()

	out := make([]map[string]any, 0, len(cells))
	for _, cell := range cells {
		score, demand, supply, status := s.computeSurgeScoreForCell(c.Request.Context(), cell)
		out = append(out, map[string]any{
			"cell":          cell,
			"surge_score":   score,
			"ready_demand":  demand,
			"supply_slots":  supply,
			"supply_status": status,
		})
	}
	c.JSON(http.StatusOK, gin.H{"surge_enabled": s.cfg.SurgeEnabled, "cells": out})
}

type lockedOrder struct {
	id            string
	status        string
	riderID       *string
	dispatchGen   int64
	dispatchCycle int
	eventSeq      int64
	pickup        geo.Point
	dropoff       geo.Point
	surgeScore    float64
}

func lockOrdersAsc(ctx context.Context, tx pgx.Tx, orderIDs []string) (map[string]lockedOrder, error) {
	out := make(map[string]lockedOrder, len(orderIDs))
	if len(orderIDs) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT id, status, rider_id, dispatch_generation, dispatch_cycle, event_seq,
		       pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, surge_score
		FROM orders
		WHERE id = ANY($1)
		ORDER BY id ASC
		FOR UPDATE
	`, orderIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var o lockedOrder
		if err := rows.Scan(
			&o.id, &o.status, &o.riderID, &o.dispatchGen, &o.dispatchCycle, &o.eventSeq,
			&o.pickup.Lat, &o.pickup.Lng, &o.dropoff.Lat, &o.dropoff.Lng, &o.surgeScore,
		); err != nil {
			return nil, err
		}
		out[o.id] = o
	}
	return out, rows.Err()
}

func (s *Service) findRiderActiveOrderIDs(ctx context.Context, riderID string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT order_id FROM assignments WHERE rider_id = $1 AND released_at IS NULL ORDER BY order_id ASC
	`, riderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var oid string
		if err := rows.Scan(&oid); err == nil {
			out = append(out, oid)
		}
	}
	return out, rows.Err()
}

func txFindRiderActiveOrderIDs(ctx context.Context, tx pgx.Tx, riderID string) ([]string, error) {
	rows, err := tx.Query(ctx, `
		SELECT order_id FROM assignments WHERE rider_id = $1 AND released_at IS NULL ORDER BY order_id ASC
	`, riderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var oid string
		if err := rows.Scan(&oid); err == nil {
			out = append(out, oid)
		}
	}
	return out, rows.Err()
}

func uniqueSorted(in []string) []string {
	cp := make([]string, len(in))
	copy(cp, in)
	sort.Strings(cp)
	out := make([]string, 0, len(cp))
	for _, s := range cp {
		if len(out) == 0 || out[len(out)-1] != s {
			out = append(out, s)
		}
	}
	return out
}

func sameStringSet(a, b []string) bool {
	sa := uniqueSorted(a)
	sb := uniqueSorted(b)
	if len(sa) != len(sb) {
		return false
	}
	for i := range sa {
		if sa[i] != sb[i] {
			return false
		}
	}
	return true
}

func boolStr(cond bool, t, f string) string {
	if cond {
		return t
	}
	return f
}
