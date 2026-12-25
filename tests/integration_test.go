package tests

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/dispatch"
	"tomato-live/internal/docs"
	"tomato-live/internal/eval"
	"tomato-live/internal/httpx"
	"tomato-live/internal/orders"
	"tomato-live/internal/payments"
	"tomato-live/internal/platform/db"
	"tomato-live/internal/platform/logger"
	"tomato-live/internal/platform/metrics"
	"tomato-live/internal/platform/redisx"
	"tomato-live/internal/riders"
	"tomato-live/internal/support"
	"tomato-live/internal/tracking"
)

type testCluster struct {
	pool       *pgxpool.Pool
	rdb        *redis.Client
	cfg        config.Config
	srv1       *httptest.Server
	srv2       *httptest.Server
	disp1      *dispatch.Service
	disp2      *dispatch.Service
	rider1     *riders.Service
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	adminToken string
}

type actorResp struct {
	Riders []struct {
		ID       string `json:"id"`
		Token    string `json:"token"`
		Capacity int    `json:"capacity"`
	} `json:"riders"`
	Restaurants []struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	} `json:"restaurants"`
	Customers []struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	} `json:"customers"`
}

func requireIntegration(t *testing.T) (string, string) {
	t.Helper()
	dbURL := os.Getenv("DATABASE_URL")
	redisURL := os.Getenv("REDIS_URL")
	if os.Getenv("INTEGRATION_TEST") != "1" {
		if dbURL == "" || redisURL == "" {
			t.Skip("set INTEGRATION_TEST=1 with DATABASE_URL and REDIS_URL to run integration tests")
		}
	}
	if dbURL == "" || redisURL == "" {
		t.Fatal("INTEGRATION_TEST=1 requires DATABASE_URL and REDIS_URL")
	}
	return dbURL, redisURL
}

func newTestCluster(t *testing.T, mutate func(*config.Config)) *testCluster {
	t.Helper()
	dbURL, redisURL := requireIntegration(t)

	ctx := context.Background()
	pool, err := db.Open(ctx, dbURL, 25, 4)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate postgres: %v", err)
	}
	rdb, err := redisx.Open(ctx, redisURL)
	if err != nil {
		t.Fatalf("open redis: %v", err)
	}

	// Clean state for deterministic isolated test execution.
	if _, err := pool.Exec(ctx, `
		TRUNCATE payment_events, order_events, consumer_receipts, outbox,
		         rider_load_events, assignments, dispatch_offers, dispatch_jobs,
		         idempotency_keys, order_status_logs, orders, riders, restaurants, users
		CASCADE
	`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush redis: %v", err)
	}

	cfg := config.Config{
		Port:                    "0",
		InstanceID:              "test-1",
		Env:                     "evaluation",
		LogLevel:                "error",
		DatabaseURL:             dbURL,
		RedisURL:                redisURL,
		JWTSecret:               "integration-test-jwt-secret-32-chars!!",
		JWTIssuer:               "tomato-live",
		JWTAudience:             "tomato-live-api",
		JWTTTL:                  2 * time.Hour,
		WebhookSecret:           "whsec_aiopen_r2_test",
		WebhookTolerance:        300 * time.Second,
		WebhookReplayStatus:     409,
		EnableEvalHooks:         true,
		DispatchRadiusKm:        5.0,
		DispatchMaxRadiusKm:     15.0,
		DispatchCandidateCnt:    64,
		OfferTimeout:            30 * time.Second,
		RiderOfflineAfter:       60 * time.Second,
		DispatchRetryBase:       200 * time.Millisecond,
		DispatchRetryMax:        2 * time.Second,
		DispatchCycleCooldown:   2 * time.Second,
		DispatchMaxCycles:       10,
		DispatchWorkerCount:     4,
		OutboxPollInterval:      50 * time.Millisecond,
		OutboxLeaseDuration:     5 * time.Second,
		ExpiryPollInterval:      100 * time.Millisecond,
		ReconcilePollInterval:   300 * time.Millisecond,
		LocationSnapshotEvery:   1 * time.Second,
		PresenceSweepEvery:      500 * time.Millisecond,
		CitySpeedKmh:            25.0,
		RoadFactor:              1.3,
		DefaultCurrency:         "INR",
		LLMProvider:             "none",
		LLMTimeout:              5 * time.Second,
		SupportPrepDelay:        10 * time.Minute,
		SupportStationary:       180 * time.Second,
		SupportStationaryM:      50.0,
		SupportTimeoutCnt:       2,
		BatchingEnabled:         true,
		BatchMaxPickupKm:        1.5,
		BatchMaxDropKm:          2.0,
		BatchMaxDetourKm:        2.5,
		SurgeEnabled:            true,
		SurgeWindow:             10 * time.Minute,
		SurgeMaxScore:           3.0,
		SurgeCellDegrees:        0.02,
		RateLimitEnabled:        true,
		RateLimitFailMode:       "fail_open",
		RateLimitAuthPerMin:     1000,
		RateLimitOrdersPerMin:   5000,
		RateLimitLocationPerMin: 5000,
		RateLimitOffersPerMin:   5000,
		RateLimitSupportPerMin:  1000,
		RateLimitEvalPerMin:     1000,
		RateLimitDefaultPerMin:  5000,
		SSEHeartbeatInterval:    5 * time.Second,
		StreamName:              "dispatch:orders",
		StreamGroup:             "dispatch-workers",
		TestFaultHooks:          true,
	}
	if mutate != nil {
		mutate(&cfg)
	}

	buildInstance := func(id string) (*httptest.Server, *dispatch.Service, *riders.Service, *auth.Service) {
		instCfg := cfg
		instCfg.InstanceID = id
		log := logger.New("error", id)
		m := metrics.New()
		r := buildTestEngine(instCfg, pool, rdb, log, m)
		return httptest.NewServer(r.engine), r.disp, r.rider, r.authSvc
	}

	srv1, disp1, rider1, authSvc := buildInstance("test-api-1")
	srv2, disp2, rider2, _ := buildInstance("test-api-2")

	// Provision one admin for admin endpoint tests.
	adminID, err := auth.ProvisionAdmin(ctx, pool, "admin@test.local", "SuperSecretAdmin123!", "Test Admin")
	if err != nil {
		t.Fatalf("provision admin: %v", err)
	}
	adminTok, err := authSvc.IssueToken(adminID, "admin@test.local", auth.RoleAdmin, "", "")
	if err != nil {
		t.Fatalf("issue admin token: %v", err)
	}

	wCtx, wCancel := context.WithCancel(context.Background())
	tc := &testCluster{
		pool:       pool,
		rdb:        rdb,
		cfg:        cfg,
		srv1:       srv1,
		srv2:       srv2,
		disp1:      disp1,
		disp2:      disp2,
		rider1:     rider1,
		cancel:     wCancel,
		adminToken: adminTok,
	}
	start := func(fn func(context.Context)) {
		tc.wg.Add(1)
		go func() {
			defer tc.wg.Done()
			fn(wCtx)
		}()
	}
	start(disp1.RunOutboxRelay)
	start(disp1.RunWorkers)
	start(disp1.RunExpirySweeper)
	start(disp1.RunReconciler)
	start(rider1.RunPresenceSweeper)
	start(disp2.RunOutboxRelay)
	start(disp2.RunWorkers)
	start(disp2.RunExpirySweeper)
	start(disp2.RunReconciler)
	start(rider2.RunPresenceSweeper)

	t.Cleanup(func() {
		tc.assertInvariants(t)
		tc.cancel()
		tc.wg.Wait()
		tc.srv1.Close()
		tc.srv2.Close()
		_ = tc.rdb.Close()
		tc.pool.Close()
	})
	return tc
}

type builtEngine struct {
	engine  *gin.Engine
	disp    *dispatch.Service
	rider   *riders.Service
	authSvc *auth.Service
}

func buildTestEngine(cfg config.Config, pool *pgxpool.Pool, rdb *redis.Client, log *slog.Logger, m *metrics.Registry) builtEngine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.HandleMethodNotAllowed = true
	r.NoRoute(func(c *gin.Context) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "route not found", nil)
	})
	r.NoMethod(func(c *gin.Context) {
		httpx.WriteError(c, http.StatusMethodNotAllowed, httpx.ErrMethodNotAllowed, "method not allowed", nil)
	})
	r.Use(httpx.RequestIDMiddleware(), httpx.BodyLimitMiddleware(httpx.MaxBodyBytes), httpx.RecoveryMiddleware(log))

	rl := httpx.NewRateLimiter(rdb, cfg.RateLimitEnabled, cfg.RateLimitFailMode, log, m)
	authSvc := auth.NewService(pool, cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTAudience, cfg.JWTTTL)
	hub := tracking.NewHub(pool, rdb, cfg, log, m)
	riderSvc := riders.NewService(pool, rdb, cfg, log, m, hub)
	orderSvc := orders.NewService(pool, cfg, hub, riderSvc)
	hub.SetOrderService(orderSvc)
	paySvc := payments.NewService(pool, cfg.WebhookSecret, cfg.WebhookTolerance, cfg.WebhookReplayStatus, hub, m)
	dispSvc := dispatch.NewService(pool, rdb, cfg, log, m, riderSvc, orderSvc, hub, hub.WakeChan())
	suppSvc := support.NewService(pool, cfg, orderSvc, riderSvc)

	r.GET("/healthz", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })
	r.GET("/readyz", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ready"}) })
	docs.Register(r)

	ag := r.Group("/api/auth")
	ag.POST("/register", authSvc.HandleRegister)
	ag.POST("/login", authSvc.HandleLogin)
	ag.GET("/me", authSvc.RequireAuth(), authSvc.HandleMe)

	r.POST("/api/payments/webhook", paySvc.HandleWebhook)
	if cfg.EnableEvalHooks {
		eh := eval.NewHandler(pool, rdb, authSvc, cfg.RiderOfflineAfter)
		r.POST("/api/eval/actors", eh.HandleSeedActors)
	}

	api := r.Group("/api", authSvc.RequireAuth())
	ordRL := rl.Limit("orders", cfg.RateLimitOrdersPerMin, max(2, cfg.RateLimitOrdersPerMin/2))
	api.POST("/orders", ordRL, orderSvc.HandleCreateOrder)
	api.GET("/orders/:id", orderSvc.HandleGetOrder)
	api.POST("/orders/:id/status", ordRL, orderSvc.HandleUpdateStatus)
	api.GET("/orders/:id/track", hub.HandleTrackOrder)
	api.GET("/riders/:id", riderSvc.HandleGetRider)
	api.POST("/riders/:id/location", riderSvc.HandleLocationPing)
	api.GET("/riders/:id/offers", riderSvc.HandleListOffers)
	api.POST("/riders/:id/offers/:offerId/accept", dispSvc.HandleAcceptOffer)
	api.POST("/riders/:id/offers/:offerId/reject", dispSvc.HandleRejectOffer)
	api.POST("/support/ask", rl.Limit("support", cfg.RateLimitSupportPerMin, max(2, cfg.RateLimitSupportPerMin)), suppSvc.HandleAsk)
	admin := api.Group("/admin", auth.RequireRoles(auth.RoleAdmin))
	admin.GET("/support/delay-summary", suppSvc.HandleAdminDelaySummary)
	admin.GET("/surge", dispSvc.HandleAdminSurge)
	admin.POST("/orders/:id/redispatch", dispSvc.HandleAdminRedispatch)

	return builtEngine{engine: r, disp: dispSvc, rider: riderSvc, authSvc: authSvc}
}

func (tc *testCluster) assertInvariants(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	checks := map[string]string{
		"rider_load_mismatch": `
			SELECT count(*) FROM (
				SELECT r.id FROM riders r LEFT JOIN assignments a ON a.rider_id = r.id AND a.released_at IS NULL
				GROUP BY r.id, r.current_load, r.capacity
				HAVING count(a.order_id) <> r.current_load OR count(a.order_id) > r.capacity OR r.current_load < 0
			) t`,
		"multi_rider_assignment": `
			SELECT count(*) FROM (SELECT order_id FROM assignments GROUP BY order_id HAVING count(DISTINCT rider_id) > 1) t`,
		"orphan_active_assignment": `
			SELECT count(*) FROM orders o JOIN assignments a ON a.order_id = o.id
			WHERE a.released_at IS NULL AND (o.status IN ('CANCELLED','DELIVERED') OR o.rider_id IS DISTINCT FROM a.rider_id)`,
		"duplicate_winning_offer": `
			SELECT count(*) FROM (SELECT order_id FROM dispatch_offers WHERE status='ACCEPTED' GROUP BY order_id HAVING count(*)>1) t`,
		"transient_load_breach": `
			SELECT count(*) FROM rider_load_events WHERE load_after < 0 OR load_after > capacity`,
		"duplicate_payment_capture": `
			SELECT count(*) FROM (SELECT order_id FROM payment_events WHERE outcome='CAPTURED' GROUP BY order_id HAVING count(*)>1) t`,
		"assigned_before_paid": `
			SELECT count(*) FROM orders WHERE rider_id IS NOT NULL AND payment_status NOT IN ('PAID','REFUND_REVIEW')`,
	}
	for name, q := range checks {
		var cnt int
		if err := tc.pool.QueryRow(ctx, q).Scan(&cnt); err != nil {
			t.Errorf("invariant query %s failed: %v", name, err)
			continue
		}
		if cnt != 0 {
			t.Errorf("INVARIANT VIOLATION %s: count=%d", name, cnt)
		}
	}
}

func doReq(base, method, path, token string, body any, headers map[string]string) (int, []byte) {
	var raw []byte
	if b, ok := body.([]byte); ok {
		raw = b
	} else if body != nil {
		raw, _ = json.Marshal(body)
	}
	var rd io.Reader
	if raw != nil {
		rd = bytes.NewReader(raw)
	}
	req, _ := http.NewRequest(method, base+path, rd)
	if raw != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

func (tc *testCluster) seedActors(t *testing.T, ridersCnt, restsCnt, custsCnt, capVal int) actorResp {
	t.Helper()
	st, body := doReq(tc.srv1.URL, "POST", "/api/eval/actors", "", map[string]any{
		"riders":         ridersCnt,
		"restaurants":    restsCnt,
		"customers":      custsCnt,
		"near":           map[string]float64{"lat": 13.0827, "lng": 80.2707},
		"rider_capacity": capVal,
	}, nil)
	if st != http.StatusCreated {
		t.Fatalf("seedActors failed: %d %s", st, string(body))
	}
	var out actorResp
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("unmarshal actors: %v", err)
	}
	return out
}

func (tc *testCluster) createOrder(t *testing.T, base, custTok, restID, idemKey string, total float64, dropLat, dropLng float64) string {
	t.Helper()
	st, body := doReq(base, "POST", "/api/orders", custTok, map[string]any{
		"restaurant_id": restID,
		"items":         []map[string]any{{"name": "Meal", "quantity": 1, "price": total}},
		"total":         total,
		"dropoff":       map[string]float64{"lat": dropLat, "lng": dropLng},
	}, map[string]string{"Idempotency-Key": idemKey})
	if st != http.StatusCreated {
		t.Fatalf("createOrder failed: %d %s", st, string(body))
	}
	var out struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(body, &out)
	return out.ID
}

func (tc *testCluster) payOrder(t *testing.T, orderID, eventID string, amount float64) {
	t.Helper()
	raw := []byte(fmt.Sprintf(`{"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%.2f}}`, eventID, orderID, amount))
	sig := payments.ComputeSignature(tc.cfg.WebhookSecret, time.Now().UTC().Unix(), raw)
	st, body := doReq(tc.srv1.URL, "POST", "/api/payments/webhook", "", raw, map[string]string{"X-Signature": sig})
	if st != http.StatusOK {
		t.Fatalf("payOrder failed: %d %s", st, string(body))
	}
}

func (tc *testCluster) waitForOffer(t *testing.T, riderID, riderTok string, timeout time.Duration) (offerID, orderID string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, body := doReq(tc.srv1.URL, "GET", "/api/riders/"+riderID+"/offers", riderTok, nil, nil)
		if st == http.StatusOK {
			var res struct {
				Offers []struct {
					OfferID string `json:"offer_id"`
					OrderID string `json:"order_id"`
				} `json:"offers"`
			}
			if json.Unmarshal(body, &res) == nil && len(res.Offers) > 0 {
				return res.Offers[0].OfferID, res.Offers[0].OrderID
			}
		}
		time.Sleep(80 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for offer for rider %s", riderID)
	return "", ""
}

func TestContractAndAuth(t *testing.T) {
	tc := newTestCluster(t, nil)

	if st, _ := doReq(tc.srv1.URL, "GET", "/docs", "", nil, nil); st != 200 {
		t.Fatalf("GET /docs = %d", st)
	}
	if st, _ := doReq(tc.srv1.URL, "GET", "/openapi.json", "", nil, nil); st != 200 {
		t.Fatalf("GET /openapi.json = %d", st)
	}
	// Public admin registration must be blocked.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/auth/register", "", map[string]any{
		"email": "evil@x.com", "password": "Password123!", "role": "admin",
	}, nil); st != http.StatusForbidden {
		t.Fatalf("expected 403 on public admin signup, got %d", st)
	}
	// Register/login/me round trip.
	st, b := doReq(tc.srv1.URL, "POST", "/api/auth/register", "", map[string]any{
		"email": "c1@x.com", "password": "Password123!", "role": "customer",
	}, nil)
	if st != 201 {
		t.Fatalf("register customer = %d %s", st, string(b))
	}
	st, b = doReq(tc.srv1.URL, "POST", "/api/auth/login", "", map[string]any{
		"email": "c1@x.com", "password": "Password123!",
	}, nil)
	if st != 200 {
		t.Fatalf("login = %d %s", st, string(b))
	}
	var lr struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(b, &lr)
	if st, _ := doReq(tc.srv1.URL, "GET", "/api/auth/me", lr.Token, nil, nil); st != 200 {
		t.Fatalf("/api/auth/me = %d", st)
	}
	// JSON 404 & 405
	if st, _ := doReq(tc.srv1.URL, "GET", "/api/does-not-exist", "", nil, nil); st != 404 {
		t.Fatalf("expected 404, got %d", st)
	}
	if st, _ := doReq(tc.srv1.URL, "DELETE", "/api/auth/login", "", nil, nil); st != 405 {
		t.Fatalf("expected 405, got %d", st)
	}

	// Eval hooks disabled must return 404.
	disabledCfg := tc.cfg
	disabledCfg.EnableEvalHooks = false
	be := buildTestEngine(disabledCfg, tc.pool, tc.rdb, logger.New("error", "disabled"), metrics.New())
	ds := httptest.NewServer(be.engine)
	defer ds.Close()
	if st, _ := doReq(ds.URL, "POST", "/api/eval/actors", "", map[string]any{"riders": 1, "restaurants": 1, "customers": 1, "near": map[string]float64{"lat": 13, "lng": 80}}, nil); st != 404 {
		t.Fatalf("expected 404 when eval hooks disabled, got %d", st)
	}
}

func TestIdempotencyAndStateMachine(t *testing.T) {
	tc := newTestCluster(t, nil)
	actors := tc.seedActors(t, 1, 1, 2, 2)
	rest := actors.Restaurants[0]
	c1, c2 := actors.Customers[0], actors.Customers[1]

	// 50 concurrent identical order creates across two server instances.
	payload := map[string]any{
		"restaurant_id": rest.ID,
		"items":         []map[string]any{{"name": "Biryani", "quantity": 1, "price": 250}},
		"total":         250,
		"dropoff":       map[string]float64{"lat": 13.09, "lng": 80.28},
	}
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	orderIDs := make([]string, 50)
	statuses := make([]int, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			base := tc.srv1.URL
			if idx%2 == 1 {
				base = tc.srv2.URL
			}
			<-startCh
			st, b := doReq(base, "POST", "/api/orders", c1.Token, payload, map[string]string{"Idempotency-Key": "same-key-50"})
			statuses[idx] = st
			var o struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(b, &o)
			orderIDs[idx] = o.ID
		}(i)
	}
	close(startCh)
	wg.Wait()

	oid := orderIDs[0]
	if oid == "" {
		t.Fatal("empty order ID")
	}
	for i := 0; i < 50; i++ {
		if statuses[i] != http.StatusCreated || orderIDs[i] != oid {
			t.Fatalf("idx %d got status=%d id=%s, want 201 %s", i, statuses[i], orderIDs[i], oid)
		}
	}

	// Changed payload with same key -> 409 IDEMPOTENCY_CONFLICT.
	changed := map[string]any{
		"restaurant_id": rest.ID,
		"total":         300,
		"dropoff":       map[string]float64{"lat": 13.09, "lng": 80.28},
	}
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders", c1.Token, changed, map[string]string{"Idempotency-Key": "same-key-50"}); st != 409 {
		t.Fatalf("expected 409 IDEMPOTENCY_CONFLICT, got %d", st)
	}

	// Different customer may use same Idempotency-Key.
	oid2 := tc.createOrder(t, tc.srv1.URL, c2.Token, rest.ID, "same-key-50", 250, 13.09, 80.28)
	if oid2 == oid {
		t.Fatal("different customer must create distinct order with same key")
	}

	// Cross-account order read blocked.
	if st, _ := doReq(tc.srv1.URL, "GET", "/api/orders/"+oid, c2.Token, nil, nil); st != 403 {
		t.Fatalf("expected 403 cross-customer order read, got %d", st)
	}

	// Unpaid acceptance rejected.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil); st != 409 {
		t.Fatalf("expected 409 PAYMENT_REQUIRED, got %d", st)
	}
	// Pay and accept -> verify replay STILL returns original PLACED response.
	tc.payOrder(t, oid, "evt-idem-1", 250)
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil); st != 200 {
		t.Fatalf("expected 200 ACCEPTED, got %d", st)
	}
	st, replayBody := doReq(tc.srv2.URL, "POST", "/api/orders", c1.Token, payload, map[string]string{"Idempotency-Key": "same-key-50"})
	var repOrd struct {
		Status string `json:"status"`
	}
	_ = json.Unmarshal(replayBody, &repOrd)
	if st != 201 || repOrd.Status != "PLACED" {
		t.Fatalf("idempotency replay after progression must return original PLACED response, got %d %s", st, repOrd.Status)
	}

	// Role check: restaurant attempting rider-only DELIVERED returns 403 FORBIDDEN.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "DELIVERED"}, nil); st != 403 {
		t.Fatalf("expected 403 when restaurant attempts DELIVERED, got %d", st)
	}
	// Illegal same-state transition ACCEPTED -> ACCEPTED returns 409 INVALID_TRANSITION.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil); st != 409 {
		t.Fatalf("expected 409 on illegal duplicate ACCEPTED transition, got %d", st)
	}
	// Illegal jump PLACED -> READY (skipping ACCEPTED) returns 409 INVALID_TRANSITION.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid2+"/status", rest.Token, map[string]string{"status": "READY"}, nil); st != 409 {
		t.Fatalf("expected 409 on illegal PLACED -> READY jump, got %d", st)
	}
}

func TestPaymentWebhookIntegrity(t *testing.T) {
	tc := newTestCluster(t, nil)
	actors := tc.seedActors(t, 1, 1, 1, 2)
	oid := tc.createOrder(t, tc.srv1.URL, actors.Customers[0].Token, actors.Restaurants[0].ID, "pay-1", 250, 13.09, 80.28)

	raw := []byte(fmt.Sprintf(`{"id":"evt-pay-1","type":"payment.succeeded","data":{"order_id":"%s","amount":250}}`, oid))
	validSig := payments.ComputeSignature(tc.cfg.WebhookSecret, time.Now().UTC().Unix(), raw)

	// Forged signature.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/payments/webhook", "", raw, map[string]string{"X-Signature": "t=1700000000,v1=" + strings.Repeat("a", 64)}); st != 401 {
		t.Fatalf("expected 401 forged, got %d", st)
	}
	// Wrong amount.
	badAmt := []byte(fmt.Sprintf(`{"id":"evt-bad-amt","type":"payment.succeeded","data":{"order_id":"%s","amount":100}}`, oid))
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/payments/webhook", "", badAmt, map[string]string{"X-Signature": payments.ComputeSignature(tc.cfg.WebhookSecret, time.Now().UTC().Unix(), badAmt)}); st != 409 {
		t.Fatalf("expected 409 amount mismatch, got %d", st)
	}
	// Concurrent replay (10 simultaneous posts with identical valid event ID).
	var okCnt, replayCnt atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			base := tc.srv1.URL
			if idx%2 == 1 {
				base = tc.srv2.URL
			}
			<-start
			st, _ := doReq(base, "POST", "/api/payments/webhook", "", raw, map[string]string{"X-Signature": validSig})
			if st == 200 {
				okCnt.Add(1)
			} else if st == 409 {
				replayCnt.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if okCnt.Load() != 1 || replayCnt.Load() != 9 {
		t.Fatalf("concurrent webhook replay got ok=%d replay=%d, want 1 and 9", okCnt.Load(), replayCnt.Load())
	}

	// Second distinct success event rejected (no double capture).
	raw2 := []byte(fmt.Sprintf(`{"id":"evt-pay-2","type":"payment.succeeded","data":{"order_id":"%s","amount":250}}`, oid))
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/payments/webhook", "", raw2, map[string]string{"X-Signature": payments.ComputeSignature(tc.cfg.WebhookSecret, time.Now().UTC().Unix(), raw2)}); st != 409 {
		t.Fatalf("expected 409 duplicate capture, got %d", st)
	}

	// Delayed payment.failed MUST NOT downgrade PAID.
	failRaw := []byte(fmt.Sprintf(`{"id":"evt-fail-late","type":"payment.failed","data":{"order_id":"%s","amount":250}}`, oid))
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/payments/webhook", "", failRaw, map[string]string{"X-Signature": payments.ComputeSignature(tc.cfg.WebhookSecret, time.Now().UTC().Unix(), failRaw)}); st != 200 {
		t.Fatalf("delayed fail expected 200 ignored, got %d", st)
	}
	_, ob := doReq(tc.srv1.URL, "GET", "/api/orders/"+oid, actors.Customers[0].Token, nil, nil)
	var ord struct {
		PaymentStatus string `json:"payment_status"`
	}
	_ = json.Unmarshal(ob, &ord)
	if ord.PaymentStatus != "PAID" {
		t.Fatalf("delayed failure downgraded payment_status to %s", ord.PaymentStatus)
	}

	// Cancel races payment -> CANCELLED + REFUND_REVIEW.
	oidCancel := tc.createOrder(t, tc.srv1.URL, actors.Customers[0].Token, actors.Restaurants[0].ID, "pay-cancel", 250, 13.09, 80.28)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oidCancel+"/status", actors.Customers[0].Token, map[string]string{"status": "CANCELLED"}, nil)
	tc.payOrder(t, oidCancel, "evt-after-cancel", 250)
	_, cb := doReq(tc.srv1.URL, "GET", "/api/orders/"+oidCancel, actors.Customers[0].Token, nil, nil)
	var cOrd struct {
		Status        string `json:"status"`
		PaymentStatus string `json:"payment_status"`
	}
	_ = json.Unmarshal(cb, &cOrd)
	if cOrd.Status != "CANCELLED" || cOrd.PaymentStatus != "REFUND_REVIEW" {
		t.Fatalf("expected CANCELLED + REFUND_REVIEW, got %+v", cOrd)
	}
}

func TestDispatchRacesAndRecovery(t *testing.T) {
	tc := newTestCluster(t, func(c *config.Config) {
		c.OfferTimeout = 2 * time.Second // Fast timeout for race tests (real 30s verified separately).
	})
	actors := tc.seedActors(t, 2, 1, 3, 1) // capacity=1 for strict slot contention test
	r1, r2 := actors.Riders[0], actors.Riders[1]
	rest := actors.Restaurants[0]
	c1, c2, c3 := actors.Customers[0], actors.Customers[1], actors.Customers[2]

	// Place r1 nearer than r2.
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0827, "lng": 80.2707, "seq": 1}, nil)
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r2.ID+"/location", r2.Token, map[string]any{"lat": 13.0950, "lng": 80.2850, "seq": 1}, nil)

	// 1. 50 concurrent accepts of the SAME offer across 2 instances -> exactly 1 win.
	oid1 := tc.createOrder(t, tc.srv1.URL, c1.Token, rest.ID, "race-50", 200, 13.09, 80.28)
	tc.payOrder(t, oid1, "evt-race-1", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid1+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid1+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	off1, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)

	var winCnt, conflictCnt atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			base := tc.srv1.URL
			if idx%2 == 1 {
				base = tc.srv2.URL
			}
			<-start
			st, _ := doReq(base, "POST", "/api/riders/"+r1.ID+"/offers/"+off1+"/accept", r1.Token, nil, nil)
			if st == 200 {
				winCnt.Add(1)
			} else if st == 409 {
				conflictCnt.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if winCnt.Load() != 1 || conflictCnt.Load() != 49 {
		t.Fatalf("50 concurrent accepts got wins=%d conflicts=%d, want 1/49", winCnt.Load(), conflictCnt.Load())
	}

	// Cancel oid1 releases r1's slot once; double cancel rejected.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid1+"/status", c1.Token, map[string]string{"status": "CANCELLED"}, nil); st != 200 {
		t.Fatalf("cancel oid1 failed: %d", st)
	}
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid1+"/status", c1.Token, map[string]string{"status": "CANCELLED"}, nil); st != 409 {
		t.Fatalf("double cancel should be 409, got %d", st)
	}

	// 2. Accept arrives before expiry and blocks past expiry -> DB clock rejects OFFER_EXPIRED & cascades to r2!
	oid2 := tc.createOrder(t, tc.srv1.URL, c2.Token, rest.ID, "late-lock", 200, 13.09, 80.28)
	tc.payOrder(t, oid2, "evt-race-2", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid2+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid2+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	off2, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)

	tc.disp1.SetBeforeAcceptCommitHook(func(ctx context.Context, _, _, _ string) {
		time.Sleep(2400 * time.Millisecond) // sleep past 2s OfferTimeout before acquiring lock!
	})
	st, body := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+off2+"/accept", r1.Token, nil, nil)
	tc.disp1.SetBeforeAcceptCommitHook(nil)
	if st != 409 || !strings.Contains(string(body), "OFFER_EXPIRED") {
		t.Fatalf("expected 409 OFFER_EXPIRED after lock wait, got %d %s", st, string(body))
	}
	// Verify r2 gets cascaded offer and accepts cleanly!
	off2b, gotOrd := tc.waitForOffer(t, r2.ID, r2.Token, 5*time.Second)
	if gotOrd != oid2 {
		t.Fatalf("expected cascaded offer for %s, got %s", oid2, gotOrd)
	}
	if st, b := doReq(tc.srv2.URL, "POST", "/api/riders/"+r2.ID+"/offers/"+off2b+"/accept", r2.Token, nil, nil); st != 200 {
		t.Fatalf("r2 accept cascaded offer failed: %d %s", st, string(b))
	}
	// Deliver oid2 and verify repeated delivery fails without negative load.
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid2+"/status", r2.Token, map[string]string{"status": "PICKED_UP"}, nil)
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid2+"/status", r2.Token, map[string]string{"status": "DELIVERED"}, nil); st != 200 {
		t.Fatalf("deliver oid2 failed: %d", st)
	}
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/orders/"+oid2+"/status", r2.Token, map[string]string{"status": "DELIVERED"}, nil); st != 409 {
		t.Fatalf("double deliver should fail 409, got %d", st)
	}

	// 3. Redis stream wipe recovery: delete stream, mark order READY, confirm reconciler recovers and assigns!
	_ = tc.rdb.Del(context.Background(), tc.cfg.StreamName).Err()
	oid3 := tc.createOrder(t, tc.srv1.URL, c3.Token, rest.ID, "redis-recover", 200, 13.09, 80.28)
	tc.payOrder(t, oid3, "evt-race-3", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid3+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid3+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	off3, gotOrd3 := tc.waitForOffer(t, r1.ID, r1.Token, 10*time.Second)
	if gotOrd3 != oid3 {
		t.Fatalf("expected recovered offer for %s, got %s", oid3, gotOrd3)
	}
	if st, b := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+off3+"/accept", r1.Token, nil, nil); st != 200 {
		t.Fatalf("accept recovered offer failed: %d %s", st, string(b))
	}
}

func TestTrackingSSEAndAISupport(t *testing.T) {
	// Spin up a mock OpenAI-compatible LLM server that intentionally hallucinates status=DELIVERED!
	var mockCalls atomic.Int32
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := mockCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"role": "assistant",
							"tool_calls": []map[string]any{
								{"id": "tc1", "type": "function", "function": map[string]string{"name": "get_order_status", "arguments": "{}"}},
								{"id": "tc2", "type": "function", "function": map[string]string{"name": "classify_delay", "arguments": "{}"}},
							},
						},
					},
				},
			})
			return
		}
		// Hallucinated status!
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": `{"intent":"delay","claimed_status":"DELIVERED"}`,
					},
				},
			},
		})
	}))
	defer mockLLM.Close()

	tc := newTestCluster(t, func(c *config.Config) {
		c.LLMProvider = "openai-compat-test"
		c.LLMAPIURL = mockLLM.URL
		c.LLMModel = "mock-hallucinator"
	})

	actors := tc.seedActors(t, 1, 1, 2, 2)
	r1 := actors.Riders[0]
	rest := actors.Restaurants[0]
	c1, c2 := actors.Customers[0], actors.Customers[1]

	oid := tc.createOrder(t, tc.srv1.URL, c1.Token, rest.ID, "sse-1", 250, 13.1000, 80.2900)
	// Cross-customer SSE read must return 403.
	if st, _ := doReq(tc.srv1.URL, "GET", "/api/orders/"+oid+"/track", c2.Token, nil, nil); st != 403 {
		t.Fatalf("expected 403 cross-customer SSE, got %d", st)
	}
	// Cross-customer AI support read must return 403.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/support/ask", c2.Token, map[string]string{"order_id": oid, "question": "Where is my order?"}, nil); st != 403 {
		t.Fatalf("expected 403 cross-customer support, got %d", st)
	}

	// Open real SSE client BEFORE payment/ready/assignment.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", tc.srv1.URL+"/api/orders/"+oid+"/track", nil)
	req.Header.Set("Authorization", "Bearer "+c1.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("SSE open failed: err=%v resp=%v", err, resp)
	}
	defer resp.Body.Close()

	eventsCh := make(chan map[string]any, 64)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		evName := ""
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "event: ") {
				evName = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
			} else if strings.HasPrefix(line, "data: ") {
				var p map[string]any
				if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &p) == nil {
					p["_event"] = evName
					eventsCh <- p
				}
			}
		}
		close(eventsCh)
	}()

	// Progress order: pay -> accept -> ready -> offer -> accept -> move farther/closer -> pickup -> deliver.
	tc.payOrder(t, oid, "evt-sse-1", 250)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	offID, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+offID+"/accept", r1.Token, nil, nil)

	// Move rider away then closer.
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0600, "lng": 80.2500, "seq": 10}, nil)
	time.Sleep(150 * time.Millisecond)
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0950, "lng": 80.2850, "seq": 11}, nil)

	// Out-of-order seq must be rejected.
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0700, "lng": 80.2600, "seq": 5}, nil); st != 409 {
		t.Fatalf("expected 409 for stale seq, got %d", st)
	}

	// Ask grounded support while READY with hallucinating mock LLM!
	st, sBody := doReq(tc.srv1.URL, "POST", "/api/support/ask", c1.Token, map[string]string{"order_id": oid, "question": "Why is it late?"}, nil)
	if st != 200 {
		t.Fatalf("support ask failed: %d %s", st, string(sBody))
	}
	var sRes struct {
		Status    string `json:"status"`
		Sanitized bool   `json:"model_output_sanitized"`
		Mode      string `json:"mode"`
	}
	_ = json.Unmarshal(sBody, &sRes)
	if sRes.Status != "READY" || !sRes.Sanitized || sRes.Mode != "llm" {
		t.Fatalf("expected sanitized authoritative READY status from llm mode, got %+v raw=%s", sRes, string(sBody))
	}

	// Pickup and deliver.
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", r1.Token, map[string]string{"status": "PICKED_UP"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", r1.Token, map[string]string{"status": "DELIVERED"}, nil)

	var gotAssigned, gotLocation, gotTerminal bool
	var etas []float64
	for ev := range eventsCh {
		switch ev["_event"] {
		case "assigned":
			gotAssigned = true
		case "location":
			gotLocation = true
			if v, ok := ev["eta_seconds"].(float64); ok {
				etas = append(etas, v)
			}
		case "terminal":
			gotTerminal = true
			if ev["status"] == "DELIVERED" {
				if v, ok := ev["eta_seconds"].(float64); !ok || v != 0 {
					t.Fatalf("expected terminal eta_seconds=0, got %v", ev["eta_seconds"])
				}
			}
		}
	}
	if !gotAssigned || !gotLocation || !gotTerminal {
		t.Fatalf("SSE missing expected events: assigned=%v location=%v terminal=%v", gotAssigned, gotLocation, gotTerminal)
	}
	if len(etas) >= 2 && etas[1] >= etas[0] {
		t.Fatalf("expected ETA to decrease as rider moved closer, got %v", etas)
	}

	// Admin delay summary works.
	if st, b := doReq(tc.srv1.URL, "GET", "/api/admin/support/delay-summary", tc.adminToken, nil, nil); st != 200 {
		t.Fatalf("admin delay-summary failed: %d %s", st, string(b))
	}
}

func TestBonusLive(t *testing.T) {
	// 1. Two-order batching + capacity-2 enforcement + Surge-aware score + Rate limits.
	tc := newTestCluster(t, func(c *config.Config) {
		c.BatchingEnabled = true
		c.SurgeEnabled = true
		c.RateLimitEnabled = true
		c.RateLimitSupportPerMin = 4
	})
	actors := tc.seedActors(t, 1, 1, 3, 2)
	r1 := actors.Riders[0]
	rest := actors.Restaurants[0]
	c1, c2, c3 := actors.Customers[0], actors.Customers[1], actors.Customers[2]

	// Order A and compatible Order B (nearby pickup & dropoff).
	ordA := tc.createOrder(t, tc.srv1.URL, c1.Token, rest.ID, "batch-a", 200, 13.0920, 80.2800)
	tc.payOrder(t, ordA, "evt-ba", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ordA+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ordA+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	offA, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)
	if st, b := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+offA+"/accept", r1.Token, nil, nil); st != 200 {
		t.Fatalf("accept ordA failed: %d %s", st, string(b))
	}

	ordB := tc.createOrder(t, tc.srv1.URL, c2.Token, rest.ID, "batch-b", 200, 13.0930, 80.2810)
	tc.payOrder(t, ordB, "evt-bb", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ordB+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ordB+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	offB, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)
	st, bBody := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+offB+"/accept", r1.Token, nil, nil)
	if st != 200 || !strings.Contains(string(bBody), `"is_batched":true`) {
		t.Fatalf("expected compatible batch acceptance, got %d %s", st, string(bBody))
	}

	// Verify customer A's order view exposes batch metadata WITHOUT leaking ordB's ID or customer!
	_, oABody := doReq(tc.srv1.URL, "GET", "/api/orders/"+ordA, c1.Token, nil, nil)
	if strings.Contains(string(oABody), ordB) || strings.Contains(string(oABody), c2.ID) {
		t.Fatalf("privacy leak in batched order view: %s", string(oABody))
	}

	// Order C arrives while rider is at capacity 2 -> remains queued (no offer) AND surge detects NO_SUPPLY!
	ordC := tc.createOrder(t, tc.srv1.URL, c3.Token, rest.ID, "batch-c", 200, 13.0930, 80.2810)
	tc.payOrder(t, ordC, "evt-bc", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ordC+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ordC+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	time.Sleep(1000 * time.Millisecond)

	_, offBody := doReq(tc.srv1.URL, "GET", "/api/riders/"+r1.ID+"/offers", r1.Token, nil, nil)
	if strings.Contains(string(offBody), ordC) {
		t.Fatalf("rider at capacity 2 received offer for 3rd order %s", ordC)
	}

	// Check live admin surge endpoint reflects demand with zero supply.
	st, surgeBody := doReq(tc.srv1.URL, "GET", "/api/admin/surge", tc.adminToken, nil, nil)
	if st != 200 || !strings.Contains(string(surgeBody), "NO_SUPPLY") {
		t.Fatalf("expected surge NO_SUPPLY, got %d %s", st, string(surgeBody))
	}

	// Verify rate limiting triggers 429 + Retry-After for c1 while c2 stays allowed.
	got429 := false
	for i := 0; i < 8; i++ {
		req, _ := http.NewRequest("POST", tc.srv1.URL+"/api/support/ask", bytes.NewBufferString(`{"order_id":"`+ordA+`","question":"Where is my order?"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+c1.Token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode == 429 {
			if resp.Header.Get("Retry-After") == "" {
				t.Fatal("429 missing Retry-After header")
			}
			got429 = true
			break
		}
	}
	if !got429 {
		t.Fatal("expected rate limiter to emit 429 RATE_LIMITED")
	}
	// Separate customer c2 should still succeed!
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/support/ask", c2.Token, map[string]string{"order_id": ordB, "question": "Where is my order?"}, nil); st != 200 {
		t.Fatalf("separate customer should not be throttled, got %d", st)
	}
}

func TestRealOfflineSilence60sAndRealTimeout30s(t *testing.T) {
	if os.Getenv("RUN_LONG_TIMERS") != "1" {
		t.Skip("set RUN_LONG_TIMERS=1 to run real 30s timeout and 60s silence test")
	}
	tc := newTestCluster(t, nil) // real 30s offer timeout & real 60s offline threshold!
	actors := tc.seedActors(t, 2, 1, 1, 2)
	r1, r2 := actors.Riders[0], actors.Riders[1]
	rest, c1 := actors.Restaurants[0], actors.Customers[0]

	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0827, "lng": 80.2707, "seq": 1}, nil)
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r2.ID+"/location", r2.Token, map[string]any{"lat": 13.0950, "lng": 80.2850, "seq": 1}, nil)

	oid := tc.createOrder(t, tc.srv1.URL, c1.Token, rest.ID, "real-30s", 250, 13.09, 80.28)
	tc.payOrder(t, oid, "evt-real-30s", 250)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+oid+"/status", rest.Token, map[string]string{"status": "READY"}, nil)

	off1, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)
	t.Logf("r1 received offer %s; keeping both riders alive and waiting 31s...", off1)
	deadline := time.Now().Add(31 * time.Second)
	for time.Now().Before(deadline) {
		doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0827, "lng": 80.2707}, nil)
		doReq(tc.srv1.URL, "POST", "/api/riders/"+r2.ID+"/location", r2.Token, map[string]any{"lat": 13.0950, "lng": 80.2850}, nil)
		time.Sleep(5 * time.Second)
	}
	off2, _ := tc.waitForOffer(t, r2.ID, r2.Token, 5*time.Second)
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+off1+"/accept", r1.Token, nil, nil); st != 409 {
		t.Fatalf("late accept by r1 after real 30s timeout must fail 409, got %d", st)
	}
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/riders/"+r2.ID+"/offers/"+off2+"/accept", r2.Token, nil, nil); st != 200 {
		t.Fatalf("r2 accept after timeout failed: %d", st)
	}
	// Verify real 60s offline exclusion: let r1 go silent for 61s while keeping r2 fresh.
	t.Logf("waiting 61s with r1 silent and r2 pinging...")
	end61 := time.Now().Add(61 * time.Second)
	for time.Now().Before(end61) {
		doReq(tc.srv1.URL, "POST", "/api/riders/"+r2.ID+"/location", r2.Token, map[string]any{"lat": 13.0950, "lng": 80.2850}, nil)
		time.Sleep(5 * time.Second)
	}
	_, r1Body := doReq(tc.srv1.URL, "GET", "/api/riders/"+r1.ID, r1.Token, nil, nil)
	var r1State struct {
		Online bool `json:"online"`
	}
	_ = json.Unmarshal(r1Body, &r1State)
	if r1State.Online {
		t.Fatalf("expected r1 offline after 61s silence, got %s", string(r1Body))
	}
	_ = strconv.Itoa(0)
}

func TestIncompatibleBatchAndOfflineRevival(t *testing.T) {
	tc := newTestCluster(t, func(c *config.Config) {
		c.BatchingEnabled = true
	})
	actors := tc.seedActors(t, 2, 1, 3, 2)
	r1, r2 := actors.Riders[0], actors.Riders[1]
	rest := actors.Restaurants[0]
	c1, c2, c3 := actors.Customers[0], actors.Customers[1], actors.Customers[2]

	// Place r1 closer than r2.
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0827, "lng": 80.2707, "seq": 1}, nil)
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r2.ID+"/location", r2.Token, map[string]any{"lat": 13.0900, "lng": 80.2780, "seq": 1}, nil)

	// 1. Mark r1 stale (>60s old) directly in Redis to test offline exclusion without waiting 60s,
	//    then confirm r2 gets the order, then send fresh ping from r1 to confirm revival.
	ctx := context.Background()
	staleMs := time.Now().Add(-65 * time.Second).UnixMilli()
	_ = tc.rdb.Del(ctx, redisx.KeyRiderPresPrefix+r1.ID).Err()
	_ = tc.rdb.ZAdd(ctx, redisx.KeyRidersLastSeen, redis.Z{Score: float64(staleMs), Member: r1.ID}).Err()

	ord1 := tc.createOrder(t, tc.srv1.URL, c1.Token, rest.ID, "offline-1", 200, 13.0920, 80.2800)
	tc.payOrder(t, ord1, "evt-off-1", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord1+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord1+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	off1, gotOrd := tc.waitForOffer(t, r2.ID, r2.Token, 5*time.Second)
	if gotOrd != ord1 {
		t.Fatalf("expected fresh r2 to get %s, got %s", ord1, gotOrd)
	}
	if st, b := doReq(tc.srv1.URL, "POST", "/api/riders/"+r2.ID+"/offers/"+off1+"/accept", r2.Token, nil, nil); st != 200 {
		t.Fatalf("r2 accept failed: %d %s", st, string(b))
	}

	// Revive r1 with a fresh ping!
	if st, _ := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0827, "lng": 80.2707, "seq": 2}, nil); st != 200 {
		t.Fatalf("revival ping failed: %d", st)
	}

	// 2. Test incompatible batch rejection: r1 takes ord2 (heading north), ord3 heads far south (>2km dropoff diff).
	ord2 := tc.createOrder(t, tc.srv1.URL, c2.Token, rest.ID, "compat-base", 200, 13.0920, 80.2800)
	tc.payOrder(t, ord2, "evt-cb", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord2+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord2+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	off2, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)
	if st, b := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+off2+"/accept", r1.Token, nil, nil); st != 200 {
		t.Fatalf("r1 accept ord2 failed: %d %s", st, string(b))
	}

	ord3 := tc.createOrder(t, tc.srv1.URL, c3.Token, rest.ID, "incompat-far", 200, 13.0200, 80.2200)
	tc.payOrder(t, ord3, "evt-if", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord3+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord3+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	// Dispatch must skip r1 (incompatible batch route) and offer ord3 to r2 (compatible with r2's active ord1 heading north? wait r2 also heads north!).
	// Confirm r1 NEVER receives ord3!
	time.Sleep(800 * time.Millisecond)
	_, r1Offs := doReq(tc.srv1.URL, "GET", "/api/riders/"+r1.ID+"/offers", r1.Token, nil, nil)
	if strings.Contains(string(r1Offs), ord3) {
		t.Fatalf("incompatible order %s was offered to r1: %s", ord3, string(r1Offs))
	}

	// Verify grounded AI support explains confirmed no-supply/batch-incompatible rather than inventing status!
	st, sBody := doReq(tc.srv1.URL, "POST", "/api/support/ask", c3.Token, map[string]string{"order_id": ord3, "question": "Why is it late?"}, nil)
	if st != 200 {
		t.Fatalf("support ask failed: %d %s", st, string(sBody))
	}
	if !strings.Contains(string(sBody), "DISPATCH_NO_SUPPLY") || !strings.Contains(string(sBody), "BATCH_INCOMPATIBLE") {
		t.Fatalf("expected DISPATCH_NO_SUPPLY/BATCH_INCOMPATIBLE explanation, got %s", string(sBody))
	}
}

func TestSupportGroundedStates(t *testing.T) {
	tc := newTestCluster(t, func(c *config.Config) {
		c.SupportPrepDelay = 100 * time.Millisecond
		c.SupportTimeoutCnt = 1
	})
	actors := tc.seedActors(t, 1, 1, 2, 2)
	r1 := actors.Riders[0]
	rest := actors.Restaurants[0]
	c1, c2 := actors.Customers[0], actors.Customers[1]

	// 1. Unpaid order -> PAYMENT_PENDING
	ord1 := tc.createOrder(t, tc.srv1.URL, c1.Token, rest.ID, "sup-1", 200, 13.09, 80.28)
	_, b := doReq(tc.srv1.URL, "POST", "/api/support/ask", c1.Token, map[string]string{"order_id": ord1, "question": "Why is it late?"}, nil)
	if !strings.Contains(string(b), "PAYMENT_PENDING") {
		t.Fatalf("expected PAYMENT_PENDING, got %s", string(b))
	}

	// 2. Paid & accepted past prep threshold -> PREP_DELAYED
	tc.payOrder(t, ord1, "evt-sup-1", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord1+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	time.Sleep(150 * time.Millisecond)
	_, b = doReq(tc.srv1.URL, "POST", "/api/support/ask", c1.Token, map[string]string{"order_id": ord1, "question": "Why is it late?"}, nil)
	if !strings.Contains(string(b), "PREP_DELAYED") {
		t.Fatalf("expected PREP_DELAYED, got %s", string(b))
	}

	// 3. No riders in radius -> DISPATCH_NO_SUPPLY
	ctx := context.Background()
	_ = tc.rdb.Del(ctx, redisx.KeyRidersGeo, redisx.KeyRiderPresPrefix+r1.ID).Err()
	ord2 := tc.createOrder(t, tc.srv1.URL, c2.Token, rest.ID, "sup-2", 200, 13.09, 80.28)
	tc.payOrder(t, ord2, "evt-sup-2", 200)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord2+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord2+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
	time.Sleep(600 * time.Millisecond)
	_, b = doReq(tc.srv1.URL, "POST", "/api/support/ask", c2.Token, map[string]string{"order_id": ord2, "question": "Why is it late?"}, nil)
	if !strings.Contains(string(b), "DISPATCH_NO_SUPPLY") {
		t.Fatalf("expected DISPATCH_NO_SUPPLY, got %s", string(b))
	}

	// 4. Delivered -> ORDER_DELIVERED and eta_seconds=0
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/location", r1.Token, map[string]any{"lat": 13.0827, "lng": 80.2707, "seq": 1}, nil)
	off, _ := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)
	doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+off+"/accept", r1.Token, nil, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord2+"/status", r1.Token, map[string]string{"status": "PICKED_UP"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+ord2+"/status", r1.Token, map[string]string{"status": "DELIVERED"}, nil)
	_, b = doReq(tc.srv1.URL, "POST", "/api/support/ask", c2.Token, map[string]string{"order_id": ord2, "question": "Where is my order?"}, nil)
	if !strings.Contains(string(b), "ORDER_DELIVERED") || !strings.Contains(string(b), `"eta_seconds":0`) {
		t.Fatalf("expected ORDER_DELIVERED + eta_seconds=0, got %s", string(b))
	}
}

func TestCompetingOrdersForOneSlotAndSSEReconnect(t *testing.T) {
	tc := newTestCluster(t, nil)
	actors := tc.seedActors(t, 1, 1, 5, 1) // 1 rider with capacity=1, 5 competing orders!
	r1 := actors.Riders[0]
	rest := actors.Restaurants[0]

	// Create, pay, accept, and mark READY 5 orders simultaneously competing for 1 slot.
	ordIDs := make([]string, 5)
	for i := 0; i < 5; i++ {
		ordIDs[i] = tc.createOrder(t, tc.srv1.URL, actors.Customers[i].Token, rest.ID, fmt.Sprintf("comp-%d", i), 150, 13.09, 80.28)
		tc.payOrder(t, ordIDs[i], fmt.Sprintf("evt-comp-%d", i), 150)
		doReq(tc.srv1.URL, "POST", "/api/orders/"+ordIDs[i]+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			doReq(tc.srv1.URL, "POST", "/api/orders/"+ordIDs[idx]+"/status", rest.Token, map[string]string{"status": "READY"}, nil)
		}(i)
	}
	close(start)
	wg.Wait()

	offID, winOrd := tc.waitForOffer(t, r1.ID, r1.Token, 5*time.Second)
	if st, b := doReq(tc.srv1.URL, "POST", "/api/riders/"+r1.ID+"/offers/"+offID+"/accept", r1.Token, nil, nil); st != 200 {
		t.Fatalf("accept winner failed: %d %s", st, string(b))
	}
	time.Sleep(400 * time.Millisecond)
	var activeCount int
	_ = tc.pool.QueryRow(context.Background(), `SELECT count(*) FROM assignments WHERE rider_id = $1 AND released_at IS NULL`, r1.ID).Scan(&activeCount)
	if activeCount != 1 {
		t.Fatalf("expected exactly 1 active assignment for capacity-1 rider, got %d", activeCount)
	}

	// Verify SSE Last-Event-ID replay on reconnect: fetch initial event ID for winOrd, progress, reconnect with Last-Event-ID!
	var winCustTok string
	for i, oid := range ordIDs {
		if oid == winOrd {
			winCustTok = actors.Customers[i].Token
			break
		}
	}
	var firstEvID int64
	_ = tc.pool.QueryRow(context.Background(), `SELECT MIN(id) FROM order_events WHERE order_id = $1`, winOrd).Scan(&firstEvID)
	// Move order to PICKED_UP then DELIVERED.
	doReq(tc.srv1.URL, "POST", "/api/orders/"+winOrd+"/status", r1.Token, map[string]string{"status": "PICKED_UP"}, nil)
	doReq(tc.srv1.URL, "POST", "/api/orders/"+winOrd+"/status", r1.Token, map[string]string{"status": "DELIVERED"}, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", tc.srv2.URL+"/api/orders/"+winOrd+"/track", nil)
	req.Header.Set("Authorization", "Bearer "+winCustTok)
	req.Header.Set("Last-Event-ID", strconv.FormatInt(firstEvID, 10))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("SSE reconnect failed: err=%v resp=%v", err, resp)
	}
	defer resp.Body.Close()
	bodyBytes, _ := io.ReadAll(resp.Body)
	replayed := string(bodyBytes)
	if !strings.Contains(replayed, "PICKED_UP") || !strings.Contains(replayed, "DELIVERED") {
		t.Fatalf("expected replayed PICKED_UP and DELIVERED events via Last-Event-ID, got:\n%s", replayed)
	}
}
