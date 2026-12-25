package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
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

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "migrate":
			runMigrate()
			return
		case "create-admin":
			runCreateAdmin(os.Args[2:])
			return
		case "audit":
			runAudit()
			return
		}
	}
	runServer()
}

func runMigrate() {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://tomato:tomato@localhost:5432/tomato_live?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := db.Open(ctx, dbURL, 4, 1)
	if err != nil {
		fmt.Fprintf(os.Stderr, "migrate open db: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool); err != nil {
		fmt.Fprintf(os.Stderr, "migrate failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("migrations applied successfully")
}

func runCreateAdmin(args []string) {
	fs := flag.NewFlagSet("create-admin", flag.ExitOnError)
	email := fs.String("email", "", "admin email")
	password := fs.String("password", "", "admin password (min 12 chars)")
	name := fs.String("name", "Operations Admin", "display name")
	_ = fs.Parse(args)

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL is required")
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := db.Open(ctx, dbURL, 2, 1)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create-admin db error: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()
	id, err := auth.ProvisionAdmin(ctx, pool, *email, *password, *name)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create-admin failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("created admin user id=%s email=%s\n", id, *email)
}

func runAudit() {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://tomato:tomato@localhost:5432/tomato_live?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := db.Open(ctx, dbURL, 4, 1)
	if err != nil {
		fmt.Fprintf(os.Stderr, "audit db error: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()
	report, ok, err := RunInvariantAudit(ctx, pool)
	if err != nil {
		fmt.Fprintf(os.Stderr, "audit query error: %v\n", err)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(report)
	if !ok {
		os.Exit(2)
	}
}

func runServer() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration: %v\n", err)
		os.Exit(1)
	}
	log := logger.New(cfg.LogLevel, cfg.InstanceID)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMaxConns, cfg.DBMinConns)
	if err != nil {
		log.Error("failed to connect to postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	if cfg.RunMigrations {
		if err := db.Migrate(ctx, pool); err != nil {
			log.Error("database migration failed", "err", err)
			os.Exit(1)
		}
		log.Info("database migrations verified")
	}

	rdb, err := redisx.Open(ctx, cfg.RedisURL)
	if err != nil {
		log.Error("failed to connect to redis", "err", err)
		os.Exit(1)
	}
	defer func() { _ = rdb.Close() }()

	m := metrics.New()
	router := BuildRouter(cfg, pool, rdb, log, m, nil)

	// Wire background workers bound to lifecycle context.
	trackHub := router.trackHub
	riderSvc := router.riderSvc
	dispatchSvc := router.dispatchSvc

	workerCtx, workerCancel := context.WithCancel(context.Background())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		doneChs := []<-chan struct{}{
			goRun(func() { dispatchSvc.RunOutboxRelay(workerCtx) }),
			goRun(func() { dispatchSvc.RunWorkers(workerCtx) }),
			goRun(func() { dispatchSvc.RunExpirySweeper(workerCtx) }),
			goRun(func() { dispatchSvc.RunReconciler(workerCtx) }),
			goRun(func() { riderSvc.RunPresenceSweeper(workerCtx) }),
			goRun(func() { riderSvc.RunSnapshotFlusher(workerCtx) }),
		}
		for _, ch := range doneChs {
			<-ch
		}
	}()
	_ = trackHub

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           router.Engine,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
		// WriteTimeout MUST be 0 so long-lived SSE connections are not prematurely killed.
		WriteTimeout: 0,
	}

	go func() {
		log.Info("starting HTTP server", "port", cfg.Port, "env", cfg.Env, "eval_hooks", cfg.EnableEvalHooks)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server error", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received; draining HTTP and workers")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Warn("http server graceful shutdown timed out", "err", err)
	}
	workerCancel()
	select {
	case <-workerDone:
		log.Info("all background workers stopped cleanly")
	case <-shutdownCtx.Done():
		log.Warn("timed out waiting for background workers")
	}
}

func goRun(fn func()) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		fn()
	}()
	return ch
}

// App bundles the configured Gin engine and domain services (reused by tests).
type App struct {
	Engine      *gin.Engine
	trackHub    *tracking.Hub
	riderSvc    *riders.Service
	dispatchSvc *dispatch.Service
	orderSvc    *orders.Service
	authSvc     *auth.Service
	paySvc      *payments.Service
	supportSvc  *support.Service
}

// BuildRouter composes all modules and mounts the exact competition API routes.
func BuildRouter(cfg config.Config, pool *pgxpool.Pool, rdb *redis.Client, log *slog.Logger, m *metrics.Registry, _ any) *App {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.HandleMethodNotAllowed = true
	r.NoRoute(func(c *gin.Context) {
		httpx.WriteError(c, http.StatusNotFound, httpx.ErrNotFound, "route not found", nil)
	})
	r.NoMethod(func(c *gin.Context) {
		httpx.WriteError(c, http.StatusMethodNotAllowed, httpx.ErrMethodNotAllowed, "method not allowed", nil)
	})

	r.Use(
		httpx.RequestIDMiddleware(),
		httpx.SecurityHeadersMiddleware(),
		httpx.BodyLimitMiddleware(httpx.MaxBodyBytes),
		httpx.RecoveryMiddleware(log),
		httpx.AccessLogMiddleware(log, m),
	)

	rl := httpx.NewRateLimiter(rdb, cfg.RateLimitEnabled, cfg.RateLimitFailMode, log, m)

	authSvc := auth.NewService(pool, cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTAudience, cfg.JWTTTL)
	trackHub := tracking.NewHub(pool, rdb, cfg, log, m)
	riderSvc := riders.NewService(pool, rdb, cfg, log, m, trackHub)
	orderSvc := orders.NewService(pool, cfg, trackHub, riderSvc)
	trackHub.SetOrderService(orderSvc)
	paySvc := payments.NewService(pool, cfg.WebhookSecret, cfg.WebhookTolerance, cfg.WebhookReplayStatus, trackHub, m)
	dispatchSvc := dispatch.NewService(pool, rdb, cfg, log, m, riderSvc, orderSvc, trackHub, trackHub.WakeChan())
	supportSvc := support.NewService(pool, cfg, orderSvc, riderSvc)

	// Health & readiness probes
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "instance_id": cfg.InstanceID})
	})
	r.GET("/readyz", func(c *gin.Context) {
		pCtx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		pgErr := pool.Ping(pCtx)
		rdErr := rdb.Ping(pCtx).Err()
		if pgErr != nil || rdErr != nil {
			details := map[string]any{"postgres": "ok", "redis": "ok"}
			if pgErr != nil {
				details["postgres"] = "error"
			}
			if rdErr != nil {
				details["redis"] = "error"
			}
			httpx.WriteError(c, http.StatusServiceUnavailable, httpx.ErrServiceUnavailable, "dependency check failed", details)
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready", "instance_id": cfg.InstanceID})
	})

	// OpenAPI docs at /docs and /openapi.json
	docs.Register(r)

	// Auth routes (unauthenticated register/login with IP rate limit)
	authGroup := r.Group("/api/auth")
	authGroup.POST("/register", rl.Limit("auth", cfg.RateLimitAuthPerMin, max(10, cfg.RateLimitAuthPerMin/4)), authSvc.HandleRegister)
	authGroup.POST("/login", rl.Limit("auth", cfg.RateLimitAuthPerMin, max(10, cfg.RateLimitAuthPerMin/4)), authSvc.HandleLogin)
	authGroup.GET("/me", authSvc.RequireAuth(), authSvc.HandleMe)

	// Signed payment webhook (no JWT; raw HMAC verification)
	r.POST("/api/payments/webhook", paySvc.HandleWebhook)

	// Evaluation hook: ONLY registered when ENABLE_EVAL_HOOKS=true (returns 404 otherwise).
	if cfg.EnableEvalHooks {
		evalHandler := eval.NewHandler(pool, rdb, authSvc, cfg.RiderOfflineAfter)
		r.POST("/api/eval/actors", rl.Limit("eval", cfg.RateLimitEvalPerMin, max(10, cfg.RateLimitEvalPerMin/2)), evalHandler.HandleSeedActors)
	}

	// Authenticated API routes (actor-keyed rate limits applied AFTER RequireAuth)
	api := r.Group("/api", authSvc.RequireAuth())

	// Restaurants helper list
	api.GET("/restaurants", rl.Limit("default", cfg.RateLimitDefaultPerMin, max(20, cfg.RateLimitDefaultPerMin/4)), func(c *gin.Context) {
		rows, err := pool.Query(c.Request.Context(), `SELECT id, name, lat, lng, is_active FROM restaurants WHERE is_active = TRUE ORDER BY created_at DESC LIMIT 100`)
		if err != nil {
			httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to list restaurants", nil)
			return
		}
		defer rows.Close()
		out := make([]map[string]any, 0)
		for rows.Next() {
			var id, name string
			var lat, lng float64
			var active bool
			if err := rows.Scan(&id, &name, &lat, &lng, &active); err == nil {
				out = append(out, map[string]any{"id": id, "name": name, "lat": lat, "lng": lng, "is_active": active})
			}
		}
		c.JSON(http.StatusOK, gin.H{"restaurants": out})
	})

	// Orders
	ordersRL := rl.Limit("orders", cfg.RateLimitOrdersPerMin, max(20, cfg.RateLimitOrdersPerMin/3))
	api.POST("/orders", ordersRL, orderSvc.HandleCreateOrder)
	api.GET("/orders", rl.Limit("default", cfg.RateLimitDefaultPerMin, max(20, cfg.RateLimitDefaultPerMin/3)), orderSvc.HandleListOrders)
	api.GET("/orders/:id", rl.Limit("default", cfg.RateLimitDefaultPerMin, max(30, cfg.RateLimitDefaultPerMin/2)), orderSvc.HandleGetOrder)
	api.POST("/orders/:id/status", ordersRL, orderSvc.HandleUpdateStatus)
	api.GET("/orders/:id/track", trackHub.HandleTrackOrder)

	// Riders
	locRL := rl.Limit("location", cfg.RateLimitLocationPerMin, max(20, cfg.RateLimitLocationPerMin/4))
	offRL := rl.Limit("offers", cfg.RateLimitOffersPerMin, max(30, cfg.RateLimitOffersPerMin/3))
	api.GET("/riders/:id", rl.Limit("default", cfg.RateLimitDefaultPerMin, max(20, cfg.RateLimitDefaultPerMin/3)), riderSvc.HandleGetRider)
	api.POST("/riders/:id/location", locRL, riderSvc.HandleLocationPing)
	api.GET("/riders/:id/offers", offRL, riderSvc.HandleListOffers)
	api.POST("/riders/:id/offers/:offerId/accept", offRL, dispatchSvc.HandleAcceptOffer)
	api.POST("/riders/:id/offers/:offerId/reject", offRL, dispatchSvc.HandleRejectOffer)

	// Grounded AI Support
	api.POST("/support/ask", rl.Limit("support", cfg.RateLimitSupportPerMin, max(10, cfg.RateLimitSupportPerMin/4)), supportSvc.HandleAsk)

	// Restricted Admin Operations
	admin := api.Group("/admin", auth.RequireRoles(auth.RoleAdmin))
	admin.GET("/support/delay-summary", supportSvc.HandleAdminDelaySummary)
	admin.GET("/surge", dispatchSvc.HandleAdminSurge)
	admin.POST("/orders/:id/redispatch", dispatchSvc.HandleAdminRedispatch)
	admin.GET("/ops/metrics", func(c *gin.Context) {
		var oldestOutboxAgeSec float64
		var unpublishedOutbox int64
		_ = pool.QueryRow(c.Request.Context(), `
			SELECT count(*), COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - MIN(created_at))), 0)
			FROM outbox WHERE published_at IS NULL
		`).Scan(&unpublishedOutbox, &oldestOutboxAgeSec)
		c.JSON(http.StatusOK, gin.H{
			"instance_id":           cfg.InstanceID,
			"counters":              m.Snapshot(),
			"db_pool":               db.SnapshotStats(pool),
			"outbox_unpublished":    unpublishedOutbox,
			"outbox_oldest_age_sec": oldestOutboxAgeSec,
		})
	})

	return &App{
		Engine:      r,
		trackHub:    trackHub,
		riderSvc:    riderSvc,
		dispatchSvc: dispatchSvc,
		orderSvc:    orderSvc,
		authSvc:     authSvc,
		paySvc:      paySvc,
		supportSvc:  supportSvc,
	}
}

// InvariantReport captures independent database integrity checks.
type InvariantReport struct {
	LoadMismatches        int            `json:"load_mismatches"`
	MultiRiderAssignments int            `json:"multi_rider_assignments"`
	OrphanActiveAssigns   int            `json:"orphan_active_assignments"`
	DuplicateWinners      int            `json:"duplicate_winning_offers"`
	DuplicatePending      int            `json:"duplicate_pending_offers"`
	TransientLoadBreaches int            `json:"transient_load_breaches"`
	DuplicateCaptures     int            `json:"duplicate_payment_captures"`
	AssignedBeforePaid    int            `json:"assigned_before_paid"`
	OrderStatusCounts     map[string]int `json:"order_status_counts"`
	Passed                bool           `json:"passed"`
}

// RunInvariantAudit executes independent SQL invariant audits over the database.
func RunInvariantAudit(ctx context.Context, pool *pgxpool.Pool) (InvariantReport, bool, error) {
	var rep InvariantReport
	rep.OrderStatusCounts = map[string]int{}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT r.id
			FROM riders r
			LEFT JOIN assignments a ON a.rider_id = r.id AND a.released_at IS NULL
			GROUP BY r.id, r.current_load, r.capacity
			HAVING count(a.order_id) <> r.current_load
			    OR count(a.order_id) > r.capacity
			    OR r.current_load < 0
		) t
	`).Scan(&rep.LoadMismatches); err != nil {
		return rep, false, err
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT order_id FROM assignments GROUP BY order_id HAVING count(DISTINCT rider_id) > 1
		) t
	`).Scan(&rep.MultiRiderAssignments); err != nil {
		return rep, false, err
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM orders o
		JOIN assignments a ON a.order_id = o.id
		WHERE a.released_at IS NULL
		  AND (o.status IN ('CANCELLED', 'DELIVERED') OR o.rider_id IS DISTINCT FROM a.rider_id)
	`).Scan(&rep.OrphanActiveAssigns); err != nil {
		return rep, false, err
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT order_id FROM dispatch_offers WHERE status = 'ACCEPTED' GROUP BY order_id HAVING count(*) > 1
		) t
	`).Scan(&rep.DuplicateWinners); err != nil {
		return rep, false, err
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT order_id FROM dispatch_offers WHERE status = 'PENDING' GROUP BY order_id HAVING count(*) > 1
		) t
	`).Scan(&rep.DuplicatePending); err != nil {
		return rep, false, err
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM rider_load_events WHERE load_after < 0 OR load_after > capacity
	`).Scan(&rep.TransientLoadBreaches); err != nil {
		return rep, false, err
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT order_id FROM payment_events WHERE outcome = 'CAPTURED' GROUP BY order_id HAVING count(*) > 1
		) t
	`).Scan(&rep.DuplicateCaptures); err != nil {
		return rep, false, err
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM orders
		WHERE rider_id IS NOT NULL AND payment_status NOT IN ('PAID', 'REFUND_REVIEW')
	`).Scan(&rep.AssignedBeforePaid); err != nil {
		return rep, false, err
	}

	rows, err := pool.Query(ctx, `SELECT status, count(*) FROM orders GROUP BY status`)
	if err != nil {
		return rep, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var st string
		var cnt int
		if err := rows.Scan(&st, &cnt); err == nil {
			rep.OrderStatusCounts[st] = cnt
		}
	}

	rep.Passed = rep.LoadMismatches == 0 &&
		rep.MultiRiderAssignments == 0 &&
		rep.OrphanActiveAssigns == 0 &&
		rep.DuplicateWinners == 0 &&
		rep.DuplicatePending == 0 &&
		rep.TransientLoadBreaches == 0 &&
		rep.DuplicateCaptures == 0 &&
		rep.AssignedBeforePaid == 0
	return rep, rep.Passed, nil
}
