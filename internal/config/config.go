package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration loaded from environment variables.
type Config struct {
	Port            string
	InstanceID      string
	Env             string
	LogLevel        string
	ShutdownTimeout time.Duration

	DatabaseURL   string
	RedisURL      string
	RunMigrations bool
	DBMaxConns    int32
	DBMinConns    int32

	JWTSecret   string
	JWTIssuer   string
	JWTAudience string
	JWTTTL      time.Duration

	WebhookSecret       string
	WebhookTolerance    time.Duration
	WebhookReplayStatus int

	EnableEvalHooks bool

	DispatchRadiusKm      float64
	DispatchMaxRadiusKm   float64
	DispatchCandidateCnt  int
	OfferTimeout          time.Duration
	RiderOfflineAfter     time.Duration
	DispatchRetryBase     time.Duration
	DispatchRetryMax      time.Duration
	DispatchCycleCooldown time.Duration
	DispatchMaxCycles     int
	DispatchWorkerCount   int
	OutboxPollInterval    time.Duration
	OutboxLeaseDuration   time.Duration
	ExpiryPollInterval    time.Duration
	ReconcilePollInterval time.Duration
	LocationSnapshotEvery time.Duration
	PresenceSweepEvery    time.Duration

	CitySpeedKmh    float64
	RoadFactor      float64
	DefaultCurrency string

	LLMProvider        string
	LLMAPIURL          string
	LLMAPIKey          string
	LLMModel           string
	LLMTimeout         time.Duration
	SupportPrepDelay   time.Duration
	SupportStationary  time.Duration
	SupportStationaryM float64
	SupportTimeoutCnt  int

	BatchingEnabled  bool
	BatchMaxPickupKm float64
	BatchMaxDropKm   float64
	BatchMaxDetourKm float64

	SurgeEnabled     bool
	SurgeWindow      time.Duration
	SurgeMaxScore    float64
	SurgeCellDegrees float64

	RateLimitEnabled        bool
	RateLimitFailMode       string
	RateLimitAuthPerMin     int
	RateLimitOrdersPerMin   int
	RateLimitLocationPerMin int
	RateLimitOffersPerMin   int
	RateLimitSupportPerMin  int
	RateLimitEvalPerMin     int
	RateLimitDefaultPerMin  int

	// Derived / internal
	SSEHeartbeatInterval time.Duration
	StreamName           string
	StreamGroup          string
	TestFaultHooks       bool
}

// Load reads configuration from environment variables and validates required fields.
func Load() (Config, error) {
	cfg := Config{
		Port:            envString("PORT", "8080"),
		InstanceID:      envString("INSTANCE_ID", defaultInstanceID()),
		Env:             envString("ENV", "development"),
		LogLevel:        strings.ToLower(envString("LOG_LEVEL", "info")),
		ShutdownTimeout: time.Duration(envInt("SHUTDOWN_TIMEOUT_SECONDS", 20)) * time.Second,

		DatabaseURL:   envString("DATABASE_URL", "postgres://tomato:tomato@localhost:5432/tomato_live?sslmode=disable"),
		RedisURL:      envString("REDIS_URL", "redis://localhost:6379/0"),
		RunMigrations: envBool("RUN_MIGRATIONS", true),
		DBMaxConns:    int32(envInt("DB_MAX_CONNS", 30)),
		DBMinConns:    int32(envInt("DB_MIN_CONNS", 5)),

		JWTSecret:   envString("JWT_SECRET", ""),
		JWTIssuer:   envString("JWT_ISSUER", "tomato-live"),
		JWTAudience: envString("JWT_AUDIENCE", "tomato-live-api"),
		JWTTTL:      time.Duration(envInt("JWT_TTL_MINUTES", 1440)) * time.Minute,

		WebhookSecret:       envString("WEBHOOK_SECRET", ""),
		WebhookTolerance:    time.Duration(envInt("WEBHOOK_TOLERANCE_SECONDS", 300)) * time.Second,
		WebhookReplayStatus: envInt("WEBHOOK_REPLAY_STATUS", 409),

		EnableEvalHooks: envBool("ENABLE_EVAL_HOOKS", false),

		DispatchRadiusKm:      envFloat("DISPATCH_RADIUS_KM", 5.0),
		DispatchMaxRadiusKm:   envFloat("DISPATCH_MAX_RADIUS_KM", 15.0),
		DispatchCandidateCnt:  envInt("DISPATCH_CANDIDATE_COUNT", 64),
		OfferTimeout:          time.Duration(envInt("OFFER_TIMEOUT_SECONDS", 30)) * time.Second,
		RiderOfflineAfter:     time.Duration(envInt("RIDER_OFFLINE_SECONDS", 60)) * time.Second,
		DispatchRetryBase:     time.Duration(envInt("DISPATCH_RETRY_BASE_MS", 500)) * time.Millisecond,
		DispatchRetryMax:      time.Duration(envInt("DISPATCH_RETRY_MAX_MS", 10000)) * time.Millisecond,
		DispatchCycleCooldown: time.Duration(envInt("DISPATCH_CYCLE_COOLDOWN_SECONDS", 15)) * time.Second,
		DispatchMaxCycles:     envInt("DISPATCH_MAX_CYCLES", 10),
		DispatchWorkerCount:   envInt("DISPATCH_WORKER_COUNT", 8),
		OutboxPollInterval:    time.Duration(envInt("OUTBOX_POLL_INTERVAL_MS", 100)) * time.Millisecond,
		OutboxLeaseDuration:   time.Duration(envInt("OUTBOX_LEASE_SECONDS", 10)) * time.Second,
		ExpiryPollInterval:    time.Duration(envInt("EXPIRY_POLL_INTERVAL_MS", 250)) * time.Millisecond,
		ReconcilePollInterval: time.Duration(envInt("RECONCILE_POLL_INTERVAL_MS", 1000)) * time.Millisecond,
		LocationSnapshotEvery: time.Duration(envInt("LOCATION_SNAPSHOT_INTERVAL_MS", 3000)) * time.Millisecond,
		PresenceSweepEvery:    time.Duration(envInt("PRESENCE_SWEEP_INTERVAL_MS", 5000)) * time.Millisecond,

		CitySpeedKmh:    envFloat("CITY_SPEED_KMH", 25.0),
		RoadFactor:      envFloat("ROAD_FACTOR", 1.3),
		DefaultCurrency: envString("DEFAULT_CURRENCY", "INR"),

		LLMProvider:        strings.ToLower(envString("LLM_PROVIDER", "none")),
		LLMAPIURL:          envString("LLM_API_URL", ""),
		LLMAPIKey:          envString("LLM_API_KEY", ""),
		LLMModel:           envString("LLM_MODEL", ""),
		LLMTimeout:         time.Duration(envInt("LLM_TIMEOUT_SECONDS", 10)) * time.Second,
		SupportPrepDelay:   time.Duration(envInt("SUPPORT_PREP_DELAY_SECONDS", 600)) * time.Second,
		SupportStationary:  time.Duration(envInt("SUPPORT_STATIONARY_SECONDS", 180)) * time.Second,
		SupportStationaryM: envFloat("SUPPORT_STATIONARY_METERS", 50.0),
		SupportTimeoutCnt:  envInt("SUPPORT_TIMEOUT_THRESHOLD", 2),

		BatchingEnabled:  envBool("BATCHING_ENABLED", true),
		BatchMaxPickupKm: envFloat("BATCH_MAX_PICKUP_KM", 1.5),
		BatchMaxDropKm:   envFloat("BATCH_MAX_DROPOFF_KM", 2.0),
		BatchMaxDetourKm: envFloat("BATCH_MAX_DETOUR_KM", 2.5),

		SurgeEnabled:     envBool("SURGE_ENABLED", true),
		SurgeWindow:      time.Duration(envInt("SURGE_WINDOW_SECONDS", 600)) * time.Second,
		SurgeMaxScore:    envFloat("SURGE_MAX_SCORE", 3.0),
		SurgeCellDegrees: envFloat("SURGE_CELL_DEGREES", 0.02),

		RateLimitEnabled:        envBool("RATE_LIMIT_ENABLED", true),
		RateLimitFailMode:       strings.ToLower(envString("RATE_LIMIT_FAIL_MODE", "fail_open")),
		RateLimitAuthPerMin:     envInt("RATE_LIMIT_AUTH_PER_MIN", 120),
		RateLimitOrdersPerMin:   envInt("RATE_LIMIT_ORDERS_PER_MIN", 600),
		RateLimitLocationPerMin: envInt("RATE_LIMIT_LOCATION_PER_MIN", 600),
		RateLimitOffersPerMin:   envInt("RATE_LIMIT_OFFERS_PER_MIN", 1200),
		RateLimitSupportPerMin:  envInt("RATE_LIMIT_SUPPORT_PER_MIN", 120),
		RateLimitEvalPerMin:     envInt("RATE_LIMIT_EVAL_PER_MIN", 60),
		RateLimitDefaultPerMin:  envInt("RATE_LIMIT_DEFAULT_PER_MIN", 600),

		SSEHeartbeatInterval: time.Duration(envInt("SSE_HEARTBEAT_SECONDS", 15)) * time.Second,
		StreamName:           envString("DISPATCH_STREAM_NAME", "dispatch:orders"),
		StreamGroup:          envString("DISPATCH_STREAM_GROUP", "dispatch-workers"),
		TestFaultHooks:       envBool("ENABLE_TEST_FAULT_HOOKS", false),
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks invariants on configuration values.
func (c Config) Validate() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.RedisURL == "" {
		return fmt.Errorf("REDIS_URL is required")
	}
	if len(c.JWTSecret) < 16 {
		return fmt.Errorf("JWT_SECRET must be set and at least 16 characters")
	}
	if c.WebhookSecret == "" {
		return fmt.Errorf("WEBHOOK_SECRET must be set")
	}
	if c.Env == "production" && c.WebhookSecret == "whsec_aiopen_r2_test" {
		return fmt.Errorf("refusing to run with shared evaluation WEBHOOK_SECRET in production env")
	}
	if c.Env == "production" && c.EnableEvalHooks {
		return fmt.Errorf("refusing to enable ENABLE_EVAL_HOOKS in production env")
	}
	if c.Env == "production" && c.TestFaultHooks {
		return fmt.Errorf("refusing to enable ENABLE_TEST_FAULT_HOOKS in production env")
	}
	if c.DispatchRadiusKm <= 0 || c.DispatchMaxRadiusKm < c.DispatchRadiusKm {
		return fmt.Errorf("invalid dispatch radius configuration")
	}
	if c.DispatchCandidateCnt < 1 {
		return fmt.Errorf("DISPATCH_CANDIDATE_COUNT must be >= 1")
	}
	if c.OfferTimeout <= 0 || c.RiderOfflineAfter <= 0 {
		return fmt.Errorf("OFFER_TIMEOUT_SECONDS and RIDER_OFFLINE_SECONDS must be positive")
	}
	if c.DispatchWorkerCount < 1 {
		return fmt.Errorf("DISPATCH_WORKER_COUNT must be >= 1")
	}
	if c.CitySpeedKmh <= 0 || c.RoadFactor < 1.0 {
		return fmt.Errorf("invalid ETA speed or road factor")
	}
	if c.WebhookReplayStatus != 409 && c.WebhookReplayStatus != 200 {
		return fmt.Errorf("WEBHOOK_REPLAY_STATUS must be 409 or 200")
	}
	if c.DBMaxConns < 1 || c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns {
		return fmt.Errorf("invalid DB pool connection bounds")
	}
	if c.RateLimitFailMode != "fail_open" && c.RateLimitFailMode != "fail_closed" {
		return fmt.Errorf("RATE_LIMIT_FAIL_MODE must be fail_open or fail_closed")
	}
	if c.SurgeCellDegrees <= 0 || c.SurgeMaxScore < 1.0 {
		return fmt.Errorf("invalid surge configuration")
	}
	return nil
}

func defaultInstanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "api-1"
	}
	return host
}

func envString(key, fallback string) string {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	return strings.TrimSpace(v)
}

func envInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}

func envFloat(key string, fallback float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func envBool(key string, fallback bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}
