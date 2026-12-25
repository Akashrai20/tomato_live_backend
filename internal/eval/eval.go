package eval

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"golang.org/x/crypto/bcrypt"

	"tomato-live/internal/auth"
	"tomato-live/internal/httpx"
	"tomato-live/internal/platform/db"
	"tomato-live/internal/platform/geo"
	"tomato-live/internal/platform/ids"
	"tomato-live/internal/platform/redisx"
)

const (
	maxEvalRiders      = 500
	maxEvalRestaurants = 200
	maxEvalCustomers   = 1000
	maxEvalCapacity    = 20
)

// Handler provides the isolated automated evaluation actor seeding endpoint.
type Handler struct {
	pool              *pgxpool.Pool
	rdb               *redis.Client
	authSvc           *auth.Service
	riderOfflineAfter time.Duration
	dummyPasswordHash string
}

// NewHandler creates an evaluation hook handler.
func NewHandler(pool *pgxpool.Pool, rdb *redis.Client, authSvc *auth.Service, riderOfflineAfter time.Duration) *Handler {
	// Precompute one bcrypt hash for synthetic eval actors so seeding 100+ actors is fast.
	// Eval actors authenticate via returned signed JWTs; random UUID passwords are never returned.
	h, _ := bcrypt.GenerateFromPassword([]byte(ids.New()+ids.New()), bcrypt.MinCost)
	return &Handler{
		pool:              pool,
		rdb:               rdb,
		authSvc:           authSvc,
		riderOfflineAfter: riderOfflineAfter,
		dummyPasswordHash: string(h),
	}
}

type seedRequest struct {
	Riders        int        `json:"riders"`
	Restaurants   int        `json:"restaurants"`
	Customers     int        `json:"customers"`
	Near          *geo.Point `json:"near"`
	RiderCapacity *int       `json:"rider_capacity"`
}

type riderActor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type simpleActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type seedResponse struct {
	Riders      []riderActor  `json:"riders"`
	Restaurants []simpleActor `json:"restaurants"`
	Customers   []simpleActor `json:"customers"`
}

// HandleSeedActors handles POST /api/eval/actors.
// Exact response shape matches the organizer's automated test contract.
func (h *Handler) HandleSeedActors(c *gin.Context) {
	var req seedRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid JSON payload", nil)
		return
	}
	if req.Riders < 0 || req.Riders > maxEvalRiders {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, fmt.Sprintf("riders must be between 0 and %d", maxEvalRiders), nil)
		return
	}
	if req.Restaurants < 0 || req.Restaurants > maxEvalRestaurants {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, fmt.Sprintf("restaurants must be between 0 and %d", maxEvalRestaurants), nil)
		return
	}
	if req.Customers < 0 || req.Customers > maxEvalCustomers {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, fmt.Sprintf("customers must be between 0 and %d", maxEvalCustomers), nil)
		return
	}
	if req.Near == nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "near coordinate {lat, lng} is required", nil)
		return
	}
	if err := geo.ValidateCoord(req.Near.Lat, req.Near.Lng); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, err.Error(), nil)
		return
	}
	capacity := 2
	if req.RiderCapacity != nil {
		if *req.RiderCapacity < 1 || *req.RiderCapacity > maxEvalCapacity {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, fmt.Sprintf("rider_capacity must be between 1 and %d", maxEvalCapacity), nil)
			return
		}
		capacity = *req.RiderCapacity
	}

	resp := seedResponse{
		Riders:      make([]riderActor, 0, req.Riders),
		Restaurants: make([]simpleActor, 0, req.Restaurants),
		Customers:   make([]simpleActor, 0, req.Customers),
	}

	type riderSeed struct {
		riderID string
		userID  string
		email   string
		lat     float64
		lng     float64
	}
	riderSeeds := make([]riderSeed, 0, req.Riders)
	type restSeed struct {
		restID string
		userID string
		email  string
		lat    float64
		lng    float64
	}
	restSeeds := make([]restSeed, 0, req.Restaurants)
	type custSeed struct {
		userID string
		email  string
	}
	custSeeds := make([]custSeed, 0, req.Customers)

	// Place seeded actors close to near with tiny deterministic offsets within GEO bounds.
	for i := 0; i < req.Riders; i++ {
		uid := ids.Prefixed("eusr")
		rid := ids.Prefixed("erdr")
		lat, lng := offsetPoint(*req.Near, i, 0.00025)
		riderSeeds = append(riderSeeds, riderSeed{
			riderID: rid,
			userID:  uid,
			email:   fmt.Sprintf("%s@eval.local", rid),
			lat:     lat,
			lng:     lng,
		})
	}
	for i := 0; i < req.Restaurants; i++ {
		uid := ids.Prefixed("eusr")
		restID := ids.Prefixed("erest")
		lat, lng := offsetPoint(*req.Near, i, 0.00020)
		restSeeds = append(restSeeds, restSeed{
			restID: restID,
			userID: uid,
			email:  fmt.Sprintf("%s@eval.local", restID),
			lat:    lat,
			lng:    lng,
		})
	}
	for i := 0; i < req.Customers; i++ {
		uid := ids.Prefixed("ecst")
		custSeeds = append(custSeeds, custSeed{
			userID: uid,
			email:  fmt.Sprintf("%s@eval.local", uid),
		})
	}

	now := time.Now().UTC()
	err := db.WithTx(c.Request.Context(), h.pool, func(tx pgx.Tx) error {
		for i, rs := range riderSeeds {
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO users (id, email, password_hash, role, display_name)
				VALUES ($1, $2, $3, 'rider', $4)
			`, rs.userID, rs.email, h.dummyPasswordHash, fmt.Sprintf("Eval Rider %d", i+1)); err != nil {
				return err
			}
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO riders (id, user_id, capacity, current_load, last_lat, last_lng, last_seen_at, online_status, updated_at)
				VALUES ($1, $2, $3, 0, $4, $5, $6, 'ONLINE', $6)
			`, rs.riderID, rs.userID, capacity, rs.lat, rs.lng, now); err != nil {
				return err
			}
		}
		for i, rest := range restSeeds {
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO users (id, email, password_hash, role, display_name)
				VALUES ($1, $2, $3, 'restaurant', $4)
			`, rest.userID, rest.email, h.dummyPasswordHash, fmt.Sprintf("Eval Restaurant Owner %d", i+1)); err != nil {
				return err
			}
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO restaurants (id, owner_user_id, name, lat, lng)
				VALUES ($1, $2, $3, $4, $5)
			`, rest.restID, rest.userID, fmt.Sprintf("Eval Restaurant %d", i+1), rest.lat, rest.lng); err != nil {
				return err
			}
		}
		for i, cs := range custSeeds {
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO users (id, email, password_hash, role, display_name)
				VALUES ($1, $2, $3, 'customer', $4)
			`, cs.userID, cs.email, h.dummyPasswordHash, fmt.Sprintf("Eval Customer %d", i+1)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to seed eval actors in database", nil)
		return
	}

	// Initialize Redis GEO, last_seen, location hash, and 60s presence key for every seeded rider immediately.
	ttlMs := h.riderOfflineAfter.Milliseconds()
	for _, rs := range riderSeeds {
		keys := []string{
			redisx.KeyRidersGeo,
			redisx.KeyRidersLastSeen,
			redisx.KeyRiderLocPrefix + rs.riderID,
			redisx.KeyRiderPresPrefix + rs.riderID,
			redisx.KeyRiderHistPrefix + rs.riderID,
			redisx.KeyRidersDirty,
		}
		err := redisx.LocationPingScript.Run(
			c.Request.Context(),
			h.rdb,
			keys,
			rs.riderID,
			strconv.FormatFloat(rs.lng, 'f', 7, 64),
			strconv.FormatFloat(rs.lat, 'f', 7, 64),
			ttlMs,
			0, "0",
			0, "0",
			"", "",
			redisx.ChannelRidersSupply,
			20,
			600,
		).Err()
		if err != nil {
			httpx.WriteError(c, http.StatusServiceUnavailable, httpx.ErrServiceUnavailable, "failed to initialize seeded rider locations in Redis", nil)
			return
		}
	}

	for _, rs := range riderSeeds {
		tok, err := h.authSvc.IssueToken(rs.userID, rs.email, auth.RoleRider, rs.riderID, "")
		if err != nil {
			httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to issue rider token", nil)
			return
		}
		resp.Riders = append(resp.Riders, riderActor{ID: rs.riderID, Token: tok, Capacity: capacity})
	}
	for _, rest := range restSeeds {
		tok, err := h.authSvc.IssueToken(rest.userID, rest.email, auth.RoleRestaurant, "", rest.restID)
		if err != nil {
			httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to issue restaurant token", nil)
			return
		}
		resp.Restaurants = append(resp.Restaurants, simpleActor{ID: rest.restID, Token: tok})
	}
	for _, cs := range custSeeds {
		tok, err := h.authSvc.IssueToken(cs.userID, cs.email, auth.RoleCustomer, "", "")
		if err != nil {
			httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to issue customer token", nil)
			return
		}
		resp.Customers = append(resp.Customers, simpleActor{ID: cs.userID, Token: tok})
	}

	c.JSON(http.StatusCreated, resp)
}

func offsetPoint(base geo.Point, idx int, step float64) (float64, float64) {
	if idx == 0 {
		return base.Lat, base.Lng
	}
	// Golden-angle spiral keeps riders spread cleanly around `near` without collapsing on one point.
	ring := math.Sqrt(float64(idx))
	angle := float64(idx) * 2.399963229728653
	lat := base.Lat + math.Sin(angle)*ring*step
	lng := base.Lng + math.Cos(angle)*ring*step
	if lat > geo.MaxGeoLat {
		lat = geo.MaxGeoLat - 0.001
	} else if lat < geo.MinGeoLat {
		lat = geo.MinGeoLat + 0.001
	}
	if lng > geo.MaxLng {
		lng -= 360
	} else if lng < geo.MinLng {
		lng += 360
	}
	return lat, lng
}
