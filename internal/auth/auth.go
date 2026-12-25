package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/mail"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"

	"tomato-live/internal/httpx"
	"tomato-live/internal/platform/db"
	"tomato-live/internal/platform/geo"
	"tomato-live/internal/platform/ids"
)

const (
	RoleCustomer   = "customer"
	RoleRestaurant = "restaurant"
	RoleRider      = "rider"
	RoleAdmin      = "admin"

	CtxClaimsKey = "auth_claims"
)

// Claims defines the signed JWT payload used for API authentication.
type Claims struct {
	Role         string `json:"role"`
	Email        string `json:"email"`
	RiderID      string `json:"rider_id,omitempty"`
	RestaurantID string `json:"restaurant_id,omitempty"`
	jwt.RegisteredClaims
}

// Service issues and verifies JWTs and manages account authentication.
type Service struct {
	pool     *pgxpool.Pool
	secret   []byte
	issuer   string
	audience string
	ttl      time.Duration
}

// NewService constructs an auth Service.
func NewService(pool *pgxpool.Pool, secret, issuer, audience string, ttl time.Duration) *Service {
	return &Service{
		pool:     pool,
		secret:   []byte(secret),
		issuer:   issuer,
		audience: audience,
		ttl:      ttl,
	}
}

// IssueToken signs a new HS256 JWT containing explicit issuer, audience, subject, and expiration.
func (s *Service) IssueToken(userID, email, role, riderID, restaurantID string) (string, error) {
	now := time.Now().UTC()
	claims := Claims{
		Role:         role,
		Email:        email,
		RiderID:      riderID,
		RestaurantID: restaurantID,
		RegisteredClaims: jwt.RegisteredClaims{
			ID:        ids.New(),
			Subject:   userID,
			Issuer:    s.issuer,
			Audience:  jwt.ClaimStrings{s.audience},
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now.Add(-5 * time.Second)),
			ExpiresAt: jwt.NewNumericDate(now.Add(s.ttl)),
		},
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString(s.secret)
}

// ParseToken strictly verifies signing algorithm, issuer, audience, subject, and expiration.
func (s *Service) ParseToken(tokenStr string) (*Claims, error) {
	claims := &Claims{}
	parsed, err := jwt.ParseWithClaims(
		tokenStr,
		claims,
		func(t *jwt.Token) (any, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok || t.Method.Alg() != jwt.SigningMethodHS256.Alg() {
				return nil, fmt.Errorf("unexpected signing method %v", t.Header["alg"])
			}
			return s.secret, nil
		},
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(s.issuer),
		jwt.WithAudience(s.audience),
		jwt.WithExpirationRequired(),
	)
	if err != nil || !parsed.Valid {
		return nil, fmt.Errorf("invalid token: %w", err)
	}
	if claims.Subject == "" || claims.Role == "" {
		return nil, errors.New("token missing subject or role")
	}
	switch claims.Role {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
	default:
		return nil, errors.New("token contains invalid role")
	}
	return claims, nil
}

// RequireAuth validates the Authorization: Bearer <token> header.
func (s *Service) RequireAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		authz := strings.TrimSpace(c.GetHeader("Authorization"))
		if authz == "" {
			httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "missing Authorization header", nil)
			return
		}
		parts := strings.SplitN(authz, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || strings.TrimSpace(parts[1]) == "" {
			httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "Authorization header must be Bearer <token>", nil)
			return
		}
		claims, err := s.ParseToken(strings.TrimSpace(parts[1]))
		if err != nil {
			httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "invalid or expired token", nil)
			return
		}
		c.Set(CtxClaimsKey, claims)
		c.Set(httpx.CtxActorIDKey, claims.Subject)
		c.Set(httpx.CtxActorRoleKey, claims.Role)
		c.Next()
	}
}

// RequireRoles restricts an authenticated route to specific roles.
func RequireRoles(roles ...string) gin.HandlerFunc {
	allowed := make(map[string]struct{}, len(roles))
	for _, r := range roles {
		allowed[r] = struct{}{}
	}
	return func(c *gin.Context) {
		claims, ok := GetClaims(c)
		if !ok {
			httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "authentication required", nil)
			return
		}
		if _, match := allowed[claims.Role]; !match {
			httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "role is not permitted for this operation", map[string]any{"role": claims.Role})
			return
		}
		c.Next()
	}
}

// GetClaims returns the verified JWT claims from the Gin context.
func GetClaims(c *gin.Context) (*Claims, bool) {
	v, exists := c.Get(CtxClaimsKey)
	if !exists {
		return nil, false
	}
	claims, ok := v.(*Claims)
	return claims, ok && claims != nil
}

type registerRequest struct {
	Email          string   `json:"email"`
	Password       string   `json:"password"`
	Role           string   `json:"role"`
	DisplayName    string   `json:"display_name"`
	RestaurantName string   `json:"restaurant_name"`
	Lat            *float64 `json:"lat"`
	Lng            *float64 `json:"lng"`
	Capacity       *int     `json:"capacity"`
}

type loginRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

type userSummary struct {
	ID           string `json:"id"`
	Email        string `json:"email"`
	Role         string `json:"role"`
	DisplayName  string `json:"display_name"`
	RiderID      string `json:"rider_id,omitempty"`
	RestaurantID string `json:"restaurant_id,omitempty"`
}

// HandleRegister handles POST /api/auth/register (public signup; blocks admin role).
func (s *Service) HandleRegister(c *gin.Context) {
	var req registerRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid JSON payload", nil)
		return
	}
	req.Email = strings.ToLower(strings.TrimSpace(req.Email))
	req.Role = strings.ToLower(strings.TrimSpace(req.Role))
	req.DisplayName = strings.TrimSpace(req.DisplayName)

	if _, err := mail.ParseAddress(req.Email); err != nil || len(req.Email) > 255 {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "valid email is required", nil)
		return
	}
	if len(req.Password) < 8 || len(req.Password) > 72 {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "password must be between 8 and 72 characters", nil)
		return
	}
	if req.Role == RoleAdmin {
		httpx.WriteError(c, http.StatusForbidden, httpx.ErrForbidden, "admin accounts cannot be created through public registration", nil)
		return
	}
	if req.Role != RoleCustomer && req.Role != RoleRestaurant && req.Role != RoleRider {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "role must be customer, restaurant, or rider", nil)
		return
	}
	if req.DisplayName == "" {
		req.DisplayName = strings.Split(req.Email, "@")[0]
	}

	var restLat, restLng float64
	if req.Role == RoleRestaurant {
		if req.Lat == nil || req.Lng == nil {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "restaurant registration requires lat and lng", nil)
			return
		}
		if err := geo.ValidateCoord(*req.Lat, *req.Lng); err != nil {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, err.Error(), nil)
			return
		}
		restLat, restLng = *req.Lat, *req.Lng
	}

	riderCap := 2
	if req.Role == RoleRider && req.Capacity != nil {
		if *req.Capacity < 1 || *req.Capacity > 10 {
			httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "rider capacity must be between 1 and 10", nil)
			return
		}
		riderCap = *req.Capacity
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to hash password", nil)
		return
	}

	userID := ids.Prefixed("usr")
	var riderID, restaurantID string

	err = db.WithTx(c.Request.Context(), s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(c.Request.Context(), `
			INSERT INTO users (id, email, password_hash, role, display_name)
			VALUES ($1, $2, $3, $4, $5)
		`, userID, req.Email, string(hash), req.Role, req.DisplayName); err != nil {
			return err
		}
		if req.Role == RoleRestaurant {
			restaurantID = ids.Prefixed("rest")
			name := strings.TrimSpace(req.RestaurantName)
			if name == "" {
				name = req.DisplayName
			}
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO restaurants (id, owner_user_id, name, lat, lng)
				VALUES ($1, $2, $3, $4, $5)
			`, restaurantID, userID, name, restLat, restLng); err != nil {
				return err
			}
		} else if req.Role == RoleRider {
			riderID = ids.Prefixed("rdr")
			if _, err := tx.Exec(c.Request.Context(), `
				INSERT INTO riders (id, user_id, capacity, current_load, online_status)
				VALUES ($1, $2, $3, 0, 'OFFLINE')
			`, riderID, userID, riderCap); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			httpx.WriteError(c, http.StatusConflict, httpx.ErrConflict, "an account with that email already exists", nil)
			return
		}
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to register account", nil)
		return
	}

	token, err := s.IssueToken(userID, req.Email, req.Role, riderID, restaurantID)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to issue token", nil)
		return
	}

	c.JSON(http.StatusCreated, gin.H{
		"token": token,
		"user": userSummary{
			ID:           userID,
			Email:        req.Email,
			Role:         req.Role,
			DisplayName:  req.DisplayName,
			RiderID:      riderID,
			RestaurantID: restaurantID,
		},
	})
}

// HandleLogin handles POST /api/auth/login.
func (s *Service) HandleLogin(c *gin.Context) {
	var req loginRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "invalid JSON payload", nil)
		return
	}
	req.Email = strings.ToLower(strings.TrimSpace(req.Email))
	if req.Email == "" || req.Password == "" {
		httpx.WriteError(c, http.StatusBadRequest, httpx.ErrInvalidInput, "email and password are required", nil)
		return
	}

	var userID, passwordHash, role, displayName string
	err := s.pool.QueryRow(c.Request.Context(), `
		SELECT id, password_hash, role, display_name FROM users WHERE email = $1
	`, req.Email).Scan(&userID, &passwordHash, &role, &displayName)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "invalid credentials", nil)
			return
		}
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to verify credentials", nil)
		return
	}

	if err := bcrypt.CompareHashAndPassword([]byte(passwordHash), []byte(req.Password)); err != nil {
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "invalid credentials", nil)
		return
	}

	var riderID, restaurantID string
	if role == RoleRider {
		_ = s.pool.QueryRow(c.Request.Context(), `SELECT id FROM riders WHERE user_id = $1`, userID).Scan(&riderID)
	} else if role == RoleRestaurant {
		_ = s.pool.QueryRow(c.Request.Context(), `SELECT id FROM restaurants WHERE owner_user_id = $1 ORDER BY created_at ASC LIMIT 1`, userID).Scan(&restaurantID)
	}

	token, err := s.IssueToken(userID, req.Email, role, riderID, restaurantID)
	if err != nil {
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to issue token", nil)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"token": token,
		"user": userSummary{
			ID:           userID,
			Email:        req.Email,
			Role:         role,
			DisplayName:  displayName,
			RiderID:      riderID,
			RestaurantID: restaurantID,
		},
	})
}

// HandleMe handles GET /api/auth/me.
func (s *Service) HandleMe(c *gin.Context) {
	claims, ok := GetClaims(c)
	if !ok {
		httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "authentication required", nil)
		return
	}
	var displayName, email, role string
	err := s.pool.QueryRow(c.Request.Context(), `
		SELECT email, role, display_name FROM users WHERE id = $1
	`, claims.Subject).Scan(&email, &role, &displayName)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			httpx.WriteError(c, http.StatusUnauthorized, httpx.ErrUnauthorized, "account not found", nil)
			return
		}
		httpx.WriteError(c, http.StatusInternalServerError, httpx.ErrInternal, "failed to load profile", nil)
		return
	}
	c.JSON(http.StatusOK, userSummary{
		ID:           claims.Subject,
		Email:        email,
		Role:         role,
		DisplayName:  displayName,
		RiderID:      claims.RiderID,
		RestaurantID: claims.RestaurantID,
	})
}

// ProvisionAdmin creates an admin account explicitly via CLI (never exposed via HTTP).
func ProvisionAdmin(ctx context.Context, pool *pgxpool.Pool, email, password, displayName string) (string, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	if _, err := mail.ParseAddress(email); err != nil {
		return "", fmt.Errorf("invalid email: %w", err)
	}
	if len(password) < 12 || len(password) > 72 {
		return "", errors.New("admin password must be between 12 and 72 characters")
	}
	if strings.TrimSpace(displayName) == "" {
		displayName = "Operations Admin"
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	userID := ids.Prefixed("adm")
	_, err = pool.Exec(ctx, `
		INSERT INTO users (id, email, password_hash, role, display_name)
		VALUES ($1, $2, $3, 'admin', $4)
	`, userID, email, string(hash), displayName)
	if err != nil {
		return "", err
	}
	return userID, nil
}
