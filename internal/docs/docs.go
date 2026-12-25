package docs

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// Register mounts public GET /openapi.json and GET /docs routes.
func Register(r *gin.Engine) {
	r.GET("/openapi.json", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/json; charset=utf-8", []byte(openAPISpec))
	})
	r.GET("/docs", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(swaggerHTML))
	})
}

const swaggerHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Tomato Live API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5.17.14/swagger-ui.css" />
  <style>body{margin:0;background:#fafafa}</style>
</head>
<body>
  <div id="swagger-ui"></div>
  <noscript><p style="padding:16px">Enable JavaScript to use interactive docs, or fetch <a href="/openapi.json">/openapi.json</a> directly.</p></noscript>
  <script src="https://unpkg.com/swagger-ui-dist@5.17.14/swagger-ui-bundle.js"></script>
  <script>
    if (window.SwaggerUIBundle) {
      window.ui = SwaggerUIBundle({
        url: '/openapi.json',
        dom_id: '#swagger-ui',
        persistAuthorization: true,
        docExpansion: 'list'
      });
    } else {
      document.getElementById('swagger-ui').innerHTML =
        '<div style="padding:24px;font-family:sans-serif"><h1>Tomato Live API</h1><p>OpenAPI specification: <a href="/openapi.json">/openapi.json</a></p></div>';
    }
  </script>
</body>
</html>`

const openAPISpec = `{
  "openapi": "3.0.3",
  "info": {
    "title": "Tomato Live Order Dispatch & Live Tracking API",
    "version": "1.0.0",
    "description": "Concurrency-safe order dispatch, Redis GEO rider location tracking, signed payment webhooks, SSE live tracking with ETA, and grounded AI support. All error responses use {\"error\":{\"code\",\"message\",\"details\"}}. Amounts are decimal JSON numbers with up to 2 fractional digits (default currency INR). Monetary values are stored internally as integer minor units (100 = 1.00)."
  },
  "servers": [{ "url": "/" }],
  "components": {
    "securitySchemes": {
      "bearerAuth": {
        "type": "http",
        "scheme": "bearer",
        "bearerFormat": "JWT"
      }
    },
    "schemas": {
      "ErrorEnvelope": {
        "type": "object",
        "required": ["error"],
        "properties": {
          "error": {
            "type": "object",
            "required": ["code", "message", "details"],
            "properties": {
              "code": { "type": "string", "example": "INVALID_TRANSITION" },
              "message": { "type": "string" },
              "details": { "type": "object" }
            }
          }
        }
      },
      "Coord": {
        "type": "object",
        "required": ["lat", "lng"],
        "properties": {
          "lat": { "type": "number", "minimum": -85.05112878, "maximum": 85.05112878, "example": 13.0827 },
          "lng": { "type": "number", "minimum": -180, "maximum": 180, "example": 80.2707 }
        }
      },
      "Order": {
        "type": "object",
        "required": ["id", "status", "total", "payment_status"],
        "properties": {
          "id": { "type": "string" },
          "status": { "type": "string", "enum": ["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"] },
          "payment_status": { "type": "string", "enum": ["UNPAID", "PAID", "FAILED", "REFUND_REVIEW"] },
          "total": { "type": "number", "example": 250 },
          "currency": { "type": "string", "example": "INR" },
          "customer_id": { "type": "string" },
          "restaurant_id": { "type": "string" },
          "rider_id": { "type": "string", "nullable": true },
          "pickup": { "$ref": "#/components/schemas/Coord" },
          "dropoff": { "$ref": "#/components/schemas/Coord" },
          "is_batched": { "type": "boolean" },
          "stop_order": { "type": "integer", "nullable": true },
          "stops_ahead": { "type": "integer", "nullable": true },
          "eta_seconds": { "type": "integer", "nullable": true },
          "eta_reason": { "type": "string" },
          "location_stale": { "type": "boolean" },
          "surge_score": { "type": "number" }
        }
      }
    }
  },
  "paths": {
    "/healthz": {
      "get": { "summary": "Liveness probe", "responses": { "200": { "description": "Alive" } } }
    },
    "/readyz": {
      "get": { "summary": "Readiness probe (PostgreSQL + Redis)", "responses": { "200": { "description": "Ready" }, "503": { "description": "Dependency unavailable" } } }
    },
    "/api/auth/register": {
      "post": {
        "summary": "Register customer, restaurant, or rider (public admin signup blocked)",
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["email", "password", "role"], "properties": { "email": { "type": "string" }, "password": { "type": "string", "minLength": 8 }, "role": { "type": "string", "enum": ["customer", "restaurant", "rider"] }, "display_name": { "type": "string" }, "lat": { "type": "number" }, "lng": { "type": "number" }, "capacity": { "type": "integer", "default": 2 } } } } } },
        "responses": { "201": { "description": "Created with JWT" }, "400": { "description": "Validation error" }, "403": { "description": "Admin signup forbidden" }, "409": { "description": "Duplicate email" } }
      }
    },
    "/api/auth/login": {
      "post": {
        "summary": "Authenticate and obtain Bearer JWT",
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["email", "password"], "properties": { "email": { "type": "string" }, "password": { "type": "string" } } } } } },
        "responses": { "200": { "description": "JWT issued" }, "401": { "description": "Invalid credentials" } }
      }
    },
    "/api/auth/me": {
      "get": {
        "summary": "Get current authenticated actor",
        "security": [{ "bearerAuth": [] }],
        "responses": { "200": { "description": "Actor profile" }, "401": { "description": "Unauthorized" } }
      }
    },
    "/api/eval/actors": {
      "post": {
        "summary": "Evaluation actor seeding hook (only enabled when ENABLE_EVAL_HOOKS=true)",
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["near"], "properties": { "riders": { "type": "integer", "example": 2 }, "restaurants": { "type": "integer", "example": 1 }, "customers": { "type": "integer", "example": 1 }, "near": { "$ref": "#/components/schemas/Coord" }, "rider_capacity": { "type": "integer", "default": 2 } } } } } },
        "responses": { "201": { "description": "Seeded riders, restaurants, customers with Bearer tokens" }, "404": { "description": "Disabled" } }
      }
    },
    "/api/orders": {
      "get": {
        "summary": "List orders visible to the authenticated actor",
        "security": [{ "bearerAuth": [] }],
        "responses": { "200": { "description": "Order list" } }
      },
      "post": {
        "summary": "Create a PLACED order idempotently (customer JWT + Idempotency-Key)",
        "security": [{ "bearerAuth": [] }],
        "parameters": [{ "name": "Idempotency-Key", "in": "header", "required": true, "schema": { "type": "string" } }],
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["restaurant_id"], "properties": { "restaurant_id": { "type": "string" }, "items": { "type": "array", "items": { "type": "object", "properties": { "name": { "type": "string" }, "quantity": { "type": "integer" }, "price": { "type": "number" } } } }, "total": { "type": "number", "example": 250 }, "dropoff": { "$ref": "#/components/schemas/Coord" }, "dropoff_lat": { "type": "number" }, "dropoff_lng": { "type": "number" } } } } } },
        "responses": { "201": { "description": "Created or replayed original response", "content": { "application/json": { "schema": { "$ref": "#/components/schemas/Order" } } } }, "400": { "description": "Missing Idempotency-Key or invalid payload" }, "409": { "description": "IDEMPOTENCY_CONFLICT" } }
      }
    },
    "/api/orders/{id}": {
      "get": {
        "summary": "Get order by ID (owner customer, owning restaurant, assigned rider, or admin)",
        "security": [{ "bearerAuth": [] }],
        "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "responses": { "200": { "description": "Order", "content": { "application/json": { "schema": { "$ref": "#/components/schemas/Order" } } } }, "403": { "description": "Forbidden" }, "404": { "description": "Not found" } }
      }
    },
    "/api/orders/{id}/status": {
      "post": {
        "summary": "Execute a legal role-scoped state machine transition",
        "security": [{ "bearerAuth": [] }],
        "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["status"], "properties": { "status": { "type": "string", "enum": ["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"] }, "reason": { "type": "string" } } } } } },
        "responses": { "200": { "description": "Updated order", "content": { "application/json": { "schema": { "$ref": "#/components/schemas/Order" } } } }, "403": { "description": "Forbidden" }, "409": { "description": "INVALID_TRANSITION or PAYMENT_REQUIRED" } }
      }
    },
    "/api/orders/{id}/track": {
      "get": {
        "summary": "Subscribe to real-time SSE tracking stream (owner customer or admin)",
        "security": [{ "bearerAuth": [] }],
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } },
          { "name": "Last-Event-ID", "in": "header", "required": false, "schema": { "type": "string" } }
        ],
        "responses": { "200": { "description": "text/event-stream with snapshot, status, offer, assigned, location, and terminal events" }, "403": { "description": "Forbidden" } }
      }
    },
    "/api/riders/{id}": {
      "get": {
        "summary": "Get rider status, load, capacity, and fresh location",
        "security": [{ "bearerAuth": [] }],
        "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "responses": { "200": { "description": "Rider details" } }
      }
    },
    "/api/riders/{id}/location": {
      "post": {
        "summary": "Ingest rider GPS ping (atomic Redis GEO + 60s presence TTL)",
        "security": [{ "bearerAuth": [] }],
        "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["lat", "lng"], "properties": { "lat": { "type": "number" }, "lng": { "type": "number" }, "seq": { "type": "integer" }, "client_ts_ms": { "type": "integer" }, "speed_mps": { "type": "number" }, "heading": { "type": "number" } } } } } },
        "responses": { "200": { "description": "Ping accepted" }, "409": { "description": "Out-of-order update rejected" } }
      }
    },
    "/api/riders/{id}/offers": {
      "get": {
        "summary": "List rider's live unexpired pending offers",
        "security": [{ "bearerAuth": [] }],
        "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }],
        "responses": { "200": { "description": "{\"offers\":[{\"offer_id\":\"...\",\"order_id\":\"...\"}]}" } }
      }
    },
    "/api/riders/{id}/offers/{offerId}/accept": {
      "post": {
        "summary": "Atomically accept a pending offer (empty body supported)",
        "security": [{ "bearerAuth": [] }],
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } },
          { "name": "offerId", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": { "200": { "description": "Offer accepted and order assigned" }, "409": { "description": "OFFER_EXPIRED, ORDER_ALREADY_ASSIGNED, RIDER_AT_CAPACITY, RIDER_OFFLINE, or BATCH_INCOMPATIBLE" } }
      }
    },
    "/api/riders/{id}/offers/{offerId}/reject": {
      "post": {
        "summary": "Reject a pending offer and cascade immediately to the next eligible rider",
        "security": [{ "bearerAuth": [] }],
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } },
          { "name": "offerId", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": { "200": { "description": "Offer rejected" }, "409": { "description": "Offer no longer pending" } }
      }
    },
    "/api/payments/webhook": {
      "post": {
        "summary": "Signed payment webhook (raw HMAC-SHA256 verification, no JWT)",
        "parameters": [{ "name": "X-Signature", "in": "header", "required": true, "schema": { "type": "string", "example": "t=1700000000,v1=..." } }],
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["id", "type", "data"], "properties": { "id": { "type": "string", "example": "evt-001" }, "type": { "type": "string", "enum": ["payment.succeeded", "payment.failed"] }, "data": { "type": "object", "required": ["order_id", "amount"], "properties": { "order_id": { "type": "string" }, "amount": { "type": "number", "example": 250 } } } } } } } },
        "responses": { "200": { "description": "Processed" }, "401": { "description": "INVALID_SIGNATURE" }, "409": { "description": "WEBHOOK_REPLAY, PAYMENT_AMOUNT_MISMATCH, or PAYMENT_ALREADY_CAPTURED" } }
      }
    },
    "/api/support/ask": {
      "post": {
        "summary": "Grounded tool-calling AI support for order status and delay classification",
        "security": [{ "bearerAuth": [] }],
        "requestBody": { "required": true, "content": { "application/json": { "schema": { "type": "object", "required": ["order_id", "question"], "properties": { "order_id": { "type": "string" }, "question": { "type": "string", "example": "Why is it late?" } } } } } },
        "responses": { "200": { "description": "Grounded answer with delay_reason, eta_seconds, as_of, and tool_trace" }, "403": { "description": "Forbidden" } }
      }
    },
    "/api/admin/ops/metrics": {
      "get": { "summary": "Operational metrics snapshot (admin only)", "security": [{ "bearerAuth": [] }], "responses": { "200": { "description": "Metrics" } } }
    },
    "/api/admin/support/delay-summary": {
      "get": { "summary": "Verified delay reason breakdown (admin only)", "security": [{ "bearerAuth": [] }], "responses": { "200": { "description": "Counts by delay_reason" } } }
    },
    "/api/admin/surge": {
      "get": { "summary": "Live per-cell surge scores (admin only)", "security": [{ "bearerAuth": [] }], "responses": { "200": { "description": "Surge cells" } } }
    },
    "/api/admin/orders/{id}/redispatch": {
      "post": { "summary": "Audited manual redispatch for an unassigned READY order (admin only)", "security": [{ "bearerAuth": [] }], "parameters": [{ "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }], "responses": { "200": { "description": "Redispatch scheduled" } } }
    }
  }
}`
