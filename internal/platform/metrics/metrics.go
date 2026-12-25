package metrics

import (
	"sync"
	"sync/atomic"
)

// Registry holds lightweight operational counters and bounded latency samples.
type Registry struct {
	HTTPRequests       atomic.Int64
	HTTPErrors         atomic.Int64
	RateLimitRejected  atomic.Int64
	RateLimitErrors    atomic.Int64
	LocationPings      atomic.Int64
	LocationStaleDrop  atomic.Int64
	OutboxPublished    atomic.Int64
	OutboxErrors       atomic.Int64
	DispatchOffers     atomic.Int64
	DispatchAssigns    atomic.Int64
	DispatchTimeouts   atomic.Int64
	DispatchRejects    atomic.Int64
	DispatchRetries    atomic.Int64
	DispatchDuplicates atomic.Int64
	WebhookVerified    atomic.Int64
	WebhookReplays     atomic.Int64
	WebhookForged      atomic.Int64
	SSEActiveClients   atomic.Int64
	SSEDisconnects     atomic.Int64

	mu                sync.Mutex
	redisLocLatencyMs []float64
	dispatchLatencyMs []float64
	maxSamples        int
}

// New returns an initialized Registry.
func New() *Registry {
	return &Registry{maxSamples: 1000}
}

// RecordRedisLocLatency appends a location ping Redis round-trip duration in milliseconds.
func (r *Registry) RecordRedisLocLatency(ms float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.redisLocLatencyMs = appendBounded(r.redisLocLatencyMs, ms, r.maxSamples)
}

// RecordDispatchLatency appends a READY-to-offer duration in milliseconds.
func (r *Registry) RecordDispatchLatency(ms float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dispatchLatencyMs = appendBounded(r.dispatchLatencyMs, ms, r.maxSamples)
}

// Snapshot returns a JSON-friendly snapshot of operational metrics.
func (r *Registry) Snapshot() map[string]any {
	r.mu.Lock()
	locSamples := len(r.redisLocLatencyMs)
	locAvg := avg(r.redisLocLatencyMs)
	dispSamples := len(r.dispatchLatencyMs)
	dispAvg := avg(r.dispatchLatencyMs)
	r.mu.Unlock()

	return map[string]any{
		"http_requests":       r.HTTPRequests.Load(),
		"http_errors":         r.HTTPErrors.Load(),
		"rate_limit_rejected": r.RateLimitRejected.Load(),
		"rate_limit_errors":   r.RateLimitErrors.Load(),
		"location_pings":      r.LocationPings.Load(),
		"location_stale_drop": r.LocationStaleDrop.Load(),
		"outbox_published":    r.OutboxPublished.Load(),
		"outbox_errors":       r.OutboxErrors.Load(),
		"dispatch_offers":     r.DispatchOffers.Load(),
		"dispatch_assigns":    r.DispatchAssigns.Load(),
		"dispatch_timeouts":   r.DispatchTimeouts.Load(),
		"dispatch_rejects":    r.DispatchRejects.Load(),
		"dispatch_retries":    r.DispatchRetries.Load(),
		"dispatch_duplicates": r.DispatchDuplicates.Load(),
		"webhook_verified":    r.WebhookVerified.Load(),
		"webhook_replays":     r.WebhookReplays.Load(),
		"webhook_forged":      r.WebhookForged.Load(),
		"sse_active_clients":  r.SSEActiveClients.Load(),
		"sse_disconnects":     r.SSEDisconnects.Load(),
		"redis_loc_samples":   locSamples,
		"redis_loc_avg_ms":    locAvg,
		"dispatch_avg_ms":     dispAvg,
		"dispatch_samples":    dispSamples,
	}
}

func appendBounded(s []float64, v float64, maxLen int) []float64 {
	if len(s) >= maxLen {
		copy(s, s[1:])
		s[len(s)-1] = v
		return s
	}
	return append(s, v)
}

func avg(s []float64) float64 {
	if len(s) == 0 {
		return 0
	}
	sum := 0.0
	for _, v := range s {
		sum += v
	}
	return sum / float64(len(s))
}
