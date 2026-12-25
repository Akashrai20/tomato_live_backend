package redisx

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	KeyRidersGeo        = "riders:geo"
	KeyRidersLastSeen   = "riders:last_seen"
	KeyRidersDirty      = "riders:dirty_snapshots"
	ChannelRidersSupply = "riders:supply"
	KeyRiderLocPrefix   = "rider:loc:"
	KeyRiderPresPrefix  = "rider:presence:"
	KeyRiderHistPrefix  = "rider:hist:"
	KeyRiderActiveOrd   = "rider:active_orders:"
	KeyOrderTrackPrefix = "tracking:order:"
)

// Open parses redisURL, creates a go-redis client, and pings the server.
func Open(ctx context.Context, redisURL string) (*redis.Client, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	opts.DialTimeout = 5 * time.Second
	opts.ReadTimeout = 5 * time.Second
	opts.WriteTimeout = 5 * time.Second
	opts.PoolSize = 50
	opts.MinIdleConns = 5

	rdb := redis.NewClient(opts)
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return rdb, nil
}

// LocationPingScript atomically updates rider GEO position, last-seen ZSET, latest location hash,
// presence TTL key, movement history ring (for AI stationary detection), and dirty snapshot set.
//
// KEYS[1] = riders:geo
// KEYS[2] = riders:last_seen
// KEYS[3] = rider:loc:<id>
// KEYS[4] = rider:presence:<id>
// KEYS[5] = rider:hist:<id>
// KEYS[6] = riders:dirty_snapshots
//
// ARGV[1] = rider_id
// ARGV[2] = lng
// ARGV[3] = lat
// ARGV[4] = presence_ttl_ms
// ARGV[5] = client_seq (0 if omitted)
// ARGV[6] = has_client_seq ("1" or "0")
// ARGV[7] = client_ts_ms (0 if omitted)
// ARGV[8] = has_client_ts ("1" or "0")
// ARGV[9] = speed_mps ("" if omitted)
// ARGV[10] = heading ("" if omitted)
// ARGV[11] = supply_channel
// ARGV[12] = hist_max_len
// ARGV[13] = hist_ttl_seconds
//
// Returns array: {accepted(1|0), reason, version, server_ts_ms, revived(1|0)}
var LocationPingScript = redis.NewScript(`
local geoKey = KEYS[1]
local lastSeenKey = KEYS[2]
local locKey = KEYS[3]
local presKey = KEYS[4]
local histKey = KEYS[5]
local dirtyKey = KEYS[6]

local riderId = ARGV[1]
local lng = ARGV[2]
local lat = ARGV[3]
local ttlMs = tonumber(ARGV[4])
local clientSeq = tonumber(ARGV[5])
local hasSeq = ARGV[6] == "1"
local clientTs = tonumber(ARGV[7])
local hasClientTs = ARGV[8] == "1"
local speedMps = ARGV[9]
local heading = ARGV[10]
local supplyChannel = ARGV[11]
local histMaxLen = tonumber(ARGV[12])
local histTtl = tonumber(ARGV[13])

local timeRes = redis.call("TIME")
local nowMs = tonumber(timeRes[1]) * 1000 + math.floor(tonumber(timeRes[2]) / 1000)

if hasSeq then
  local prevSeq = tonumber(redis.call("HGET", locKey, "client_seq") or "0")
  if prevSeq > 0 and clientSeq <= prevSeq then
    local curVer = tonumber(redis.call("HGET", locKey, "version") or "0")
    return {0, "STALE_SEQ", curVer, nowMs, 0}
  end
end

if hasClientTs then
  local prevClientTs = tonumber(redis.call("HGET", locKey, "client_ts_ms") or "0")
  if prevClientTs > 0 and clientTs < prevClientTs then
    local curVer = tonumber(redis.call("HGET", locKey, "version") or "0")
    return {0, "STALE_CLIENT_TS", curVer, nowMs, 0}
  end
end

local wasOnline = redis.call("EXISTS", presKey)
local prevLastSeen = tonumber(redis.call("ZSCORE", lastSeenKey, riderId) or "0")
local revived = 0
if wasOnline == 0 or prevLastSeen == 0 or (nowMs - prevLastSeen) >= ttlMs then
  revived = 1
end

local newVer = redis.call("HINCRBY", locKey, "version", 1)

redis.call("GEOADD", geoKey, lng, lat, riderId)
redis.call("ZADD", lastSeenKey, nowMs, riderId)

redis.call("HSET", locKey,
  "lat", lat,
  "lng", lng,
  "ts_ms", tostring(nowMs),
  "speed_mps", speedMps,
  "heading", heading
)
if hasSeq then
  redis.call("HSET", locKey, "client_seq", tostring(clientSeq))
end
if hasClientTs then
  redis.call("HSET", locKey, "client_ts_ms", tostring(clientTs))
end
redis.call("EXPIRE", locKey, math.max(histTtl, 3600))

redis.call("SET", presKey, tostring(nowMs), "PX", ttlMs)

local histEntry = tostring(nowMs) .. "," .. lat .. "," .. lng .. "," .. tostring(newVer)
redis.call("LPUSH", histKey, histEntry)
redis.call("LTRIM", histKey, 0, histMaxLen - 1)
redis.call("EXPIRE", histKey, histTtl)

redis.call("SADD", dirtyKey, riderId)

if revived == 1 and supplyChannel ~= "" then
  redis.call("PUBLISH", supplyChannel, riderId)
end

return {1, "OK", newVer, nowMs, revived}
`)

// CheckRiderFreshScript checks rider online freshness using Redis server TIME.
// Fail-closed: missing presence key or missing last_seen or age >= offlineMs => offline (0).
//
// KEYS[1] = riders:last_seen
// KEYS[2] = rider:presence:<id>
// KEYS[3] = rider:loc:<id>
// ARGV[1] = rider_id
// ARGV[2] = offline_ms
//
// Returns {online(1|0), age_ms(-1 if unknown), lat, lng, version, ts_ms}
var CheckRiderFreshScript = redis.NewScript(`
local lastSeenKey = KEYS[1]
local presKey = KEYS[2]
local locKey = KEYS[3]
local riderId = ARGV[1]
local offlineMs = tonumber(ARGV[2])

local timeRes = redis.call("TIME")
local nowMs = tonumber(timeRes[1]) * 1000 + math.floor(tonumber(timeRes[2]) / 1000)

local presExists = redis.call("EXISTS", presKey)
local lastSeenStr = redis.call("ZSCORE", lastSeenKey, riderId)
if presExists == 0 or not lastSeenStr then
  return {0, -1, "", "", 0, 0}
end

local lastSeenMs = tonumber(lastSeenStr)
local ageMs = nowMs - lastSeenMs
if ageMs < 0 then
  ageMs = 0
end

local loc = redis.call("HMGET", locKey, "lat", "lng", "version", "ts_ms")
local lat = loc[1] or ""
local lng = loc[2] or ""
local ver = tonumber(loc[3] or "0")
local tsMs = tonumber(loc[4] or tostring(lastSeenMs))

if ageMs >= offlineMs then
  return {0, ageMs, lat, lng, ver, tsMs}
end
return {1, ageMs, lat, lng, ver, tsMs}
`)

// RemoveStaleGEOScript conditionally removes a rider from riders:geo and riders:last_seen
// ONLY if their last_seen score has not advanced beyond the offline threshold.
//
// KEYS[1] = riders:geo
// KEYS[2] = riders:last_seen
// KEYS[3] = rider:presence:<id>
// ARGV[1] = rider_id
// ARGV[2] = offline_ms
//
// Returns 1 if removed, 0 if still fresh or already absent.
var RemoveStaleGEOScript = redis.NewScript(`
local geoKey = KEYS[1]
local lastSeenKey = KEYS[2]
local presKey = KEYS[3]
local riderId = ARGV[1]
local offlineMs = tonumber(ARGV[2])

local timeRes = redis.call("TIME")
local nowMs = tonumber(timeRes[1]) * 1000 + math.floor(tonumber(timeRes[2]) / 1000)

local lastSeenStr = redis.call("ZSCORE", lastSeenKey, riderId)
if not lastSeenStr then
  return 0
end
local lastSeenMs = tonumber(lastSeenStr)
if (nowMs - lastSeenMs) >= offlineMs and redis.call("EXISTS", presKey) == 0 then
  redis.call("ZREM", geoKey, riderId)
  redis.call("ZREM", lastSeenKey, riderId)
  return 1
end
return 0
`)

// TokenBucketScript implements an atomic Redis token bucket rate limiter.
//
// KEYS[1] = bucket key
// ARGV[1] = capacity (max burst tokens)
// ARGV[2] = refill_per_ms (tokens per millisecond)
// ARGV[3] = requested tokens (usually 1)
// ARGV[4] = ttl_seconds
//
// Returns {allowed(1|0), remaining_floor, retry_after_ms}
var TokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refillPerMs = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local ttlSec = tonumber(ARGV[4])

local timeRes = redis.call("TIME")
local nowMs = tonumber(timeRes[1]) * 1000 + math.floor(tonumber(timeRes[2]) / 1000)

local data = redis.call("HMGET", key, "tokens", "ts_ms")
local tokens = tonumber(data[1])
local lastTs = tonumber(data[2])

if not tokens or not lastTs then
  tokens = capacity
  lastTs = nowMs
else
  local elapsed = nowMs - lastTs
  if elapsed > 0 then
    tokens = math.min(capacity, tokens + elapsed * refillPerMs)
    lastTs = nowMs
  end
end

local allowed = 0
local retryAfterMs = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  local deficit = requested - tokens
  retryAfterMs = math.ceil(deficit / refillPerMs)
end

redis.call("HSET", key, "tokens", tostring(tokens), "ts_ms", tostring(lastTs))
redis.call("EXPIRE", key, ttlSec)

return {allowed, math.floor(tokens), retryAfterMs}
`)
