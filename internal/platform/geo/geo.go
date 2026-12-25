package geo

import (
	"fmt"
	"math"
)

const (
	earthRadiusKm = 6371.0088
	// Redis GEO (EPSG:3857 Web Mercator) accepts latitudes within [-85.05112878, 85.05112878].
	MinGeoLat = -85.05112878
	MaxGeoLat = 85.05112878
	MinLng    = -180.0
	MaxLng    = 180.0
)

// Point represents a geographic coordinate.
type Point struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// ValidateCoord checks that lat/lng are finite and within Redis GEO Web Mercator bounds.
func ValidateCoord(lat, lng float64) error {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lng) || math.IsInf(lng, 0) {
		return fmt.Errorf("coordinates must be finite numbers")
	}
	if lat < MinGeoLat || lat > MaxGeoLat {
		return fmt.Errorf("lat must be within [%.8f, %.8f] for geospatial indexing", MinGeoLat, MaxGeoLat)
	}
	if lng < MinLng || lng > MaxLng {
		return fmt.Errorf("lng must be within [-180, 180]")
	}
	return nil
}

// HaversineKm returns the great-circle distance in kilometers between two points.
func HaversineKm(a, b Point) float64 {
	lat1 := a.Lat * math.Pi / 180
	lat2 := b.Lat * math.Pi / 180
	dLat := (b.Lat - a.Lat) * math.Pi / 180
	dLng := (b.Lng - a.Lng) * math.Pi / 180

	sinLat := math.Sin(dLat / 2)
	sinLng := math.Sin(dLng / 2)
	h := sinLat*sinLat + math.Cos(lat1)*math.Cos(lat2)*sinLng*sinLng
	if h > 1 {
		h = 1
	}
	return 2 * earthRadiusKm * math.Asin(math.Sqrt(h))
}

// HaversineMeters returns the great-circle distance in meters.
func HaversineMeters(a, b Point) float64 {
	return HaversineKm(a, b) * 1000.0
}

// EstimateETASeconds converts a straight-line distance in km to seconds using roadFactor and speedKmh.
func EstimateETASeconds(straightLineKm, roadFactor, speedKmh float64) int {
	if straightLineKm <= 0 || speedKmh <= 0 {
		return 0
	}
	if roadFactor < 1.0 {
		roadFactor = 1.0
	}
	roadKm := straightLineKm * roadFactor
	seconds := (roadKm / speedKmh) * 3600.0
	rounded := int(math.Ceil(seconds))
	if rounded < 0 {
		return 0
	}
	return rounded
}

// CellKey computes a stable grid cell identifier for surge calculations.
func CellKey(lat, lng, cellDegrees float64) string {
	if cellDegrees <= 0 {
		cellDegrees = 0.02
	}
	latIdx := int64(math.Floor(lat / cellDegrees))
	lngIdx := int64(math.Floor(lng / cellDegrees))
	return fmt.Sprintf("%d:%d", latIdx, lngIdx)
}

// RouteStop represents a single pickup or dropoff stop on a rider's route.
type RouteStop struct {
	OrderID string  `json:"order_id"`
	Kind    string  `json:"kind"` // "PICKUP" or "DROPOFF"
	Lat     float64 `json:"lat"`
	Lng     float64 `json:"lng"`
}

// ActiveOrderRoute describes an existing active order assigned to a rider.
type ActiveOrderRoute struct {
	OrderID string
	Status  string // "READY" or "PICKED_UP"
	Pickup  Point
	Dropoff Point
}

// BatchCandidateResult holds the optimal legal batched route for adding candidate order B to active order A.
type BatchCandidateResult struct {
	Eligible    bool
	Reason      string
	BaseDistKm  float64
	TotalDistKm float64
	DetourKm    float64
	Stops       []RouteStop
}

// EvaluateTwoOrderBatch checks proximity gates and enumerates all legal stop orderings for adding
// new READY order B onto a rider currently holding active order A.
// Completed stops (pickup for PICKED_UP order A) are preserved as already completed.
func EvaluateTwoOrderBatch(
	riderLoc Point,
	existing ActiveOrderRoute,
	newOrderID string,
	newPickup Point,
	newDropoff Point,
	maxPickupKm float64,
	maxDropoffKm float64,
	maxDetourKm float64,
) BatchCandidateResult {
	pickupDist := HaversineKm(existing.Pickup, newPickup)
	if pickupDist > maxPickupKm {
		return BatchCandidateResult{Eligible: false, Reason: "BATCH_PICKUP_TOO_FAR"}
	}
	dropDist := HaversineKm(existing.Dropoff, newDropoff)
	if dropDist > maxDropoffKm {
		return BatchCandidateResult{Eligible: false, Reason: "BATCH_DROPOFF_TOO_FAR"}
	}

	pA := RouteStop{OrderID: existing.OrderID, Kind: "PICKUP", Lat: existing.Pickup.Lat, Lng: existing.Pickup.Lng}
	dA := RouteStop{OrderID: existing.OrderID, Kind: "DROPOFF", Lat: existing.Dropoff.Lat, Lng: existing.Dropoff.Lng}
	pB := RouteStop{OrderID: newOrderID, Kind: "PICKUP", Lat: newPickup.Lat, Lng: newPickup.Lng}
	dB := RouteStop{OrderID: newOrderID, Kind: "DROPOFF", Lat: newDropoff.Lat, Lng: newDropoff.Lng}

	var baseStops []RouteStop
	var perms [][]RouteStop
	if existing.Status == "PICKED_UP" {
		baseStops = []RouteStop{dA}
		perms = [][]RouteStop{
			{dA, pB, dB},
			{pB, dA, dB},
			{pB, dB, dA},
		}
	} else {
		baseStops = []RouteStop{pA, dA}
		perms = [][]RouteStop{
			{pA, dA, pB, dB},
			{pA, pB, dA, dB},
			{pA, pB, dB, dA},
			{pB, pA, dA, dB},
			{pB, pA, dB, dA},
			{pB, dB, pA, dA},
		}
	}

	baseDist := routeDistanceKm(riderLoc, baseStops)
	bestDist := math.MaxFloat64
	var bestStops []RouteStop
	for _, perm := range perms {
		d := routeDistanceKm(riderLoc, perm)
		if d < bestDist {
			bestDist = d
			bestStops = perm
		}
	}

	detour := bestDist - baseDist
	if detour < 0 {
		detour = 0
	}
	if detour > maxDetourKm {
		return BatchCandidateResult{
			Eligible:    false,
			Reason:      "BATCH_DETOUR_EXCEEDED",
			BaseDistKm:  baseDist,
			TotalDistKm: bestDist,
			DetourKm:    detour,
		}
	}

	return BatchCandidateResult{
		Eligible:    true,
		Reason:      "BATCH_COMPATIBLE",
		BaseDistKm:  baseDist,
		TotalDistKm: bestDist,
		DetourKm:    detour,
		Stops:       bestStops,
	}
}

func routeDistanceKm(start Point, stops []RouteStop) float64 {
	total := 0.0
	cur := start
	for _, s := range stops {
		next := Point{Lat: s.Lat, Lng: s.Lng}
		total += HaversineKm(cur, next)
		cur = next
	}
	return total
}

// RemainingDistanceForOrder returns the distance in km from riderLoc along stops up to
// and including orderID's DROPOFF stop, plus the 1-indexed position of orderID's dropoff stop
// and count of stops strictly ahead of it.
func RemainingDistanceForOrder(riderLoc Point, stops []RouteStop, orderID string) (distKm float64, stopOrder int, stopsAhead int, ok bool) {
	cur := riderLoc
	total := 0.0
	for i, s := range stops {
		next := Point{Lat: s.Lat, Lng: s.Lng}
		total += HaversineKm(cur, next)
		cur = next
		if s.OrderID == orderID && s.Kind == "DROPOFF" {
			return total, i + 1, i, true
		}
	}
	return 0, 0, 0, false
}

// FilterRemainingStops drops completed stops (e.g. PICKUP of orders already PICKED_UP/DELIVERED)
// and removes any stops belonging to terminal orders.
func FilterRemainingStops(stops []RouteStop, activeOrderStatuses map[string]string) []RouteStop {
	out := make([]RouteStop, 0, len(stops))
	for _, s := range stops {
		status, exists := activeOrderStatuses[s.OrderID]
		if !exists || status == "DELIVERED" || status == "CANCELLED" {
			continue
		}
		if s.Kind == "PICKUP" && status == "PICKED_UP" {
			continue
		}
		out = append(out, s)
	}
	return out
}
