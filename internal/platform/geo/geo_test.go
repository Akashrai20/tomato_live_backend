package geo

import (
	"math"
	"testing"
)

func TestValidateCoordBounds(t *testing.T) {
	if err := ValidateCoord(13.0827, 80.2707); err != nil {
		t.Fatalf("expected valid Chennai coord, got %v", err)
	}
	if err := ValidateCoord(85.5, 80.0); err == nil {
		t.Fatal("expected Redis GEO latitude bound error for 85.5")
	}
	if err := ValidateCoord(math.NaN(), 80.0); err == nil {
		t.Fatal("expected error for NaN")
	}
	if err := ValidateCoord(13.0, 181.0); err == nil {
		t.Fatal("expected error for lng > 180")
	}
}

func TestETAAndHaversine(t *testing.T) {
	a := Point{Lat: 13.0827, Lng: 80.2707}
	b := Point{Lat: 13.0927, Lng: 80.2707}
	d := HaversineKm(a, b)
	if d < 1.0 || d > 1.2 {
		t.Fatalf("unexpected haversine distance %.4f km", d)
	}
	eta := EstimateETASeconds(d, 1.3, 25.0)
	if eta <= 0 {
		t.Fatalf("expected positive ETA, got %d", eta)
	}
	if EstimateETASeconds(0, 1.3, 25.0) != 0 {
		t.Fatal("expected 0 ETA at zero distance")
	}
}

func TestEvaluateTwoOrderBatch(t *testing.T) {
	rider := Point{Lat: 13.0820, Lng: 80.2700}
	existing := ActiveOrderRoute{
		OrderID: "ordA",
		Status:  "READY",
		Pickup:  Point{Lat: 13.0827, Lng: 80.2707},
		Dropoff: Point{Lat: 13.0920, Lng: 80.2800},
	}

	// Compatible nearby pickup & dropoff.
	compat := EvaluateTwoOrderBatch(
		rider, existing, "ordB",
		Point{Lat: 13.0835, Lng: 80.2712},
		Point{Lat: 13.0930, Lng: 80.2810},
		1.5, 2.0, 2.5,
	)
	if !compat.Eligible {
		t.Fatalf("expected compatible pair to batch, got reason=%s detour=%.2f", compat.Reason, compat.DetourKm)
	}
	if len(compat.Stops) != 4 {
		t.Fatalf("expected 4 remaining stops, got %d", len(compat.Stops))
	}
	// Verify pickup-before-dropoff invariant for both orders.
	seenPickup := map[string]bool{}
	for _, s := range compat.Stops {
		if s.Kind == "PICKUP" {
			seenPickup[s.OrderID] = true
		} else if !seenPickup[s.OrderID] {
			t.Fatalf("dropoff appeared before pickup for %s in %+v", s.OrderID, compat.Stops)
		}
	}

	// Incompatible far dropoff.
	incompat := EvaluateTwoOrderBatch(
		rider, existing, "ordC",
		Point{Lat: 13.0830, Lng: 80.2710},
		Point{Lat: 13.1500, Lng: 80.3500},
		1.5, 2.0, 2.5,
	)
	if incompat.Eligible {
		t.Fatalf("expected far dropoff to be rejected, got eligible detour=%.2f", incompat.DetourKm)
	}

	// Existing PICKED_UP preserves completed pickup (3 remaining stops only).
	pickedUp := existing
	pickedUp.Status = "PICKED_UP"
	res := EvaluateTwoOrderBatch(
		rider, pickedUp, "ordD",
		Point{Lat: 13.0830, Lng: 80.2710},
		Point{Lat: 13.0930, Lng: 80.2810},
		1.5, 2.0, 2.5,
	)
	if !res.Eligible || len(res.Stops) != 3 {
		t.Fatalf("expected 3 remaining stops for PICKED_UP batch, got eligible=%v stops=%d", res.Eligible, len(res.Stops))
	}
}
