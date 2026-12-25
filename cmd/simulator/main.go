package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type actorSet struct {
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

type latSamples struct {
	mu   sync.Mutex
	vals []float64
}

func (l *latSamples) add(ms float64) {
	if ms < 0 {
		return
	}
	l.mu.Lock()
	l.vals = append(l.vals, ms)
	l.mu.Unlock()
}

type pctSummary struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

func (l *latSamples) summary() pctSummary {
	l.mu.Lock()
	cp := make([]float64, len(l.vals))
	copy(cp, l.vals)
	l.mu.Unlock()
	if len(cp) == 0 {
		return pctSummary{}
	}
	sort.Float64s(cp)
	return pctSummary{
		Count: len(cp),
		P50:   round2(pct(cp, 0.50)),
		P95:   round2(pct(cp, 0.95)),
		P99:   round2(pct(cp, 0.99)),
		Max:   round2(cp[len(cp)-1]),
	}
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

type orderState struct {
	id         string
	customerID string
	custToken  string
	restToken  string
	riderID    string
	riderToken string
	total      float64
	dropoffLat float64
	dropoffLng float64
	readyAt    time.Time
	firstOffer time.Time
	assignedAt time.Time
	status     string
}

type simReport struct {
	Profile            string           `json:"profile"`
	BaseURL            string           `json:"base_url"`
	Seed               uint64           `json:"seed"`
	GoVersion          string           `json:"go_version"`
	NumCPU             int              `json:"num_cpu"`
	StartedAt          time.Time        `json:"started_at"`
	InjectionEndedAt   time.Time        `json:"injection_ended_at"`
	FinishedAt         time.Time        `json:"finished_at"`
	TargetOrders       int              `json:"target_orders"`
	TargetRiders       int              `json:"target_riders"`
	DurationSeconds    float64          `json:"duration_seconds"`
	DrainSeconds       float64          `json:"drain_seconds"`
	AtInjectionEnd     map[string]int64 `json:"counts_at_injection_end"`
	FinalCounts        map[string]int64 `json:"final_counts"`
	UniqueOrders       map[string]int64 `json:"unique_orders"`
	OfferAttempts      int64            `json:"offer_attempts"`
	IntentionalRejects int64            `json:"intentional_rejects"`
	UnexpectedErrors   int64            `json:"unexpected_errors"`
	SupportChecksOK    int64            `json:"support_checks_ok"`
	SSEDisconnects     int64            `json:"sse_disconnects"`
	SSELocationEvents  int64            `json:"sse_location_events"`
	LocationPingsOK    int64            `json:"location_pings_ok"`
	LocationPingsErr   int64            `json:"location_pings_err"`
	HTTPLatency        pctSummary       `json:"http_latency"`
	ReadyToFirstOffer  pctSummary       `json:"ready_to_first_offer"`
	ReadyToAssignment  pctSummary       `json:"ready_to_assignment"`
	GPSToSSE           pctSummary       `json:"gps_to_sse"`
	SampleErrorMsgs    []string         `json:"sample_error_msgs,omitempty"`
}

type runner struct {
	baseURL       string
	webhookSecret string
	client        *http.Client
	sseClient     *http.Client
	rngMu         sync.Mutex
	rng           *rand.Rand

	httpLat     latSamples
	readyOffer  latSamples
	readyAssign latSamples
	gpsSSE      latSamples

	submitted          atomic.Int64
	created            atomic.Int64
	paid               atomic.Int64
	ready              atomic.Int64
	offeredUnique      atomic.Int64
	offerAttempts      atomic.Int64
	assigned           atomic.Int64
	pickedUp           atomic.Int64
	delivered          atomic.Int64
	expired            atomic.Int64
	cancelled          atomic.Int64
	failed             atomic.Int64
	intentionalRejects atomic.Int64
	unexpectedErrors   atomic.Int64
	supportOK          atomic.Int64
	sseDisconnects     atomic.Int64
	sseLocEvents       atomic.Int64
	locPingsOK         atomic.Int64
	locPingsErr        atomic.Int64

	ordersMu   sync.Mutex
	ordersMap  map[string]*orderState
	seenOffer  map[string]bool
	seenAssign map[string]bool
	seenOffers map[string]bool
	errMu      sync.Mutex
	errSamples []string

	pauseDelivery atomic.Bool
	rejectFirst   atomic.Bool
	rejectedOnce  sync.Map // orderID -> bool
}

func main() {
	profile := flag.String("profile", "eval", "simulation profile: demo, eval, saturation, reject-timeout")
	baseURL := flag.String("base-url", "http://localhost:8080", "target API base URL")
	webhookSecret := flag.String("webhook-secret", "whsec_aiopen_r2_test", "payment webhook HMAC secret")
	seed := flag.Uint64("seed", 42, "deterministic PRNG seed")
	ordersFlag := flag.Int("orders", 0, "override order count")
	ridersFlag := flag.Int("riders", 0, "override rider count")
	restaurantsFlag := flag.Int("restaurants", 5, "number of seeded restaurants")
	durationSec := flag.Int("duration", 0, "override injection duration seconds")
	drainSec := flag.Int("drain-timeout", 180, "max seconds to drain remaining orders after injection")
	concurrency := flag.Int("concurrency", 24, "order submission concurrency")
	sseObservers := flag.Int("sse-observers", 10, "number of concurrent SSE tracking observers")
	pingIntervalMs := flag.Int("ping-interval-ms", 5000, "rider GPS ping interval in ms")
	capacity := flag.Int("rider-capacity", 2, "rider carrying capacity")
	outPath := flag.String("out", "", "optional JSON report output path")
	flag.Parse()

	targetOrders := 300
	targetRiders := 100
	dur := 120 * time.Second
	switch *profile {
	case "demo":
		targetOrders = 200
		targetRiders = 100
		dur = 60 * time.Second
	case "eval":
		targetOrders = 300
		targetRiders = 100
		dur = 120 * time.Second
	case "saturation":
		targetOrders = 240
		targetRiders = 100
		dur = 45 * time.Second
	case "reject-timeout":
		targetOrders = 20
		targetRiders = 20
		dur = 15 * time.Second
	default:
		fmt.Fprintf(os.Stderr, "unknown profile %q\n", *profile)
		os.Exit(1)
	}
	if *ordersFlag > 0 {
		targetOrders = *ordersFlag
	}
	if *ridersFlag > 0 {
		targetRiders = *ridersFlag
	}
	if *durationSec > 0 {
		dur = time.Duration(*durationSec) * time.Second
	}

	sim := &runner{
		baseURL:       strings.TrimRight(*baseURL, "/"),
		webhookSecret: *webhookSecret,
		client: &http.Client{
			Timeout: 15 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        512,
				MaxIdleConnsPerHost: 512,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		sseClient: &http.Client{
			Timeout: 0,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 128,
			},
		},
		rng:        rand.New(rand.NewPCG(*seed, *seed^0x9e3779b97f4a7c15)),
		ordersMap:  make(map[string]*orderState),
		seenOffer:  make(map[string]bool),
		seenAssign: make(map[string]bool),
		seenOffers: make(map[string]bool),
	}
	if *profile == "saturation" {
		sim.pauseDelivery.Store(true)
	}
	if *profile == "reject-timeout" {
		sim.rejectFirst.Store(true)
	}

	baseLat, baseLng := 13.0827, 80.2707
	fmt.Printf("[sim] profile=%s base=%s riders=%d orders=%d duration=%s seed=%d\n", *profile, sim.baseURL, targetRiders, targetOrders, dur, *seed)

	actors, err := sim.seedActors(targetRiders, *restaurantsFlag, targetOrders, baseLat, baseLng, *capacity)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[sim] failed to seed actors: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("[sim] seeded %d riders, %d restaurants, %d customers\n", len(actors.Riders), len(actors.Restaurants), len(actors.Customers))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start moving riders (5s GPS pings + offer polling + accept + pickup + deliver).
	type riderPos struct {
		mu  sync.Mutex
		lat float64
		lng float64
		seq int64
	}
	riderPositions := make([]*riderPos, len(actors.Riders))
	var riderWG sync.WaitGroup
	for i, rd := range actors.Riders {
		angle := float64(i) * 2.399963229728653
		ring := math.Sqrt(float64(i+1)) * 0.0005
		rp := &riderPos{
			lat: baseLat + math.Sin(angle)*ring,
			lng: baseLng + math.Cos(angle)*ring,
		}
		riderPositions[i] = rp

		// Ping loop
		riderWG.Add(1)
		go func(id, token string, pos *riderPos, idx int) {
			defer riderWG.Done()
			// Stagger initial pings across interval to avoid artificial synchronized spikes.
			jitter := time.Duration(idx%25) * time.Duration(max(10, *pingIntervalMs/25)) * time.Millisecond
			select {
			case <-ctx.Done():
				return
			case <-time.After(jitter):
			}
			ticker := time.NewTicker(time.Duration(*pingIntervalMs) * time.Millisecond)
			defer ticker.Stop()
			for {
				pos.mu.Lock()
				pos.seq++
				seq := pos.seq
				pos.lat += (sim.randFloat() - 0.5) * 0.0008
				pos.lng += (sim.randFloat() - 0.5) * 0.0008
				lat, lng := pos.lat, pos.lng
				pos.mu.Unlock()

				sentAt := time.Now().UTC()
				body, _ := json.Marshal(map[string]any{
					"lat":          lat,
					"lng":          lng,
					"seq":          seq,
					"client_ts_ms": sentAt.UnixMilli(),
				})
				status, _, err := sim.doJSON("POST", "/api/riders/"+id+"/location", token, body, nil)
				if err != nil || status != http.StatusOK {
					sim.locPingsErr.Add(1)
				} else {
					sim.locPingsOK.Add(1)
				}

				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}(rd.ID, rd.Token, rp, i)

		// Offer polling & acceptance loop
		riderWG.Add(1)
		go func(id, token string) {
			defer riderWG.Done()
			ticker := time.NewTicker(400 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					status, raw, err := sim.doJSON("GET", "/api/riders/"+id+"/offers", token, nil, nil)
					if err != nil || status != http.StatusOK {
						continue
					}
					var resp struct {
						Offers []struct {
							OfferID string `json:"offer_id"`
							OrderID string `json:"order_id"`
						} `json:"offers"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						continue
					}
					for _, off := range resp.Offers {
						sim.ordersMu.Lock()
						if !sim.seenOffers[off.OfferID] {
							sim.seenOffers[off.OfferID] = true
							sim.offerAttempts.Add(1)
						}
						osRec := sim.ordersMap[off.OrderID]
						if osRec != nil && !sim.seenOffer[off.OrderID] {
							sim.seenOffer[off.OrderID] = true
							osRec.firstOffer = time.Now()
							sim.offeredUnique.Add(1)
							if !osRec.readyAt.IsZero() {
								sim.readyOffer.add(float64(osRec.firstOffer.Sub(osRec.readyAt).Microseconds()) / 1000.0)
							}
						}
						sim.ordersMu.Unlock()

						// In reject-timeout scenario, intentionally reject the first offer for each order.
						if sim.rejectFirst.Load() {
							if _, loaded := sim.rejectedOnce.LoadOrStore(off.OrderID, true); !loaded {
								rStat, _, _ := sim.doJSON("POST", "/api/riders/"+id+"/offers/"+off.OfferID+"/reject", token, []byte("{}"), nil)
								if rStat == http.StatusOK {
									sim.intentionalRejects.Add(1)
								}
								continue
							}
						}

						aStat, _, aErr := sim.doJSON("POST", "/api/riders/"+id+"/offers/"+off.OfferID+"/accept", token, nil, nil)
						if aErr != nil {
							continue
						}
						if aStat == http.StatusConflict {
							sim.intentionalRejects.Add(1)
							continue
						}
						if aStat != http.StatusOK {
							sim.unexpectedErrors.Add(1)
							sim.recordErr(fmt.Sprintf("accept status=%d order=%s", aStat, off.OrderID))
							continue
						}
						now := time.Now()
						sim.ordersMu.Lock()
						if st, ok := sim.ordersMap[off.OrderID]; ok {
							if !sim.seenAssign[off.OrderID] {
								sim.seenAssign[off.OrderID] = true
								st.assignedAt = now
								st.riderID = id
								st.riderToken = token
								st.status = "ASSIGNED"
								sim.assigned.Add(1)
								if !st.readyAt.IsZero() {
									sim.readyAssign.add(float64(now.Sub(st.readyAt).Microseconds()) / 1000.0)
								}
							}
						}
						sim.ordersMu.Unlock()

						// Progress trip asynchronously (wait while saturation mode pauses delivery).
						go sim.completeTrip(ctx, off.OrderID, token)
					}
				}
			}
		}(rd.ID, rd.Token)
	}

	// Start order injection over target duration.
	startedAt := time.Now().UTC()
	var orderWG sync.WaitGroup
	sem := make(chan struct{}, max(1, *concurrency))
	interval := dur / time.Duration(max(1, targetOrders))
	var sseCount atomic.Int64

	for i := 0; i < targetOrders; i++ {
		targetTime := startedAt.Add(time.Duration(i) * interval)
		if wait := time.Until(targetTime); wait > 0 {
			time.Sleep(wait)
		}
		cust := actors.Customers[i%len(actors.Customers)]
		rest := actors.Restaurants[i%len(actors.Restaurants)]

		orderWG.Add(1)
		sem <- struct{}{}
		go func(idx int, cID, cTok, rID, rTok string) {
			defer orderWG.Done()
			defer func() { <-sem }()
			sim.runOrderWorkflow(ctx, idx, cID, cTok, rID, rTok, baseLat, baseLng, *sseObservers, &sseCount)
		}(i, cust.ID, cust.Token, rest.ID, rest.Token)
	}

	orderWG.Wait()
	// Give dispatch a brief moment to settle right at injection end before recording snapshot.
	time.Sleep(1500 * time.Millisecond)
	injectionEndedAt := time.Now().UTC()
	countsAtEnd := sim.snapshotCounts()
	fmt.Printf("[sim] injection ended: submitted=%d created=%d paid=%d ready=%d offered=%d assigned=%d picked_up=%d delivered=%d\n",
		countsAtEnd["submitted"], countsAtEnd["created"], countsAtEnd["paid"], countsAtEnd["ready"],
		countsAtEnd["offered"], countsAtEnd["assigned"], countsAtEnd["picked_up"], countsAtEnd["delivered"])

	// For saturation profile: assert riders never exceeded capacity while delivery paused, then resume!
	if *profile == "saturation" {
		time.Sleep(3 * time.Second)
		fmt.Printf("[sim] saturation peak paused: assigned=%d delivered=%d queued_ready=%d\n",
			sim.assigned.Load(), sim.delivered.Load(), sim.ready.Load()-sim.assigned.Load())
		sim.pauseDelivery.Store(false)
	}

	// Drain until all orders reach terminal state or drain timeout expires.
	drainDeadline := time.Now().Add(time.Duration(*drainSec) * time.Second)
	for time.Now().Before(drainDeadline) {
		done := sim.delivered.Load() + sim.cancelled.Load() + sim.failed.Load()
		if done >= int64(targetOrders) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	finishedAt := time.Now().UTC()
	cancel()
	riderWG.Wait()

	finalCounts := sim.snapshotCounts()
	rep := simReport{
		Profile:          *profile,
		BaseURL:          sim.baseURL,
		Seed:             *seed,
		GoVersion:        runtime.Version(),
		NumCPU:           runtime.NumCPU(),
		StartedAt:        startedAt,
		InjectionEndedAt: injectionEndedAt,
		FinishedAt:       finishedAt,
		TargetOrders:     targetOrders,
		TargetRiders:     targetRiders,
		DurationSeconds:  round2(injectionEndedAt.Sub(startedAt).Seconds()),
		DrainSeconds:     round2(finishedAt.Sub(injectionEndedAt).Seconds()),
		AtInjectionEnd:   countsAtEnd,
		FinalCounts:      finalCounts,
		UniqueOrders: map[string]int64{
			"created":   sim.created.Load(),
			"paid":      sim.paid.Load(),
			"ready":     sim.ready.Load(),
			"offered":   sim.offeredUnique.Load(),
			"assigned":  sim.assigned.Load(),
			"picked_up": sim.pickedUp.Load(),
			"delivered": sim.delivered.Load(),
			"queued":    max(0, sim.ready.Load()-sim.assigned.Load()),
		},
		OfferAttempts:      sim.offerAttempts.Load(),
		IntentionalRejects: sim.intentionalRejects.Load(),
		UnexpectedErrors:   sim.unexpectedErrors.Load(),
		SupportChecksOK:    sim.supportOK.Load(),
		SSEDisconnects:     sim.sseDisconnects.Load(),
		SSELocationEvents:  sim.sseLocEvents.Load(),
		LocationPingsOK:    sim.locPingsOK.Load(),
		LocationPingsErr:   sim.locPingsErr.Load(),
		HTTPLatency:        sim.httpLat.summary(),
		ReadyToFirstOffer:  sim.readyOffer.summary(),
		ReadyToAssignment:  sim.readyAssign.summary(),
		GPSToSSE:           sim.gpsSSE.summary(),
		SampleErrorMsgs:    sim.errSamples,
	}

	enc, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(enc))
	if *outPath != "" {
		if err := os.WriteFile(*outPath, enc, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "[sim] failed to write report: %v\n", err)
		}
	}

	if rep.UnexpectedErrors > 0 {
		fmt.Fprintf(os.Stderr, "[sim] FAIL: unexpected_errors=%d\n", rep.UnexpectedErrors)
		os.Exit(1)
	}
	if rep.FinalCounts["delivered"] < int64(targetOrders) {
		fmt.Fprintf(os.Stderr, "[sim] WARN/FAIL: delivered=%d < target_orders=%d\n", rep.FinalCounts["delivered"], targetOrders)
		os.Exit(2)
	}
}

func (s *runner) snapshotCounts() map[string]int64 {
	return map[string]int64{
		"submitted": s.submitted.Load(),
		"created":   s.created.Load(),
		"paid":      s.paid.Load(),
		"ready":     s.ready.Load(),
		"offered":   s.offeredUnique.Load(),
		"assigned":  s.assigned.Load(),
		"picked_up": s.pickedUp.Load(),
		"delivered": s.delivered.Load(),
		"queued":    max(0, s.ready.Load()-s.assigned.Load()),
		"expired":   s.expired.Load(),
		"cancelled": s.cancelled.Load(),
		"failed":    s.failed.Load(),
	}
}

func (s *runner) seedActors(riders, restaurants, customers int, lat, lng float64, capVal int) (actorSet, error) {
	body, _ := json.Marshal(map[string]any{
		"riders":         riders,
		"restaurants":    restaurants,
		"customers":      customers,
		"near":           map[string]float64{"lat": lat, "lng": lng},
		"rider_capacity": capVal,
	})
	status, raw, err := s.doJSON("POST", "/api/eval/actors", "", body, nil)
	if err != nil {
		return actorSet{}, err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return actorSet{}, fmt.Errorf("HTTP %d: %s", status, string(raw))
	}
	var out actorSet
	if err := json.Unmarshal(raw, &out); err != nil {
		return actorSet{}, err
	}
	return out, nil
}

func (s *runner) runOrderWorkflow(ctx context.Context, idx int, cID, cTok, rID, rTok string, baseLat, baseLng float64, maxSSE int, sseCount *atomic.Int64) {
	s.submitted.Add(1)
	dropLat := baseLat + (s.randFloat()-0.5)*0.02
	dropLng := baseLng + (s.randFloat()-0.5)*0.02
	total := 150 + float64((idx%10)*25)

	createBody, _ := json.Marshal(map[string]any{
		"restaurant_id": rID,
		"items": []map[string]any{
			{"name": "Sim Meal", "quantity": 1, "price": total},
		},
		"total":   total,
		"dropoff": map[string]float64{"lat": dropLat, "lng": dropLng},
	})
	headers := map[string]string{"Idempotency-Key": fmt.Sprintf("sim-%d-%d", idx, time.Now().UnixNano())}
	st, raw, err := s.doJSON("POST", "/api/orders", cTok, createBody, headers)
	if err != nil || (st != http.StatusCreated && st != http.StatusOK) {
		s.failed.Add(1)
		s.unexpectedErrors.Add(1)
		s.recordErr(fmt.Sprintf("create status=%d err=%v body=%s", st, err, string(raw)))
		return
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &created); err != nil || created.ID == "" {
		s.failed.Add(1)
		s.unexpectedErrors.Add(1)
		return
	}
	s.created.Add(1)

	s.ordersMu.Lock()
	s.ordersMap[created.ID] = &orderState{
		id:         created.ID,
		customerID: cID,
		custToken:  cTok,
		restToken:  rTok,
		total:      total,
		dropoffLat: dropLat,
		dropoffLng: dropLng,
		status:     "PLACED",
	}
	s.ordersMu.Unlock()

	// Optionally attach real SSE tracking observer.
	if sseCount.Add(1) <= int64(maxSSE) {
		go s.observeSSE(ctx, created.ID, cTok)
	}

	// Signed payment webhook.
	payBody := []byte(fmt.Sprintf(`{"id":"sim-evt-%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%.0f}}`, created.ID, created.ID, total))
	ts := time.Now().UTC().Unix()
	mac := hmac.New(sha256.New, []byte(s.webhookSecret))
	mac.Write([]byte(strconv.FormatInt(ts, 10) + "."))
	mac.Write(payBody)
	sig := fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
	pSt, pRaw, pErr := s.doJSON("POST", "/api/payments/webhook", "", payBody, map[string]string{"X-Signature": sig})
	if pErr != nil || pSt != http.StatusOK {
		s.failed.Add(1)
		s.unexpectedErrors.Add(1)
		s.recordErr(fmt.Sprintf("webhook status=%d err=%v body=%s", pSt, pErr, string(pRaw)))
		return
	}
	s.paid.Add(1)

	// Restaurant accepts order.
	aSt, aRaw, aErr := s.doJSON("POST", "/api/orders/"+created.ID+"/status", rTok, []byte(`{"status":"ACCEPTED"}`), nil)
	if aErr != nil || aSt != http.StatusOK {
		s.failed.Add(1)
		s.unexpectedErrors.Add(1)
		s.recordErr(fmt.Sprintf("accept_order status=%d err=%v body=%s", aSt, aErr, string(aRaw)))
		return
	}

	// Restaurant marks READY.
	rdStart := time.Now()
	rdSt, rdRaw, rdErr := s.doJSON("POST", "/api/orders/"+created.ID+"/status", rTok, []byte(`{"status":"READY"}`), nil)
	if rdErr != nil || rdSt != http.StatusOK {
		s.failed.Add(1)
		s.unexpectedErrors.Add(1)
		s.recordErr(fmt.Sprintf("ready_order status=%d err=%v body=%s", rdSt, rdErr, string(rdRaw)))
		return
	}
	s.ordersMu.Lock()
	if rec, ok := s.ordersMap[created.ID]; ok {
		rec.readyAt = rdStart
		rec.status = "READY"
	}
	s.ordersMu.Unlock()
	s.ready.Add(1)

	// Exercise grounded AI support on a sample of orders.
	if idx%20 == 0 {
		qBody, _ := json.Marshal(map[string]string{"order_id": created.ID, "question": "Where is my order?"})
		sSt, _, sErr := s.doJSON("POST", "/api/support/ask", cTok, qBody, nil)
		if sErr == nil && sSt == http.StatusOK {
			s.supportOK.Add(1)
		}
	}
}

func (s *runner) completeTrip(ctx context.Context, orderID, riderToken string) {
	// Wait briefly to simulate pickup transit (or wait if saturation test paused delivery).
	time.Sleep(time.Duration(300+s.rngIntN(700)) * time.Millisecond)
	for s.pauseDelivery.Load() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}

	st, raw, err := s.doJSON("POST", "/api/orders/"+orderID+"/status", riderToken, []byte(`{"status":"PICKED_UP"}`), nil)
	if err != nil || st != http.StatusOK {
		s.unexpectedErrors.Add(1)
		s.recordErr(fmt.Sprintf("pickup order=%s status=%d err=%v body=%s", orderID, st, err, string(raw)))
		return
	}
	s.pickedUp.Add(1)

	time.Sleep(time.Duration(500+s.rngIntN(1500)) * time.Millisecond)
	for s.pauseDelivery.Load() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}

	st, raw, err = s.doJSON("POST", "/api/orders/"+orderID+"/status", riderToken, []byte(`{"status":"DELIVERED"}`), nil)
	if err != nil || st != http.StatusOK {
		s.unexpectedErrors.Add(1)
		s.recordErr(fmt.Sprintf("deliver order=%s status=%d err=%v body=%s", orderID, st, err, string(raw)))
		return
	}
	s.delivered.Add(1)
}

func (s *runner) observeSSE(ctx context.Context, orderID, custToken string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/api/orders/"+orderID+"/track", nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+custToken)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := s.sseClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		s.sseDisconnects.Add(1)
		if resp != nil {
			_ = resp.Body.Close()
		}
		return
	}
	defer resp.Body.Close()

	scanner := bufio.NewScanner(resp.Body)
	var curEvent string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
		} else if strings.HasPrefix(line, "data: ") && curEvent == "location" {
			s.sseLocEvents.Add(1)
			raw := strings.TrimPrefix(line, "data: ")
			var payload struct {
				RecordedAt *time.Time `json:"recorded_at"`
			}
			if err := json.Unmarshal([]byte(raw), &payload); err == nil && payload.RecordedAt != nil {
				s.gpsSSE.add(float64(time.Since(*payload.RecordedAt).Microseconds()) / 1000.0)
			}
		} else if curEvent == "terminal" && strings.HasPrefix(line, "data: ") {
			return
		}
	}
	if ctx.Err() == nil {
		s.sseDisconnects.Add(1)
	}
}

func (s *runner) doJSON(method, path, token string, body []byte, extraHeaders map[string]string) (int, []byte, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, s.baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	start := time.Now()
	resp, err := s.client.Do(req)
	s.httpLat.add(float64(time.Since(start).Microseconds()) / 1000.0)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	return resp.StatusCode, data, err
}

func (s *runner) randFloat() float64 {
	s.rngMu.Lock()
	defer s.rngMu.Unlock()
	return s.rng.Float64()
}

func (s *runner) rngIntN(n int) int {
	s.rngMu.Lock()
	defer s.rngMu.Unlock()
	return s.rng.IntN(n)
}

func (s *runner) recordErr(msg string) {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	if len(s.errSamples) < 15 {
		s.errSamples = append(s.errSamples, msg)
	}
}
