package controllers

import (
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// movingDemand is the central forecast's harness with a store that answers the rate the test sets.
type movingDemand struct {
	*v2Fixture
	rpm atomic.Value // float64 (negative: no series)
}

func newMovingDemand(t *testing.T, cost int32, edit func(*autoscalerv1alpha1.PredictiveAutoscaler)) *movingDemand {
	m := &movingDemand{v2Fixture: centralHarness(t, autoscalerv1alpha1.ModeActive, "0", cost)}
	m.rpm.Store(0.0)
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		series := ""
		if rpm := m.rpm.Load().(float64); rpm >= 0 {
			series = fmt.Sprintf(`{"value":[1,"%v"]}`, rpm/60)
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, series)
	}))
	t.Cleanup(vm.Close)
	t.Setenv("VICTORIAMETRICS_URL", vm.URL)
	m.edit(t, edit)
	return m
}

func (m *movingDemand) count(t *testing.T) int32 { return *targetOf(t, m.v2Fixture).Spec.Replicas }

// next is the decision of this moment. It takes the events and empties the ledger, for a test of hours would wait for both.
func (m *movingDemand) next(t *testing.T) decisionRecord {
	d := m.reconcile(t)
	m.events()
	if err := os.Truncate(m.path, 0); err != nil {
		t.Fatal(err)
	}
	return d
}

// The evidence decides nothing as long as no forecast is used, and the headroom keeps every pod that no forecast has added. So a target is scaled as if
// spec.behavior.centralForecast were not there, minute by minute, whatever brings the pods: also those that the virtual fleet does not know. The operator may
// use forecasts or not. The demand needs 20.4 pods, and the headroom keeps 23.
func TestPodsThatNoForecastHasAddedStay(t *testing.T) {
	const pods, burst = 20.4, 26.5
	no := false
	for name, happens := range map[string]func(t *testing.T, m *movingDemand, minute int) (demand float64, lost int){
		"a burst": func(_ *testing.T, _ *movingDemand, minute int) (float64, int) {
			return map[bool]float64{false: pods, true: burst}[minute >= 12 && minute < 16], 0
		},
		"a burst while a third of the pods is out": func(_ *testing.T, _ *movingDemand, minute int) (float64, int) {
			if minute >= 12 && minute < 16 {
				return burst, 7
			}
			return pods, 0
		},
		"somebody scales it": func(t *testing.T, m *movingDemand, minute int) (float64, int) {
			if minute == 12 {
				setReplicas(t, m.r, m.req, 26)
			}
			return pods, 0
		},
		"it runs with more pods before the switch to Active": func(t *testing.T, m *movingDemand, minute int) (float64, int) {
			switch minute {
			case 0:
				setReplicas(t, m.r, m.req, 26)
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Mode = autoscalerv1alpha1.ModeRecommend })
			case 12:
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Mode = autoscalerv1alpha1.ModeActive })
			}
			return pods, 0
		},
		"a burst while forecasting is off": func(t *testing.T, m *movingDemand, minute int) (float64, int) {
			switch minute {
			case 12:
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.Enabled = &no })
			case 22:
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.Enabled = nil })
			}
			return map[bool]float64{false: pods, true: burst}[minute >= 14 && minute < 18], 0
		},
	} {
		counts := map[string][]int32{}
		for side, cost := range map[string]int32{"without the block": 0, "not released": 120, "released": 120} {
			m := newMovingDemand(t, cost, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas = 40 })
			serve := serveReplicaSetPods(t, m.v2Fixture)
			m.r.CentralForecastUse = side == "released"
			m.stub.set("shadow", 1) // a forecast that never asks for a pod
			for minute := range 45 {
				demand, lost := happens(t, m, minute)
				m.rpm.Store(600 * demand)
				serve(lostPods(lost)...)
				setReadyPods(t, m.r, m.req, int(m.count(t))-lost)
				m.at(10 + 60*minute)
				if d := m.next(t); d.V2 != nil && d.V2.Central != nil && d.V2.Central.Use {
					t.Fatalf("setup: %s: a forecast is in use in minute %d", name, minute)
				}
				counts[side] = append(counts[side], m.count(t))
			}
		}
		if want := counts["without the block"]; want[44] != 23 || !slices.Equal(counts["not released"], want) || !slices.Equal(counts["released"], want) {
			t.Errorf("%s: %v, want 23 pods at the end and three times the same", name, counts)
		}
	}
}

// Hours of whole reconciles: a demand that moves, forecasts that come or not and may be used or not, times without a rate, somebody who scales the target,
// restarts, other settings, forecasting that is switched off, and an operator that is away. Every decision is the one of policyStep, and the count without
// forecasts and whose the pods are come from a model, which is written from the guide. No pod is removed that the highest rate of the demand memory needs.
func TestReconcileIsThePolicyStepForHours(t *testing.T) {
	calculates(t)
	seen, no, hundred := map[string]int{}, false, int32(100)
	for seed := range int64(5) {
		rng := rand.New(rand.NewSource(seed))
		one := func(n int) bool { return rng.Intn(n) == 0 }
		interval, memory := []int32{60, 60, 120}[rng.Intn(3)], []int32{0, 180, 600, 600, 3600}[seed]
		p := policyParams{Min: int32(1 + rng.Intn(4)), Max: int32(12 + rng.Intn(30)), CapacityRPM: 600, HeadroomPercent: []int32{10, 20, 30}[rng.Intn(3)],
			MaxExtraReplicas: int64(1 + rng.Intn(5)), MaxExtraPercent: 100, DemandMemorySeconds: memory, DecisionIntervalSeconds: interval}
		extra := int32(p.MaxExtraReplicas)
		m := newMovingDemand(t, 120, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Prediction.SampleIntervalSeconds, a.Spec.Prediction.UpdateIntervalSeconds = &interval, interval
			a.Spec.MinReplicas, a.Spec.MaxReplicas = p.Min, p.Max
			a.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: &extra, MaxPercent: &hundred}
			a.Spec.Behavior.ScaleDown = &autoscalerv1alpha1.ScaleDownBehavior{HeadroomPercent: &p.HeadroomPercent, DemandMemorySeconds: &memory}
		})
		m.r.CentralForecastUse = seed != 3

		// The model: the state of the target, and of the fleet of the policy without forecasts, which begins at the target's count (0: with the next decision).
		type decided struct {
			before, fleet, asked int32
			decides, byHand      bool // the fleet; somebody has scaled the target before
		}
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return m.now }}
		fresh := func() *scaleState { return &scaleState{lastScaleUp: m.now, lastScaleDown: m.now} }
		target, fleet, count, measured := fresh(), fresh(), int32(0), time.Time{}
		var past []decided // of this process
		aForecasts := func() bool {
			for _, d := range slices.Backward(past) {
				switch {
				case d.decides && d.before <= d.fleet:
					return true
				case d.byHand, !d.decides && d.asked > d.before:
					return false
				}
			}
			return false
		}

		rates := map[time.Time]float64{}
		need, silent, blind, off, good := 3+10*rng.Float64(), 0, 0, 0, true
		for step := 0; step < 700; step++ {
			if one(120) {
				step += 1 + rng.Intn(12) // the operator is away
			}
			m.at(10 + int(interval)*step)
			if one(60) {
				need = 1 + float64(p.Max)*0.9*rng.Float64()
			}
			if one(25) {
				silent = 1 + rng.Intn(30)
			}
			if one(120) {
				blind = 1 + rng.Intn(8)
			}
			if off == 0 && one(150) {
				off = 1 + rng.Intn(30)
			}
			if one(40) {
				good = !good
			}
			if one(150) {
				mine := m.r.of(m.req.String())
				mine.central, mine.scale, m.r.process = nil, nil, ""
				target, fleet, past = fresh(), fresh(), nil
				seen["restarts"]++
			}
			byHand := one(130)
			if byHand {
				before := m.count(t)
				setReplicas(t, m.r, m.req, int32(1+rng.Intn(int(p.Max))))
				byHand = m.count(t) != before
			}
			if one(250) {
				p.Max, count = p.Max+int32(1+rng.Intn(4)), 0
			}
			m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				if a.Spec.MaxReplicas, a.Spec.Prediction.Enabled = p.Max, nil; off > 0 {
					a.Spec.Prediction.Enabled = &no
				}
			})
			if e := m.r.of(m.req.NamespacedName.String()).central; e != nil && one(3) {
				e.know(m.now, goodDays(m.now, map[bool]float64{true: 6000}[good], 60000))
			}
			if m.rpm.Store(600 * need * (1 + 0.01*rng.NormFloat64())); blind > 0 {
				m.rpm.Store(-1.0)
			}
			if m.stub.set("shadow", need*10*(0.9+0.4*rng.Float64())/0.8); silent > 0 {
				m.stub.set("status:503", 0)
			}
			before := m.count(t)
			m.r.of(m.req.NamespacedName.String()).v2LastOrigin = 0
			d := m.next(t)

			var rate, forecast *float64
			if d.TelemetryStatus == "measured" {
				rate, rates[m.now] = &d.CurrentRPM, d.CurrentRPM
			}
			if rate == nil != (blind > 0) || (d.V2 == nil) != (off > 0) {
				t.Fatalf("setup: seed %d, step %d: %+v", seed, step, d)
			}
			leave := false
			if off == 0 {
				if count == 0 {
					count, fleet = before, fresh()
				}
				if rate != nil { // after five minutes without a rate that fleet waits a new window
					if m.now.Sub(measured) > centralMaxGap {
						fleet.belowCurrentSince = time.Time{}
					}
					measured = m.now
				}
				count = r.policyStep(fleet, p, count, rate, nil, nil).Applied
				if d.V2.Central.VirtualReplicas != count {
					t.Fatalf("seed %d, step %d: the policy without forecasts has %d, the model %d", seed, step, d.V2.Central.VirtualReplicas, count)
				}
				if d.V2.Central.Use {
					forecast = d.V2.BaseWindowMaxRPS
				}
				leave = m.r.CentralForecastUse && (d.V2.Central.Reason == "NoNetBenefit" || d.V2.Central.Reason == "EvidenceCollecting")
			}
			past = append(past, decided{before, count, d.DesiredReplicas, off == 0 && rate != nil, byHand})
			var limit *int32
			if leave && rate != nil && aForecasts() {
				limit = &count
			}
			other := *target
			other.demand.samples, other.asked = slices.Clone(other.demand.samples), slices.Clone(other.asked)
			free, want := r.policyStep(&other, p, before, rate, forecast, nil), r.policyStep(target, p, before, rate, forecast, limit)
			if d.CurrentReplicas != before || d.DesiredReplicas != want.Desired || d.AppliedReplicas != want.Applied || m.count(t) != want.Applied {
				t.Fatalf("seed %d, step %d: %s from %d to %d (asked for %d), want %d (%d); without forecasts %d, limited %v, central %+v", seed, step, d.Action, before,
					d.AppliedReplicas, d.DesiredReplicas, want.Applied, want.Desired, count, limit != nil, d.V2)
			}
			if want.Applied < before {
				peak := *rate
				for at, rpm := range rates {
					if m.now.Sub(at) < time.Duration(memory)*time.Second {
						peak = math.Max(peak, rpm)
					}
				}
				if most := min(p.Max, int32(math.Ceil(peak/600))); want.Applied < min(before, most) {
					t.Fatalf("seed %d, step %d: from %d to %d, and the highest rate of the memory needs %d", seed, step, before, want.Applied, most)
				}
				seen["scale-downs"]++
			}
			if free.Applied != want.Applied {
				seen["pods of a forecast that leave"]++
			}
			if leave && rate != nil && limit == nil && before > count {
				seen["pods of somebody else that stay"]++
			}
			silent, blind, off = max(0, silent-1), max(0, blind-1), max(0, off-1)
		}
	}
	if seen["pods of a forecast that leave"] < 5 || seen["pods of somebody else that stay"] < 50 || seen["scale-downs"] < 50 || seen["restarts"] < 10 {
		t.Errorf("setup: %v", seen)
	}
}
