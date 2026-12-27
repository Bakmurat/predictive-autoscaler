package controllers

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The pods that a forecast has added leave with it (scaleDownFloor): while the evidence keeps the forecast out, the headroom keeps no more than the policy
// without forecasts has then. These are the pods of a forecast only (tell), and a forecast that is only missing takes none along.

// The demand needs 10.2 pods, and eleven run. That is more than 90 % of what ten can serve, so the headroom keeps an eleventh, and a twelfth as well: 10.2
// is more than 90 % of eleven. A forecast asks for twelve, once. The virtual fleet of the evidence keeps the twelfth for as long as nothing changes. So does
// the target, but when the evidence keeps the forecast out from then on, it gives the twelfth back ten minutes later.
func TestThePodsOfAForecastLeaveWithIt(t *testing.T) {
	start := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	p := policyParams{Min: 1, Max: 20, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 2, MaxExtraPercent: 50, DemandMemorySeconds: 600}
	for name, tc := range map[string]struct { // after the forecast that asks for twelve
		leave bool
		after *float64
		want  string
	}{
		"the evidence keeps the forecast out": {true, nil, "11 from minute 0, 12 from minute 30, 11 from minute 40"},
		"no forecast comes":                   {false, nil, "11 from minute 0, 12 from minute 30"},
		"the forecast is right":               {false, f64(102), "11 from minute 0, 12 from minute 30"},
	} {
		now := start
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		s, count, turns := shadowPair{without: newShadowFleet(now, 11), with: newShadowFleet(now, 11)}, int32(0), []string{}
		for minute := range 1440 {
			now = start.Add(time.Duration(minute) * time.Minute)
			forecast := map[bool]*float64{true: f64(115), false: tc.after}[minute == 30]
			s.leave = tc.leave && minute != 30
			if s.decide(r, p, 90*time.Second, f64(6120), forecast); s.without.count != 11 {
				t.Fatalf("setup: %d without a forecast in minute %d", s.without.count, minute)
			}
			if s.with.count != count {
				count, turns = s.with.count, append(turns, fmt.Sprintf("%d from minute %d", s.with.count, minute))
			}
		}
		if got := strings.Join(turns, ", "); got != tc.want {
			t.Errorf("%s: %s, want %s", name, got, tc.want)
		}
	}
}

// In Reconcile. Five pods are needed, and six keep the headroom. The forecast has asked for seven, and from minute 2 on it is right: it is in use, and six
// stay, though the policy without forecasts has five. From minute 20 on none comes, and nothing changes: that says nothing against the sixth pod. From
// minute 30 on the evidence keeps the forecast out, and five minutes later the sixth pod leaves.
func TestTheHeadroomHoldsUntilTheEvidenceIsAgainstTheForecast(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	withEvidence(t, f)
	f.stub.set("shadow", 62.5) // 50 requests a second
	turns, last, reason := []string{}, decisionRecord{}, "NetBenefit"
	for m := 2; m <= 40; m++ {
		switch m {
		case 20:
			f.stub.set("status:503", 0)
			reason = "ForecastMissing"
		case 30:
			f.evidence(t).know(f.now, goodDays(f.now, 0, 60000))
			reason = "NoNetBenefit"
		}
		_, d := f.decide(t, m)
		if c := d.V2.Central; c.VirtualReplicas != 5 || c.Reason != reason || d.DesiredReplicas != 5 {
			t.Fatalf("setup: minute %d: %+v, central %+v, want %s", m, d, c, reason)
		}
		if d.Action != last.Action || d.AppliedReplicas != last.AppliedReplicas {
			turns = append(turns, fmt.Sprintf("%d %s %d", m, d.Action, d.AppliedReplicas))
		}
		if last = d; d.AppliedReplicas == 6 && d.Action == "hold_headroom" && *d.ScaleDownHeadroomFloor != 6 {
			t.Errorf("minute %d: a floor of %d", m, *d.ScaleDownHeadroomFloor)
		}
	}
	if got, want := strings.Join(turns, ", "), "2 hold_stabilizing 7, 11 scale_down 6, 12 hold_headroom 6, 30 hold_stabilizing 6, 35 scale_down 5, "+
		"36 at_target 5"; got != want {
		t.Errorf("%s, want %s", got, want)
	}
}

// Whose the pods are that the target has more than the policy without forecasts.
func TestTheHeadroomKnowsThePodsOfAForecast(t *testing.T) {
	type decision struct {
		current, desired int32
		without          *int32 // nil: the policy without forecasts did not decide
		applied          int32
		want             bool
	}
	five, six, seven, eight := int32(5), int32(6), int32(7), int32(8)
	for name, steps := range map[string][]decision{
		"a forecast adds two, and the demand follows":     {{5, 7, &five, 7, true}, {7, 5, &five, 7, true}, {7, 7, &seven, 7, true}, {7, 8, &eight, 8, true}},
		"the first decision of a process finds more pods": {{7, 5, &five, 7, false}, {7, 5, &five, 6, false}, {6, 5, &six, 6, true}, {6, 7, &six, 7, true}},
		"somebody else adds one":                          {{5, 5, &five, 5, true}, {6, 5, &five, 6, false}, {6, 5, &five, 6, false}, {6, 6, &six, 6, true}},
		"somebody else takes one away":                    {{5, 7, &five, 7, true}, {6, 5, &five, 6, false}, {6, 5, &five, 5, false}, {5, 5, &five, 5, true}},
		"somebody else takes all of them away":            {{5, 7, &five, 7, true}, {5, 5, &five, 5, true}},
		"the demand adds one in an outage":                {{5, 5, &five, 5, true}, {5, 6, nil, 6, false}, {6, 5, &five, 6, false}},
		"an outage in which none is added":                {{5, 7, &five, 7, true}, {7, 7, nil, 7, true}, {7, 5, nil, 7, true}, {7, 5, &five, 7, true}},
		"the write fails":                                 {{5, 7, &five, 0, true}, {5, 7, &five, 7, true}, {7, 5, &five, 7, true}},
	} {
		s := &scaleState{}
		for i, d := range steps {
			if s.tell(d.current, d.desired, d.without); s.forecasts != d.want {
				t.Errorf("%s, decision %d: a forecast's: %v, want %v", name, i, s.forecasts, d.want)
			}
			if s.left = d.current; d.applied > 0 {
				s.left = d.applied
			}
		}
	}
}

// Whatever has happened before, the count without forecasts only ends the headroom: a decision that knows it asks for the same, removes no pod
// more than one that does not know it, unless the policy without forecasts has fewer, and then it goes no lower than that policy or than what
// the highest rate of the memory needs.
func TestTheCountWithoutForecastsOnlyEndsTheHeadroom(t *testing.T) {
	left, lowered := 0, 0
	for seed := range int64(300) {
		rng := rand.New(rand.NewSource(seed))
		p := policyParams{Min: int32(1 + rng.Intn(3)), CapacityRPM: 600, HeadroomPercent: []int32{0, 10, 10, 25, 50}[rng.Intn(5)], MaxExtraReplicas: 4,
			MaxExtraPercent: 100, DemandMemorySeconds: []int32{0, 180, 600}[rng.Intn(3)]}
		p.Max = p.Min + int32(3+rng.Intn(30))
		now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		without, target := newShadowFleet(now, p.Min), newShadowFleet(now, p.Min)
		need, forecast := 1+20*rng.Float64(), false
		for range 600 {
			now = now.Add(time.Minute)
			if rng.Intn(40) == 0 {
				need = 1 + 20*rng.Float64()
			}
			if rng.Intn(30) == 0 {
				forecast = !forecast
			}
			rpm := 600 * need * (1 + 0.05*rng.NormFloat64())
			without.count = r.policyStep(&without.state, p, without.count, &rpm, nil, nil).Applied
			if forecast {
				target.count = r.policyStep(&target.state, p, target.count, &rpm, f64(rpm/60*(0.5+rng.Float64())), nil).Applied
				continue
			}
			other := without.count
			if rng.Intn(10) == 0 { // somebody has scaled the target, or that fleet has missed something
				other = max(1, other-int32(rng.Intn(4)))
			}
			unaware := target.state
			unaware.demand.samples, unaware.asked = slices.Clone(unaware.demand.samples), slices.Clone(unaware.asked)
			a, b := r.policyStep(&unaware, p, target.count, &rpm, nil, nil), r.policyStep(&target.state, p, target.count, &rpm, nil, &other)
			peak := rpm
			if p.DemandMemorySeconds > 0 {
				peak, _ = target.state.demand.peak(now)
			}
			if a.Desired != b.Desired || a.Reactive != b.Reactive || b.Applied > a.Applied ||
				b.Applied < min(a.Applied, max(other, int32(math.Ceil(peak/600)))) {
				t.Fatalf("seed %d at %s: from %d to %d, and to %d without forecasts at %d; the peak needs %.2f", seed, now, target.count, a.Applied, b.Applied,
					other, peak/600)
			}
			if b.Applied < a.Applied {
				if lowered++; b.Applied < without.count {
					left++
				}
			}
			target.count = b.Applied
		}
	}
	if lowered < 500 || left < 20 {
		t.Fatalf("setup: %d decisions differ, %d of them go below the policy without forecasts", lowered, left)
	}
}

// The pods of a forecast are to leave while the evidence keeps the forecast out (leave), on an operator that may use forecasts. The policy without them has a
// count whenever it has decided: with a rate, and not in an outage or a pause.
func TestWhenThePodsOfAForecastAreToLeave(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	rate, forecast := f64(1200), f64(80)
	good := func(v *evidenceRun, saved float64) { v.evidence().know(v.now, goodDays(v.now, saved, 60000)) }
	for name, tc := range map[string]struct {
		change         func(v *evidenceRun, minute int) *centralOutcome // the reconcile of the minutes 20 to 24
		leave, decided string                                           // the minutes in which they are to leave, and those with a count
	}{
		"nothing happens": {func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, false) }, "0-49", "0-49"},
		"it is in use for five minutes": {func(v *evidenceRun, minute int) *centralOutcome {
			if good(v, 600); minute == 24 {
				defer good(v, 0)
			}
			return v.decide(rate, forecast, false)
		}, "0-19 25-49", "0-49"},
		"it would be used, but there is none": {func(v *evidenceRun, minute int) *centralOutcome {
			if good(v, 600); minute == 24 {
				defer good(v, 0)
			}
			return v.decide(rate, nil, false)
		}, "0-19 25-49", "0-49"},
		"it may not be used here": {func(v *evidenceRun, minute int) *centralOutcome {
			if v.r.CentralForecastUse = false; minute == 22 {
				good(v, 600)
			}
			return v.decide(rate, forecast, false)
		}, "0-19", "0-49"},
		"an outage": {func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, true) }, "0-49", "0-19 25-49"},
		"no rate":   {func(v *evidenceRun, _ int) *centralOutcome { return v.decide(nil, forecast, false) }, "0-49", "0-19 25-49"},
		"a pause": {func(v *evidenceRun, _ int) *centralOutcome {
			return v.r.skipCentral("shop/web", v.a, "NotEvaluated", "", v.pods(false))
		}, "0-19 25-49", "0-19 25-49"},
	} {
		v, leave, decided := newEvidenceRun(start, 120), minutes{}, minutes{}
		for minute := range 50 {
			var c *centralOutcome
			if v.now = start.Add(time.Duration(minute) * time.Minute); minute >= 20 && minute < 25 {
				c = tc.change(v, minute)
			} else {
				c = v.decide(rate, forecast, false)
			}
			leave.note(minute, c.leave)
			decided.note(minute, c.without != nil)
			if c.leave && c.Use || c.without != nil && *c.without != v.evidence().fleets.without.count {
				t.Fatalf("%s: minute %d: %+v, the virtual fleet has %d", name, minute, c, v.evidence().fleets.without.count)
			}
		}
		if leave.String() != tc.leave || decided.String() != tc.decided {
			t.Errorf("%s: to leave in the minutes %s, want %s; a count in %s, want %s", name, leave, tc.leave, decided, tc.decided)
		}
	}
}

// minutes are written as spans: "0-19 25-49".
type minutes [][2]int

func (m *minutes) note(minute int, yes bool) {
	switch n := len(*m); {
	case !yes:
	case n > 0 && (*m)[n-1][1] == minute-1:
		(*m)[n-1][1] = minute
	default:
		*m = append(*m, [2]int{minute, minute})
	}
}

func (m minutes) String() string {
	var out []string
	for _, span := range m {
		out = append(out, fmt.Sprintf("%d-%d", span[0], span[1]))
	}
	return strings.Join(out, " ")
}

// In the report as well. Every morning the demand falls for an hour and comes back at once, and the forecast pays. On day 6 it is higher for five minutes at
// noon, on day 7 it is not: the forecast asks for a pod that nobody needs, and the headroom keeps it. So the forecast is out on day 8. The evidence, whose
// fleet always uses it, counts that pod until the next morning, six hours of day 8. In the report it leaves five minutes after midnight.
func TestADayWithoutTheForecastCostsNothingInTheReport(t *testing.T) {
	h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead}
	for i := range 9*1440 + 10 {
		rps := 102.0
		switch day, minute := i/1440, i%1440; {
		case minute >= 360 && minute < 420:
			rps = 51
		case day == 6 && minute >= 720 && minute < 725:
			rps = 115
		}
		h.RPS = append(h.RPS, &rps)
	}
	h.Base = naiveBase(h, 120)
	e, report := historyEvidence(h, historyRun(60, nil), 60)
	got := ""
	for _, d := range report.Days[6:9] {
		got += fmt.Sprintf("\n%s %s: used for %d s, one pod more for %d s, in the evidence for %.0f", d.Date, d.Reason, d.ForecastUsedSeconds,
			d.ReplicaWithForecastSeconds-d.ReplicaSeconds, recordOf(e.days, d.Date).extra)
	}
	if want := `
2026-12-07 NetBenefit: used for 86340 s, one pod more for 720 s, in the evidence for 720
2026-12-08 NetBenefit: used for 86340 s, one pod more for 44220 s, in the evidence for 44220
2026-12-09 NoNetBenefit: used for 0 s, one pod more for 300 s, in the evidence for 23400`; got != want {
		t.Errorf("%s\nwant%s", got, want)
	}
}
