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

// How many pods the target would have now without forecasts. The rate needs 5.0 pods, or 6.9 when that is said, and the headroom would keep six, or eight.
func TestTheHeadroomKnowsThePodsOfAForecast(t *testing.T) {
	type decision struct {
		minute           int
		need             float64
		current, desired int32
		left             int32 // what the decision leaves: 0 when anything but the policy has a say
		want             int32 // 0: as many as the target has
	}
	for name, decisions := range map[string][]decision{
		"no forecast asks for more":       {{0, 5, 5, 5, 5, 0}, {1, 6.9, 5, 7, 7, 0}, {2, 5, 7, 5, 7, 0}, {30, 5, 7, 5, 7, 0}},
		"a forecast asks for two more":    {{0, 5, 5, 7, 7, 5}, {1, 5, 7, 7, 7, 5}, {2, 5, 7, 5, 7, 5}, {30, 5, 7, 5, 5, 5}, {31, 5, 5, 5, 5, 5}},
		"the demand comes after it":       {{0, 5, 5, 7, 7, 5}, {1, 6.9, 7, 7, 7, 7}, {2, 6.9, 7, 7, 7, 7}},
		"it asks for no more than others": {{0, 6.9, 5, 7, 7, 0}, {1, 6.9, 7, 7, 7, 0}},
		// To the decision of minute 1 the two have come with other counts. A quarter of an hour later they are still alike, and then none of their waits differs.
		"they have long been alike": {{0, 5, 5, 7, 7, 5}, {1, 6.9, 7, 7, 7, 7}, {15, 6.9, 7, 7, 7, 7}, {16, 6.9, 7, 7, 7, 7}, {17, 6.9, 7, 7, 7, 0},
			{18, 6.9, 7, 9, 9, 7}},
		// The demand comes in minute 6 and is gone in minute 7. The next decision is that of minute 22. The target has waited its five minutes since the need fell,
		// and goes down to six. Without the forecast the last scale-up was that of minute 6, and the wait begins only now.
		"no decision for a quarter of an hour": {{0, 5, 5, 7, 7, 5}, {6, 6.9, 7, 7, 7, 7}, {7, 5, 7, 5, 7, 7}, {22, 5, 7, 5, 6, 7},
			{23, 5, 6, 5, 6, 7}, {27, 5, 6, 5, 6, 6}},
		// The policy goes on from the seven that are there then: they wait ten minutes after their last step, as they would after any other.
		"anything else has a say": {{0, 5, 5, 7, 0, 5}, {1, 5, 7, 5, 7, 0}, {2, 5, 7, 7, 7, 7}, {7, 5, 7, 7, 7, 7}, {11, 5, 7, 7, 7, 7},
			{12, 5, 7, 7, 7, 6}},
		"somebody else adds one":           {{0, 5, 5, 7, 7, 5}, {1, 5, 8, 5, 8, 0}, {2, 5, 8, 5, 8, 0}},
		"somebody else takes one away":     {{0, 5, 5, 7, 7, 5}, {1, 5, 6, 5, 6, 0}, {2, 5, 6, 7, 7, 6}},
		"somebody else takes both away":    {{0, 5, 5, 7, 7, 5}, {1, 5, 5, 5, 5, 0}, {2, 5, 5, 7, 7, 5}},
		"nobody has decided anything yet":  {{0, 5, 7, 5, 7, 0}, {1, 5, 7, 5, 7, 0}},
		"a forecast in the first decision": {{0, 5, 7, 8, 8, 7}, {1, 5, 8, 5, 8, 7}},
	} {
		start := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
		now := start
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		p, s := policyParams{Min: 1, Max: 20, CapacityRPM: 600, HeadroomPercent: 10}, &scaleState{lastScaleUp: start, lastScaleDown: start}
		for i, d := range decisions {
			now = start.Add(time.Duration(d.minute) * time.Minute)
			got := int32(0)
			if n := r.tell(s, p, podCount{ready: d.current, current: d.current}, d.desired, f64(600*d.need)); n != nil {
				got = *n
			}
			if got != d.want {
				t.Errorf("%s, decision %d: %d, want %d", name, i, got, d.want)
			}
			s.ask(now, d.desired)
			s.left = d.left
		}
	}
}

// Nothing but the policy decides here: the demand moves, and is not known now and then, forecasts come or not, the evidence is for them or against them,
// and some decisions come late. Then the count without forecasts is that of the virtual fleet without them, and where there is none, no pod of the target
// is a forecast's. So the target does what the virtual fleet with the forecast does, which is the target in the report.
func TestTheCountWithoutForecastsIsThatOfTheVirtualFleet(t *testing.T) {
	counted, ended, left := 0, 0, 0
	for seed := range int64(150) {
		rng := rand.New(rand.NewSource(seed))
		one := func(n int) bool { return rng.Intn(n) == 0 }
		p := policyParams{Min: 1 + rng.Int31n(3), Max: []int32{12, 40, 100}[rng.Intn(3)], CapacityRPM: 600, HeadroomPercent: []int32{0, 10, 10, 25}[rng.Intn(4)],
			MaxExtraReplicas: 4, MaxExtraPercent: 100, DemandMemorySeconds: []int32{0, 180, 600}[rng.Intn(3)], DecisionIntervalSeconds: []int32{60, 120}[seed%2]}
		now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		fleets, target := shadowPair{without: newShadowFleet(now, 5), with: newShadowFleet(now, 5)}, newShadowFleet(now, 5)
		need, goal, comes, blind := 5.0, 5.0, false, 0
		for step := range 1500 {
			if now = now.Add(p.decisionInterval()); one(100) {
				now = now.Add(time.Duration(rng.Intn(600)) * time.Second)
			}
			if one(60) {
				goal = 1 + 0.8*float64(p.Max)*rng.Float64()
			}
			need += max(-1.5, min(1.5, goal-need))
			if one(30) {
				comes = !comes
			}
			if one(60) {
				fleets.leave = !fleets.leave
			}
			if blind = max(0, blind-1); one(200) {
				blind = 1 + rng.Intn(8)
			}
			rate, forecast := f64(600*need*(1+0.02*rng.NormFloat64())), (*float64)(nil)
			if comes && !fleets.leave {
				forecast = f64(*rate / 60 * (0.8 + 0.5*rng.Float64()))
			}
			if blind > 0 {
				rate, forecast = nil, nil
			}
			fleets.decide(r, p, 90*time.Second, rate, forecast)

			unaware := target.state
			unaware.demand.samples, unaware.asked = slices.Clone(unaware.demand.samples), slices.Clone(unaware.asked)
			free, had := r.policyStep(&unaware, p, target.count, rate, forecast, nil), target.state.without
			without := r.tell(&target.state, p, podCount{ready: target.count, current: target.count}, free.Desired, rate)
			if w := target.state.without; w != nil && w != had && len(target.state.asked) > 0 && len(target.state.demand.samples) > 0 &&
				(&w.state.asked[0] == &target.state.asked[0] || &w.state.demand.samples[0] == &target.state.demand.samples[0]) {
				t.Fatalf("seed %d, step %d: the two write into the same memory", seed, step)
			}
			limit := without
			if !fleets.leave {
				limit = nil
			}
			target.count = r.policyStep(&target.state, p, target.count, rate, forecast, limit).Applied
			target.state.left = target.count
			switch {
			case without != nil:
				counted++
			case had != nil:
				ended++
			}
			if without == nil {
				without = &target.count
			}
			if *without != fleets.without.count || target.count != fleets.with.count {
				t.Fatalf("seed %d, step %d: %d pods, %d of them without forecasts, and the virtual fleets have %d and %d", seed, step, target.count, *without,
					fleets.with.count, fleets.without.count)
			}
			if target.count < free.Applied {
				left++
			}
		}
	}
	if counted < 20000 || ended < 500 || left < 200 {
		t.Fatalf("setup: a count in %d decisions, it ended %d times, and pods of a forecast left in %d decisions", counted, ended, left)
	}
}

// counted is the count without forecasts in the last decision (nil: there was none).
func (m *movingDemand) counted() *int32 {
	if w := m.r.of(m.req.String()).scale.without; w != nil {
		return &w.count
	}
	return nil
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

// The pods of a forecast are to leave while the evidence keeps the forecast out, on an operator that may use forecasts, but not in an outage. In a pause
// nothing is decided.
func TestWhenThePodsOfAForecastAreToLeave(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	rate, forecast := f64(1200), f64(80)
	good := func(v *evidenceRun, saved float64) { v.evidence().know(v.now, goodDays(v.now, saved, 60000)) }
	for name, tc := range map[string]struct {
		change func(v *evidenceRun, minute int) *centralOutcome // the reconcile of the minutes 20 to 24
		want   string                                           // the minutes in which they are to leave
	}{
		"nothing happens": {func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, false) }, "0-49"},
		"it is in use for five minutes": {func(v *evidenceRun, minute int) *centralOutcome {
			if good(v, 600); minute == 24 {
				defer good(v, 0)
			}
			return v.decide(rate, forecast, false)
		}, "0-19 25-49"},
		"it would be used, but there is none": {func(v *evidenceRun, minute int) *centralOutcome {
			if good(v, 600); minute == 24 {
				defer good(v, 0)
			}
			return v.decide(rate, nil, false)
		}, "0-19 25-49"},
		"it may not be used here": {func(v *evidenceRun, minute int) *centralOutcome {
			if v.r.CentralForecastUse = false; minute == 22 {
				good(v, 600)
			}
			return v.decide(rate, forecast, false)
		}, "0-19"},
		"it is in use for two minutes, and then the clock has jumped": {func(v *evidenceRun, minute int) *centralOutcome {
			if good(v, 600); minute == 22 {
				v.evidence().jumped = v.now
			}
			return v.decide(rate, forecast, false)
		}, "0-19 22-49"},
		"an outage": {func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, true) }, "0-19 25-49"},
		"no rate":   {func(v *evidenceRun, _ int) *centralOutcome { return v.decide(nil, forecast, false) }, "0-49"},
		"a pause": {func(v *evidenceRun, _ int) *centralOutcome {
			return v.r.skipCentral("shop/web", v.a, "NotEvaluated", "", v.pods(false))
		}, "0-19 25-49"},
	} {
		v, leave := newEvidenceRun(start, 120), minutes{}
		for minute := range 50 {
			var c *centralOutcome
			if v.now = start.Add(time.Duration(minute) * time.Minute); minute >= 20 && minute < 25 {
				c = tc.change(v, minute)
			} else {
				c = v.decide(rate, forecast, false)
			}
			if leave.note(minute, c.leave); c.leave && c.Use {
				t.Fatalf("%s: minute %d: %+v", name, minute, c)
			}
		}
		if leave.String() != tc.want {
			t.Errorf("%s: to leave in the minutes %s, want %s", name, leave, tc.want)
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
