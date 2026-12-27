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

// The pods that a forecast has added leave with it (scaleDownFloor): in a decision that uses no forecast, the headroom keeps no more than the policy
// without forecasts has then. TestPodsThatOnlyAForecastAskedForStayFiveMinutes shows it in Reconcile.

// The demand needs 10.2 pods, and eleven run. That is more than 90 % of what ten can serve, so the headroom keeps an eleventh, and a twelfth as well: 10.2
// is more than 90 % of eleven. A forecast asks for twelve, once. The virtual fleet of the evidence keeps the twelfth for as long as nothing changes, and
// the target gives it back ten minutes later. While its decisions use forecasts, it keeps what the headroom says.
func TestThePodsOfAForecastLeaveWithIt(t *testing.T) {
	start := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	p := policyParams{Min: 1, Max: 20, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 2, MaxExtraPercent: 50, DemandMemorySeconds: 600}
	for name, tc := range map[string]struct {
		target bool
		after  *float64 // the forecast after the one that asks for twelve
		want   string
	}{
		"the target, without a forecast":        {true, nil, "11 from minute 0, 12 from minute 30, 11 from minute 40"},
		"the evidence, without a forecast":      {false, nil, "11 from minute 0, 12 from minute 30"},
		"the target, and the forecast is right": {true, f64(102), "11 from minute 0, 12 from minute 30"},
	} {
		now := start
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		s, count, turns := shadowPair{without: newShadowFleet(now, 11), with: newShadowFleet(now, 11), asTarget: tc.target}, int32(0), []string{}
		for minute := range 1440 {
			now = start.Add(time.Duration(minute) * time.Minute)
			forecast := map[bool]*float64{true: f64(115), false: tc.after}[minute == 30]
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
// stay, though the policy without forecasts has five. From minute 20 on none comes, and five minutes later the sixth pod leaves.
func TestTheHeadroomHoldsWhileAForecastIsInUse(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	withEvidence(t, f)
	f.stub.set("shadow", 62.5) // 50 requests a second
	turns, last := []string{}, decisionRecord{}
	for m := 2; m <= 30; m++ {
		if m == 20 {
			f.stub.set("status:503", 0)
		}
		_, d := f.decide(t, m)
		if d.V2.Central.VirtualReplicas != 5 || d.V2.Central.Use != (m < 20) || d.DesiredReplicas != 5 {
			t.Fatalf("setup: minute %d: %+v, central %+v", m, d, d.V2.Central)
		}
		if d.Action != last.Action || d.AppliedReplicas != last.AppliedReplicas {
			turns = append(turns, fmt.Sprintf("%d %s %d", m, d.Action, d.AppliedReplicas))
		}
		if last = d; d.AppliedReplicas == 6 && d.Action == "hold_headroom" && *d.ScaleDownHeadroomFloor != 6 {
			t.Errorf("minute %d: a floor of %d", m, *d.ScaleDownHeadroomFloor)
		}
	}
	if got, want := strings.Join(turns, ", "), "2 hold_stabilizing 7, 11 scale_down 6, 12 hold_headroom 6, 20 hold_stabilizing 6, 25 scale_down 5, "+
		"26 at_target 5"; got != want {
		t.Errorf("%s, want %s", got, want)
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

// The target may go by the count without forecasts only in a decision that uses no forecast, and only when that fleet has seen the rates of a whole
// demand memory, as the target has. So it does not know it in the first ten minutes of a process, for ten minutes after a gap or an outage, and in an
// outage, in which that fleet only holds.
func TestWhenTheCountWithoutForecastsIsKnown(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	rate, forecast := f64(1200), f64(80)
	for name, tc := range map[string]struct {
		memory int32
		change func(v *evidenceRun, minute int) *centralOutcome // the reconcile of the minutes 20 to 24
		want   string                                           // the minutes in which it is known
	}{
		"nothing happens":            {600, func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, false) }, "10-49"},
		"no memory":                  {0, func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, false) }, "0-49"},
		"the forecast does not come": {600, func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, nil, false) }, "10-49"},
		"it is in use": {600, func(v *evidenceRun, minute int) *centralOutcome {
			switch minute {
			case 20:
				v.evidence().know(v.now, goodDays(v.now, 600, 60000))
			case 24:
				defer v.evidence().know(v.now, goodDays(v.now, 0, 60000))
			}
			return v.decide(rate, forecast, false)
		}, "10-19 25-49"},
		"it would be used, but there is none": {600, func(v *evidenceRun, minute int) *centralOutcome {
			if minute == 20 {
				v.evidence().know(v.now, goodDays(v.now, 600, 60000))
			}
			return v.decide(rate, map[bool]*float64{false: forecast}[minute == 24], false)
		}, "10-19 24-24"},
		"an outage":            {600, func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, true) }, "10-19 35-49"},
		"an outage, no memory": {0, func(v *evidenceRun, _ int) *centralOutcome { return v.decide(rate, forecast, true) }, "0-19 25-49"},
		"one minute without a rate": {600, func(v *evidenceRun, minute int) *centralOutcome {
			return v.decide(map[bool]*float64{false: rate}[minute == 22], forecast, false)
		}, "10-21 23-49"},
		"no rate": {600, func(v *evidenceRun, _ int) *centralOutcome { return v.decide(nil, forecast, false) }, "10-19 35-49"},
		"a pause": {600, func(v *evidenceRun, _ int) *centralOutcome {
			return v.r.skipCentral("shop/web", v.a, "NotEvaluated", "", v.pods(false))
		}, "10-19 35-49"},
		"a restart": {600, func(v *evidenceRun, minute int) *centralOutcome {
			if minute == 20 {
				v.restart()
			}
			return v.decide(rate, forecast, false)
		}, "10-19 30-49"},
		"other settings": {600, func(v *evidenceRun, minute int) *centralOutcome {
			if minute == 20 {
				v.p.Max++
			}
			return v.decide(rate, forecast, false)
		}, "10-19 30-49"},
	} {
		v, known := newEvidenceRun(start, 120), []string{}
		v.p.DemandMemorySeconds, v.p.HeadroomPercent = tc.memory, 10
		for minute, last, first := 0, -9, 0; minute < 50; minute++ {
			var c *centralOutcome
			if v.now = start.Add(time.Duration(minute) * time.Minute); minute >= 20 && minute < 25 {
				c = tc.change(v, minute)
			} else {
				c = v.decide(rate, forecast, false)
			}
			if c.without == nil {
				continue
			}
			if e := v.evidence(); *c.without != e.fleets.without.count || *c.without != 2 || c.Use {
				t.Fatalf("%s: minute %d: %d without forecasts, the virtual fleet has %d, in use: %v", name, minute, *c.without, e.fleets.without.count, c.Use)
			}
			if last != minute-1 {
				known, first = append(known, ""), minute
			}
			last, known[len(known)-1] = minute, fmt.Sprintf("%d-%d", first, minute)
		}
		if got := strings.Join(known, " "); got != tc.want {
			t.Errorf("%s: known in the minutes %s, want %s", name, got, tc.want)
		}
	}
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
