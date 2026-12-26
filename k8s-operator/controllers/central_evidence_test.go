package controllers

import (
	"fmt"
	"maps"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// How time gets into the evidence for the central forecast: each second once, on its own day, and what the operator saw
// itself before what is replayed.

// evidenceRun decides as Reconcile does with the central forecast, without a cluster: every decision publishes the evidence,
// and a restart keeps only what was published.
type evidenceRun struct {
	r             *PredictiveAutoscalerReconciler
	a             *autoscalerv1alpha1.PredictiveAutoscaler
	target, query string
	p             policyParams
	startup       int32 // seconds
	current       int32 // the target's count
	now           time.Time
}

func newEvidenceRun(now time.Time, cost int32) *evidenceRun {
	v := &evidenceRun{p: policyParams{Min: 1, Max: 40, CapacityRPM: 600, MaxExtraReplicas: 2, MaxExtraPercent: 50}, current: 2, now: now,
		a: &autoscalerv1alpha1.PredictiveAutoscaler{}, target: "web", query: "up"}
	v.r = &PredictiveAutoscalerReconciler{Clock: func() time.Time { return v.now }, CentralForecastUse: true}
	v.a.Spec.Behavior = &autoscalerv1alpha1.BehaviorConfig{CentralForecast: &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: cost}}
	return v
}

func (v *evidenceRun) evidence() *centralEvidence { return v.r.central["shop/web"] }

func (v *evidenceRun) publish(c *centralOutcome) *centralOutcome {
	if c.evidence != nil {
		v.a.Status.CentralForecast = c.evidence.status(c.Use, c.Reason, c.Detail)
	}
	return c
}

func (v *evidenceRun) decide(rpm, central *float64, outage bool) *centralOutcome {
	out := &v2Outcome{published: autoscalerv1alpha1.PredictionStatus{Lead: &autoscalerv1alpha1.PredictionLead{StartupDelaySeconds: v.startup}}}
	if central != nil {
		out.Response = &v2Response{BaseWindowMaxRPS: *central, DecisionOrigin: v.now.Unix(), SampleIntervalSeconds: 3600, LeadSeconds: 1e6}
	}
	v.a.Status.MetricSource = &autoscalerv1alpha1.MetricSourceStatus{TargetUID: v.target, SHA256: v.query, Query: v.query}
	return v.publish(v.r.runCentral("shop/web", v.a, out, v.target, v.p, v.current, rpm, outage))
}

// skip is a decision that takes no part in the comparison (a pause, no lead).
func (v *evidenceRun) skip(outage bool) {
	v.publish(v.r.interruptCentral("shop/web", v.a, "NotEvaluated", "", outage))
}

// idle is a reconcile with an invalid query, which clears status.metricSource.
func (v *evidenceRun) idle(outage bool) {
	v.a.Status.MetricSource = nil
	v.publish(v.r.idleCentral("shop/web", v.a, "", outage))
}

// restart is another operator process: it knows what was published.
func (v *evidenceRun) restart() { v.r.central = nil }

func (v *evidenceRun) every(step time.Duration, until time.Time, decide func()) {
	for ; v.now.Before(until); v.now = v.now.Add(step) {
		decide()
	}
}

func (v *evidenceRun) verdict() string {
	_, reason, _ := v.evidence().verdict(v.now, v.a.Spec.Behavior.CentralForecast.ShortageCost)
	return reason
}

// Codex's probe: decisions at 23:59 and 00:01. The rate measured at 00:01 would have turned yesterday's loss into a profit, and
// yesterday had 86,460 s. The minute before midnight is judged by nobody, and the one after it is today's.
func TestADayIsFinalWithItsLastDecision(t *testing.T) {
	midnight := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	v := newEvidenceRun(midnight.Add(-time.Minute), 100)
	v.startup = 3600
	v.decide(f64(600), nil, false)
	e := v.evidence()
	e.days = goodDays(midnight, 10, 2000)
	e.days[2].measured, e.days[2].observed = 86340, 86340
	e.with = newShadowFleet(v.now, 4) // two pods more than the other fleet
	yesterday := e.days[2]
	v.now = midnight.Add(time.Minute)
	if reason := v.verdict(); reason != "NoNetBenefit" {
		t.Fatalf("setup: %s", reason)
	}
	v.decide(f64(12000), nil, false)
	if got, reason := *e.entry("2026-12-24"), v.verdict(); got != yesterday || reason != "NoNetBenefit" {
		t.Errorf("yesterday changed today: %s, %+v, was %+v", reason, got, yesterday)
	}
	if d := e.entry("2026-12-25"); d == nil || d.measured != 60 || d.observed != 60 || d.saved != 2*60 || d.extra != 2*60 {
		t.Errorf("the minute after midnight is today's: %+v", d)
	}
}

// withMonotonic is what time.Now returns when the wall clock says wall and the process has run for up. The two part ways when the
// wall clock is corrected. Bits 30 to 62 of a time's first word are its seconds then.
func withMonotonic(wall time.Time, up time.Duration) time.Time {
	t := processStart.Add(up)
	*(*uint64)(unsafe.Pointer(&t)) += uint64(wall.Unix()-t.Unix()) << 30
	return t
}

var processStart = time.Now()

// No minute is counted twice when the clock goes back. The evidence waits until it is where it was. When that is more than an hour
// ahead and an hour later still is, the clock had been ahead before, and the day begins again. A real clock hides the correction
// in differences (its monotonic reading goes on), and a new process learns from the status how far the days reach, also when the
// first hours of the day are missing in them.
func TestNoTimeIsCountedTwiceWhenTheClockGoesBack(t *testing.T) {
	start := time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)
	if a, b := withMonotonic(start, 0), withMonotonic(start.Add(-time.Hour), time.Minute); b.Sub(a) != time.Minute || !b.Truncate(time.Second).Equal(start.Add(-time.Hour)) {
		t.Fatalf("setup: %s after %s", b, a)
	}
	for _, tc := range []struct {
		back    time.Duration
		seconds [3]float64 // of the day, after half an hour, an hour and one and a half on the corrected clock
	}{
		{time.Minute, [3]float64{7200 + 1740, 7200 + 3540, 7200 + 5340}},
		{30 * time.Minute, [3]float64{7200, 7200 + 1800, 7200 + 3600}},
		{time.Hour, [3]float64{7200, 7200, 7200 + 1800}},
		{time.Hour + 2*time.Minute, [3]float64{7200, 7200, 7200 + 1680}},
		{3 * time.Hour, [3]float64{7200, 7200, 1740}}, // from the decision an hour after the first one
	} {
		for _, restart := range []bool{false, true} {
			v := newEvidenceRun(start, 100)
			up, wall := time.Duration(0), start
			run := func(minutes int) {
				for i := 0; i < minutes; i++ {
					v.now = withMonotonic(wall, up)
					v.decide(f64(1200), f64(50), false)
					up, wall = up+time.Minute, wall.Add(time.Minute)
				}
			}
			run(121) // from 08:00 to 10:00
			wall = wall.Add(-tc.back)
			if restart {
				v.restart()
			}
			for i, want := range tc.seconds {
				run(30)
				if d := v.evidence().days; len(d) != 1 || d[0].measured != want || d[0].observed != want || d[0].replicaTime != 2*want {
					t.Errorf("back by %s, restart %v: after %d min %+v, want %v s", tc.back, restart, 30*(i+1), d, want)
				}
			}
		}
	}
}

// Pods that were starting, and the holds of the virtual fleets, are dated on the clock that was a month ahead. They must not wait
// for that month, or both fleets are short, and too large, until then.
func TestTheVirtualFleetsDoNotWaitForAWrongClock(t *testing.T) {
	right := time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)
	v := newEvidenceRun(right.AddDate(0, 1, 0), 100)
	v.startup = 90
	v.decide(f64(600), nil, false)
	v.now = v.now.Add(time.Minute)
	v.decide(f64(6000), nil, false)
	v.now = right
	v.every(time.Minute, right.Add(2*time.Hour), func() { v.decide(f64(6000), nil, false) })
	if e := v.evidence(); e.without.ready != 10 || e.with.ready != 10 || len(e.days) != 1 || e.days[0].measured != 3540 || e.days[0].shortage != 0 {
		t.Errorf("soon after the correction every pod is ready: %+v, %+v", e.without, e.days)
	}
	v.every(time.Minute, right.Add(4*time.Hour), func() { v.decide(f64(600), nil, false) })
	if e := v.evidence(); e.without.count != 1 || e.with.count != 1 {
		t.Errorf("and the fleets shrink with the demand: %d and %d pods", e.without.count, e.with.count)
	}
}

// Codex's probe: three days saving 0.51 replica-seconds each at 90 extra ones lose at a price of 120, and won once they had been
// published as whole numbers. What is published is what is judged, rounded against the forecast.
func TestARestartChangesNoVerdict(t *testing.T) {
	now := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewSource(3))
	random := func() []centralDay { // near the points where the verdict turns; time is counted in whole seconds
		days := goodDays(now, 0, 0)
		for i := range days {
			d := &days[i]
			d.saved, d.extra, d.replicaTime = rng.Float64()*3-0.5, rng.Float64()*4-0.5, rng.Float64()*300
			d.measured = float64(centralMinMeasured + rng.Intn(20) - 1)
			d.forecastPresent = math.Ceil(d.measured/2) + float64(rng.Intn(20)-1)
		}
		return days
	}
	reasons := map[string]int{}
	for i := 0; i < 5000; i++ {
		e, cost := &centralEvidence{basis: "b", days: random()}, int32(1+rng.Intn(2))
		switch i {
		case 0:
			e.days, cost = goodDays(now, 0.51, 90), 120
		case 1: // yesterday alone lost a little more than 1 % of its replica-time
			e.days, cost = goodDays(now, 1, 1), 120
			e.days[2].saved, e.days[2].extra, e.days[2].replicaTime = 0, 3, 299.5
		}
		_, before, text := e.verdict(now, cost)
		_, after, again := publishedEvidence(e.status(false, "", ""), now).verdict(now, cost)
		if before != after {
			t.Fatalf("%+v\nbefore a restart %s (%s)\nafter it %s (%s)", e.days, before, text, after, again)
		}
		if i < 2 && before != "NoNetBenefit" {
			t.Fatalf("%+v do not pay: %s", e.days, text)
		}
		// Rounded against the forecast: where the exact sums say no, the published ones do too.
		exact, loss := centralDay{}, false
		for n, d := range e.days {
			exact.saved, exact.extra = exact.saved+d.saved, exact.extra+d.extra
			loss = loss || d.measured < centralMinMeasured || 2*d.forecastPresent < d.measured ||
				(n == 2 && d.extra-float64(cost)*d.saved > 0.01*d.replicaTime)
		}
		if loss = loss || float64(cost)*exact.saved <= exact.extra; loss && after == "NetBenefit" {
			t.Fatalf("%+v at %d: the exact sums do not pay", e.days, cost)
		}
		reasons[after]++
	}
	if len(reasons) != 3 {
		t.Fatalf("setup: %v", reasons)
	}
}

// Four days of the same demand: a burst every three hours that the forecast foresees, and between the bursts a forecast that is
// always too high. The price is one at which it just does not pay. Restarts do not make it look cheaper: the virtual fleet
// without a forecast goes on where it was, not at the count that the forecast has asked for.
func TestRestartsDoNotMakeTheForecastLookCheaper(t *testing.T) {
	first := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	run := func(every time.Duration, cost int32) (string, centralDay) {
		v := newEvidenceRun(first, cost)
		v.startup, v.current = 120, 7
		v.every(time.Minute, first.AddDate(0, 0, 4), func() {
			if since := v.now.Sub(first); every > 0 && since > 0 && since%every == 0 {
				v.current = v.evidence().with.count // the target runs what the forecast asked for
				v.restart()
			}
			rate := 3000.0
			if second := v.now.Unix() % 10800; second >= 5400 && second < 6900 {
				rate = 4200
			}
			v.decide(f64(rate), f64(80), false)
		})
		return v.verdict(), v.evidence().entry("2026-12-23").whole()
	}
	_, day := run(0, 1)
	price := int32(0.9 * day.extra / day.saved)
	for _, every := range []time.Duration{0, 6 * time.Hour, time.Hour, 20 * time.Minute} {
		if reason, d := run(every, price); reason != "NoNetBenefit" || d.extra/d.measured < 0.95*day.extra/day.measured {
			t.Errorf("a restart every %s: %s, %.2f extra pods, without one %.2f", every, reason, d.extra/d.measured, day.extra/day.measured)
		}
	}
}

// A process that begins in a pause knows from the status that there is evidence: the pause is observed, and not replayed. So is the
// minute from the last decision of the process before.
func TestAPauseIsObservedAfterARestart(t *testing.T) {
	noon := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	v := newEvidenceRun(noon, 100)
	v.every(time.Minute, noon.Add(3*time.Minute), func() { v.decide(f64(1200), f64(50), false) })
	v.restart()
	v.every(time.Minute, noon.Add(63*time.Minute), func() { v.skip(false) })
	if d := v.a.Status.CentralForecast.Days; len(d) != 1 || d[0].ObservedSeconds != 120+60*60 || d[0].MeasuredSeconds != 120 {
		t.Errorf("an hour of a pause after a restart: %+v", d)
	}
}

// After midnight the pods go down, the clock goes back over midnight, and the settings change then: only the outage is known to
// the new evidence, as one of the present day. The date that it was seen on has not begun yet.
func TestNoDateIsListedTwiceWhenTheSettingsChangeBeforeMidnightAgain(t *testing.T) {
	midnight := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	v := newEvidenceRun(midnight.Add(-10*time.Minute), 100)
	v.every(time.Minute, midnight.Add(20*time.Minute), func() { v.decide(f64(1200), f64(50), v.now.After(midnight)) })
	v.now = v.now.Add(-40 * time.Minute)
	v.p.Max++
	v.every(time.Minute, midnight.Add(30*time.Minute), func() {
		v.decide(f64(1200), f64(50), false)
		if days := v.evidence().days; !slices.IsSortedFunc(days, func(a, b centralDay) int { return strings.Compare(a.date, b.date) }) ||
			len(days) > 1 && days[0].date == days[1].date {
			t.Fatalf("at %s: %+v", v.now, days)
		}
	})
	if days := v.evidence().days; len(days) != 2 || days[0].outage != 19*60 || days[1].measured != 29*60 || days[1].outage != 0 {
		t.Fatalf("half an hour after midnight: %+v", days)
	}
}

// Codex's probe: 21 hours of yesterday were measured, and the forecast lost. The replay of the same day has a profit, and it
// replaced them. The loss keeps the forecast out today, also after a restart.
func TestAReplayDoesNotHideAnObservedLoss(t *testing.T) {
	now := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)
	const seconds = 21 * 3600
	e := &centralEvidence{basis: "b", days: goodDays(now.AddDate(0, 0, -1), 1000, 2000)}
	e.days = append(e.days, centralDay{date: "2026-12-24", extra: 5000, measured: seconds, forecastPresent: seconds, replicaTime: 2 * seconds, observed: seconds})
	s := &centralEvidence{days: goodDays(now, 1000, 2000)}
	for i := range s.days {
		s.days[i].observed, s.days[i].history = 0, s.days[i].measured
	}
	for range 2 {
		if _, reason, text := e.verdict(now, 120); reason != "NoNetBenefit" || !strings.Contains(text, "yesterday alone did not") {
			t.Fatalf("%s (%s)", reason, text)
		}
		e.takeHistory(s, now)
		e = publishedEvidence(e.status(false, "", ""), now)
	}
}

// The day the evidence begins on is replayed up to the first decision and goes on live. When the replay comes hours later, and
// the recording has gone on, or the operator was restarted before it came, it still ends there, and it is added once.
func TestTheFirstDayIsReplayedUpToTheFirstDecision(t *testing.T) {
	const install = 6*1440 + 727
	h := recordedDemand(historyT0, 8, never, false)
	l := newLiveSteps(h)
	begin := l.at(install)
	date := utcDate(l.now)
	before, _ := between(h, historyT0, begin).replay("b", historyPolicy, historyStartup, 60, 60)
	first := before.entry(date)
	if first.measured != 727*60 || first.saved <= 0 || first.extra <= 0 {
		t.Fatalf("setup: %+v", first)
	}
	alone, late := l.fleets(5), l.fleets(5)
	late.begin, late.until = l.now, l.now
	for i := install; i < len(h.RPS); i++ {
		ts := l.at(i)
		l.step(alone, i)
		l.step(late, i)
		if minutes := (ts - begin) / 60; minutes == 0 || minutes%400 != 0 {
			continue
		}
		again := publishedEvidence(late.status(false, "", ""), l.now)
		if late.begin, late.until = again.begin, again.until; !late.begin.Equal(time.Unix(begin, 0)) || !late.until.Equal(l.now) {
			t.Fatalf("published: from %s until %s at %s", late.begin, late.until, l.now)
		}
		c := between(h, historyT0, ts-120)
		c.begin = late.begin
		replayed, report := c.replay("b", historyPolicy, historyStartup, 60, 60)
		late.takeHistory(replayed, l.now)
		got, want := *late.entry(date), *alone.entry(date)
		want.add(*first)
		if math.Abs(got.saved-want.saved) < 1e-6 && math.Abs(got.shortage-want.shortage) < 1e-6 {
			got.saved, got.shortage = want.saved, want.shortage // they were not added in the same order
		}
		if got != want || got.history != first.measured {
			t.Fatalf("after %d min: %+v, want %+v", (ts-begin)/60, got, want)
		}
		if next := late.entry(utcDate(l.now)); next.date != date && *next != *alone.entry(next.date) {
			t.Fatalf("the day after it is live: %+v", next)
		}
		if n := len(report.Days); report.To.Unix() != ts-120 || report.Days[n-1].Date != utcDate(report.To.Time) || report.Days[n-1].MeasuredSeconds != (ts-120)%86400 {
			t.Fatalf("the report goes on to %d: %+v", ts-120, report.Days[n-1])
		}
	}
}

// The settings change after an outage. The replay fills the days, also one that was out of service for more than 1 %, but there its
// rate is what the pods that were left could serve. Such a day stays marked, also after another change and a restart, and is no
// evidence, however much of it is still measured; what the forecast loses on it still keeps it out the day after.
func TestAnOutageBeforeOtherSettingsIsNoEvidence(t *testing.T) {
	midnight := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		outage int // minutes
		counts bool
	}{{14, true}, {15, false}} {
		v := newEvidenceRun(midnight.Add(-12*time.Hour), 100)
		served := func() { v.decide(f64(1200), f64(50), false) }
		out := func() { v.decide(f64(300), f64(50), true) }
		served()
		v.now = v.now.Add(time.Minute)
		v.every(time.Minute, v.now.Add(time.Duration(tc.outage)*time.Minute), out)
		v.every(time.Minute, midnight, served)
		v.every(time.Minute, midnight.Add(time.Duration(tc.outage+1)*time.Minute), out) // the first at 00:00: today's is as long
		v.p.Max++
		v.restart() // the operator was upgraded with the change
		served()
		history := &centralEvidence{days: goodDays(midnight.AddDate(0, 0, 1), 50, 100), until: v.now.Add(-2 * time.Minute)}
		history.days[2].measured = float64(60 * (tc.outage - 1)) // today's, up to now
		for i := range history.days {
			d := &history.days[i]
			d.observed, d.history = 0, d.measured
		}
		v.evidence().takeHistory(history, v.now)
		v.p.Max++ // tuned once more, and replayed again
		served()
		v.evidence().takeHistory(history, v.now)
		v.publish(&centralOutcome{evidence: v.evidence()})
		for _, date := range []string{"2026-12-24", "2026-12-25"} {
			if d := v.evidence().entry(date); d == nil || d.outage != float64(60*tc.outage) || d.observed != 0 || d.history == 0 || d.measured != d.history {
				t.Fatalf("%d min of outage on %s: %+v", tc.outage, date, d)
			}
		}
		// The rest of today is more than 90 % of it. The forecast is wrong, and each of its pods idle.
		v.every(time.Minute, midnight.AddDate(0, 0, 1), served)
		v.restart()
		served()
		v.now = v.now.Add(time.Minute)
		served()
		today := v.evidence().entry("2026-12-25")
		if today.measured < centralMinMeasured || today.measured <= today.history || today.counts() != tc.counts || today.outage != float64(60*tc.outage) {
			t.Fatalf("%d min of outage: today counts %v: %+v", tc.outage, today.counts(), today)
		}
		w := v.evidence().window(v.now, 100)
		if text := strings.Join(w.shares, ", "); strings.Contains(text, "2026-12-24 100 % (0.2 h of outage while this evidence was not collected)") == tc.counts {
			t.Errorf("%d min of outage: %s", tc.outage, text)
		}
		if w.yesterday.extra < 85000 {
			t.Errorf("the brake knows what the forecast lost today: %+v", w.yesterday)
		}
	}
}

// Whoever tunes the settings with every decision while the pods are out does not hide the outage from the replay.
func TestTuningInAnOutageDoesNotHideIt(t *testing.T) {
	v := newEvidenceRun(time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC), 100)
	v.decide(f64(1200), nil, false)
	for range 15 {
		v.now = v.now.Add(time.Minute)
		v.p.Max++
		v.decide(f64(300), nil, true)
	}
	if d := v.evidence().days; len(d) != 1 || d[0].outage != 900 || !d[0].spoiled() {
		t.Fatalf("%+v", d)
	}
}

// For sixteen minutes the operator sees an outage, and for the second half of them its clock is ahead, on a later date perhaps. When
// it is right again it is believed after an hour, or the settings change before that. All sixteen minutes are known then, and they are
// today's: half of them are no reason to leave the day out of the replay, and all of them are.
func TestAnOutageIsKnownWhateverTheClockSaid(t *testing.T) {
	noon := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for _, ahead := range []time.Duration{3 * time.Hour, 13 * time.Hour, 50 * time.Hour} {
		for _, change := range []bool{false, true} {
			v := newEvidenceRun(noon, 100)
			v.decide(f64(1200), nil, false)
			out := func(minutes int) {
				for range minutes {
					v.now = v.now.Add(time.Minute)
					v.decide(f64(300), nil, true)
				}
			}
			out(8)
			v.now = v.now.Add(ahead)
			out(9) // the first of them comes after hours, on this clock
			v.now = v.now.Add(-ahead)
			if change {
				v.p.Max++
			}
			v.every(time.Minute, noon.Add(3*time.Hour), func() { v.decide(f64(1200), nil, false) })
			if d := v.evidence().days; len(d) != 1 || d[0].date != "2026-12-25" || d[0].outage != 960 || !d[0].spoiled() {
				t.Errorf("ahead by %s, other settings %v: %+v", ahead, change, d)
			}
		}
	}
	// The days before stay as they are, and no day has more than its seconds, however long the clock was wrong.
	before := centralDay{date: "2026-12-24", observed: 86340, measured: 86340, outage: 60}
	e := &centralEvidence{days: []centralDay{before, {date: "2026-12-25", outage: 600}, {date: "2026-12-26", outage: 50000}, {date: "2026-12-27", outage: 50000}}}
	if e.onlyOutages("2026-12-25", noon); !slices.Equal(e.days, []centralDay{before, {date: "2026-12-25", outage: 86400}}) {
		t.Errorf("two later days out of service: %+v", e.days)
	}
}

// Nobody finds out whose outage it was (startAgain), so it must do no harm in any recording: it can only keep the forecast out. Two
// autoscalers get another workload, the same replays of it, and the same days without the forecast. Only the first has seen outages
// before and in between. Whenever its evidence allows the forecast, so does that of the second. The day after an outage does not, and
// on later days what was lost on it counts and what was saved does not.
func TestAnOutageCanOnlyKeepTheForecastOut(t *testing.T) {
	const price = 30
	seen := map[string]int{}
	for seed := int64(1); seed <= 400; seed++ {
		rng := rand.New(rand.NewSource(seed))
		noon := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		recorded := &centralEvidence{} // the new workload: some days pay, some cost much
		for i := -7; i < 20; i++ {
			saved, net := float64(rng.Intn(300)), []float64{-9000, -300, 500, 2000, 6000}[rng.Intn(5)]
			recorded.days = append(recorded.days, centralDay{date: utcDate(noon.AddDate(0, 0, i)), saved: saved, extra: price*saved - net,
				measured: 86340, forecastPresent: 86340, replicaTime: 2e6, history: 86340})
		}
		runs := [2]*evidenceRun{newEvidenceRun(noon, price), newEvidenceRun(noon, price)}
		for day := 0; day < 18; day++ {
			away, minutes, restart := day < 5 || rng.Intn(4) == 0, []int{0, 0, 14, 15, 40}[rng.Intn(5)], rng.Intn(4) == 0
			var allowed [2]bool
			for i, v := range runs {
				if v.now = noon.AddDate(0, 0, day); away { // no lead yet, or no forecast: only the outage is seen
					for m := 0; m <= minutes; m++ {
						if day < 5 {
							v.skip(i == 0)
						} else {
							v.idle(i == 0)
						}
						v.now = v.now.Add(time.Minute)
					}
					continue
				}
				v.target, v.query = "api", "rate"
				v.decide(f64(1200), f64(50), false)
				past := &centralEvidence{without: newShadowFleet(v.now, 2), with: newShadowFleet(v.now, 2), until: v.now.Add(-2 * time.Minute)}
				for _, d := range recorded.days {
					if d.date < utcDate(v.now) {
						past.days = append(past.days, d)
					}
				}
				v.evidence().takeHistory(past, v.now)
				if v.publish(&centralOutcome{evidence: v.evidence()}); restart {
					v.restart()
					v.r.evidenceOf("shop/web", v.a)
				}
				allowed[i] = v.verdict() == "NetBenefit"
			}
			if away {
				continue
			}
			if allowed[0] && !allowed[1] {
				t.Fatalf("seed %d, day %d: only the outages allow the forecast: %+v, without them %+v", seed, day, runs[0].evidence().days, runs[1].evidence().days)
			}
			e := runs[0].evidence()
			last := e.entry(utcDate(noon.AddDate(0, 0, day-1)))
			others := &centralEvidence{days: slices.DeleteFunc(slices.Clone(e.days), centralDay.spoiled)}
			switch _, reason, _ := others.verdict(runs[0].now, price); {
			case last != nil && last.spoiled():
				if allowed[0] {
					t.Fatalf("seed %d, day %d: nobody knows whether the forecast lost yesterday: %+v", seed, day, e.days)
				}
				seen["the day after"]++
			case allowed[1] && !allowed[0]:
				seen["what it saved does not count"]++
			case reason == "NetBenefit" && !allowed[0]:
				seen["what it lost counts"]++
			case allowed[0]:
				seen["allowed"]++
			}
		}
	}
	for _, what := range []string{"the day after", "what it saved does not count", "what it lost counts", "allowed"} {
		if seen[what] < 50 {
			t.Errorf("setup: %s: %v", what, seen)
		}
	}
}

// slowEvidence is the evidence as the rules state it: every second of wall time is looked at on its own, and a virtual pod is
// the time at which it is ready.
type slowEvidence struct {
	of       string             // what it is about ("": there was no lead yet)
	days     map[int64]*slowDay // by the number of the day since 1970
	reached  int64              // the end of the last second that is in them
	begin    int64              // the first decision
	previous int64              // the decision before, after a restart the end of what was published; 0: none
	behind   int64              // the seconds for which the clock has been more than an hour behind reached
	idle     bool               // that was a reconcile without a decision
	compared bool               // it took part in the comparison
	forecast bool               // it had a forecast
	pods     [2][]int64
	state    [2]scaleState

	corrected int // how often a clock was corrected on days with an outage
	braked    int // how often only a yesterday that nobody can judge kept the forecast out
	hidden    int // how often only the loss of a day with an outage did
}

type slowDay struct {
	centralDay
	spoiled bool
}

func (s *slowEvidence) day(n int64) *slowDay {
	if s.days[n] == nil {
		s.days[n] = &slowDay{}
	}
	return s.days[n]
}

func (s *slowEvidence) startFleets(now time.Time, counts [2]int) {
	for i, n := range counts {
		s.pods[i], s.state[i] = make([]int64, n), scaleState{lastScaleUp: now, lastScaleDown: now}
	}
}

// pass accounts for the time since the previous decision. When it ended or began with a reconcile without a decision (idle),
// only an outage is known of it.
func (s *slowEvidence) pass(now time.Time, rpm *float64, outage, idle bool) {
	t, today := now.Unix(), now.Unix()/86400
	if t < s.previous {
		s.startFleets(now, [2]int{len(s.pods[0]), len(s.pods[1])})
	}
	if since := t - s.previous; s.reached-t <= 3600 || since < 0 || since > 3600 {
		s.behind = 0
	} else {
		s.behind += since
	}
	if s.behind >= 3600 {
		if s.onlyOutages(today, today) {
			s.corrected++
		}
		s.reached, s.begin, s.behind = t, t, 0
	}
	decided := !idle && !s.idle
	if from := s.previous; from > 0 && t-from <= 150 && (decided || outage) {
		for sec := from; sec < t; sec++ {
			if sec/86400 != today || sec < s.reached {
				continue
			}
			d := s.day(today)
			if decided && !d.spoiled {
				d.observed++
			}
			if outage {
				d.outage++
				d.spoiled = d.spoiled || d.observed == 0 && d.outage > 864
			}
			if rpm == nil || outage || !s.compared {
				continue
			}
			var short [2]float64
			for i, pods := range s.pods {
				need := *rpm / 600
				for _, ready := range pods {
					if ready <= sec {
						need--
					}
				}
				short[i] = max(need, 0)
			}
			d.measured++
			d.saved += short[0] - short[1]
			d.extra += float64(len(s.pods[1]) - len(s.pods[0]))
			d.replicaTime += float64(len(s.pods[0]))
			if s.forecast {
				d.forecastPresent++
			}
		}
		if s.reached < t && from < t {
			s.reached = t
		}
	}
	s.previous, s.idle, s.compared, s.forecast = t, idle, false, false
	for len(s.days) > 8 {
		delete(s.days, slices.Min(slices.Collect(maps.Keys(s.days))))
	}
}

func (s *slowEvidence) decide(v *evidenceRun, rpm, central *float64, outage bool) {
	s.pass(v.now, rpm, outage, false)
	if outage {
		rpm = nil
	}
	if len(s.pods[0]) == 0 { // none in this process yet
		s.startFleets(v.now, [2]int{int(v.current), int(v.current)})
	}
	for i, forecast := range []*float64{nil, central} {
		n := int(v.r.policyStep(&s.state[i], v.p, int32(len(s.pods[i])), rpm, forecast).Applied)
		for len(s.pods[i]) < n {
			s.pods[i] = append(s.pods[i], v.now.Unix()+int64(v.startup))
		}
		slices.Sort(s.pods[i]) // the last to be ready go first
		s.pods[i] = s.pods[i][:n]
	}
	s.compared, s.forecast = true, central != nil
}

// restart keeps the published numbers. The first decision after it, at now, looks back on the time that they reach to, and
// compares nothing.
func (s *slowEvidence) restart(now time.Time) {
	for _, d := range s.days {
		d.saved = math.Floor(d.saved)
	}
	s.previous, s.behind, s.idle, s.compared = s.reached, 0, false, false
	s.startFleets(now, [2]int{len(s.pods[0]), len(s.pods[1])})
}

// change is evidence about something else, be it another target or query: only the outages are still known.
func (s *slowEvidence) change(now time.Time, of string) {
	t := now.Unix()
	*s = slowEvidence{of: of, days: s.days, reached: t, begin: t, corrected: s.corrected, braked: s.braked, hidden: s.hidden}
	s.onlyOutages(0, t/86400)
}

// onlyOutages forgets the days from a first one on, but not how long they were out of service. What a later day than today knows of
// that is moved to today. It says whether that was anything.
func (s *slowEvidence) onlyOutages(first, today int64) (any bool) {
	old := s.days
	s.days = map[int64]*slowDay{}
	for n, d := range old {
		if n < first {
			s.days[n] = d
		} else if d.outage > 0 {
			any = true
			s.day(min(n, today)).outage += d.outage
		}
	}
	for n, d := range s.days {
		if n >= first {
			d.spoiled = d.outage > 864
		}
	}
	return any
}

func (s *slowEvidence) replayed(now time.Time, day int64, r centralDay, until int64) {
	d := s.day(day)                                    // r is never empty, so what is new here is filled
	live := d.observed > 0 || d.measured-d.history > 0 // an outage from before hides the first, not the second
	switch {
	case !live && r.measured > d.measured:
		r.outage = d.outage
		d.centralDay = r
		end := (day + 1) * 86400 // it is over: nothing is added to it any more
		if day == now.Unix()/86400 {
			s.startFleets(now, [2]int{3, 3})
			end = until
		}
		s.reached = max(s.reached, end)
	case live && d.history == 0 && s.begin > 0 && day == s.begin/86400:
		d.saved, d.extra, d.measured, d.forecastPresent = d.saved+r.saved, d.extra+r.extra, d.measured+r.measured, d.forecastPresent+r.forecastPresent
		d.replicaTime, d.history = d.replicaTime+r.replicaTime, r.history
	}
}

func (s *slowEvidence) verdict(now time.Time, cost float64) string {
	var yesterday centralDay
	var week, hidden float64 // what the evidence saved at this price, less what it cost, and what was lost behind an outage
	counted, today, known := 0, now.Unix()/86400, false
	for n := today - 7; n < today; n++ {
		d := s.days[n]
		if d == nil {
			continue
		}
		whole := centralDay{saved: math.Floor(d.saved), extra: d.extra, replicaTime: d.replicaTime}
		if n == today-1 {
			yesterday, known = whole, d.measured >= 77760 && !d.spoiled
		}
		if d.spoiled {
			hidden += max(whole.extra-cost*whole.saved, 0)
		} else if d.measured >= 77760 && d.forecastPresent >= d.measured/2 {
			counted++
			week += cost*whole.saved - whole.extra
		}
	}
	switch {
	case counted < 3:
		return "EvidenceCollecting"
	case yesterday.extra-cost*yesterday.saved > yesterday.replicaTime/100 || week <= 0:
		return "NoNetBenefit"
	case week <= hidden:
		s.hidden++
		return "NoNetBenefit"
	case !known:
		s.braked++
		return "EvidenceCollecting"
	}
	return "NetBenefit"
}

// The days are UTC days wherever the operator runs, also in the week in which summer time ends there: the present day and the week
// before it, and never more, or the API server refuses the status.
func TestTheDaysAreListedByUTCDate(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	v := newEvidenceRun(start.In(ny), 100)
	v.every(2*time.Minute, start.AddDate(0, 0, 20), func() {
		v.decide(f64(1200), f64(50), false)
		days := v.evidence().days
		for i, d := range days {
			// A day is listed from its second minute on.
			if want := utcDate(v.now.UTC().Add(-time.Minute).AddDate(0, 0, i+1-len(days))); d.date != want || len(days) > 8 {
				t.Fatalf("at %s: day %d of %d is %s, want %s", v.now, i, len(days), d.date, want)
			}
		}
	})
}

// The evidence of an operator that is away, restarted and reconfigured, on a clock that is wrong at times, for a target that is
// paused and breaks down, against the rules applied second by second. The autoscaler gets other settings, another target or another
// query, or both, at once or after an invalid query. The rates are eighths of what a pod serves, so the sums of both are exact.
func TestTheEvidenceKeepsTheRules(t *testing.T) {
	seen := map[string]int{}
	for seed := int64(1); seed <= 24; seed++ {
		rng := rand.New(rand.NewSource(seed))
		chance := func(perDay float64) bool { return rng.Float64() < perDay/1440 }
		minutes := func(from, to int) time.Duration { return time.Duration(from+rng.Intn(to-from+1)) * time.Minute }
		wild := float64(seed%4) * 4 // how often something happens
		v := newEvidenceRun(time.Date(2026, 12, 20, rng.Intn(24), rng.Intn(60), rng.Intn(60), 0, time.UTC), []int32{8, 20, 60}[seed%3])
		v.startup, v.p.DemandMemorySeconds = []int32{0, 90, 300}[rng.Intn(3)], []int32{0, 600}[rng.Intn(2)]
		step := time.Duration(1+seed%6/5) * time.Minute
		s := &slowEvidence{days: map[int64]*slowDay{}, reached: v.now.Unix(), begin: v.now.Unix()}
		demand := func(at time.Time) float64 { // rpm
			phase := 2 * math.Pi * float64(at.Unix()%86400) / 86400
			need := 3 + 2*math.Sin(phase)
			if at.Unix()%10800 < 1500 {
				need *= 1.9
			}
			return math.Round(8*need) * 75
		}
		var paused, broken, wrong, mistyped time.Time
		var jump time.Duration               // the clock is ahead by so much
		jumped := 0                          // for so many decisions more
		due := false                         // a replay is due, for new evidence or after days away
		restarted := false                   // since the last decision, and in time
		paused = v.now.Add(minutes(-30, 90)) // or it has no lead yet
		if wild > 0 && rng.Intn(2) == 0 {
			broken = v.now.Add(minutes(5, 60))
		}
		for i, end := 0, v.now.AddDate(0, 0, 10); i < 10*720 && v.now.Before(end); i++ {
			replayed := false
			rate, forecast := f64(demand(v.now)+75*float64(rng.Intn(3))), f64(0)
			for ahead := time.Duration(0); ahead <= 10*time.Minute; ahead += time.Minute {
				*forecast = max(*forecast, demand(v.now.Add(ahead))/60)
			}
			switch {
			case chance(wild / 4):
				broken = v.now.Add(minutes(5, 60))
			case chance(wild / 4):
				paused = v.now.Add(minutes(1, 90))
			case chance(wild / 7):
				wrong = v.now.Add(minutes(600, 1440))
			case chance(wild / 6):
				mistyped = v.now.Add(minutes(1, 90))
			}
			outage, corrected := v.now.Before(broken), s.idle && !v.now.Before(mistyped)
			if change := rng.Intn(4); chance(wild/8) || corrected && change > 0 {
				if change == 0 {
					v.p.Max++
				}
				if change&1 > 0 {
					v.target = map[string]string{"web": "api", "api": "web"}[v.target]
				}
				if change&2 > 0 {
					v.query = map[string]string{"up": "rate", "rate": "up"}[v.query]
				}
				seen[[]string{"other settings", "another target", "another query", "another target and query"}[change]]++
				if corrected {
					seen["a change after an invalid query"]++
				}
			}
			if v.now.Before(wrong) {
				*forecast *= 3 // up to the cap, and for nothing
			}
			if chance(20) {
				rate = nil
			}
			if chance(30) {
				forecast = nil
			}
			if v.now.Before(mistyped) {
				v.idle(outage)
				s.pass(v.now, nil, outage, true)
				if outage {
					seen["an outage behind an invalid query"]++
				}
			} else if v.now.Before(paused) {
				v.skip(outage)
				s.pass(v.now, nil, outage, false)
				if s.of == "" && outage {
					seen["an outage before the first lead"]++
				}
			} else {
				if of := fmt.Sprint(v.target, v.query, v.p.Max); s.of != of {
					s.pass(v.now, nil, outage, false)
					s.change(v.now, of)
					due = true
				}
				v.decide(rate, forecast, outage)
				s.decide(v, rate, forecast, outage)
				if (chance(wild) || due && wild > 0 && rng.Intn(3) > 0) && s.reached <= v.now.Unix() {
					day, until := v.now.Unix()/86400, v.now.Add(-minutes(0, 15)).Unix() // the settlement
					r := &centralEvidence{without: newShadowFleet(v.now, 3), with: newShadowFleet(v.now, 3), until: time.Unix(until, 0)}
					for n := day - 7; n <= until/86400; n++ {
						limit := int64(86340)
						if n == s.begin/86400 {
							limit = s.begin % 86400
						}
						if n == until/86400 {
							limit = min(limit, until%86400)
						}
						if limit == 0 || rng.Intn(6) == 0 {
							continue
						}
						m := float64(limit - rng.Int63n(limit/8+1))
						d := centralDay{date: utcDate(time.Unix(n*86400, 0)), saved: float64(rng.Intn(20000)) / 8, extra: float64(rng.Intn(20000)),
							measured: m, forecastPresent: m, replicaTime: 3 * m, history: m}
						r.days = append(r.days, d)
						s.replayed(v.now, n, d, until)
					}
					v.evidence().takeHistory(r, v.now)
					maps.DeleteFunc(s.days, func(n int64, _ *slowDay) bool { return n < day-7 })
					replayed = true
					seen["replay"]++
					if until/86400 < day {
						seen["a replay that ends yesterday"]++
					}
				}
				due = false
			}

			if restarted && outage {
				seen["a short restart in an outage"]++
			}
			restarted = false
			reason := v.verdict()
			if want := s.verdict(v.now, float64(v.a.Spec.Behavior.CentralForecast.ShortageCost)); reason != want {
				t.Fatalf("seed %d at %s: %s, by the rules %s", seed, v.now, reason, want)
			}
			seen[reason]++
			listed := 0
			for n, want := range s.days {
				want.date = utcDate(time.Unix(n*86400, 0))
				if want.centralDay == (centralDay{date: want.date}) {
					continue // nothing is known of it
				}
				listed++
				got := v.evidence().entry(want.date)
				if got != nil {
					want.shortage = got.shortage // the report's, and not published
				}
				if got == nil || *got != want.centralDay || got.spoiled() != want.spoiled || got.observed > 86400 || got.measured > 86400 {
					t.Fatalf("seed %d at %s:\n%+v, by the rules\n%+v", seed, v.now, got, want)
				}
				if want.spoiled {
					seen["spoiled"]++
				}
			}
			if days := v.evidence().days; len(days) != listed || !slices.IsSortedFunc(days, func(a, b centralDay) int { return strings.Compare(a.date, b.date) }) {
				t.Fatalf("seed %d at %s: %d days are listed, by the rules %d: %+v", seed, v.now, len(days), listed, days)
			}

			// The next decision is due at the next multiple of the interval, by the clock as it is now.
			next := v.now.Truncate(step).Add(step + v2ScheduleOffset)
			switch {
			case jumped > 0:
				if jumped--; jumped == 0 {
					next, broken = next.Add(-jump), broken.Add(-jump)
				}
			case outage && chance(6*wild):
				jump, jumped = minutes(100, 3000), 1+rng.Intn(20)
				next, broken = next.Add(jump), broken.Add(jump)
			case replayed && rng.Intn(3) == 0:
				next = next.Add(-minutes(1, 62))
				if utcDate(next) != utcDate(v.now) {
					seen["back into a replayed day"]++
				}
			case chance(wild / 4):
				next = next.Truncate(24*time.Hour).AddDate(0, 0, 2).Add(minutes(0, 20))
				due = true
				seen["away until after midnight"]++
			case chance(wild / 3):
				next = next.Add(minutes(2, 200))
				seen["away"]++
			case chance(wild / 15):
				next = next.Add(minutes(1440, 3000))
				due = true
				seen["away for days"]++
			case chance(wild / 3):
				next = next.Add(-minutes(1, 62))
				seen["back"]++
			case chance(wild / 12):
				next = next.Add(-minutes(61, 3000))
				seen["far back"]++
			case chance(wild / 6):
				next = next.Add(minutes(1, 3000))
				seen["ahead"]++
			}
			if chance(wild) {
				if s.idle {
					seen["a restart with an invalid query"]++
				}
				v.publish(&centralOutcome{evidence: v.evidence()})
				v.restart()
				s.restart(next)
				restarted = next.Unix() > s.reached && next.Unix()-s.reached <= 150
				if _, again, _ := publishedEvidence(v.a.Status.CentralForecast, v.now).verdict(v.now, v.a.Spec.Behavior.CentralForecast.ShortageCost); again != reason {
					t.Fatalf("seed %d at %s: %s, after a restart %s", seed, v.now, reason, again)
				}
				seen["restart"]++
			}
			v.now = next
		}
		seen["a corrected clock and an outage"] += s.corrected
		seen["a yesterday that nobody can judge"] += s.braked
		seen["a loss behind an outage"] += s.hidden
	}
	for _, what := range []string{"NetBenefit", "NoNetBenefit", "EvidenceCollecting", "restart", "away", "away for days", "back", "far back", "ahead", "replay", "spoiled",
		"other settings", "another target", "another query", "another target and query", "a change after an invalid query", "a restart with an invalid query",
		"an outage behind an invalid query", "an outage before the first lead", "a short restart in an outage", "a corrected clock and an outage",
		"a yesterday that nobody can judge", "a loss behind an outage", "away until after midnight", "a replay that ends yesterday", "back into a replayed day"} {
		if seen[what] < 5 {
			t.Errorf("setup: %s happened %d times: %v", what, seen[what], seen)
		}
	}
}
