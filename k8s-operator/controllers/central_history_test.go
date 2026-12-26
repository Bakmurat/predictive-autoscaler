package controllers

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

var historyPolicy = policyParams{Min: 1, Max: 40, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 2,
	MaxExtraPercent: 50, DemandMemorySeconds: 600}

const (
	historyStartup = 90 * time.Second
	historyLead    = 360
	never          = 1000
)

// recordedDemand is what the service answers for days UTC days recorded from t0 on, every 60 s: a daily wave with bursts
// at fixed times, which yesterday foresees, until day turn, when the pattern starts to move from day to day.
func recordedDemand(t0 int64, days, turn int, gaps bool) *centralHistory {
	rng := rand.New(rand.NewSource(7))
	h := &centralHistory{Start: t0, Interval: 60, LeadSeconds: historyLead, RPS: make([]*float64, days*1440)}
	for i := range h.RPS {
		day, minute := i/1440, i%1440
		phase, burst := float64(minute)/1440, 1.0
		if day >= turn {
			phase += float64(day) * 0.37
		} else if minute%180 < 25 {
			burst = 2.2
		}
		v := 60 * (1.15 + math.Sin(2*math.Pi*phase)) * math.Exp(rng.NormFloat64()*0.05) * burst
		if !gaps || rng.Float64() >= 0.01 {
			h.RPS[i] = &v
		}
	}
	h.Base = naiveBase(h, 120)
	return h
}

// naiveBase is the seasonal-naive window peak at every origin of h as the service defines it: the maximum one day before
// the window, none when one of its samples is missing (the service bridges a gap of five minutes) or the newest settled
// sample is too old.
func naiveBase(h *centralHistory, settlement int64) []*float64 {
	dt, base := h.Interval, make([]*float64, len(h.RPS))
	at := func(i int64) *float64 {
		if i < 0 {
			return nil
		}
		return h.RPS[i]
	}
	for i := range h.RPS {
		n, peak, ok := int64(i), 0.0, false
		for age := settlement / dt; age < settlement/dt+2; age++ {
			ok = ok || at(n-age) != nil
		}
		for k := int64(1); ok && k <= h.LeadSeconds/dt; k++ {
			v := at(n + k - 86400/dt)
			if ok = v != nil; ok {
				peak = math.Max(peak, *v)
			}
		}
		if ok {
			base[i] = &peak
		}
	}
	return base
}

func between(h *centralHistory, from, to int64) *centralHistory {
	c, a, b := *h, (from-h.Start)/h.Interval, (to-h.Start)/h.Interval+1
	c.Start, c.RPS, c.Base = from, h.RPS[a:b], h.Base[a:b]
	return &c
}

// liveSteps feeds point i of h to e as a decision at its origin (Reconcile starts one second later).
type liveSteps struct {
	h   *centralHistory
	now time.Time
	r   *PredictiveAutoscalerReconciler
}

func newLiveSteps(h *centralHistory) *liveSteps {
	l := &liveSteps{h: h}
	l.r = &PredictiveAutoscalerReconciler{Clock: func() time.Time { return l.now }}
	return l
}

func (l *liveSteps) at(i int) int64 {
	ts := l.h.Start + int64(i)*l.h.Interval
	l.now = time.Unix(ts, 0).UTC()
	return ts
}

func (l *liveSteps) fleets(count int32) *centralEvidence {
	return &centralEvidence{without: newShadowFleet(l.now, count), with: newShadowFleet(l.now, count)}
}

func (l *liveSteps) step(e *centralEvidence, i int) {
	var rpm *float64
	if l.h.RPS[i] != nil {
		rpm = f64(*l.h.RPS[i] * 60)
	}
	e.step(l.r, historyPolicy, historyStartup, rpm, l.h.Base[i])
}

var historyT0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Unix()

// historyRecipe is the model of testdata/central-history.json, and of the stubs that answer for the service.
const historyRecipe = "seasonal-naive/daily/v2"

// An operator installed on day 7 that replays the recorded days holds the evidence of one that had run all along, whatever
// the counts they started at, and gives its verdict at every later decision: at any hour, with gaps, and when the forecast
// turns bad after the install.
func TestReplayEqualsLiveEvidence(t *testing.T) {
	type run struct {
		period, hour int64
		turn         int
		gaps         bool
	}
	runs := []run{{120, 12, never, true}, {120, 12, 8, true}}
	for _, hour := range []int64{0, 1, 5, 12, 23} {
		runs = append(runs, run{60, hour, never, false}, run{60, hour, never, true}, run{60, hour, 8, false}, run{60, hour, 8, true})
	}
	for _, c := range runs {
		h := recordedDemand(historyT0, 14, c.turn, c.gaps)
		install := historyT0 + 7*86400 + c.hour*3600 + 600
		l := newLiveSteps(h)
		l.at(0)
		live := l.fleets(5)
		var seeded *centralEvidence
		on, off := 0, 0
		for i := range h.RPS {
			ts := l.at(i)
			if ts%c.period != 0 {
				continue
			}
			l.step(live, i)
			switch {
			case ts < install:
				continue
			case ts == install:
				seeded = l.fleets(1)
				l.step(seeded, i)
				replayed, _ := between(h, historyT0, ts-120).replay("b", historyPolicy, historyStartup, c.period, 60)
				seeded.takeHistory(replayed, l.now)
				if len(seeded.days) != 7 { // the first recorded day only warms the fleets up
					t.Fatalf("%+v: %d days", c, len(seeded.days))
				}
				for _, s := range seeded.days[:6] {
					if d := live.entry(s.date); d == nil || s.measured != d.measured || math.Abs(s.saved-d.saved) > 1e-6 || math.Abs(s.extra-d.extra) > 1e-6 {
						t.Errorf("%+v: replayed day %+v, live %+v", c, s, d)
					}
				}
			default:
				l.step(seeded, i)
			}
			use, reason, _ := live.verdict(l.now, 60)
			if got, why, _ := seeded.verdict(l.now, 60); got != use || why != reason {
				t.Fatalf("%+v: at %s replayed %v %s, live %v %s", c, l.now, got, why, use, reason)
			}
			if use {
				on++
			} else {
				off++
			}
		}
		if on == 0 || (off > 0) != (c.turn != never) {
			t.Errorf("%+v does not exercise the verdict: on %d off %d", c, on, off)
		}
	}
}

// Codex's probe: a pulse of one minute at half past every hour, and one decision every 120 s on the 60 s grid. In even minutes it
// is seen, and the forecast pays; in odd ones it is not, and the forecast only costs. An operator that starts in an odd minute
// goes over to the even ones with its second decision, so it sees what the replay sees, and both say the same.
func TestLiveAndReplayDecideInTheSameMinutes(t *testing.T) {
	h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead}
	for i := 0; i < 10*1440; i++ {
		h.RPS = append(h.RPS, f64(map[bool]float64{false: 15, true: 80}[i%60 == 30]))
	}
	h.Base = naiveBase(h, 120)
	replayed, _ := h.replay("b", historyPolicy, historyStartup, 120, 60)
	a, sixty := &autoscalerv1alpha1.PredictiveAutoscaler{}, int32(60)
	a.Spec.Prediction.Engine, a.Spec.Prediction.SampleIntervalSeconds = autoscalerv1alpha1.EngineStatistical, &sixty
	for minute := int64(0); minute < 4; minute++ {
		l := newLiveSteps(h)
		l.now = time.Unix(historyT0+60*minute+10, 0).UTC()
		live := l.fleets(1)
		for i := minute; i < int64(len(h.RPS)); i = (l.now.Unix() - historyT0) / 60 {
			l.step(live, int(i))
			origin, c, _ := v2ScheduleOf(a, 120*time.Second, l.now) // the next decision as Reconcile plans it
			l.now = l.now.Add(v2Wait(l.now, origin+c))
		}
		end := time.Unix(historyT0+10*86400+300, 0)
		_, want, text := replayed.verdict(end, 60)
		if _, reason, detail := live.verdict(end, 60); reason != want || want != "NetBenefit" {
			t.Errorf("begun in minute %d: %s (%s), replayed %s (%s)", minute, reason, detail, want, text)
		}
	}
}

// testdata/central-history.json is an answer of the real service, written and checked by
// ml-engine/tests/test_statistical_service.py. The operator accepts it for the request it was made for, its forecasts are
// the ones defined above wherever the day before was recorded whole, and its replay is what the same points give decision
// by decision.
func TestReplayOfTheServicesAnswer(t *testing.T) {
	raw, err := os.ReadFile("testdata/central-history.json")
	if err != nil {
		t.Fatal(err)
	}
	b := historyBinding(t)
	h, err := decodeCentralHistory(raw, b, historyRecipe)
	if err != nil {
		t.Fatal(err)
	}
	defined := 0
	for i, want := range naiveBase(h, 120) {
		if want != nil {
			defined++
			if got := h.Base[i]; got == nil || *got != *want {
				t.Fatalf("point %d: the service's forecast is not yesterday's window peak", i)
			}
		}
	}
	if defined < 3000 {
		t.Fatalf("only %d forecasts to compare", defined)
	}
	e, report := h.replay("b", historyPolicy, historyStartup, 120, 60)
	l := newLiveSteps(h)
	l.at(0)
	live := l.fleets(3)
	for i := range h.RPS {
		l.at(i)
		l.step(live, i)
	}
	if len(e.days) != 7 || len(live.days) != 8 {
		t.Fatalf("days: replayed %+v, live %+v", e.days, live.days)
	}
	for _, r := range e.days[1:] { // the recording begins at noon: half of the first replayed day still warms the fleets up
		d := live.entry(r.date)
		if d == nil || r.measured != d.measured || r.forecastPresent != d.forecastPresent || r.history != r.measured ||
			math.Abs(r.saved-d.saved) > 1e-6 || math.Abs(r.extra-d.extra) > 1e-6 || d.saved <= 0 || d.extra <= 0 {
			t.Errorf("day %s: replayed %+v, live %+v", r.date, r, d)
		}
	}
	if want := "2 judged days up to 2026-11-18: the forecast would have been allowed on 2; shortage 235 -> 171 replica-minutes, " +
		"replica-time +2.8 %; used on every judged day it would have paid from a shortageCost of 11 on"; report.Summary != want {
		t.Errorf("summary:\n%s\nwant\n%s", report.Summary, want)
	}
	// These figures were also computed with ml-engine/forecasting/policy_sim.py (replay and _Pods), second by second.
	want := autoscalerv1alpha1.CentralForecastHistoryDay{Date: "2026-11-17", Reason: "NetBenefit", MeasuredSeconds: 86040,
		ForecastUsedSeconds: 84240, ShortageSeconds: 7104, ShortageWithForecastSeconds: 5214, ReplicaSeconds: 738120, ReplicaWithForecastSeconds: 759720}
	if len(report.Days) != 7 || report.Days[4] != want {
		t.Errorf("report days: %+v\nwant the fifth to be %+v", report.Days, want)
	}
}

func historyBinding(t *testing.T) v2Binding {
	t.Helper()
	var spec autoscalerv1alpha1.PredictiveAutoscalerSpec
	if err := json.Unmarshal([]byte(`{"prediction": {"horizonMinutes": 60, "sampleIntervalSeconds": 120, "updateIntervalSeconds": 120,
		"historyDays": 7, "families": ["seasonalNaive"]}}`), &spec); err != nil {
		t.Fatal(err)
	}
	s, err := resolveV2Settings(spec)
	if err != nil {
		t.Fatal(err)
	}
	return v2Binding{AutoscalerUID: "pa-uid", Generation: 3, TargetUID: "dep-uid",
		QuerySHA: "8a17d5bc4491e59ff96d0837ecda9a5cb9da4327a85d171eb2a31e1ed0f5eb8e", Settings: s, SettingsSHA: s.fingerprint(),
		Lead: autoscalerv1alpha1.PredictionLead{Seconds: 600}, Origin: time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC).Unix()}
}

// Each day of the report is judged and replayed from what was recorded on it and before: it is final with its last minute.
func TestReportHasNoHindsight(t *testing.T) {
	h := recordedDemand(historyT0, 12, 7, true)
	_, whole := h.replay("b", historyPolicy, historyStartup, 60, 60)
	for days := 6; days < 12; days++ {
		_, cut := between(h, historyT0, historyT0+int64(days)*86400-60).replay("b", historyPolicy, historyStartup, 60, 60)
		if !reflect.DeepEqual(cut.Days, whole.Days[:len(cut.Days)]) || len(cut.Days) != days-1 {
			t.Fatalf("the first %d days read later samples:\n%+v\n%+v", days, cut.Days, whole.Days)
		}
	}
	reasons, before := map[string]int{}, false // pods the forecast started before midnight are still there after it
	for _, d := range whole.Days {
		reasons[d.Reason]++
		allowed := d.Reason == "NetBenefit"
		if allowed != (d.ForecastUsedSeconds > 0) || (!allowed && !before &&
			(d.ShortageWithForecastSeconds != d.ShortageSeconds || d.ReplicaWithForecastSeconds != d.ReplicaSeconds)) {
			t.Errorf("a day on which the forecast was not allowed is reactive: %+v", d)
		}
		before = allowed
	}
	if reasons["EvidenceCollecting"] != 3 || reasons["NetBenefit"] < 4 || reasons["NoNetBenefit"] < 1 {
		t.Errorf("reasons: %v", reasons)
	}
}

// The first recorded day has no day before it, so its forecast is missing for want of a recording and not because the
// service had none: it is no evidence. Four complete days before today are.
func TestTheFirstRecordedDayIsNoEvidence(t *testing.T) {
	const today = 14
	h := recordedDemand(historyT0, today+1, never, false)
	for _, tc := range []struct {
		before int64 // recorded seconds before today
		reason string
		days   int // evidence, today included
	}{
		{4 * 86400, "NetBenefit", 4},
		{4*86400 - 7200, "NetBenefit", 4},          // two hours of the first evidence day are not compared
		{4*86400 - 9000, "EvidenceCollecting", 4},  // more than a tenth of it
		{3*86400 + 43200, "EvidenceCollecting", 4}, // half of it
		{3 * 86400, "EvidenceCollecting", 3},
		{43200, "EvidenceCollecting", 0},
		{0, "EvidenceCollecting", 0},
	} {
		from := historyT0 + today*86400 - tc.before
		c := between(h, historyT0, historyT0+today*86400+36000)
		c.RPS = append([]*float64(nil), c.RPS...)
		for i := int64(0); i < (from-historyT0)/60; i++ {
			c.RPS[i] = nil
		}
		c.Base = naiveBase(c, 120)
		e, report := c.replay("b", historyPolicy, historyStartup, 60, 60)
		if _, reason, _ := e.verdict(time.Unix(historyT0+today*86400+36001, 0), 60); reason != tc.reason || len(e.days) != tc.days {
			t.Errorf("%d s recorded before today: %s, days %+v", tc.before, reason, e.days)
		}
		if report.From.Unix() != from || report.To.Unix() != historyT0+today*86400+36000 {
			t.Errorf("%d s recorded before today: the report is from %s to %s", tc.before, report.From, report.To)
		}
	}
}

// Live a new workload's first day counts as little as in a replay: it was measured, but there was nothing to forecast from.
// Whichever way the days came, the first four complete ones are needed, and both give the same verdict on every day.
func TestANewWorkloadNeedsFourDaysLiveAndReplayed(t *testing.T) {
	h := recordedDemand(historyT0, 7, never, false)
	l := newLiveSteps(h)
	l.at(0)
	live := l.fleets(1)
	for i := range h.RPS {
		ts := l.at(i)
		l.step(live, i)
		if i%1440 != 10 {
			continue
		}
		replayed, _ := between(h, historyT0, ts-120).replay("b", historyPolicy, historyStartup, 60, 60)
		want := map[bool]string{true: "EvidenceCollecting", false: "NetBenefit"}[i/1440 < 4]
		_, reason, detail := live.verdict(l.now, 60)
		if _, again, text := replayed.verdict(l.now, 60); reason != want || again != want {
			t.Errorf("after %d complete days: live %s (%s), replayed %s (%s), want %s", i/1440, reason, detail, again, text, want)
		}
	}
}

func TestHistorySummary(t *testing.T) {
	h := recordedDemand(historyT0, 14, never, false)
	summary := func(days, cost int32) string {
		_, r := between(h, historyT0, historyT0+int64(days)*86400).replay("b", historyPolicy, historyStartup, 60, cost)
		return r.Summary
	}
	const needs = ", and a day is judged from 5 on: one to look back on, 3 as evidence, each with a forecast for at least half of it, and the day itself"
	if got, want := summary(4, 60), "too little recorded traffic: 4 complete UTC days with data in the last 4 days"+needs; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
	// Complete days without forecasts (a store with many short gaps) are no evidence, and the sentence does not call them enough.
	gaps := between(h, historyT0, historyT0+8*86400)
	gaps.Base = make([]*float64, len(gaps.RPS))
	_, r := gaps.replay("b", historyPolicy, historyStartup, 60, 60)
	if want := "too little recorded traffic: 8 complete UTC days with data in the last 8 days" + needs; r.Summary != want {
		t.Errorf("%s\nwant %s", r.Summary, want)
	}
	if got := summary(5, 60); !strings.HasPrefix(got, "1 judged day up to 2026-12-05: the forecast would have been allowed on 1; shortage ") {
		t.Error(got)
	}
	// The break-even price is the one the verdict turns at, and is given when the price was too low to allow anything.
	var from int32
	low := summary(6, 1)
	if _, err := fmt.Sscanf(low[strings.Index(low, "shortageCost of"):], "shortageCost of %d on", &from); err != nil || from < 2 ||
		!strings.Contains(low, "2 judged days up to 2026-12-06: the forecast would have been allowed on 0;") || !strings.Contains(low, "replica-time +0.0 %") {
		t.Fatalf("%s (%v)", low, err)
	}
	for _, tc := range []struct {
		saved, extra float64
		want         string
	}{{100, 450, "from a shortageCost of 5 on"}, {100, 500, "from a shortageCost of 6 on"}, {100, -50, "from a shortageCost of 1 on"}, {0, 450, ""}, {-1, 450, ""}} {
		got := historySummary([]replayedDay{{reason: "NoNetBenefit", evidence: centralDay{saved: tc.saved, extra: tc.extra},
			gated: centralDay{date: "2026-12-05", measured: 86400, replicaTime: 86400}}}, 5, 14)
		if (tc.want == "" && strings.Contains(got, "paid")) || !strings.HasSuffix(got, tc.want) {
			t.Errorf("saved %v extra %v: %s", tc.saved, tc.extra, got)
		}
		if tc.want != "" { // the verdict agrees: it pays at that price and not one below
			e := &centralEvidence{days: goodDays(time.Unix(historyT0, 0).UTC(), tc.saved, tc.extra)}
			var price int32
			_, _ = fmt.Sscanf(tc.want, "from a shortageCost of %d on", &price)
			if at, _, _ := e.verdict(time.Unix(historyT0, 0), price); !at {
				t.Errorf("saved %v extra %v: it does not pay at %d", tc.saved, tc.extra, price)
			}
			if below, _, _ := e.verdict(time.Unix(historyT0, 0), price-1); below && price > 1 {
				t.Errorf("saved %v extra %v: it already pays at %d", tc.saved, tc.extra, price-1)
			}
		}
	}
}

// Asked again and again while the evidence is incomplete, across midnights and whatever the settlement: no interval is
// counted twice.
func TestHistoryNeverCountsTimeTwice(t *testing.T) {
	h := recordedDemand(historyT0, 6, never, false)
	for _, settlement := range []int64{0, 30, 60, 120, 900} {
		l := newLiveSteps(h)
		var e *centralEvidence
		for i := 36 * 60; i < len(h.RPS); i++ { // installed 36 hours after the recording began
			ts := l.at(i)
			if e == nil {
				e = l.fleets(5)
			}
			l.step(e, i)
			_, reason, _ := e.verdict(l.now, 60)
			if minute := i % 1440; reason == "EvidenceCollecting" && minute%10 == 0 && (minute < 30 || minute >= 1410 || minute == 720) {
				replayed, _ := between(h, historyT0, (ts-settlement)/60*60).replay("b", historyPolicy, historyStartup, 60, 60)
				e.takeHistory(replayed, l.now)
			}
			for _, d := range e.days {
				if d.measured > 86401 || d.history > d.measured {
					t.Fatalf("settlement %d at %s: %+v", settlement, l.now, d)
				}
			}
		}
		if use, reason, _ := e.verdict(l.now, 60); !use || len(e.days) != 5 || e.days[3].measured < 86400-float64(settlement)-61 {
			t.Errorf("settlement %d: %s %+v", settlement, reason, e.days)
		}
	}
}

// What the operator observed is never replaced, however little it is; what it did not observe comes from the replay. The day the
// evidence began on gets the part before its first decision, once.
func TestObservedDaysAreKept(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	day := func(date string, saved, measured, history, observed float64) centralDay {
		return centralDay{date: date, saved: saved, measured: measured, forecastPresent: measured, history: history, observed: observed}
	}
	replayed := func() *centralEvidence {
		s := &centralEvidence{with: shadowFleet{count: 3}, until: now.Add(-2 * time.Minute)}
		for _, date := range []string{"2026-11-28", "2026-11-29", "2026-11-30", "2026-12-01", "2026-12-02", "2026-12-03"} {
			s.days = append(s.days, day(date, 9, 80000, 80000, 0))
		}
		s.days = append(s.days, day("2026-12-04", 9, 43080, 43080, 0))
		return s
	}
	const today = "2026-12-04"
	first, live := day(today, 9, 43080, 43080, 0), day(today, -5, 3000, 0, 3600)
	both := day(today, 4, 46080, 43080, 3600)
	out := func(d centralDay) centralDay { // this morning, before the evidence began: nothing counts as observed on such a day
		d.observed, d.outage = 0, 900
		return d
	}
	for name, tc := range map[string]struct {
		begin       time.Time
		today, want centralDay
		count       int32 // of the virtual fleet: 7 is the operator's own, 3 the replayed one
	}{
		"with the first decision":           {now, centralDay{}, first, 3},
		"an hour later":                     {now.Add(-time.Hour), live, both, 7},
		"a second time":                     {now.Add(-time.Hour), both, both, 7},
		"the evidence began on another day": {now.AddDate(0, 0, -9), live, live, 7},
		"or before a restart":               {time.Time{}, live, live, 7},
		"an outage, and the first decision": {now, centralDay{date: today, outage: 900}, out(first), 3},
		"an outage, and an hour later":      {now.Add(-time.Hour), out(live), out(both), 7},
		"an outage, and a second time":      {now.Add(-time.Hour), out(both), out(both), 7},
		"an outage while it stood still":    {now.AddDate(0, 0, -9), out(live), out(live), 7},
	} {
		e := &centralEvidence{begin: tc.begin, last: now, until: now, with: shadowFleet{count: 7}, days: []centralDay{
			day("2026-11-26", 1, 86340, 0, 86340), // older than the week
			day("2026-11-28", -5, 1, 0, 1),        // one second is a record too
			day("2026-11-29", -5, 0, 0, 86340),    // paused, or without a rate, all day
			day("2026-11-30", 2, 86340, 86340, 0), // a longer replay than this one
			day("2026-12-01", 2, 40000, 40000, 0), // a shorter one
			{date: "2026-12-03", outage: 865},     // out of service, and this evidence did not see it; 12-02 is not listed
		}}
		if tc.today.date != "" {
			e.days = append(e.days, tc.today)
		}
		e.takeHistory(replayed(), now)
		hidden := day("2026-12-03", 9, 80000, 80000, 0)
		hidden.outage = 865
		want := []centralDay{day("2026-11-28", -5, 1, 0, 1), day("2026-11-29", -5, 0, 0, 86340), day("2026-11-30", 2, 86340, 86340, 0),
			day("2026-12-01", 9, 80000, 80000, 0), day("2026-12-02", 9, 80000, 80000, 0), hidden, tc.want}
		if !reflect.DeepEqual(e.days, want) || e.with.count != tc.count || !e.last.Equal(now) || !e.until.Equal(now) {
			t.Errorf("%s:\n%+v\nwant\n%+v\nfleet %d, until %s", name, e.days, want, e.with.count, e.until)
		}
	}
	empty := &centralEvidence{last: now}
	if empty.takeHistory(&centralEvidence{}, now); len(empty.days) != 0 || !empty.last.Equal(now) {
		t.Errorf("nothing recorded, nothing taken: %+v", empty)
	}
}

// The days reach as far as what is in them: a replayed day that is over to its end, the present one to the end of the replay. What is
// not taken moves nothing, and nothing moves back. now is a minute after midnight, and yesterday is 12-03.
func TestTheDaysReachAsFarAsWhatIsReplayed(t *testing.T) {
	now := time.Date(2026, 12, 4, 0, 1, 0, 0, time.UTC)
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 12, day, hour, minute, 0, 0, time.UTC) }
	full := func(day int) centralDay {
		return centralDay{date: utcDate(at(day, 0, 0)), measured: 86000, forecastPresent: 86000, history: 86000}
	}
	for name, tc := range map[string]struct {
		until, end time.Time // how far the days reached before, and the replay
		own        []centralDay
		replayed   []centralDay
		want       time.Time
	}{
		"yesterday, from a replay that ends in it": {at(1, 12, 0), at(3, 23, 46), nil, []centralDay{full(2), full(3)}, at(4, 0, 0)},
		"yesterday, longer than the last replay":   {at(1, 12, 0), at(3, 23, 59), []centralDay{{date: "2026-12-03", measured: 85000, history: 85000}}, []centralDay{full(3)}, at(4, 0, 0)},
		"yesterday, which had an outage":           {at(1, 12, 0), at(3, 23, 59), []centralDay{{date: "2026-12-03", outage: 900}}, []centralDay{full(2), full(3)}, at(4, 0, 0)},
		"the day before, for the rest was live":    {at(1, 12, 0), at(3, 23, 59), []centralDay{{date: "2026-12-03", outage: 900, measured: 60}}, []centralDay{full(2), full(3)}, at(3, 0, 0)},
		"the day before an observed one":           {at(3, 12, 0), at(3, 23, 59), []centralDay{{date: "2026-12-03", observed: 60}}, []centralDay{full(2), full(3)}, at(3, 12, 0)},
		"no longer than the last replay":           {at(3, 12, 0), at(3, 23, 59), []centralDay{full(2), full(3)}, []centralDay{full(2), full(3)}, at(3, 12, 0)},
		"today too":                                {at(1, 12, 0), at(4, 0, 0).Add(30 * time.Second), nil, []centralDay{full(3), {date: "2026-12-04", measured: 30, history: 30}}, at(4, 0, 0).Add(30 * time.Second)},
		"with the first decision":                  {now, at(4, 0, 0).Add(30 * time.Second), nil, []centralDay{full(3), {date: "2026-12-04", measured: 30, history: 30}}, now},
	} {
		e := &centralEvidence{begin: at(1, 11, 0), until: tc.until, days: tc.own}
		e.takeHistory(&centralEvidence{days: tc.replayed, until: tc.end}, now)
		if again := publishedEvidence(e.status(false, "", ""), now); !e.until.Equal(tc.want) || !again.until.Equal(tc.want) {
			t.Errorf("%s: until %s, read back %s, want %s: %+v", name, e.until, again.until, tc.want, e.days)
		}
	}
}

// A forecaster that invents a splendid past buys no more time than one that really was good and then failed.
func TestForgedHistorySwitchesOffLikeLive(t *testing.T) {
	h := &centralHistory{Start: historyT0, Interval: 60}
	for i := 0; i < 7*1440+720; i++ {
		rate, base := 50.0, 0.0
		if i%120 >= 100 {
			rate = 80
		}
		if (i+6)%120 >= 100 { // a burst the invented forecast always sees coming
			base = 80
		}
		h.RPS, h.Base = append(h.RPS, &rate), append(h.Base, &base)
	}
	forged, _ := h.replay("b", historyPolicy, historyStartup, 60, 60)
	l := newLiveSteps(h)
	l.at(0)
	honest := l.fleets(1)
	for i := range h.RPS {
		l.at(i)
		l.step(honest, i)
	}
	minutes := func(e *centralEvidence) (n int) {
		for i := 0; i < 8*1440; i++ {
			l.now = time.Unix(historyT0+int64(len(h.RPS)+i)*60+1, 0).UTC()
			e.step(l.r, historyPolicy, historyStartup, f64(6000), f64(1e9))
			if use, _, _ := e.verdict(l.now, 60); use {
				n++
			}
		}
		return n
	}
	if f, w := minutes(forged), minutes(honest); f != w || f == 0 || f > 3*1440 {
		t.Fatalf("in use after the forecast turned useless: %d minutes with the forged past, %d with a real one", f, w)
	}
}

func TestNotReplayable(t *testing.T) {
	for q, want := range map[string]string{
		`sum(rate(istio_requests_total{reporter="destination",destination_workload="a@b"}[1m]))`: "",
		`sum by (x) (rate(a{b="c"}[2m])) or vector(0)`:                                           "",
		`sum(rate(a[2m])) by (x, y) or on() vector(0)`:                                           "",
		`SUM(rate(a[5m]))`:                                                          "",
		`job:http:rate1m{app="web"}`:                                                "",
		`app_requests:rate2m`:                                                       "",
		`{__name__="a", b!~"offset|x}"} > 0.5`:                                      "",
		`sum(rate(a{b="# \" @ offset -5m"}[1h30m])) * 1e-3`:                         "",
		`max_over_time(sum(rate(a[1m]))[5m:1m])`:                                    "",
		`quantile_over_time(0.9, a[ 90s ])`:                                         "",
		`sum(a) / on (n) group_left(p) max by (n) (b) - ignoring(x) group_right c`:  "",
		`clamp_max(round(label_replace(rate(a[1m]), "x", '$1', "y", "(.*)")), 1e9)`: "",
		`histogram_quantile(0.5, sum by (le) (rate(a[1m]))) unless b and c`:         "",
		`topk(1, -a)`:                "",
		`sum(increase(a[2m])) / 120`: "",

		`sum(rate(a[5m] offset -5m))`:                            "offset",
		`sum(rate(a[5m] OFFSET -5m))`:                            "OFFSET",
		`sum(rate(a[5m])) offset 1d`:                             "offset",
		`sum(rate(a[5m])) by (x) offset 1d`:                      "offset",
		`sum(rate(a[5m] @ end()))`:                               "@",
		`sum(rate(a{b="x\"@"}[5m])) @ 5`:                         "@",
		`rate(a[5m] smoothed)`:                                   "smoothed",
		"sum(rate(a[5m])) # \"\n offset -5m":                     "#",
		"sum(rate(a{b=\"c\" # \"\n}[5m] offset -5m #\"\n}[5m]))": "{",
		`range_max(sum(rate(a[5m])))`:                            "range_max",
		`topk_max by (pod) (1, rate(a[5m]))`:                     "topk_max",
		`running_sum(a)`:                                         "running_sum",
		`WITH (x = a) x`:                                         "WITH",
		`sum(rate(a[5m])) default 0`:                             "default",
		`scalar(sum(rate(a[5m])))`:                               "scalar",
		`a / time()`:                                             "time",
		`or(a)`:                                                  "or",
		`sum(rate(a))`:                                           "rate() without a range",
		`max_over_time(rate(a)[1h:1m])`:                          "rate() without a range",
		`rate(a[$__interval])`:                                   "[$__interval]",
		`rate(a[5i])`:                                            "[5i]",
		`rate(a[step()])`:                                        "[step()]",
		`rate(a[-5m])`:                                           "[-5m]",
		`max_over_time(a[1h:])`:                                  "[1h:]",
		`sum(a[5m])`:                                             "[5m]",
		`a[5m]`:                                                  "[5m]",
		`delta(a[2m])`:                                           "delta",
		`IDELTA(a[2m])`:                                          "IDELTA",
		`sum(a))`:                                                ")",
		`sum(\x61)`:                                              `\`,
		`sum("a)`:                                                `"`,
	} {
		if got := notReplayable(q); got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
	for _, f := range strings.Fields("sum avg min max count group stddev stdvar quantile topk bottomk label_replace label_join round " +
		"abs ceil floor clamp clamp_min clamp_max histogram_quantile vector") {
		if got := notReplayable(f + "(a)"); got != "" {
			t.Errorf("%s(): refused for %q", f, got)
		}
	}
	for _, f := range strings.Fields("rate irate increase resets changes sum_over_time avg_over_time min_over_time max_over_time " +
		"last_over_time count_over_time quantile_over_time present_over_time lifetime") {
		if got, bare := notReplayable(f+"(a[5m])"), notReplayable(f+"(a)"); got != "" || bare != f+"() without a range" {
			t.Errorf("%s(): refused for %q, without a range for %q", f, got, bare)
		}
	}
	for _, preset := range []*autoscalerv1alpha1.MetricSource{nil,
		{Preset: "prometheus", Query: `sum(rate(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[2m]))`}} {
		q, err := compileMetricQuery(preset, "shop", "web")
		if err != nil || notReplayable(q.Query) != "" {
			t.Errorf("a documented query is refused: %q %v", notReplayable(q.Query), err)
		}
	}
}

func TestDecodeCentralHistoryRefuses(t *testing.T) {
	raw, err := os.ReadFile("testdata/central-history.json")
	if err != nil {
		t.Fatal(err)
	}
	b := historyBinding(t)
	edited := func(edit func(map[string]interface{})) []byte {
		var m map[string]interface{}
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		edit(m)
		out, _ := json.Marshal(m)
		return out
	}
	set := func(k string, v interface{}) func(map[string]interface{}) {
		return func(m map[string]interface{}) { m[k] = v }
	}
	list := func(m map[string]interface{}, k string) []interface{} { return m[k].([]interface{}) }
	if _, err := decodeCentralHistory(edited(func(map[string]interface{}) {}), b, historyRecipe); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{
		"not JSON":           []byte("<html>"),
		"empty":              nil,
		"cut":                raw[:len(raw)/2],
		"a second document":  append(append([]byte(nil), raw...), `{"junk":1}`...),
		"an unknown field":   edited(set("query", "up")),
		"another schema":     edited(set("schema", "central-history/v2")),
		"another autoscaler": edited(set("autoscaler_uid", "other")),
		"another generation": edited(set("autoscaler_generation", 4)),
		"another target":     edited(set("target_uid", "other")),
		"another query":      edited(set("metric_query_sha256", strings.Repeat("0", 64))),
		"other settings":     edited(set("settings_sha256", strings.Repeat("0", 64))),
		"another lead":       edited(set("lead_seconds", 480)),
		"another grid": edited(func(m map[string]interface{}) { // a coherent one
			for _, k := range []string{"rps", "base_window_max_rps"} {
				m[k] = append(list(m, k), list(m, k)...)
			}
			m["sample_interval_seconds"] = 60
		}),
		"another model":     edited(set("model_recipe", "seasonal-naive/daily/v0")),
		"no lead":           edited(func(m map[string]interface{}) { delete(m, "lead_seconds") }),
		"no rates":          edited(set("rps", nil)),
		"no forecasts":      edited(func(m map[string]interface{}) { delete(m, "base_window_max_rps") }),
		"one point in 1970": edited(func(m map[string]interface{}) { m["start"], m["rps"], m["base_window_max_rps"] = 0, []int{1}, []int{1} }),
		"a point too few": edited(func(m map[string]interface{}) {
			m["rps"], m["base_window_max_rps"] = list(m, "rps")[1:], list(m, "base_window_max_rps")[1:]
		}),
		"unequal lists":        edited(func(m map[string]interface{}) { m["rps"] = list(m, "rps")[1:] }),
		"off the grid":         edited(func(m map[string]interface{}) { m["start"] = m["start"].(float64) - 60 }),
		"an end in the future": edited(func(m map[string]interface{}) { m["start"] = m["start"].(float64) + 240 }),
		"an old end":           edited(func(m map[string]interface{}) { m["start"] = m["start"].(float64) - 360 }),
		"a negative rate":      edited(func(m map[string]interface{}) { list(m, "rps")[7] = -1 }),
		"a negative forecast":  edited(func(m map[string]interface{}) { list(m, "base_window_max_rps")[2000] = -1 }),
		"a rate that is text":  edited(func(m map[string]interface{}) { list(m, "rps")[7] = "1" }),
	} {
		if h, err := decodeCentralHistory(body, b, historyRecipe); err == nil || h != nil || v2FailureReason(err) != "ForecastRejected" {
			t.Errorf("%s: accepted (%v)", name, err)
		}
	}
}
