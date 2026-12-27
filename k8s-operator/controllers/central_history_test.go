package controllers

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The replay of a recorded demand (central_history.go), without a cluster.

// historyRun is a replay with the policy of these tests: a decision every period seconds, and the forecast at every one of
// them.
func historyRun(period int64, outages timeSpans) centralRun {
	return centralRun{p: historyPolicy, startup: historyStartup, period: period, outages: outages}
}

// historyEvidence is a new evidence after this replay, and the report.
func historyEvidence(h *centralHistory, c centralRun, cost int32) (*centralEvidence, *autoscalerv1alpha1.CentralForecastHistory) {
	e := &centralEvidence{outages: c.outages}
	e.takeReplay(h.replay(c, cost))
	return e, e.report
}

// replayAt is the time of a minute of the recordings here.
func replayAt(minute int) time.Time { return time.Unix(historyT0+int64(minute)*60, 0).UTC() }

// outageAt is an outage from one minute of the recording to another, as the operator writes it down: from the look before it
// on, to the first look at which the pods are back.
func outageAt(from, to int) timeSpan { return timeSpan{replayAt(from - 1), replayAt(to)} }

func sameRecord(a, b centralRecord) bool {
	same := func(x, y float64) bool { return math.Abs(x-y) < 1e-6 }
	return a.measured == b.measured && a.forecast == b.forecast && same(a.saved, b.saved) && same(a.extra, b.extra) &&
		same(a.shortage, b.shortage) && same(a.replicaTime, b.replicaTime)
}

// decision is the decision of point i in a live comparison, with all pods Ready or with half of them out.
func (l *liveSteps) decision(e *centralEvidence, i int, outage bool) {
	pods := podCount{ready: 2, current: 2}
	if outage {
		pods = podCount{ready: 1, lost: 1, current: 2}
	}
	l.step(e, i, pods)
}

// disturbed is a copy of h without a rate in some spells, and the minutes of outages, in which the rate is low.
func disturbed(h *centralHistory, seed int64) (*centralHistory, []bool) {
	rng, c, out := rand.New(rand.NewSource(seed)), *h, make([]bool, len(h.RPS))
	c.RPS = slices.Clone(h.RPS)
	for range len(h.RPS) / 1440 {
		from, minutes := rng.Intn(len(h.RPS)), []int{2, 5, 6, 7, 40, 200}[rng.Intn(6)]
		for i := from; i < min(from+minutes, len(h.RPS)); i++ {
			c.RPS[i] = nil
		}
		from, minutes = rng.Intn(len(h.RPS)), []int{1, 2, 4, 5, 9, 60, 200}[rng.Intn(7)]
		for i := from; i < min(from+minutes, len(h.RPS)); i++ {
			if out[i] = true; c.RPS[i] != nil {
				c.RPS[i] = f64(*h.RPS[i] * 0.4)
			}
		}
	}
	c.Base = naiveBase(&c, 120)
	return &c, out
}

// replayLive is what an operator compares live that decides on the points of a recording from its first midnight on, with minReplicas virtual
// pods and without a forecast on the first day: every day of it, and the outages that it saw. These are the points at which half of the pods are out
// (nil: none). seen is called after each decision (nil: never). With leave the fleet with the forecast stands for the target, and these are the points at
// which the evidence allows it none.
func replayLive(h *centralHistory, period int64, out, leave []bool, seen func(i int, e *centralEvidence)) ([]centralDay, timeSpans) {
	c := *h
	c.Base = slices.Clone(h.Base)
	clear(c.Base[:((h.Start+86399)/86400*86400+86400-h.Start)/h.Interval])
	l := newLiveSteps(&c)
	var e *centralEvidence
	for i := range h.RPS {
		ts := l.at(i)
		if e == nil && ts%86400 == 0 {
			e = l.fleets(historyPolicy.Min)
		}
		if e != nil && ts%period == 0 {
			e.fleets.leave = leave != nil && leave[i]
			if l.decision(e, i, out != nil && out[i]); seen != nil {
				seen(i, e)
			}
		}
	}
	return l.days[e], e.outages
}

// A replay is what an operator would have compared live that had run all along, from the first midnight of the recording to its end, day by day:
// the same time, with a forecast or not, and the same savings and costs. So it is with gaps of the rate and with outages, at both cadences, and in
// whatever minute the recording begins. Live the outages are known by the pods, in a replay by the list.
// Two operators are asked. One leaves the outages out, the other one does not see them. Of each number the worse one of the two counts, as a whole
// number. The report is what the target of the first one would have done, with the forecast on the days that the verdict of these numbers allows, but not
// at a decision at which that operator has seen it cost too much since midnight.
func TestReplayEqualsLiveComparison(t *testing.T) {
	const cost = 60
	seen := map[string]int{}
	for seed := range int64(8) {
		for _, period := range []int64{60, 120} {
			h, out := recordedDemand(historyT0, 11, []int{never, 7}[seed%2], seed%4 > 1), make([]bool, 11*1440)
			if seed > 1 {
				h, out = disturbed(h, seed)
			}
			begin := []int{0, 1, 4, 5, 700, 1380, 1438, 1439}[seed]
			for i := 1440 - 20; seed%4 == 2 && i < 1440+20; i++ { // the pods are out when the replay begins
				out[i] = true
			}
			h, out = between(h, replayAt(begin).Unix(), replayAt(9*1440+begin+599).Unix()), out[begin:]
			spent := make([]centralRecord, len(h.RPS)) // since midnight, as the first operator sees it at a decision
			left, outages := replayLive(h, period, out, nil, func(i int, e *centralEvidence) {
				spent[i] = recordOf(e.live, utcDate(time.Unix(h.Start+int64(i)*h.Interval, 0)))
			})
			all, _ := replayLive(h, period, nil, nil, nil)
			var want []centralDay
			for _, d := range all {
				a, b := recordOf(left, d.date), d.centralRecord
				want = append(want, centralDay{d.date, centralRecord{saved: math.Floor(min(a.saved, b.saved)), extra: math.Ceil(max(a.extra, b.extra)),
					measured: a.measured, forecast: a.forecast, shortage: a.shortage, replicaTime: math.Floor(min(a.replicaTime, b.replicaTime))}})
				if a.saved < b.saved && a.extra < b.extra {
					seen["days with a number of each of them"]++
				}
			}
			days, report := h.replay(historyRun(period, outages), cost)
			if first := utcDate(replayAt((begin + 1439) / 1440 * 1440)); len(days) < 9 || days[0].date != first ||
				!slices.EqualFunc(days, want, func(a, b centralDay) bool { return a.date == b.date && sameRecord(a.centralRecord, b.centralRecord) }) {
				t.Errorf("seed %d, every %d s: replayed\n%+v\nlive, from %s on\n%+v", seed, period, days, first, want)
			}

			past, used, leave, reasons := &centralEvidence{days: want}, *h, make([]bool, len(h.RPS)), map[string]string{}
			used.Base = slices.Clone(h.Base)
			for i := range h.Base {
				at := time.Unix(h.Start+int64(i)*h.Interval, 0)
				if reasons[utcDate(at)] == "" {
					_, reasons[utcDate(at)], _ = past.judge(at, cost)
				}
				yesterday := recordOf(want, utcDate(at.AddDate(0, 0, -1)))
				tooMuch := 20*(math.Ceil(spent[i].extra)-cost*math.Floor(spent[i].saved)) > yesterday.replicaTime
				if reasons[utcDate(at)] != "NetBenefit" || tooMuch {
					used.Base[i], leave[i] = nil, true
				}
				if reasons[utcDate(at)] == "NetBenefit" && tooMuch {
					seen["decisions without a forecast that has cost too much"]++
				}
			}
			var shown []autoscalerv1alpha1.CentralForecastHistoryDay
			gated, _ := replayLive(&used, period, out, leave, nil)
			for _, d := range gated {
				seen[reasons[d.date]]++
				round := func(v float64) int64 { return int64(math.Round(v)) }
				shown = append(shown, autoscalerv1alpha1.CentralForecastHistoryDay{Date: d.date, Reason: reasons[d.date], MeasuredSeconds: round(d.measured),
					ForecastUsedSeconds: round(d.forecast), ShortageSeconds: round(d.shortage), ShortageWithForecastSeconds: round(d.shortage - d.saved),
					ReplicaSeconds: round(d.replicaTime), ReplicaWithForecastSeconds: round(d.replicaTime + d.extra)})
			}
			if !slices.Equal(report.Days, shown) {
				t.Errorf("seed %d, every %d s: reported\n%+v\nlive\n%+v", seed, period, report.Days, shown)
			}
			seen["outages"] += len(outages)
		}
	}
	if seen["NetBenefit"] < 50 || seen["NoNetBenefit"] < 10 || seen["outages"] < 50 || seen["days with a number of each of them"] < 5 ||
		seen["decisions without a forecast that has cost too much"] < 500 {
		t.Errorf("setup: %v", seen)
	}
}

// A pulse of one minute at half past every hour, and one decision every 120 s on the 60 s grid. In even minutes it is seen, and the forecast saves
// something; in odd ones it is not, and the forecast only costs. An operator that starts in an odd minute goes over to the even ones with its second
// decision, so it compares what a replay shows.
func TestLiveAndReplayDecideInTheSameMinutes(t *testing.T) {
	h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead}
	for i := range 4 * 1440 {
		h.RPS = append(h.RPS, f64(map[bool]float64{false: 15, true: 80}[i%60 == 30]))
	}
	h.Base = naiveBase(h, 120)
	replayed, _ := h.run(historyRun(120, nil))
	a, sixty := &autoscalerv1alpha1.PredictiveAutoscaler{}, int32(60)
	a.Spec.Prediction.Engine, a.Spec.Prediction.SampleIntervalSeconds = autoscalerv1alpha1.EngineStatistical, &sixty
	for minute := range 4 {
		l := newLiveSteps(h)
		l.now = replayAt(minute).Add(10 * time.Second)
		live := l.fleets(1)
		for i := minute; i < len(h.RPS); i = int(l.now.Unix()-historyT0) / 60 {
			l.decision(live, i, false)
			origin, c, _ := v2ScheduleOf(a, 120*time.Second, l.now) // the next decision as Reconcile plans it
			l.now = l.now.Add(v2Wait(l.now, origin+c, c))
		}
		for _, d := range replayed[1:] { // on the first day there is no forecast
			if own := recordOf(l.days[live], d.date); d.saved <= 0 || own.saved != d.saved || own.extra != d.extra || math.Abs(own.measured-d.measured) > 1 {
				t.Errorf("begun in minute %d, %s: live %+v, replayed %+v", minute, d.date, own, d.centralRecord)
			}
		}
	}
}

// testdata/central-history.json is an answer of the real service, written and checked by
// ml-engine/tests/test_statistical_service.py. The operator accepts it for the request it was made for, its forecasts are
// those of naiveBase wherever the day before was recorded whole, and its replay is what the same points give decision
// by decision.
func TestReplayOfTheServicesAnswer(t *testing.T) {
	raw, err := os.ReadFile("testdata/central-history.json")
	if err != nil {
		t.Fatal(err)
	}
	h, err := decodeCentralHistory(raw, historyBinding(t), historyRecipe)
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
	days, report := h.replay(historyRun(120, nil), 60)
	live, _ := replayLive(h, 120, nil, nil, nil)
	if len(days) != 7 || len(live) != 7 {
		t.Fatalf("days: replayed %+v, live %+v", days, live)
	}
	for i, d := range live {
		if !sameRecord(days[i].centralRecord, d.whole()) || i > 0 && (d.saved <= 0 || d.extra <= 0) {
			t.Errorf("replayed %+v, live %+v", days[i], d)
		}
	}
	if want := "2 judged days up to 2026-11-18: the forecast would have been allowed on 2; shortage 235 -> 171 replica-minutes, " +
		"replica-time +2.8 %; used on every judged day it would have paid from a shortageCost of 11 on"; report.Summary != want {
		t.Errorf("summary:\n%s\nwant\n%s", report.Summary, want)
	}
	// These figures were also computed with ml-engine/forecasting/policy_sim.py (replay and _Pods), second by second.
	const want = `
2026-11-13 EvidenceCollecting measured 85920 used 0 shortage 7908 -> 7908 replicas 740640 -> 740640
2026-11-14 EvidenceCollecting measured 85680 used 0 shortage 7050 -> 7050 replicas 746400 -> 746400
2026-11-15 EvidenceCollecting measured 85920 used 0 shortage 7161 -> 7161 replicas 746040 -> 746040
2026-11-16 EvidenceCollecting measured 85200 used 0 shortage 7341 -> 7341 replicas 720000 -> 720000
2026-11-17 NetBenefit measured 86040 used 84480 shortage 7104 -> 5214 replicas 738120 -> 759720
2026-11-18 NetBenefit measured 85920 used 85920 shortage 6981 -> 5037 replicas 750360 -> 770280
2026-11-19 NetBenefit measured 43080 used 43080 shortage 5457 -> 4416 replicas 541920 -> 554280`
	got := ""
	for _, d := range report.Days {
		got += fmt.Sprintf("\n%s %s measured %d used %d shortage %d -> %d replicas %d -> %d", d.Date, d.Reason, d.MeasuredSeconds, d.ForecastUsedSeconds,
			d.ShortageSeconds, d.ShortageWithForecastSeconds, d.ReplicaSeconds, d.ReplicaWithForecastSeconds)
	}
	if got != want {
		t.Errorf("report days:%s\nwant%s", got, want)
	}
	if from, to := report.From.UTC().String(), report.To.UTC().String(); !strings.HasPrefix(from, "2026-11-12 12:00:00 ") ||
		!strings.HasPrefix(to, "2026-11-19 11:58:00 ") || report.ShortageCost != 60 || report.StartupDelaySeconds != 90 {
		t.Errorf("the report is from %s to %s: %+v", from, to, report)
	}
}

// Each day of the report is judged and replayed from what was recorded on it and before: it is final with its last minute. The day in which the
// recording ends has the verdict that holds on it.
func TestReportHasNoHindsight(t *testing.T) {
	h := recordedDemand(historyT0, 12, 7, true)
	for _, outages := range []timeSpans{nil, {outageAt(6*1440+300, 6*1440+400), outageAt(9*1440-20, 9*1440+20)}} {
		_, whole := historyEvidence(h, historyRun(60, outages), 60)
		for end := 5*1440 + 3; end < 12*1440; end += 709 {
			days := (end + 1439) / 1440 // the last one of them goes on
			e, cut := historyEvidence(between(h, historyT0, replayAt(end).Unix()), historyRun(60, outages), 60)
			if len(cut.Days) != days || !slices.Equal(cut.Days[:days-1], whole.Days[:days-1]) {
				t.Fatalf("the first %d days read later samples:\n%+v\n%+v", days-1, cut.Days, whole.Days)
			}
			if _, reason, detail := e.verdict(replayAt(end+2), 60); cut.Days[days-1].Reason != reason || whole.Days[days-1].Reason != reason {
				t.Errorf("%s: %s (%s), reported %+v, and later %+v", replayAt(end), reason, detail, cut.Days[days-1], whole.Days[days-1])
			}
		}
	}
	reasons, before := map[string]int{}, false // pods the forecast started before midnight are still there after it
	_, report := historyEvidence(h, historyRun(60, nil), 60)
	for _, d := range report.Days {
		reasons[d.Reason]++
		allowed := d.Reason == "NetBenefit"
		if allowed != (d.ForecastUsedSeconds > 0) || (!allowed && !before &&
			(d.ShortageWithForecastSeconds != d.ShortageSeconds || d.ReplicaWithForecastSeconds != d.ReplicaSeconds)) {
			t.Errorf("a day on which the forecast was not allowed is reactive: %+v", d)
		}
		before = allowed
	}
	if reasons["EvidenceCollecting"] != 4 || reasons["NetBenefit"] < 4 || reasons["NoNetBenefit"] < 1 {
		t.Errorf("reasons: %v", reasons)
	}
}

// A replay begins with the first UTC day that is recorded whole, and has a forecast from the second one on. So the evidence is the same in whatever
// minute of a day the demand is replayed: a loss in the first hours of the week is not worn away while the day goes on, and a pod that is there for
// good since a forecast on the first day (the flat demand) is not there in one replay and missing in the next.
func TestTheMinuteOfAReplayChangesNoDay(t *testing.T) {
	const today = 29
	bursts := recordedDemand(historyT0, today+1, never, false)
	for i := (today - 7) * 1440; i < (today-7)*1440+360; i++ {
		bursts.Base[i] = f64(500) // far too high in the first six hours of the week
	}
	// Traffic that is the same around the clock, so that no pod goes again whose removal would leave less than the headroom. For the last four days a job
	// has needed more for half an hour every night. At 16:00 on the day before the recording's first whole one a campaign needed more for ten minutes.
	flat := func(days int) *centralHistory {
		h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead, RPS: make([]*float64, (today+1)*1440)}
		for i := range h.RPS {
			rps, day, m := 93.0, i/1440, i%1440
			if day == today-days && m >= 960 && m < 970 {
				rps = 120
			}
			if day >= today-4 && m >= 120 && m < 150 {
				rps = 140
			}
			h.RPS[i] = &rps
		}
		h.Base = naiveBase(h, 120)
		return h
	}
	replayed := func(h *centralHistory, days, minute int) (*centralEvidence, *autoscalerv1alpha1.CentralForecastHistory) {
		end := today*1440 + minute
		c := historyRun(60, nil)
		c.p.HeadroomPercent = 10
		return historyEvidence(between(h, replayAt(end-days*1440+1).Unix(), replayAt(end).Unix()), c, 60)
	}
	for _, days := range []int{centralHistoryMinDays, 10, 14, 28} {
		for what, h := range map[string]*centralHistory{"bursts": bursts, "flat": flat(days)} {
			want, _ := replayed(h, days, 3)
			if len(want.days) != 7 || what == "bursts" && want.days[0].extra < 30000 || what == "flat" && (want.days[0].extra != 0 || want.days[4].saved <= 0) {
				t.Fatalf("setup, %s, %d days: %+v", what, days, want.days)
			}
			for _, minute := range []int{4, 180, 725, 961, 1080, 1439} {
				e, report := replayed(h, days, minute)
				if !slices.Equal(e.days, want.days) {
					t.Errorf("%s, %d days, minute %d: %+v, want %+v", what, days, minute, e.days, want.days)
				}
				// The API server refuses a report of more than 28 days.
				if first := report.Days[0]; first.Date != utcDate(replayAt((today+1-days)*1440)) || first.MeasuredSeconds != 86340 || len(report.Days) != days ||
					first.Reason != "EvidenceCollecting" || first.ForecastUsedSeconds != 0 {
					t.Errorf("%s, %d days, minute %d: %d days are reported, the first is %+v", what, days, minute, len(report.Days), first)
				}
			}
		}
	}
	// With nine recorded days the whole week has a forecast. With eight its first day has none.
	for days, evidence := range map[int]bool{centralHistoryMinDays: true, centralHistoryMinDays - 1: false} {
		for _, minute := range []int{3, 1439} {
			if e, _ := replayed(bursts, days, minute); len(e.days) != 7 || e.days[0].evidence() != evidence {
				t.Errorf("%d recorded days, minute %d: %+v", days, minute, e.days)
			}
		}
	}
}

// The evidence are the seven UTC days that are complete when the recording ends, also when it ends with a midnight or a minute before one.
func TestAReplayTakesTheSevenDaysBeforeItsEnd(t *testing.T) {
	h := recordedDemand(historyT0, 12, never, false)
	for end, want := range map[int]string{
		10*1440 - 1:   "12-03 12-04 12-05 12-06 12-07 12-08 12-09",
		10 * 1440:     "12-04 12-05 12-06 12-07 12-08 12-09 12-10",
		10*1440 + 3:   "12-04 12-05 12-06 12-07 12-08 12-09 12-10",
		11*1440 - 1:   "12-04 12-05 12-06 12-07 12-08 12-09 12-10",
		5*1440 + 1000: "12-01 12-02 12-03 12-04 12-05",
	} {
		e, report := historyEvidence(between(h, historyT0, replayAt(end).Unix()), historyRun(60, nil), 60)
		var got []string
		for _, d := range e.days {
			got = append(got, d.date[5:])
			if d.measured != 86340 {
				t.Errorf("the recording ends in minute %d: %+v", end, d)
			}
		}
		if strings.Join(got, " ") != want || !report.To.Time.Equal(replayAt(end)) {
			t.Errorf("the recording ends in minute %d: %s, want %s; the report ends at %s", end, got, want, report.To)
		}
	}
}

// Nothing of an earlier replay stays: whatever was replayed before, the evidence is that of a new one that knows of the same outages. So what the store
// loses is lost as evidence, a loss of the forecast included, and what it gets back counts again.
func TestAReplayKeepsNothingOfTheOneBefore(t *testing.T) {
	const lost = 11 // the day on which the forecast loses: it is far too high
	h := recordedDemand(historyT0, 16, never, false)
	hole := *h
	hole.RPS = slices.Clone(h.RPS)
	for i := lost * 1440; i < (lost+1)*1440; i++ {
		h.Base[i], hole.RPS[i] = f64(500), nil
	}
	hole.Base = naiveBase(&hole, 120)
	e := &centralEvidence{outages: timeSpans{outageAt(9*1440+600, 9*1440+700)}}
	for _, tc := range []struct {
		what     string
		h        *centralHistory
		from, to int
		period   int64
		cost     int32
		reason   string
	}{
		{"the whole recording", h, 1440, 14*1440 + 3, 60, 12, "NoNetBenefit"},
		{"the store has lost the day", &hole, 1440, 14*1440 + 720, 60, 12, "NetBenefit"},
		{"and gets it back", h, 1440, 14*1440 + 1000, 60, 12, "NoNetBenefit"},
		{"at another price", h, 1440, 14*1440 + 1010, 60, 60, "NetBenefit"},
		{"a clock that went back to the time before it", h, 0, lost*1440 + 200, 60, 12, "NetBenefit"},
		{"at another cadence", h, 5*1440 + 7, 14*1440 + 6, 120, 12, "NoNetBenefit"},
	} {
		c := between(tc.h, replayAt(tc.from).Unix(), replayAt(tc.to).Unix())
		report := e.take(c, tc.period, tc.cost)
		fresh := &centralEvidence{outages: e.outages}
		fresh.take(c, tc.period, tc.cost)
		if !slices.Equal(e.days, fresh.days) || !reflect.DeepEqual(report, fresh.report) {
			t.Errorf("%s: %+v\n%+v\nwithout the replays before it %+v\n%+v", tc.what, e.days, report, fresh.days, fresh.report)
		}
		if _, reason, detail := e.verdict(replayAt(tc.to+2), tc.cost); reason != tc.reason {
			t.Errorf("%s: %s (%s), want %s", tc.what, reason, detail, tc.reason)
		}
	}
}

// The first recorded day has no day before it to forecast from. It is known, but no evidence. Of the next one the half with a forecast is
// enough. So a new workload needs four complete days, or three and a half, before the forecast can be in use.
func TestTheFirstRecordedDayIsNoEvidence(t *testing.T) {
	const today = 14
	h := recordedDemand(historyT0, today+1, never, false)
	for _, tc := range []struct {
		before int64 // recorded seconds before today
		reason string
		days   int // that are listed, the first recorded one included
	}{
		{4 * 86400, "NetBenefit", 4},
		{4*86400 - 9000, "NetBenefit", 4}, // two and a half hours of the first day of evidence have no forecast
		{3*86400 + 43200, "NetBenefit", 4},
		{3*86400 + 43140, "EvidenceCollecting", 4},
		{3 * 86400, "EvidenceCollecting", 3},
		{43200, "EvidenceCollecting", 1},
		{0, "EvidenceCollecting", 0},
	} {
		from := historyT0 + today*86400 - tc.before
		c := between(h, historyT0, historyT0+today*86400+36000)
		c.RPS = slices.Clone(c.RPS)
		clear(c.RPS[:(from-historyT0)/60])
		c.Base = naiveBase(c, 120)
		// An outage at its beginning does not make the recording any younger.
		for _, outages := range []timeSpans{nil, {{time.Unix(from, 0), time.Unix(from+3600, 0)}}} {
			e, report := historyEvidence(c, historyRun(60, outages), 60)
			if _, reason, detail := e.verdict(replayAt(today*1440+602), 60); reason != tc.reason || len(e.days) != tc.days {
				t.Errorf("%d s recorded before today: %s (%s), days %+v", tc.before, reason, detail, e.days)
			}
			if report.From.Unix() != from || report.To.Unix() != historyT0+today*86400+36000 {
				t.Errorf("%d s recorded before today: the report is from %s to %s", tc.before, report.From, report.To)
			}
		}
	}
}

func TestHistorySummary(t *testing.T) {
	h := recordedDemand(historyT0, 14, never, false)
	summary := func(h *centralHistory, cost int32) string {
		_, report := historyEvidence(h, historyRun(60, nil), cost)
		return report.Summary
	}
	days := func(n int64) *centralHistory { return between(h, historyT0, historyT0+n*86400) }
	const needs = "; a day is judged after 3 as evidence, each with a forecast for at least half of it, which comes from the same hours of the day before"
	if got, want := summary(days(4), 60), "too little to judge: 4 of the last 4 UTC days were measured for at least 90 %, without the outages"+needs; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
	// Complete days without forecasts (a store with many short gaps) are no evidence, and the sentence does not call them enough.
	gaps := days(8)
	gaps.Base = make([]*float64, len(gaps.RPS))
	if got, want := summary(gaps, 60), "too little to judge: 8 of the last 8 UTC days were measured for at least 90 %, without the outages"+needs; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
	if got := summary(days(5), 60); !strings.HasPrefix(got, "1 judged day up to 2026-12-05: the forecast would have been allowed on 1; shortage ") {
		t.Error(got)
	}
	// The present day is not a judged one, also when nine tenths of it are over and it is as long as a judged day needs to be.
	evening := func(n int64) *centralHistory {
		end := historyT0 + (n+1)*86400 - 480
		return between(h, end-n*86400+60, end)
	}
	if got, want := summary(evening(4), 60), "too little to judge: 3 of the last 4 UTC days were measured for at least 90 %, without the outages"+needs; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
	if got := summary(evening(6), 60); !strings.HasPrefix(got, "1 judged day up to 2026-12-06: ") {
		t.Error(got)
	}
	// So is a day of which more than a tenth is missing.
	known := judgedDay{date: "2026-12-05", reason: "NoNetBenefit", gated: centralRecord{measured: centralMinMeasured, replicaTime: 86400}}
	partly := judgedDay{date: "2026-12-06", reason: "NetBenefit", gated: centralRecord{measured: centralMinMeasured - 60, replicaTime: 86400}}
	if got := historySummary([]judgedDay{known, partly}, 5, 14); !strings.HasPrefix(got, "1 judged day up to 2026-12-05: ") {
		t.Error(got)
	}
	// The break-even price is the one the verdict turns at, and is given when the price was too low to allow anything.
	var from int32
	low := summary(days(6), 1)
	if _, err := fmt.Sscanf(low[strings.Index(low, "shortageCost of"):], "shortageCost of %d on", &from); err != nil || from < 2 ||
		!strings.Contains(low, "2 judged days up to 2026-12-06: the forecast would have been allowed on 0;") || !strings.Contains(low, "replica-time +0.0 %") {
		t.Fatalf("%s (%v)", low, err)
	}
	for _, tc := range []struct {
		saved, extra float64
		want         string
	}{{100, 450, "from a shortageCost of 5 on"}, {100, 500, "from a shortageCost of 6 on"}, {100, -50, "from a shortageCost of 1 on"}, {0, 450, ""}, {-1, 450, ""}} {
		got := historySummary([]judgedDay{{date: "2026-12-05", reason: "NoNetBenefit", evidence: centralRecord{saved: tc.saved, extra: tc.extra},
			gated: centralRecord{measured: 86400, replicaTime: 86400}}}, 5, 14)
		if (tc.want == "" && strings.Contains(got, "paid")) || !strings.HasSuffix(got, tc.want) {
			t.Errorf("saved %v extra %v: %s", tc.saved, tc.extra, got)
		}
		if tc.want != "" { // the verdict agrees: it pays at that price and not one below
			e := &centralEvidence{days: goodDays(replayAt(0), tc.saved, tc.extra)}
			var price int32
			_, _ = fmt.Sscanf(tc.want, "from a shortageCost of %d on", &price)
			if at, _, _ := e.judge(replayAt(0), price); !at {
				t.Errorf("saved %v extra %v: it does not pay at %d", tc.saved, tc.extra, price)
			}
			if below, _, _ := e.judge(replayAt(0), price-1); below && price > 1 {
				t.Errorf("saved %v extra %v: it already pays at %d", tc.saved, tc.extra, price-1)
			}
		}
	}
}

// The fleet with the forecast has six pods where the other one needs four, and then the need rises to six. The two pods that it has more serve at
// once. But after more than five minutes without a rate they begin to start only at the first one, like those that the other fleet asks for then:
// they cost, and save nothing. So it is after a gap, after an outage, and after the two one after the other.
func TestAfterAGapTheExtraPodsOfAReplayStartAnew(t *testing.T) {
	const last, more = 30, 10 // the minute of the last rate before it, and how many follow after the first one
	for _, minutes := range []int{5, 6, 40} {
		for _, kind := range []string{"a gap", "an outage", "a gap and an outage"} {
			for _, startup := range []float64{90, 240} { // seconds until a pod is Ready
				h, first := &centralHistory{Start: historyT0, Interval: 60}, last+minutes
				for i := range first + more + 1 {
					h.RPS, h.Base = append(h.RPS, f64(35)), append(h.Base, nil)
					if i <= last {
						h.Base[i] = f64(1000)
					} else if i >= first {
						h.RPS[i] = f64(60)
					}
				}
				run := historyRun(60, nil)
				run.startup = time.Duration(startup) * time.Second
				want := centralRecord{extra: 2 * 60 * last, measured: 60 * (last + more), forecast: 60 * last,
					shortage: (2.5 + 2) * startup, replicaTime: 60 * (4*last + 6*more)}
				switch kind {
				case "a gap": // the rate at its end stands for the minute before it
					clear(h.RPS[last+1 : first])
					want.add(centralRecord{extra: 2 * 60, measured: 60, shortage: 2 * 60, replicaTime: 4 * 60})
					if minutes <= 5 {
						want.saved = 2 * 60
					}
				case "an outage":
					run.outages = timeSpans{outageAt(last+1, first)}
				default:
					clear(h.RPS[last+1 : last+3])
					run.outages = timeSpans{outageAt(last+3, first)}
				}
				if minutes <= 5 {
					want.saved += 2 * startup
				}
				if days, _ := afterAnEmptyDay(h).run(run); len(days) != 1 || !sameRecord(days[0].centralRecord, want) {
					t.Errorf("%s of %d minutes, pods that start for %.0f s: %+v, want %+v", kind, minutes, startup, days, want)
				}
			}
		}
	}
}

// afterAnEmptyDay is a recording that begins a day earlier, with nothing in it: on its first day no forecast is used.
func afterAnEmptyDay(h *centralHistory) *centralHistory {
	c, n := *h, 86400/h.Interval
	c.Start, c.RPS, c.Base = h.Start-86400, append(make([]*float64, n), h.RPS...), append(make([]*float64, n), h.Base...)
	return &c
}

// outageWorld is a recording with outages, and how it is replayed when the operator knows of them.
type outageWorld struct {
	h       *centralHistory
	run     centralRun
	foreign bool // the outages were those of another workload: this one's rate is as it ever was
}

// newOutageWorld is a week of a demand that yesterday foresees more or less well. Now and then the store lacks some of it, the forecast is far too
// high, or there is none for many hours. The outages are short or long, some are whole days, and some touch midnight. The rate in
// them is low or, when they were seen at another workload, as it ever was.
func newOutageWorld(seed int64) *outageWorld {
	const days = 7
	rng := rand.New(rand.NewSource(seed))
	pick := func(of ...int) int { return of[rng.Intn(len(of))] }
	h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead, RPS: make([]*float64, days*1440+4)}
	w := &outageWorld{h: h, run: historyRun(int64(pick(60, 120)), nil)}
	w.run.p.DemandMemorySeconds, w.run.startup = int32(pick(0, 600)), time.Duration(pick(25, 90, 600))*time.Second
	base, wave, noise, every := 20+60*rng.Float64(), rng.Float64(), 0.1*rng.Float64(), pick(60, 180, 720)
	for i := range h.RPS {
		v := base * (1.1 + wave*math.Sin(2*math.Pi*float64(i%1440)/1440)) * math.Exp(rng.NormFloat64()*noise)
		if i%every < 20 {
			v *= 2.2
		}
		h.RPS[i] = &v
	}
	spells := func(n int, lengths []int, do func(from, until int)) {
		for range rng.Intn(n + 1) {
			from, minutes := 1440+rng.Intn((days-1)*1440), pick(lengths...)
			switch rng.Intn(4) {
			case 0: // from midnight on
				from -= from % 1440
			case 1: // up to midnight
				from = max(1440, from-from%1440+1440-minutes)
			}
			do(from, min(from+minutes, days*1440-1))
		}
	}
	var unforeseen [][2]int // there is no forecast for about half a day
	spells(2, []int{30, 700, 730, 760, 1000, 1440}, func(from, until int) { unforeseen = append(unforeseen, [2]int{from, until}) })
	level := []float64{0, 0.4, 0.4, 0.8, 1}[rng.Intn(5)]
	w.foreign = level == 1
	out := func(from, until int) {
		o := outageAt(from, until)
		w.run.outages = w.run.outages.with(o.from, o.until)
		for i := from; i < until; i++ {
			h.RPS[i] = f64(*h.RPS[i] * level)
		}
	}
	spells(6, []int{1, 3, 10, 60, 300, 1000, 1440, 2000}, out)
	for _, t := range unforeseen {
		if rng.Intn(2) == 0 && t[1]-t[0] > 180 {
			out(t[0]+10, t[0]+130)
		}
	}
	if seed%3 == 0 {
		spells(3, []int{2, 7, 200}, func(from, until int) { clear(h.RPS[from:until]) })
	}
	h.Base = naiveBase(h, 120)
	for _, t := range unforeseen {
		clear(h.Base[t[0]:t[1]])
	}
	spells(3, []int{60, 400, 1440}, func(from, until int) {
		for i := from; i < until && h.Base[i] != nil; i++ {
			h.Base[i] = f64(*h.Base[i]*3 + 100)
		}
	})
	return w
}

// evidence is what the operator knows of these days when it knows of these outages.
func (w *outageWorld) evidence(outages timeSpans) *centralEvidence {
	c := w.run
	c.outages = outages
	e, _ := historyEvidence(w.h, c, 60)
	return e
}

// The list of the outages can only keep the forecast out. The same days are replayed with the list and without it. No number of a day gets better by
// the list, and where the forecast is allowed with it, at whatever price, it is allowed without it, too. Otherwise pods that are lost at the right
// time would let a losing forecast in.
func TestTheListOfOutagesCanOnlyKeepTheForecastOut(t *testing.T) {
	calculates(t)
	seen, seeds := map[string]int{}, twinSeeds(200)
	for _, seed := range seeds {
		w := newOutageWorld(seed)
		with, without := w.evidence(w.run.outages), w.evidence(nil)
		for _, d := range without.days {
			if a, b := recordOf(with.days, d.date), d.centralRecord; a.saved > b.saved || a.extra < b.extra || a.replicaTime > b.replicaTime ||
				a.measured > b.measured || a.forecast > b.forecast {
				t.Fatalf("seed %d, %s, outages %v: %+v, without them %+v", seed, d.date, w.run.outages, a, b)
			}
		}
		for day := 4; day <= 7; day++ {
			for price := int32(1); price < 5000; price += price/6 + 1 {
				known, _, detail := with.judge(replayAt(day*1440), price)
				unknown, other, text := without.judge(replayAt(day*1440), price)
				if known && !unknown {
					t.Fatalf("seed %d, day %d, price %d: only the outages %v allow the forecast:\n%s\n%+v\nwithout them %s: %s\n%+v", seed, day, price,
						w.run.outages, detail, with.days, other, text, without.days)
				}
				seen[fmt.Sprintf("%v, without the list %v", known, unknown)]++
			}
		}
		for _, o := range w.run.outages {
			first, last := o.from.Add(24*time.Hour-1).Truncate(24*time.Hour), o.until.Truncate(24*time.Hour) // midnights in it
			for what, is := range map[string]bool{"at midnight": !first.After(last), "a whole day": last.Sub(first) >= 24*time.Hour,
				"seen at another workload": w.foreign} {
				if is {
					seen[what]++
				}
			}
		}
	}
	if len(seeds) >= 200 && (seen["true, without the list true"] < 5000 || min(seen["false, without the list true"], seen["false, without the list false"]) < 3000 ||
		min(seen["at midnight"], seen["a whole day"], seen["seen at another workload"]) < 40) {
		t.Errorf("setup: %v", seen)
	}
}

// A day for the half of which there was no forecast is no evidence, and an outage in that half does not make it one. Without
// the time of the outage there was a forecast for more than half of the rest.
func TestAnOutageMakesNoDayEvidence(t *testing.T) {
	h := recordedDemand(historyT0, 5, never, false)
	clear(h.Base[3*1440 : 3*1440+750])
	for _, outages := range []timeSpans{nil, {outageAt(3*1440+100, 3*1440+220)}} {
		e, _ := historyEvidence(between(h, historyT0, replayAt(4*1440+3).Unix()), historyRun(60, outages), 60)
		if day := recordOf(e.days, "2026-12-04"); !day.known() || day.evidence() {
			t.Errorf("outages %v: %+v is evidence", outages, day)
		}
		if _, reason, detail := e.verdict(replayAt(4*1440+5), 60); reason != "EvidenceCollecting" {
			t.Errorf("outages %v: %s (%s)", outages, reason, detail)
		}
	}
}

// An outage may hide 143 minutes of a day: a tenth of it, but for the minute before midnight, which never counts. After a longer one the day is not known,
// so the forecast stays out on the next one, whatever the days before show. A day later it is back.
func TestALongOutageHidesTheDay(t *testing.T) {
	const from = 6*1440 + 600
	for minutes, want := range map[int]string{143: "NetBenefit", 144: "EvidenceCollecting"} { // from the look before it on
		h, outage := recordedDemand(historyT0, 9, never, false), outageAt(from, from+minutes-1)
		for i := from; i < from+minutes-1; i++ {
			h.RPS[i] = f64(*h.RPS[i] * 0.4)
		}
		h.Base = naiveBase(h, 120)
		e, _ := historyEvidence(h, historyRun(60, timeSpans{outage}), 60)
		_, next, detail := e.judge(replayAt(7*1440), 60)
		if _, later, text := e.judge(replayAt(8*1440), 60); next != want || later != "NetBenefit" {
			t.Errorf("%d minutes: %s (%s), a day later %s (%s)", minutes, next, detail, later, text)
		}
	}
}

// What a wrong forecast costs in an outage counts, as far as the recorded rate shows it, also when nothing else is left of the days. So the price from
// which the forecast pays is not lower than for an operator that did not see the outage. Without its rates it would be.
func TestAReplayCountsWhatTheForecastCostInAnOutage(t *testing.T) {
	const from = 4*1440 + 720
	pays := func(days []centralDay) (price int32) {
		e := &centralEvidence{days: days}
		for use := false; !use && price < 1000; use, _, _ = e.judge(replayAt(8*1440), price) {
			price++
		}
		return price
	}
	for _, minutes := range []int{120, 720, 1440, 2880} {
		h := recordedDemand(historyT0, 9, never, false)
		for i := from; i < from+minutes; i++ {
			h.RPS[i], h.Base[i] = f64(*h.RPS[i]*0.4), f64(200)
		}
		outages := timeSpans{outageAt(from, from+minutes)}
		seeing, _ := historyEvidence(h, historyRun(60, outages), 60)
		blind, _ := historyEvidence(h, historyRun(60, nil), 60)
		without, _ := h.run(historyRun(60, outages))
		known, unseen, left := pays(seeing.days), pays(blind.days), pays(without)
		if known < unseen || known <= left {
			t.Errorf("an outage of %d minutes: it pays from %d on, for an operator that did not see it from %d on, and without its rates from %d on", minutes,
				known, unseen, left)
		}
	}
}

// lookingBack is a recording of the demand by a query whose rate looks back over some minutes.
// The outages are part of it: the low rate stays in the recording for that much longer.
func lookingBack(demand []float64, minutes int) *centralHistory {
	h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead}
	for i := range demand {
		sum := 0.0
		for k := range minutes {
			sum += demand[max(0, i-k)]
		}
		h.RPS = append(h.RPS, f64(sum/float64(minutes)))
	}
	h.Base = naiveBase(h, 120)
	return h
}

// What the forecast seems to save in an outage does not count. The pods that are left serve 40 % of the demand for an hour,
// both virtual fleets shrink on that rate, and the one with the forecast is short of less when the pods are back. For a smooth
// demand, which needs no forecast, that is enough to let it in at half of the price from which it pays. An operator that knows
// of the outage does not let it in, on the next day or on the one after it, whenever the outage was. (A fleet that was held
// for an hour really is better off with a forecast when it goes on. So the price from which the forecast pays may be a little
// lower, but not by a quarter.)
func TestTheFalseSavingsOfAnOutageDoNotCount(t *testing.T) {
	calculates(t)
	const day = 4
	fooled := 0
	for _, minutes := range []int{2, 4} {
		recorded := func(from, long int) *centralHistory {
			rng, demand := rand.New(rand.NewSource(1)), make([]float64, 6*1440+4)
			for i := range demand {
				demand[i] = (60 + 45*math.Sin(2*math.Pi*float64(i%1440-480)/1440)) * math.Exp(rng.NormFloat64()*0.05)
				if i >= from && i < from+long {
					demand[i] *= 0.4
				}
			}
			return lookingBack(demand, minutes)
		}
		allowed := func(h *centralHistory, outages timeSpans, price int32) (on [2]bool) {
			c := historyRun(60, outages)
			c.p.DemandMemorySeconds = 0
			e, _ := historyEvidence(h, c, price)
			for i := range on {
				on[i], _, _ = e.judge(replayAt((day+1+i)*1440), price)
			}
			return on
		}
		pays := int32(1) // from this price on, on one of the two days
		for h := recorded(0, 0); pays < 1000 && allowed(h, nil, pays) == [2]bool{}; {
			pays++
		}
		type outage struct{ minute, long int }
		outages := []outage{{1400, 40}, {1435, 10}} // 23:20 to 24:00, and 23:55 to 00:05
		for hour := range 24 {
			outages = append(outages, outage{60 * hour, 60})
		}
		for _, o := range outages {
			from, price := day*1440+o.minute, pays*3/4
			h := recorded(from, o.long)
			if on := allowed(h, timeSpans{outageAt(from, from+o.long)}, price); on != [2]bool{} {
				t.Errorf("a rate over %d minutes, an outage of %d minutes at %d:%02d: allowed %v at %d, and without the outage the forecast pays from %d on",
					minutes, o.long, o.minute/60, o.minute%60, on, price, pays)
			}
			if allowed(h, nil, price) != [2]bool{} {
				fooled++
			}
		}
	}
	if fooled < 10 {
		t.Errorf("setup: of these outages only %d would let the forecast in when nobody knew of them", fooled)
	}
}

func TestTimeSpans(t *testing.T) {
	spans := func(minutes ...int) (out timeSpans) {
		for i := 0; i+1 < len(minutes); i += 2 {
			out = append(out, timeSpan{replayAt(minutes[i]), replayAt(minutes[i+1])})
		}
		return out
	}
	for name, tc := range map[string]struct {
		before      timeSpans
		from, until int
		want        timeSpans
	}{
		"the first one":             {nil, 5, 6, spans(5, 6)},
		"a later one":               {spans(1, 2), 5, 6, spans(1, 2, 5, 6)},
		"an earlier one":            {spans(5, 6), 1, 2, spans(1, 2, 5, 6)},
		"between two":               {spans(1, 2, 8, 9), 5, 6, spans(1, 2, 5, 6, 8, 9)},
		"touching the end":          {spans(1, 2, 8, 9), 2, 4, spans(1, 4, 8, 9)},
		"touching the beginning":    {spans(5, 6), 4, 5, spans(4, 6)},
		"closing a gap":             {spans(1, 2, 5, 6, 8, 9), 2, 5, spans(1, 6, 8, 9)},
		"over several":              {spans(1, 2, 5, 6, 8, 9, 20, 21), 0, 10, spans(0, 10, 20, 21)},
		"inside another":            {spans(1, 9), 3, 4, spans(1, 9)},
		"from the same time on":     {spans(1, 4), 1, 2, spans(1, 4)},
		"longer, from the same one": {spans(1, 2), 1, 4, spans(1, 4)},
		"the same again":            {spans(1, 2), 1, 2, spans(1, 2)},
		"no time at all":            {spans(1, 2), 5, 5, spans(1, 2)},
		"one that ends before it":   {spans(1, 2), 6, 5, spans(1, 2)},
	} {
		before := slices.Clone(tc.before)
		if got := tc.before.with(replayAt(tc.from), replayAt(tc.until)); !slices.Equal(got, tc.want) || !slices.Equal(tc.before, before) {
			t.Errorf("%s: %v, want %v (before: %v)", name, got, tc.want, tc.before)
		}
	}
	three := spans(0, 1, 9, 10, 12, 13)
	for i, want := range []timeSpans{spans(0, 10, 12, 13), spans(0, 1, 9, 13)} {
		if got := three.joined(i); !slices.Equal(got, want) || !slices.Equal(three, spans(0, 1, 9, 10, 12, 13)) {
			t.Errorf("number %d and the next one joined: %v, want %v (before: %v)", i, got, want, three)
		}
	}
}

// Nothing at all is recorded: the report says so, and it has a beginning, for the API server refuses a status without one.
func TestAReportWithoutARateHasABeginning(t *testing.T) {
	h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead, RPS: make([]*float64, 5*1440+1), Base: make([]*float64, 5*1440+1)}
	e, report := historyEvidence(h, historyRun(60, timeSpans{outageAt(1440, 1500)}), 120)
	if len(e.days) != 0 || len(report.Days) != 0 || !report.To.Time.Equal(replayAt(5*1440)) || !report.From.Equal(&report.To) ||
		!strings.HasPrefix(report.Summary, "too little to judge: 0 of the last ") {
		t.Errorf("%+v, %+v", e.days, report)
	}
	if _, reason, _ := e.verdict(replayAt(5*1440+2), 120); reason != "EvidenceCollecting" {
		t.Errorf("the verdict is %s", reason)
	}
}

// Of more than fifty outages the two oldest become one, with the time between them. The others stay as they were seen: with an outage every few hours a
// full list would otherwise hide a part of every day, and no day would be known any more. But one that ended more than nine days ago is dropped. With the
// time after it, it would hide the whole week.
func TestTheListOfOutagesIsFull(t *testing.T) {
	v := newEvidenceRun(replayAt(0), 100)
	decide := func(outage bool) time.Time { // the time of the look
		v.decide(f64(1200), f64(20), outage)
		v.now = v.now.Add(time.Minute)
		return v.now.Add(-time.Minute)
	}
	var all timeSpans
	last := decide(false)
	for i := range 2 * centralMaxOutages {
		from := last
		for range 1 + i%3 {
			decide(true)
		}
		all = append(all, timeSpan{from, decide(false)})
		for range 6 + (i*7)%20 {
			last = decide(false)
		}
	}
	want := append(timeSpans{{all[0].from, all[centralMaxOutages].until}}, all[centralMaxOutages+1:]...)
	if got := v.evidence().outages; len(got) != centralMaxOutages || !slices.Equal(got, want) {
		t.Errorf("listed\n%v\nwant\n%v", got, want)
	}
	for ended, dropped := range map[time.Duration]bool{9*24*time.Hour + time.Second: true, 9 * 24 * time.Hour: false} {
		at := decide(false).Add(time.Minute) // the look that finds the next one
		full := slices.Clone(want)
		full[0] = timeSpan{at.Add(-ended - time.Minute), at.Add(-ended)}
		v.evidence().outages = full
		decide(true)
		next := append(full[1:], timeSpan{at.Add(-time.Minute), at})
		if !dropped {
			next = append(timeSpans{{full[0].from, full[1].until}}, next[1:]...)
		}
		if got := v.evidence().outages; len(got) != centralMaxOutages || !slices.Equal(got, next) {
			t.Errorf("the oldest ended %s before: listed\n%v\nwant\n%v", ended, got, next)
		}
		decide(false)
	}
}

// A service that invents a splendid past gets its forecast in, and it can invent another one every night. But the operator also sees what the forecasts
// do that really come. On each day they are out as soon as their two pods have cost 5 % of the invented yesterday, and after the first whole day on which
// they lost they stay out. So a forged past buys less than two days, and of these only some hours when it is not as large as the policy allows.
func TestAForgedHistoryBuysLessThanTwoDays(t *testing.T) {
	forged := func(now time.Time) *centralHistory {
		h := &centralHistory{Start: now.Unix() - 120 - 9*86400, Interval: 60}
		for i := range 9*1440 + 1 {
			rate, base := 50.0, 0.0
			if i%120 >= 100 {
				rate = 80
			}
			if (i+6)%120 >= 100 { // a burst the invented forecast always sees coming
				base = 80
			}
			h.RPS, h.Base = append(h.RPS, &rate), append(h.Base, &base)
		}
		return h
	}
	for begin, days := range map[int]int{0: 1, 143: 1, 144: 2, 720: 2, 1439: 2} { // the minute of the first decision, and on how many days the forecast gets in
		l := newLiveSteps(nil)
		l.now = replayAt(begin)
		e, reason, detail := l.fleets(1), "", ""
		for minute := begin; minute < 4*1440; minute++ {
			if l.now = replayAt(minute); e.report == nil || minute%1440 == 5 {
				e.take(forged(l.now), 60, 60)
			}
			e.step(l.r, l.r.now(), historyPolicy, historyStartup, podCount{ready: 1, current: 1}, f64(6000), f64(1e9))
			var use bool
			day, most := minute/1440, recordOf(e.days, utcDate(l.now.AddDate(0, 0, -1))).replicaTime/20
			if most == 0 { // for some minutes after midnight, until the next replay
				most = recordOf(e.days, utcDate(l.now.AddDate(0, 0, -2))).replicaTime / 20
			}
			want := day < days && float64(2*60*(minute-max(begin, day*1440))) <= most
			if use, reason, detail = e.verdict(l.now, 60); use != want {
				t.Fatalf("the first decision is in minute %d: in minute %d allowed %v (%s)", begin, minute, use, detail)
			}
		}
		if use, _, _ := e.judge(l.now, 60); !use || reason != "NoNetBenefit" {
			t.Errorf("setup: the invented days pay: %v, and the verdict is %s (%s)", use, reason, detail)
		}
	}
}

// Nothing is asked for that cannot be replayed, and the text says what to change.
func TestWhyADemandIsNotReplayed(t *testing.T) {
	naive := []string{"seasonalNaive"}
	const query, families = "sum(rate(a[2m]))", "only the seasonal-naive forecast can be replayed: set spec.prediction.families to [seasonalNaive]"
	for _, tc := range []struct {
		families []string
		days     int64
		query    string
		want     string
	}{
		{naive, 9, query, ""},
		{naive, 28, query, ""},
		{naive, 8, query, "spec.prediction.historyDays is 8 and a replay needs at least 9: the week that is judged, the day before it and the current one"},
		{[]string{"seasonalNaive", "statistical"}, 14, query, families},
		{[]string{"statistical"}, 14, query, families},
		{nil, 14, query, families},
		{naive, 14, query + " offset -1d", `the query uses "offset", which is not known to give for a past time what it gave then`},
	} {
		if got := replayRefusal(v2Settings{Families: tc.families, HistoryDays: tc.days}, tc.query); got != tc.want {
			t.Errorf("%+v: %q", tc, got)
		}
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
		`sum(rate(a[2m] offset 30s)) and count(last_over_time(a[30s] offset 30s))`: "",
		`max_over_time(rate(a[5m] OFFSET 1h30m)[1h:1m] offset 0.5h) * 2`:           "",
		`a{b="c"} offset 5m / a offset 1w`:                                         "",
		`rate(a[5m]offset 90)`:                                                     "",
		`rate({__name__="a"} [5m])`:                                                "",
		`max_over_time((rate(a[1m]) + sum(b) or c)[30m:1m])`:                       "",
		`max_over_time(sum(rate(a[1m])) by (x) [30m:1m]) > bool 1`:                 "",
		`sum(a) * (sum(b) >= BOOL sum(c)) + (a != bool b)`:                         "",

		`sum(rate(a[5m] offset -5m))`:                            "offset",
		`sum(rate(a[5m] OFFSET -5m))`:                            "OFFSET",
		`sum(rate(a[5m])) offset -1d`:                            "offset",
		`sum(rate(a[5m])) offset 1d`:                             "offset",
		`sum(rate(a[5m])) by (x) offset 1d`:                      "offset",
		`a{b="c"} offset -5m`:                                    "offset",
		`a offset 5m offset 5m`:                                  "offset",
		`a offset 5i`:                                            "offset",
		`a offset $__interval`:                                   "offset",
		`a offset (5m)`:                                          "offset",
		`offset 5m`:                                              "m",
		`sum(rate(a[5m] offset 5m @ 5))`:                         "@",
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
		`max_over_time(rate(a[1m])[1h])`:                         "[1h]", // [1h:], for VictoriaMetrics
		`max_over_time(sum(rate(a[1m]))[30m] offset 30s)`:        "[30m]",
		`max_over_time(sum(a) by (x)[30m])`:                      "[30m]",
		`max_over_time(a offset 5m[1h])`:                         "[1h]",
		`max_over_time(a{b="c"} offset 5m[1h])`:                  "[1h]",
		`max_over_time(5[1h])`:                                   "[1h]",
		`rate(a[5m][5m])`:                                        "[5m]",
		`sum(rate(a[1m] offset 30s + b))`:                        "+ inside rate()", // of a[1m] and b together, step by step
		`rate(a * b[5m])`:                                        "* inside rate()",
		`rate(a / on (x) b[5m])`:                                 "/ inside rate()",
		`rate(-a[5m])`:                                           "- inside rate()",
		`rate(a[5m], 5)`:                                         ", inside rate()",
		`RATE(sum(a) OR b[5m])`:                                  "OR inside rate()",
		`sum(rate(a[5m] unless b))`:                              "unless inside rate()",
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
	for _, later := range []float64{0, 120, -240} { // the last point is the newest settled one, or that of the request, or two older than it
		if _, err := decodeCentralHistory(edited(func(m map[string]interface{}) { m["start"] = m["start"].(float64) + later }), b, historyRecipe); err != nil {
			t.Errorf("an end %.0f s later: %v", later, err)
		}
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

// The forecast asks for a pod more than is needed for half an hour of every day and saves nothing, so it is not used at any price. One recorded rate
// that is so large that a minute of it is no number any more (JSON has such ones, and nothing refuses them) must not change that.
func TestAnAbsurdRateLetsNoForecastIn(t *testing.T) {
	for _, rate := range []float64{50, 1e12, 1e300, 1e307, math.MaxFloat64} {
		h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead}
		for i := range 8*1440 + 4 {
			h.RPS, h.Base = append(h.RPS, f64(50)), append(h.Base, f64(50))
			if i%1440 >= 600 && i%1440 < 630 {
				h.Base[i] = f64(60)
			}
		}
		h.RPS[4*1440+300] = f64(rate)
		e, _ := historyEvidence(h, historyRun(60, nil), 60)
		if _, reason, detail := e.verdict(replayAt(8*1440+5), 60); reason != "NoNetBenefit" {
			t.Errorf("a rate of %g: %s (%s)", rate, reason, detail)
		}
	}
}
