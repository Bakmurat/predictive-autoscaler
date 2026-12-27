package controllers

import (
	"fmt"
	"maps"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// What the operator sees itself: the forecasts that really came, in its own comparison, which can only keep the forecast out, and the outages of the
// target. And that a restart changes no verdict, and a wrong clock takes one only when it goes back, or when it shows a time at which the verdict has ended.

// verdictClock lets a minute go by, in which somebody sets the clock by so much. The monotonic reading of the clock knows nothing of that.
func verdictClock(v *evidenceRun, by time.Duration) {
	next := v.now.Add(time.Minute)
	v.now = withMonotonic(next.Add(by), next.Sub(withMonotonic(next, 0))) // in local time: In and UTC would drop the reading
}

// Only the time between two decisions of one process counts, at the rate of the later one: when they are at most 150 seconds apart, both have a lead,
// neither found an outage, and nobody set the clock between them. A clock that is put right by a second was not set. Without an answer of the
// forecasting service the time counts, too, as time without a forecast. Nothing fills in what is left out.
func TestTheLiveComparisonCountsTheTimeBetweenTwoDecisions(t *testing.T) {
	type look struct {
		after   int    // seconds since the look before it
		how     string // "": a decision
		set     int    // by so many seconds the clock is set in this time
		restart bool   // another process makes it
	}
	start := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		looks              []look // after a good minute and before another one
		measured, forecast float64
	}{
		"nothing":                              {nil, 120, 120},
		"150 seconds":                          {[]look{{after: 150}}, 270, 270},
		"a second more":                        {[]look{{after: 151}}, 120, 120},
		"twice in one second":                  {[]look{{}}, 120, 120},
		"without a rate":                       {[]look{{after: 60, how: "unmeasured"}}, 120, 120},
		"without a rate, twice":                {[]look{{after: 60, how: "unmeasured"}, {after: 60, how: "unmeasured"}}, 120, 120},
		"without an answer of the service":     {[]look{{after: 60, how: "silent"}}, 180, 120},
		"in an outage":                         {[]look{{after: 60, how: "outage"}}, 60, 60},
		"without a lead":                       {[]look{{after: 60, how: "skipped"}}, 60, 60},
		"with an invalid query":                {[]look{{after: 60, how: "idle"}}, 60, 60},
		"by another process":                   {[]look{{after: 60, restart: true}}, 120, 120},
		"the clock is put forward":             {[]look{{after: 60, set: 2}}, 120, 120},
		"the clock is put back":                {[]look{{after: 60, set: -2}}, 120, 120},
		"the clock is put back by two minutes": {[]look{{after: 60, set: -120}}, 120, 120},
		"the clock is a second behind":         {[]look{{after: 60, set: 1}}, 181, 181},
		"the clock is a second ahead":          {[]look{{after: 60, set: -1}}, 179, 179},
	} {
		v := newEvidenceRun(withMonotonic(start, 0), 100)
		wall, up := start, time.Duration(0)
		do := func(l look) {
			passed := time.Duration(l.after) * time.Second
			up, wall = up+passed, wall.Add(passed+time.Duration(l.set)*time.Second)
			if v.now = withMonotonic(wall, up); l.restart {
				v.restart()
			}
			switch l.how {
			case "skipped":
				v.skip(false)
			case "idle":
				v.idle(false)
			case "unmeasured":
				v.decide(nil, f64(50), false)
			case "silent":
				v.decide(f64(1200), nil, false)
			default:
				v.decide(f64(1200), f64(50), l.how == "outage")
			}
		}
		for _, l := range slices.Concat([]look{{}, {after: 60}}, tc.looks, []look{{after: 60}}) {
			do(l)
		}
		if live := v.evidence().live; len(live) != 1 || live[0].date != "2026-12-25" || live[0].measured != tc.measured ||
			live[0].forecast != tc.forecast || live[0].replicaTime != 2*tc.measured {
			t.Errorf("%s: %+v, want %v s, %v s of them with a forecast", name, live, tc.measured, tc.forecast)
		}
	}
}

// Decisions at 23:59 and 00:01, and in one case at midnight sharp, too. The rate measured at 00:01 would turn yesterday's loss into a profit. So the
// minute before midnight is judged by nobody, and the one after it is today's. At midnight sharp there is nothing to say about the new day
// yet, and it is not listed. From then on yesterday's loss keeps the forecast out.
func TestADayIsFinalWithItsLastDecision(t *testing.T) {
	midnight := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	for _, sharp := range []bool{false, true} {
		v := newEvidenceRun(midnight.Add(-time.Minute), 100)
		v.decide(f64(600), f64(1), false)
		e := v.evidence()
		e.know(v.now, goodDays(v.now, 1000, 2000))
		yesterday := centralDay{"2026-12-24", centralRecord{extra: 2000, measured: 86340, forecast: 86340, replicaTime: 2 * 86340}}
		e.live = []centralDay{yesterday}
		e.fleets.with = newShadowFleet(v.now, 4) // two pods more than the other fleet
		if reason := v.verdict(); reason != "NetBenefit" {
			t.Fatalf("setup: %s", reason)
		}
		if v.now = midnight; sharp {
			v.decide(f64(600), f64(1), false)
		}
		if reason := v.verdict(); reason != "NoNetBenefit" || !slices.Equal(e.live, []centralDay{yesterday}) {
			t.Errorf("at midnight, with a decision %v: %s, %+v", sharp, reason, e.live)
		}
		v.now = midnight.Add(time.Minute)
		v.decide(f64(12000), f64(1), false)
		today := centralDay{"2026-12-25", centralRecord{saved: 2 * 60, extra: 2 * 60, measured: 60, forecast: 60, shortage: 18 * 60, replicaTime: 2 * 60}}
		if reason := v.verdict(); reason != "NoNetBenefit" || !slices.Equal(e.live, []centralDay{yesterday, today}) {
			t.Errorf("a minute after midnight, with a decision at midnight %v: %s, %+v, want %+v and %+v", sharp, reason, e.live, yesterday, today)
		}
	}
}

// While a pod does not start, the lead plans with its age, which says nothing about the others. So the pods of the virtual fleets beside the target
// start as fast as those of the last replay did. Before the first one there is only the lead's time.
func TestTheLivePodsStartAsInTheReplay(t *testing.T) {
	v := newEvidenceRun(time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC), 100)
	v.startup = 3600
	v.decide(f64(1200), nil, false)
	for i, want := range []time.Duration{time.Hour, 2 * time.Minute} {
		v.now = v.now.Add(time.Minute)
		v.decide(f64(float64(2400+1200*i)), nil, false)
		if pods := v.evidence().fleets.without.starting; len(pods) != i+1 || !pods[0].readyAt.Equal(v.now.Add(want)) {
			t.Errorf("%d replays: %+v at %s, want %s", i, pods, v.now, want)
		}
		v.evidence().know(v.now, goodDays(v.now, 600, 60000)) // with a start time of 120 s
	}
}

// Pods that were starting, and the holds of the virtual fleets, are dated on the clock that was a month ahead. They must not wait
// for that month, or both fleets are short, and too large, until then. The comparison goes on from the second decision on the right clock.
func TestTheVirtualFleetsDoNotWaitForAWrongClock(t *testing.T) {
	right := time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)
	v := newEvidenceRun(right.AddDate(0, 1, 0), 100)
	v.startup = 90
	v.decide(f64(600), f64(1), false)
	v.now = v.now.Add(time.Minute)
	v.decide(f64(6000), f64(1), false)
	v.now = right
	v.every(time.Minute, right.Add(2*time.Hour), func() { v.decide(f64(6000), f64(1), false) })
	if e := v.evidence(); e.fleets.without.ready != 10 || e.fleets.with.ready != 10 || len(e.live) != 1 || e.live[0].date != "2026-12-25" ||
		e.live[0].measured != 119*60 || e.live[0].shortage != 0 {
		t.Errorf("after the correction every pod is ready: %+v, %+v", e.fleets, e.live)
	}
	v.every(time.Minute, right.Add(4*time.Hour), func() { v.decide(f64(600), f64(1), false) })
	if e := v.evidence(); e.fleets.without.count != 1 || e.fleets.with.count != 1 {
		t.Errorf("and the fleets shrink with the demand: %+v", e.fleets)
	}
}

// A replay and the operator's own comparison are never mixed. The replay alone makes the days that the verdict is formed from, whatever the operator
// saw on them, and it leaves what the operator saw as it is.
func TestTheTwoComparisonsAreNotMixed(t *testing.T) {
	h := recordedDemand(historyT0, 9, never, false)
	own := []centralDay{{"2026-12-08", centralRecord{saved: -500, extra: 1e6, measured: 80000, forecast: 80000, replicaTime: 1e6}},
		{"2026-12-09", centralRecord{extra: 7000, measured: 7000, forecast: 7000, replicaTime: 7000}}}
	alone, both := &centralEvidence{}, &centralEvidence{live: slices.Clone(own)}
	for _, e := range []*centralEvidence{alone, both} {
		e.take(h, 60, 120)
	}
	if len(alone.days) != 7 || alone.days[6].date != "2026-12-08" || len(alone.live) != 0 {
		t.Fatalf("setup: %+v, %+v", alone.days, alone.live)
	}
	if !slices.Equal(both.days, alone.days) || !slices.Equal(both.live, own) {
		t.Errorf("days %+v and live %+v, want %+v and %+v", both.days, both.live, alone.days, own)
	}
}

// The operator's own comparison lists two dates at most, the present one and the one before it, in their order and in UTC, wherever the operator
// runs and however its clock jumps. With a date twice, or a third one, the API server would refuse the whole status.
func TestTheLiveDaysAreTodayAndYesterday(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC) // on the next day summer time ends there
	for _, restart := range []bool{false, true} {
		v := newEvidenceRun(withMonotonic(start, 0).In(ny), 100)
		for _, hours := range []int{0, 24, -24, 48, -48, 23, -25, 365 * 24, -365 * 24} {
			if verdictClock(v, time.Duration(hours)*time.Hour); restart {
				v.restart()
			}
			decisions := 0
			v.every(2*time.Minute, v.now.Add(38*time.Hour), func() {
				v.decide(f64(1200), f64(50), false)
				live := v.evidence().live
				if len(live) > 2 || len(live) == 2 && live[0].date >= live[1].date {
					t.Fatalf("the clock jumped by %d h, at %s: %+v", hours, v.now, live)
				}
				if decisions++; decisions == 1 {
					return // the time before it does not count
				}
				for i, d := range live { // a day is listed from the first time on that counts
					if want := utcDate(v.now.UTC().Add(-time.Second).AddDate(0, 0, i+1-len(live))); d.date != want {
						t.Fatalf("the clock jumped by %d h, at %s: %+v, want %s", hours, v.now, live, want)
					}
				}
			})
			if live := v.evidence().live; len(live) != 2 {
				t.Fatalf("the clock jumped by %d h, after a midnight: %+v", hours, live)
			}
		}
	}
}

// What the operator saw yesterday keeps the forecast out today when it saw 90 % of the day and the forecast lost more than 1 % of the
// replica-time, 5000 replica-seconds here, at the present price and in the numbers that are published. It lets no forecast in, whatever that saved,
// and no other day matters.
func TestTheVerdictAfterALossThatTheOperatorSaw(t *testing.T) {
	const benefit, loss, collecting = "NetBenefit", "NoNetBenefit", "EvidenceCollecting"
	const own = "but on 2026-12-24 it lost in the operator's own comparison"
	now := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)
	pays, loses := goodDays(now, 600, 60000), goodDays(now, 0, 60000)
	for name, tc := range map[string]struct {
		replay []centralDay
		ago    int // days before now
		seen   centralRecord
		price  int32
		reason string // "": any, but the forecast is out
		text   string
	}{
		"it lost more than it may":             {pays, 1, centralRecord{extra: 5001}, 120, loss, own + ", with the forecasts that came (0 saved, 83 extra), so it stays out on 2026-12-25"},
		"it lost as much as it may":            {pays, 1, centralRecord{extra: 5000}, 120, benefit, ""},
		"it made the shortage worse":           {pays, 1, centralRecord{saved: -42}, 120, loss, own},
		"it saved less than it cost":           {pays, 1, centralRecord{saved: 100, extra: 17001}, 120, loss, own},
		"the same at a higher price":           {pays, 1, centralRecord{saved: 100, extra: 17001}, 121, benefit, ""},
		"in whole numbers it lost more":        {pays, 1, centralRecord{saved: 100.9, extra: 17000.1}, 120, loss, own},
		"nine tenths of the day were seen":     {pays, 1, centralRecord{extra: 60000, measured: 77760}, 120, loss, own},
		"a second less":                        {pays, 1, centralRecord{extra: 60000, measured: 77759}, 120, benefit, ""},
		"there was hardly a forecast":          {pays, 1, centralRecord{extra: 5001, forecast: 1}, 120, loss, own},
		"it was the day before yesterday":      {pays, 2, centralRecord{extra: 60000}, 120, benefit, ""},
		"it is today":                          {pays, 0, centralRecord{extra: 5001}, 120, benefit, ""},
		"it was on a clock that was ahead":     {pays, -1, centralRecord{extra: 60000}, 120, benefit, ""},
		"it saved a lot, but not in a replay":  {loses, 1, centralRecord{saved: 1e6}, 120, loss, "0 replica-minutes of shortage saved"},
		"it saved a lot, two days of evidence": {pays[1:], 1, centralRecord{saved: 1e6}, 120, collecting, "2 of the last 7"},
		"it saved a lot, no replay":            {nil, 1, centralRecord{saved: 1e6}, 120, collecting, "there is no evidence yet"},
		"it lost, and in the replay, too":      {loses, 1, centralRecord{extra: 60000}, 120, loss, "0 replica-minutes of shortage saved"},
		"it lost, two days of evidence":        {pays[1:], 1, centralRecord{extra: 60000}, 120, "", "2 of the last 7"},
	} {
		if tc.seen.measured == 0 {
			tc.seen.measured = 86340
		}
		if tc.seen.forecast == 0 {
			tc.seen.forecast = tc.seen.measured
		}
		tc.seen.replicaTime = 500000
		e := &centralEvidence{last: now, live: []centralDay{{utcDate(now.AddDate(0, 0, -tc.ago)), tc.seen}}}
		if tc.replay != nil {
			e.know(now, tc.replay)
		}
		for when, e := range map[string]*centralEvidence{"": e, ", after a restart": publishedEvidence(e.status(false, "", ""), now)} {
			use, reason, detail := e.verdict(now, tc.price)
			if use != (tc.reason == benefit) || tc.reason != "" && reason != tc.reason || !strings.Contains(detail, tc.text) ||
				use && strings.Contains(detail, own) {
				t.Errorf("%s%s: %v %s (%s), want %s and %q", name, when, use, reason, detail, tc.reason, tc.text)
			}
		}
	}
}

// Since midnight the forecast may have cost 5 % of yesterday's replica-time more than it saved, 8,640 replica-seconds here, at the present price and in
// the numbers that are published. Above that it is out, however little of the day the operator has seen, until it has saved enough. It lets no
// forecast in, and no other day matters. Until the replay of the night comes, yesterday is the last day that the replay before it has shown.
func TestTheVerdictWhenTheForecastCostsTooMuchToday(t *testing.T) {
	const benefit, loss, collecting = "NetBenefit", "NoNetBenefit", "EvidenceCollecting"
	const own = "but on 2026-12-25 it has cost too much so far in the operator's own comparison"
	now := time.Date(2026, 12, 25, 0, 40, 0, 0, time.UTC)
	pays, loses, smaller := goodDays(now, 600, 60000), goodDays(now, 0, 60000), goodDays(now, 600, 60000)
	smaller[2].replicaTime = 100000
	for name, tc := range map[string]struct {
		replay []centralDay
		before time.Duration // the replay ended so long before now
		ago    int           // days before now
		seen   centralRecord
		price  int32
		reason string
		text   string
	}{
		"as much as it may cost":              {pays, 0, 0, centralRecord{extra: 8640}, 120, benefit, ""},
		"more":                                {pays, 0, 0, centralRecord{extra: 8641}, 120, loss, own + " (0 saved, 144 extra; the limit is 5 % of the 2880 replica-minutes of 2026-12-24), so it stays out until it has saved enough or the day is over"},
		"it has made the shortage worse":      {pays, 0, 0, centralRecord{saved: -73}, 120, loss, own},
		"it has saved enough":                 {pays, 0, 0, centralRecord{saved: 72, extra: 17280}, 120, benefit, ""},
		"nearly enough":                       {pays, 0, 0, centralRecord{saved: 72, extra: 17281}, 120, loss, own},
		"the same at a higher price":          {pays, 0, 0, centralRecord{saved: 72, extra: 17281}, 121, benefit, ""},
		"in whole numbers not enough":         {pays, 0, 0, centralRecord{saved: 72.9, extra: 17280.1}, 120, loss, own},
		"hardly a minute was seen":            {pays, 0, 0, centralRecord{extra: 8641, measured: 1}, 120, loss, own},
		"without a forecast now":              {pays, 0, 0, centralRecord{extra: 8641, forecast: 1}, 120, loss, own},
		"yesterday was smaller":               {smaller, 0, 0, centralRecord{extra: 5001}, 120, loss, "5 % of the 1667 replica-minutes"},
		"and it is no more than it may":       {smaller, 0, 0, centralRecord{extra: 5000}, 120, benefit, ""},
		"the replay of the night is not here": {smaller, time.Hour, 0, centralRecord{extra: 5001}, 120, loss, "5 % of the 1667 replica-minutes of 2026-12-23"},
		"nor has it cost too much":            {smaller, time.Hour, 0, centralRecord{extra: 5000}, 120, benefit, ""},
		"it was the day before yesterday":     {pays, 0, 2, centralRecord{extra: 60000}, 120, benefit, ""},
		"it was on a clock that was ahead":    {pays, 0, -1, centralRecord{extra: 60000}, 120, benefit, ""},
		"it was yesterday":                    {pays, 0, 1, centralRecord{extra: 60000}, 120, loss, "but on 2026-12-24 it lost in the operator's own comparison"},
		"it saves a lot, but not in a replay": {loses, 0, 0, centralRecord{saved: 1e6}, 120, loss, "0 replica-minutes of shortage saved"},
		"two days of evidence":                {pays[1:], 0, 0, centralRecord{extra: 60000}, 120, collecting, "2 of the last 7"},
		"no replay":                           {nil, 0, 0, centralRecord{extra: 60000}, 120, collecting, "there is no evidence yet"},
	} {
		if tc.seen.measured == 0 {
			tc.seen.measured = 2400
		}
		if tc.ago == 1 {
			tc.seen.measured = 86340
		}
		if tc.seen.forecast == 0 {
			tc.seen.forecast = tc.seen.measured
		}
		tc.seen.replicaTime = 2 * tc.seen.measured
		e := &centralEvidence{last: now, live: []centralDay{{utcDate(now.AddDate(0, 0, -tc.ago)), tc.seen}}}
		if tc.replay != nil {
			days := tc.replay
			if tc.before > 0 { // the same days one day earlier: 2026-12-23 is the last one
				days = goodDays(now.Add(-tc.before), 600, 60000)
				for i := range days {
					days[i].centralRecord = tc.replay[i].centralRecord
				}
			}
			e.know(now.Add(-tc.before), days)
		}
		for when, e := range map[string]*centralEvidence{"": e, ", after a restart": publishedEvidence(e.status(false, "", ""), now)} {
			use, reason, detail := e.verdict(now, tc.price)
			if use != (tc.reason == benefit) || reason != tc.reason || !strings.Contains(detail, tc.text) || use && strings.Contains(detail, own) {
				t.Errorf("%s%s: %v %s (%s), want %s and %q", name, when, use, reason, detail, tc.reason, tc.text)
			}
		}
	}
}

// The forecast is right until noon. Then it is too high, and the fleet that uses it has the one pod too many that the cap allows. Yesterday took 172,800
// replica-seconds without the forecast, so it may cost 8,640 of them: 144 minutes of this pod. In the evening comes a rise. The pod that the virtual fleet
// still has saves two minutes of shortage then, which pays for the day, and the forecast is in use again, until it has cost as much once more. A restart
// takes a minute away from the comparison and changes nothing else.
func TestAForecastThatCostsTooMuchTodayIsOutUntilItHasSavedEnough(t *testing.T) {
	first := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	for every, want := range map[int]string{
		1440: "in from minute 1, out from minute 865, in from minute 1202, out from minute 1213",
		205:  "in from minute 1, out from minute 866, in from minute 1202, out from minute 1214", // at 14:17 and 17:42, too
	} {
		v, turns, used := newEvidenceRun(first, 120), []string{}, "out"
		v.every(time.Minute, first.AddDate(0, 0, 1), func() {
			minute, rpm, forecast := int(v.now.Sub(first)/time.Minute), 1200.0, 20.0
			if minute >= 720 {
				forecast = 80
			}
			if minute >= 1200 && minute < 1230 {
				rpm = 2400
			}
			if minute%every == 37 {
				v.restart()
			}
			c, now := v.decide(&rpm, &forecast, false), "out"
			if e := v.evidence(); e.report == nil {
				e.know(v.now, goodDays(v.now, 600, 60000))
			}
			if c.Use {
				now = "in"
			}
			if now != used {
				used, turns = now, append(turns, fmt.Sprintf("%s from minute %d", now, minute))
			}
		})
		if got := strings.Join(turns, ", "); got != want {
			t.Errorf("a restart every %d minutes: %s, want %s", every, got, want)
		}
	}
}

// Every night a replay says that the forecast pays. But on the second day the forecasts that come are too high for a hundred minutes, and the operator sees a
// pod too many: 3.5 % of the day's pod time, less than would take the forecast out at once. So the forecast is out on the third day, from its first decision to its last one, also for another process, and on the fourth it is
// in use again. When the operator missed more than a tenth of the second day nothing follows from the rest. And with other settings what it saw is
// forgotten.
func TestALossThatTheOperatorSawCostsTheNextDay(t *testing.T) {
	first := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		forecast float64 // of the second day, in requests per second: 20 is right
		away     int     // minutes of that day
		settings bool    // at noon of the third day they change
		out      int     // minutes of the third day
	}{
		"the forecast was right":          {20, 0, false, 0},
		"it was too high":                 {80, 0, false, 1440},
		"a tenth of the day was not seen": {80, 142, false, 1440},
		"a minute more":                   {80, 143, false, 0},
		"it was too high, other settings": {80, 0, true, 721}, // for the first decision with them there is no replay yet
	} {
		v, out := newEvidenceRun(first, 120), 0
		v.every(time.Minute, first.AddDate(0, 0, 4), func() {
			day, minute := int(v.now.Sub(first)/(24*time.Hour)), int(v.now.Sub(first)/time.Minute)%1440
			forecast := 20.0
			switch {
			case day == 1 && minute >= 600 && minute < 600+tc.away:
				return
			case day == 1 && minute >= 1300 && minute < 1400:
				forecast = tc.forecast
			case day == 2 && minute == 0:
				v.restart()
			case day == 2 && minute == 720 && tc.settings:
				v.p.Max++
			}
			c := v.decide(f64(1200), &forecast, false)
			if e := v.evidence(); e.report == nil || minute == 6 {
				e.know(v.now, goodDays(v.now, 600, 60000))
			}
			if day == 2 && !c.Use {
				out++
			} else if !c.Use && !v.now.Equal(first) {
				t.Fatalf("%s: out at %s: %s (%s)", name, v.now, c.Reason, c.Detail)
			}
		})
		if out != tc.out {
			t.Errorf("%s: out for %d minutes of the third day, want %d", name, out, tc.out)
		}
	}
}

// What is published is what is judged: whole numbers, rounded against the forecast. A replay counts the days so, and the operator's own
// comparison is judged so. So a restart changes no verdict, and where the exact numbers say no, the published ones do too.
func TestARestartChangesNoVerdict(t *testing.T) {
	for exact, want := range map[centralRecord]centralRecord{
		{saved: 5.9, extra: 5.1, replicaTime: 5.9, measured: 5.9, forecast: 5.9}: {saved: 5, extra: 6, replicaTime: 5, measured: 5, forecast: 5},
		{saved: -5.1, extra: -5.9}: {saved: -6, extra: -5},
	} {
		if got := exact.whole(); got != want {
			t.Errorf("%+v is published as %+v, want %+v", exact, got, want)
		}
	}
	now := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewSource(3))
	near := func(measured, forecast float64) centralRecord { // near the points where the verdict turns; only the shortage has fractions
		return centralRecord{saved: rng.Float64()*3 - 0.5, extra: float64(rng.Intn(6) - 1), replicaTime: float64(rng.Intn(300)),
			measured: measured + float64(rng.Intn(20)-1), forecast: forecast + float64(rng.Intn(20)-1)}
	}
	seen := map[string]int{}
	for range 20000 {
		cost, exact, week, no := int32(1+rng.Intn(2)), goodDays(now, 0, 0), centralRecord{}, false
		days := goodDays(now, 0, 0)
		for i := range exact {
			day := near(centralMinMeasured, centralMinForecast)
			week.add(day)
			no = no || day.measured < centralMinMeasured || day.forecast < centralMinForecast
			exact[i].centralRecord, days[i].centralRecord = day, day.whole()
		}
		own := near(centralMinMeasured, 0)
		no = no || week.gain(cost) <= 0 || -exact[2].gain(cost) > 0.01*exact[2].replicaTime ||
			own.measured >= centralMinMeasured && -own.gain(cost) > 0.01*own.replicaTime
		e := &centralEvidence{last: now, live: []centralDay{{exact[2].date, own}}}
		e.know(now, days)
		use, before, text := e.verdict(now, cost)
		again, after, same := publishedEvidence(e.status(false, "", ""), now).verdict(now, cost)
		if use != again || before != after || text != same {
			t.Fatalf("%+v and %+v\nbefore a restart %s (%s)\nafter it %s (%s)", days, own, before, text, after, same)
		}
		if use && no {
			t.Fatalf("%+v and %+v at %d: the exact numbers say no", exact, own, cost)
		}
		if strings.Contains(text, "in the operator's own comparison") {
			before = "own"
		}
		seen[before]++
	}
	if len(seen) != 4 || seen["own"] < 100 || seen["NetBenefit"] < 100 {
		t.Fatalf("setup: %v", seen)
	}
}

// A day with a burst every three hours that the forecast foresees, and between the bursts a forecast that is always too high. The price is one at
// which it does not pay. Restarts do not make it look cheaper: the virtual fleet without a forecast goes on where it was, not at the count that
// the forecast has asked for. So the operator still sees the loss, and the forecast is out on the next day.
func TestRestartsDoNotMakeTheForecastLookCheaper(t *testing.T) {
	first := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	run := func(every time.Duration, cost int32) (string, centralRecord) {
		v := newEvidenceRun(first, cost)
		v.startup, v.current = 120, 7
		v.every(time.Minute, first.AddDate(0, 0, 1), func() {
			if since := v.now.Sub(first); every > 0 && since > 0 && since%every == 0 {
				v.current = v.evidence().fleets.with.count // the target runs what the forecast asked for
				v.restart()
			}
			rate := 3000.0
			if second := v.now.Unix() % 10800; second >= 5400 && second < 6900 {
				rate = 4200
			}
			v.decide(f64(rate), f64(80), false)
		})
		v.evidence().know(v.now, goodDays(v.now, 1e6, 0))
		return v.verdict(), recordOf(v.evidence().live, "2026-12-21")
	}
	_, day := run(0, 1)
	price := int32(0.8 * day.extra / day.saved)
	for _, every := range []time.Duration{0, 6 * time.Hour, time.Hour, 20 * time.Minute} {
		if reason, d := run(every, price); reason != "NoNetBenefit" || d.extra/d.measured < 0.95*day.extra/day.measured {
			t.Errorf("a restart every %s: %s, %.2f extra pods, without one %.2f", every, reason, d.extra/d.measured, day.extra/day.measured)
		}
	}
}

// The clock of the operator is wrong for a while: ahead, or behind. A clock that goes back by more than three minutes takes the last replay along, for it was
// wrong before or is wrong now, and so does one that shows a time before the end of that replay, by however little it went back. So a replay that was made on a
// wrong clock does not outlive that clock. It is so for every reconcile, and for another process, and the next forecast asks for the recording at once. Seconds
// change nothing. A clock that is so far ahead that the verdict has ended keeps the forecast out meanwhile. The outages stay in every case.
func TestAClockThatGoesBackTakesTheReplay(t *testing.T) {
	const hour, benefit, collecting = time.Hour, "NetBenefit", "EvidenceCollecting"
	noon := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		ended, by time.Duration // the replay ended so long before the last look on the right clock, and the next one is on a clock that is wrong by so much
		wrong     string        // the verdict meanwhile
		forgotten bool          // when the clock is right again
	}{
		{12 * hour, -365 * 24 * hour, collecting, true}, {12 * hour, -49 * hour, collecting, true}, {12 * hour, -hour, collecting, true},
		{12 * hour, -4*time.Minute - time.Second, collecting, true}, {12 * hour, -3 * time.Minute, benefit, false}, {12 * hour, -2 * time.Second, benefit, false},
		{2 * time.Minute, -3 * time.Minute, benefit, false}, {119 * time.Second, -3 * time.Minute, collecting, true},
		{12 * hour, 2 * time.Second, benefit, false}, {12 * hour, 3 * time.Minute, benefit, false}, {12 * hour, 5 * time.Minute, benefit, true},
		{12 * hour, 6 * time.Minute, benefit, true},
		{12 * hour, 12 * hour, benefit, true}, {12 * hour, 13 * hour, collecting, true}, {12 * hour, 365 * 24 * hour, collecting, true},
	} {
		for _, looks := range []int{0, 1, 5} { // decisions on that clock; 0: thirty reconciles with an invalid query
			for restart := range 3 { // never, before the first look on the wrong clock, before the first one on the right clock
				v := newEvidenceRun(withMonotonic(noon, 0), 120)
				decide := func() { v.decide(f64(1200), f64(50), false) }
				decide()
				v.evidence().know(noon.Add(time.Minute-tc.ended), goodDays(v.now, 600, 60000))
				v.evidence().asked = noon.Add(-10 * time.Second)
				v.evidence().outages = timeSpans{{noon.Add(-20 * hour), noon.Add(-19 * hour)}}
				v.now = v.now.Add(time.Minute)
				decide()
				before := v.a.Status.CentralForecast
				if !before.InUse || len(before.Days) != 3 || len(before.Outages) != 1 {
					t.Fatalf("setup: %+v", before)
				}
				if verdictClock(v, tc.by); restart == 1 {
					v.restart()
				}
				if looks == 0 {
					v.every(time.Minute, v.now.Add(30*time.Minute), func() { v.idle(false) })
				} else {
					v.every(time.Minute, v.now.Add(time.Duration(looks)*time.Minute), decide)
				}
				if reason := v.verdict(); reason != tc.wrong {
					t.Errorf("%+v, restart %d, after %d looks on the wrong clock: %s", tc, restart, looks, reason)
				}
				if restart == 2 {
					v.restart()
				}
				verdictClock(v, -tc.by)
				decide()
				want := *before
				// Two minutes have passed between the two looks, so a process that has just begun sees only three of the five.
				if tc.forgotten && (tc.by != 5*time.Minute || restart < 2) {
					if want.InUse, want.Days, want.History = false, nil, nil; !v.evidence().asked.IsZero() {
						t.Errorf("%+v, restart %d, after %d looks on the wrong clock: the next request waits", tc, restart, looks)
					}
				}
				if after := v.a.Status.CentralForecast; after.InUse != want.InUse || !reflect.DeepEqual(after.Days, want.Days) ||
					!reflect.DeepEqual(after.History, want.History) || !reflect.DeepEqual(after.Outages, want.Outages) {
					t.Errorf("%+v, restart %d, after %d looks on the wrong clock: %+v, before %+v", tc, restart, looks, after, before)
				}
			}
		}
	}
}

// The API server refuses the status of some looks in a row, whatever they were about. What the operator found at them is in the next status all the same, as
// if all of them had been published. It is so from the first status on that was taken: there is nothing before it that the operator goes on from.
func TestAStatusThatWasRefusedLosesNothing(t *testing.T) {
	noon := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	run := func(from, until int) (looks int, last *autoscalerv1alpha1.CentralForecastStatus) {
		v := newEvidenceRun(noon, 120)
		decide := func(outage bool) func() { return func() { v.decide(f64(1200), f64(50), outage) } }
		for i, look := range []func(){decide(false), func() { v.evidence().know(noon, goodDays(noon, 600, 60000)); decide(false)() }, decide(true), decide(false),
			func() { v.query += "_again"; decide(true)() }, decide(false), func() { v.idle(true) }, func() { v.idle(false) },
			func() { v.p.Max++; decide(false)() }, decide(true), decide(false), decide(false)} {
			v.refused = i >= from && i < until
			look()
			v.now = v.now.Add(time.Minute)
			looks = i + 1
		}
		return looks, v.a.Status.CentralForecast
	}
	looks, want := run(0, 0)
	if len(want.Outages) != 2 || len(want.Live) != 1 || want.Live[0].MeasuredSeconds != 60 {
		t.Fatalf("setup: %+v", want)
	}
	for from := 1; from < looks-1; from++ {
		for until := from + 1; until < looks; until++ {
			if _, got := run(from, until); !reflect.DeepEqual(got, want) {
				t.Errorf("the status of the looks %d to %d was refused: %+v, want %+v", from, until-1, got, want)
			}
		}
	}
}

// An outage is written down by every look, whatever it is about, from the look before it to the look after it. It lasts while a quarter of
// the count is missing, whatever became of the pods. Neither a restart nor an absence hides a part of it, and a second look in the same second
// adds nothing. The operator compares none of this time itself, and all other time between two decisions.
func TestAnOutageLastsFromLookToLook(t *testing.T) {
	noon := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	span := func(from, until int) timeSpan {
		return timeSpan{noon.Add(time.Duration(from) * time.Second), noon.Add(time.Duration(until) * time.Second)}
	}
	whole, lost, gone := podCount{ready: 8, current: 8}, podCount{ready: 6, lost: 2, current: 8}, podCount{absent: true}
	starting, fewer := podCount{ready: 6, current: 8}, podCount{ready: 7, current: 8}
	for name, tc := range map[string]struct {
		looks   map[int]podCount // by the second after noon; the operator is restarted before one at an odd second
		outages timeSpans
		now     bool
	}{
		"none":                                      {map[int]podCount{0: whole, 60: whole}, nil, false},
		"one look":                                  {map[int]podCount{0: whole, 60: lost, 120: whole, 180: whole}, timeSpans{span(0, 120)}, false},
		"it goes on":                                {map[int]podCount{0: whole, 60: lost, 120: lost}, timeSpans{span(0, 120)}, true},
		"its pods are replaced":                     {map[int]podCount{0: whole, 60: lost, 120: starting, 180: starting, 240: fewer, 300: fewer}, timeSpans{span(0, 240)}, false},
		"a scale-out is none":                       {map[int]podCount{0: whole, 60: {ready: 8, current: 20}, 120: {ready: 8, current: 20}}, nil, false},
		"a scale-out in one":                        {map[int]podCount{0: whole, 60: lost, 120: {ready: 8, current: 16}, 180: {ready: 12, current: 16}, 240: {ready: 13, current: 16}}, timeSpans{span(0, 240)}, false},
		"a scale-down is none":                      {map[int]podCount{0: whole, 60: {ready: 6, current: 4}, 120: {ready: 4, current: 4}, 180: {ready: 3, current: 3}}, nil, false},
		"all pods are deleted at once":              {map[int]podCount{0: whole, 60: {current: 8}, 120: {current: 8}, 180: whole}, timeSpans{span(0, 180)}, false},
		"a quarter of them, over a restart":         {map[int]podCount{0: whole, 61: starting, 120: starting, 180: whole}, timeSpans{span(0, 180)}, false},
		"fewer than a quarter":                      {map[int]podCount{0: whole, 60: fewer, 120: whole}, nil, false},
		"one after the other":                       {map[int]podCount{0: whole, 60: fewer, 120: starting, 180: whole}, timeSpans{span(60, 180)}, false},
		"the same, over a restart":                  {map[int]podCount{0: whole, 60: fewer, 121: starting, 180: whole}, timeSpans{span(60, 180)}, false},
		"a scale-down and a scale-out, a pod short": {map[int]podCount{0: whole, 60: {ready: 4, current: 5}, 120: {ready: 4, current: 5}, 180: {ready: 4, current: 8}, 240: whole}, nil, false},
		"in the middle of a scale-out":              {map[int]podCount{0: whole, 60: {ready: 12, current: 16}, 120: {ready: 8, current: 16}, 180: {ready: 14, current: 16}}, timeSpans{span(60, 180)}, false},
		"the first look ever":                       {map[int]podCount{0: lost, 60: whole}, timeSpans{span(-150, 60)}, false},
		"a restart in it":                           {map[int]podCount{0: whole, 60: lost, 121: starting, 180: whole}, timeSpans{span(0, 180)}, false},
		"a restart after it":                        {map[int]podCount{0: whole, 60: lost, 121: whole, 180: whole}, timeSpans{span(0, 121)}, false},
		"an absence that begins in one":             {map[int]podCount{0: whole, 60: lost, 7201: whole, 7260: whole}, timeSpans{span(0, 7201)}, false},
		"an absence that ends in one":               {map[int]podCount{0: whole, 60: whole, 7201: lost, 7260: whole}, timeSpans{span(60, 7260)}, false},
		"two, with a good look between them":        {map[int]podCount{0: whole, 60: lost, 120: whole, 180: lost, 240: whole}, timeSpans{span(0, 240)}, false},
		"two, with two good looks":                  {map[int]podCount{0: whole, 60: lost, 120: whole, 180: whole, 240: lost, 300: whole}, timeSpans{span(0, 120), span(180, 300)}, false},
		"a target that is scaled to 0 in one":       {map[int]podCount{0: whole, 60: lost, 120: {}, 180: {}}, timeSpans{span(0, 180)}, true},
		"a target that is at 0 for a while":         {map[int]podCount{0: whole, 60: {}, 120: {current: 8}, 180: starting, 240: fewer, 300: whole}, timeSpans{span(0, 240)}, false},
		"the same, over restarts":                   {map[int]podCount{0: whole, 61: {}, 121: {current: 8}, 181: starting, 241: fewer, 300: whole}, timeSpans{span(0, 241)}, false},
		"a target that is at 0 from the beginning":  {map[int]podCount{0: {}, 60: {}, 120: whole}, timeSpans{span(-150, 120)}, false},
		"a scale-down that is seen late":            {map[int]podCount{0: whole, 60: {ready: 8, current: 5}, 120: {ready: 5, current: 8}, 180: whole}, nil, false},
		"a Deployment that is deleted":              {map[int]podCount{0: whole, 61: gone, 120: gone, 180: {current: 8}, 240: whole}, timeSpans{span(0, 240)}, false},
		"a name that is wrong for a while":          {map[int]podCount{0: whole, 60: gone, 121: gone, 180: whole, 240: whole}, timeSpans{span(0, 180)}, false},
		"one that is deleted while it is at 0":      {map[int]podCount{0: whole, 60: {}, 121: gone, 180: whole}, timeSpans{span(0, 180)}, false},
		"a name that is wrong from the beginning":   {map[int]podCount{0: gone, 61: gone, 120: whole, 180: whole}, nil, false},
	} {
		at := slices.Sorted(maps.Keys(tc.looks))
		for _, kind := range []string{"decisions", "without a lead", "an invalid query"} {
			v := newEvidenceRun(noon, 100)
			compared, decided := 0, false // what the operator is to compare itself, and whether the look before was a decision
			for i, second := range at {
				pods := tc.looks[second]
				v.podsNow, v.now = &pods, noon.Add(time.Duration(second)*time.Second)
				if second%2 > 0 {
					v.restart()
				}
				decides := kind == "decisions" && pods.current > 0 // at 0 replicas the target is paused
				if decides && decided && second%2 == 0 && second-at[i-1] <= 150 {
					compared += second - at[i-1]
					for _, o := range tc.outages {
						if o.from.Before(v.now) && o.until.After(noon.Add(time.Duration(at[i-1])*time.Second)) {
							compared -= second - at[i-1]
						}
					}
				}
				decided = decides
				for range 1 + second/60%2 {
					if v.current = max(pods.current, 2); decides {
						v.decide(f64(1200), f64(20), false)
					} else if kind == "an invalid query" {
						v.idle(false)
					} else {
						v.skip(false)
					}
				}
			}
			e, own := v.evidence(), 0
			for _, d := range e.live {
				own += int(d.measured)
			}
			if !slices.Equal(e.outages, tc.outages) || e.outage != tc.now || own != compared {
				t.Errorf("%s, %s: %v (now %v), want %v; %d s compared, want %d", name, kind, e.outages, e.outage, tc.outages, own, compared)
			}
		}
	}
}

// An outage that is found after an absence may have begun at any time since the look before. But it is written down for eight days back at most, for
// no day before them is judged. When the clock went back, that look says nothing about how long ago it was. Then the outage is written down from
// 150 seconds before, and what was seen on the other clock stays, too.
func TestAnOutageIsWrittenDownForEightDaysAtMost(t *testing.T) {
	const day = 24 * time.Hour
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for _, restart := range []bool{false, true} {
		for ago, want := range map[time.Duration]time.Duration{time.Minute: time.Minute, 8 * day: 8 * day, 8*day + time.Minute: 8 * day,
			400 * day: 8 * day, -time.Minute: 150 * time.Second, -30 * day: 150 * time.Second} {
			for _, before := range []bool{false, true} { // whether the look before had found it, too
				v := newEvidenceRun(now.Add(-ago), 100)
				v.decide(f64(1200), f64(20), before)
				outages := slices.Clone(v.evidence().outages)
				if len(outages) != map[bool]int{true: 1}[before] {
					t.Fatalf("setup: %+v", outages)
				}
				if restart {
					v.restart()
				}
				v.now = now
				v.decide(f64(1200), f64(20), true)
				if got := v.evidence().outages; !slices.Equal(got, outages.with(now.Add(-want), now)) {
					t.Errorf("%s after a look that had found it %v, restart %v: %+v, want it from %s before", ago, before, restart, got, want)
				}
			}
		}
	}
}
