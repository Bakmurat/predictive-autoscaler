package controllers

import (
	"testing"
	"time"
)

// The rules in small examples, with numbers that can be worked out by hand. The model of central_rules_test.go is tried in random worlds, so
// something that both it and the operator got wrong would not be noticed there.

// Two virtual fleets have four pods, and six with the forecast, which are all Ready. Then something happens, and there are three decisions a minute apart
// at a rate that needs five pods. A pod is Ready 90 s after it was asked for. So without the forecast one pod is missing for the minute before the first
// of these decisions, and until 90 s after it. The two pods that the forecast had more serve all of that: 60 s + 90 s are saved.
// After a restart, after somebody set the clock, and after more than five minutes without a rate nobody knows whether they would be there. So they begin
// to start with the first rate. They cost as before, but in these minutes they save nothing.
func TestTheOperatorsOwnComparisonInNumbers(t *testing.T) {
	noon := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	four, five, forecast := f64(2400), f64(3000), f64(100)
	for _, c := range []struct {
		what     string
		happens  func(v *evidenceRun, pass func(time.Duration)) // since the last decision with four pods, until the first one with five
		at       time.Time                                      // of this last decision
		measured float64
		saved    float64
		forecast float64
	}{
		{"a minute goes by", func(v *evidenceRun, pass func(time.Duration)) { pass(time.Minute) }, noon, 180, 150, 180},
		{"150 s go by", func(v *evidenceRun, pass func(time.Duration)) { pass(150 * time.Second) }, noon, 270, 240, 270},
		{"151 s go by", func(v *evidenceRun, pass func(time.Duration)) { pass(151 * time.Second) }, noon, 120, 90, 120},
		{"five minutes without a rate", func(v *evidenceRun, pass func(time.Duration)) {
			for range 4 {
				pass(time.Minute)
				v.decide(nil, forecast, false)
			}
			pass(time.Minute)
		}, noon, 180, 150, 180},
		{"more than five minutes without a rate", func(v *evidenceRun, pass func(time.Duration)) {
			for range 5 {
				pass(time.Minute)
				v.decide(nil, forecast, false)
			}
			pass(time.Second)
		}, noon, 121, 0, 121},
		{"the operator is away for five minutes", func(v *evidenceRun, pass func(time.Duration)) { pass(5 * time.Minute) }, noon, 120, 90, 120},
		{"the operator is away for longer", func(v *evidenceRun, pass func(time.Duration)) { pass(301 * time.Second) }, noon, 120, 0, 120},
		{"a restart", func(v *evidenceRun, pass func(time.Duration)) { pass(time.Minute); v.restart() }, noon, 120, 0, 120},
		{"the clock is put back by a day", func(v *evidenceRun, pass func(time.Duration)) {
			pass(time.Minute)
			v.now = withMonotonic(v.now.AddDate(0, 0, -1), 3*time.Minute)
		}, noon.AddDate(0, 0, 1), 120, 0, 120},
		{"the clock is put forward by two seconds", func(v *evidenceRun, pass func(time.Duration)) {
			pass(time.Minute)
			v.now = withMonotonic(v.now.Add(2*time.Second), 3*time.Minute)
		}, noon, 120, 0, 120},
		{"the clock is corrected by a second", func(v *evidenceRun, pass func(time.Duration)) {
			pass(time.Minute)
			v.now = withMonotonic(v.now.Add(time.Second), 3*time.Minute)
		}, noon, 181, 151, 181},
		{"a reconcile without a lead", func(v *evidenceRun, pass func(time.Duration)) {
			pass(30 * time.Second)
			v.skip(false)
			pass(30 * time.Second)
		}, noon, 120, 90, 120},
		{"an outage at one look", func(v *evidenceRun, pass func(time.Duration)) {
			pass(time.Minute)
			v.decide(five, forecast, true)
			pass(time.Minute)
		}, noon, 120, 90, 120},
		{"a decision without a forecast", func(v *evidenceRun, pass func(time.Duration)) {
			pass(30 * time.Second)
			v.decide(four, nil, false)
			pass(30 * time.Second)
		}, noon, 180, 120, 150},
		{"midnight", func(v *evidenceRun, pass func(time.Duration)) { pass(time.Minute) }, noon.Add(-12*time.Hour - 20*time.Second), 160, 130, 160},
		// Five pods are needed for a minute, then six, then five again. The fifth would be Ready after ten minutes, and the sixth is sooner.
		{"a start that takes ten minutes, and the next one 90 s again", func(v *evidenceRun, pass func(time.Duration)) {
			pass(time.Minute)
			v.startup = 600
			v.decide(five, forecast, false)
			pass(time.Minute)
			v.startup = 90
			v.decide(f64(3600), forecast, false)
			pass(time.Minute)
		}, noon, 300, 60 + 120 + 60 + 30, 300},
	} {
		v := newEvidenceRun(c.at.Add(-2*time.Minute), 100)
		up := time.Duration(0)
		pass := func(d time.Duration) { up += d; v.now = withMonotonic(v.now.Add(d), up) }
		v.startup = 90
		for pass(0); v.now.Before(c.at); pass(time.Minute) {
			v.decide(four, forecast, false)
		}
		v.decide(four, forecast, false)
		if e := v.evidence(); e.fleets.without.count != 4 || e.fleets.with.count != 6 {
			t.Fatalf("%s: setup: %d and %d pods", c.what, e.fleets.without.count, e.fleets.with.count)
		}
		before := recordOf(v.evidence().live, "2026-12-25")
		c.happens(v, pass)
		for range 3 {
			v.decide(five, forecast, false)
			v.now = v.now.Add(time.Minute)
		}
		got := recordOf(v.evidence().live, "2026-12-25")
		if measured, saved, with := got.measured-before.measured, got.saved-before.saved, got.forecast-before.forecast; measured != c.measured ||
			saved != c.saved || with != c.forecast || got.extra-before.extra != 2*measured {
			t.Errorf("%s: %.0f s measured, %.0f saved, %.0f extra, %.0f s with a forecast; want %.0f, %.0f, twice the time, %.0f", c.what, measured, saved,
				got.extra-before.extra, with, c.measured, c.saved, c.forecast)
		}
	}
}

// The same in a replay. The recording needs four pods all the time, and five for three minutes at noon of the second day. From that day on there is
// a forecast that asks for two more. So on a whole day two pods cost 86,340 s each, and 60 s + 90 s are saved at noon.
// The looks at both ends of an outage did not find it, and the rates at them are used. Those between them are not, and no step that touches it
// counts. But what the forecast costs with these rates does, and it saves no more than without them.
func TestAReplayInNumbers(t *testing.T) {
	second := time.Unix(historyT0, 0).UTC().AddDate(0, 0, 1)
	noon := second.Add(12 * time.Hour)
	const day = 86340
	for _, c := range []struct {
		what     string
		period   int64
		hole     int              // the minutes before noon without a recorded rate
		outage   [2]time.Duration // from noon on
		measured float64
		saved    float64
		extra    float64
	}{
		{what: "a whole day", period: 60, measured: day, saved: 150, extra: 2 * day},
		{what: "a decision every two minutes", period: 120, measured: day - 60, saved: 120 + 90, extra: 2 * (day - 60)},
		{what: "five minutes from one rate to the next", period: 60, hole: 4, measured: day - 240, saved: 150, extra: 2 * (day - 240)},
		{what: "six minutes", period: 60, hole: 5, measured: day - 300, saved: 0, extra: 2 * (day - 300)},
		{what: "six minutes, in steps of two", period: 120, hole: 5, measured: day - 60 - 240, saved: 0, extra: 2 * (day - 60 - 240)},
		{what: "an outage with five minutes from one rate to the next", period: 60, outage: [2]time.Duration{-270 * time.Second, -30 * time.Second},
			measured: day - 300, saved: 90, extra: 2 * day},
		{what: "an outage with six minutes", period: 60, outage: [2]time.Duration{-330 * time.Second, -30 * time.Second},
			measured: day - 360, saved: 0, extra: 2 * day},
		{what: "an outage from one decision to another", period: 60, outage: [2]time.Duration{-4 * time.Minute, 0},
			measured: day - 240, saved: 90, extra: 2 * day},
		{what: "an outage at noon", period: 60, outage: [2]time.Duration{-time.Second, 121 * time.Second}, measured: day - 240, saved: 0, extra: 2 * day},
		{what: "an outage for the whole day", period: 60, outage: [2]time.Duration{-12 * time.Hour, 12 * time.Hour}, measured: 0, saved: 0, extra: 2 * day},
	} {
		h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: historyLead}
		for ts := h.Start; ts <= second.Unix()+86400+600; ts += h.Interval {
			rps, base := f64(40), f64(100)
			if since := ts - noon.Unix(); since >= 0 && since <= 120 {
				rps = f64(50)
			} else if since < 0 && since >= int64(-60*c.hole) {
				rps = nil
			}
			if ts < second.Unix() {
				base = nil
			}
			h.RPS, h.Base = append(h.RPS, rps), append(h.Base, base)
		}
		e := &centralEvidence{}
		if c.outage != [2]time.Duration{} {
			e.outages = timeSpans{{noon.Add(c.outage[0]), noon.Add(c.outage[1])}}
		}
		e.takeReplay(h.replay(centralRun{p: newEvidenceRun(noon, 100).p, startup: 90 * time.Second, period: c.period, outages: e.outages}, 100))
		if len(e.days) != 2 {
			t.Fatalf("%s: the two days before the one in which the recording ends: %+v", c.what, e.days)
		}
		if d := e.days[1]; d.date != utcDate(noon) || d.measured != c.measured || d.saved != c.saved || d.extra != c.extra {
			t.Errorf("%s: %+v, want %.0f s measured, %.0f saved, %.0f extra", c.what, d, c.measured, c.saved, c.extra)
		}
	}
}

// Both fleets begin with minReplicas at the first midnight of the recording. With fewer the first day would show a shortage that nobody had.
func TestAReplayBeginsWithMinReplicas(t *testing.T) {
	h := &centralHistory{Start: historyT0 - 5*3600, Interval: 60, LeadSeconds: historyLead}
	for ts := h.Start; ts <= historyT0+86400+600; ts += h.Interval {
		h.RPS, h.Base = append(h.RPS, f64(40)), append(h.Base, nil)
	}
	c := centralRun{p: newEvidenceRun(time.Unix(historyT0, 0), 100).p, startup: 90 * time.Second, period: 60}
	c.p.Min = 4
	days, report := h.replay(c, 100)
	if want := (centralRecord{measured: 86340, replicaTime: 4 * 86340}); days[0].date != utcDate(time.Unix(historyT0, 0)) || days[0].centralRecord != want {
		t.Errorf("%+v, want %+v", days[0], want)
	}
	if d := report.Days[0]; d.ShortageSeconds != 0 || d.ReplicaSeconds != 4*86340 || d.ReplicaWithForecastSeconds != 4*86340 {
		t.Errorf("the report: %+v", d)
	}
}
