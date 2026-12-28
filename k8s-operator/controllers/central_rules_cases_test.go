package controllers

import (
	"strings"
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
		{"the clock is put back by three minutes", func(v *evidenceRun, pass func(time.Duration)) {
			pass(time.Minute)
			v.now = withMonotonic(v.now.Add(-3*time.Minute), 3*time.Minute)
		}, noon, 120, 0, 120},
		{"the clock is put back by an hour: the 120 s before that are forgotten, and there are as many after it", func(v *evidenceRun, pass func(time.Duration)) {
			pass(time.Minute)
			v.now = withMonotonic(v.now.Add(-time.Hour), 3*time.Minute)
		}, noon.Add(time.Hour), 0, 0, 0},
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

// The clock jumps between two looks. When that is by more than three minutes, the operator's own comparison begins anew, and the forecast stays out until that has nine
// tenths of yesterday. Published is when it jumped, by the present clock, until then. When another process has looked before, nobody knows how long ago that was. So a
// clock that is more than three minutes behind that look has jumped, and one that is ahead of it has not. The operator decides every two minutes from then on. Here it is
// away for some hours on the first whole day, gets other settings, or has no forecast on that day: then it knows all the same that it has cost nothing.
func TestAfterAJumpOfTheClockTheForecastStaysOut(t *testing.T) {
	calculates(t)
	const layout = "2006-01-02 15:04:05"
	at := func(text string) time.Time { // "25 12:00:00" is of December 2026
		if len(text) == len("25 12:00:00") {
			text = "2026-12-" + text
		}
		clock, err := time.Parse(layout, text)
		if err != nil {
			t.Fatal(err)
		}
		return clock
	}
	const set, none = "other settings", "no forecast on that day"
	for _, c := range []struct {
		what   string
		jumps  [][2]string // what the clock would show at a look, and what it shows. The first look is a minute before the first one of them
		begins bool        // the last look is the first one of a process
		jumped string      // what is published then
		then   string      // what happens at noon of the next day: so many hours without the operator
		until  string      // the first day on which the forecast is in use ("": it never went out)
	}{
		{"three minutes ahead", [][2]string{{"25 12:00:00", "25 12:03:00"}}, false, "", "", ""},
		{"a second more", [][2]string{{"25 12:00:00", "25 12:03:01"}}, false, "25 12:03:01", "", "27"},
		{"three minutes back", [][2]string{{"25 12:00:00", "25 11:57:00"}}, false, "", "", ""},
		{"a second more back", [][2]string{{"25 12:00:00", "25 11:56:59"}}, false, "25 11:56:59", "", "27"},
		{"three minutes back over midnight", [][2]string{{"26 00:01:00", "25 23:58:00"}}, false, "", "", ""},
		{"three hours ahead over midnight", [][2]string{{"25 22:00:00", "26 01:00:00"}}, false, "26 01:00:00", "", "27"},
		{"an hour and a half more: too little is left of the day", [][2]string{{"25 22:00:00", "26 02:30:00"}}, false, "26 02:30:00", "", "28"},
		{"three hours back over midnight", [][2]string{{"26 01:00:00", "25 22:00:00"}}, false, "25 22:00:00", "", "27"},
		{"a year back", [][2]string{{"25 12:00:00", "2025-12-25 12:00:00"}}, false, "2025-12-25 12:00:00", "", "27"},
		{"a year ahead, and put right after a minute", [][2]string{{"25 12:00:00", "2027-12-25 12:00:00"}, {"2027-12-25 12:01:00", "25 12:01:00"}}, false,
			"25 12:01:00", "", "27"},
		{"three times two minutes", [][2]string{{"25 12:00:00", "25 12:02:00"}, {"25 12:03:00", "25 12:05:00"}, {"25 12:06:00", "25 12:08:00"}}, false, "", "", ""},
		{"another process, three hours ahead", [][2]string{{"25 12:00:00", "25 15:00:00"}}, true, "", "", ""},
		{"another process, three minutes behind the last look", [][2]string{{"25 12:00:00", "25 11:56:00"}}, true, "", "", ""},
		{"another process, a second more", [][2]string{{"25 12:00:00", "25 11:55:59"}}, true, "25 11:55:59", "", "27"},
		{"ahead, and put right when another process begins", [][2]string{{"25 12:00:00", "25 15:00:00"}, {"25 16:00:00", "25 13:00:00"}}, true, "25 13:00:00", "", "27"},
		{"back by a year, and put right when another process begins", [][2]string{{"25 12:00:00", "2025-12-25 12:00:00"}, {"2025-12-25 12:01:00", "25 12:01:00"}}, true,
			"2025-12-25 12:00:00", "", "27"},
		{"ahead, and another process begins an hour after the last look", [][2]string{{"25 12:00:00", "25 15:00:00"}, {"25 16:00:00", "25 16:00:00"}}, true, "25 15:00:00", "", "27"},
		{"and two hours without the operator on the next day", [][2]string{{"25 12:00:00", "25 12:10:00"}}, false, "25 12:10:00", "2h", "27"},
		{"and three hours", [][2]string{{"25 12:00:00", "25 12:10:00"}}, false, "25 12:10:00", "3h", "28"},
		{"and other settings on the next day", [][2]string{{"25 12:00:00", "25 12:10:00"}}, false, "25 12:10:00", set, "26"},
		{"and no forecast on the next day", [][2]string{{"25 12:00:00", "25 12:10:00"}}, false, "25 12:10:00", none, "27"},
	} {
		v, up := newEvidenceRun(time.Time{}, 120), time.Minute
		look := func(clock time.Time) *centralOutcome {
			v.now = withMonotonic(clock, up)
			forecast := f64(20)
			if c.then == none && clock.Format("02") == "26" {
				forecast = nil
			}
			c := v.decide(f64(1200), forecast, false)
			if e := v.evidence(); e.report == nil || utcDate(e.report.To.Time) != utcDate(v.now) { // it is asked for the recording
				e.know(v.now, goodDays(v.now, 600, 60000))
			}
			return c
		}
		clock := at(c.jumps[0][0]).Add(-time.Minute)
		look(clock)
		for i, jump := range c.jumps {
			up += at(jump[0]).Sub(clock)
			if clock = at(jump[1]); c.begins && i == len(c.jumps)-1 {
				v.restart()
			}
			look(clock)
		}
		got, want := "", ""
		if jumped := v.a.Status.CentralForecast.ClockJumped; jumped != nil {
			got = jumped.UTC().Format(layout)
		}
		if c.jumped != "" {
			want = at(c.jumped).Format(layout)
		}
		if got != want {
			t.Errorf("%s: the clock has jumped at %q, want %q", c.what, got, want)
		}
		noon, first := clock.Truncate(24*time.Hour).Add(36*time.Hour), ""
		for end := clock.AddDate(0, 0, 4); clock.Before(end) && first == ""; {
			step := 2 * time.Minute
			if hours, err := time.ParseDuration(c.then); err == nil && clock.Before(noon) && !clock.Add(step).Before(noon) {
				step = hours
			}
			if clock, up = clock.Add(step), up+step; c.then == set && !clock.Before(noon) {
				v.p.Max++
				look(clock)
				noon = end
				clock, up = clock.Add(step), up+step
			}
			o := look(clock)
			if first == "" && o.Use {
				first = clock.Format("02")
			} else if !o.Use && (o.Reason != "EvidenceCollecting" || c.jumped == "" || !strings.HasPrefix(o.Detail, "the operator's clock jumped by more than 3 minutes, to ")) {
				t.Fatalf("%s: at %s: %s (%s)", c.what, clock, o.Reason, o.Detail)
			}
		}
		if c.until == "" { // at once
			c.until = clock.Format("02")
			if gone := clock.Sub(at(c.jumps[len(c.jumps)-1][1])); gone != 2*time.Minute {
				t.Errorf("%s: it was out for %s", c.what, gone)
			}
		}
		if first != c.until || v.a.Status.CentralForecast.ClockJumped != nil {
			t.Errorf("%s: in use from the %s on (%s), want the %s, %v", c.what, first, clock, c.until, v.a.Status.CentralForecast.ClockJumped)
		}
	}
}
