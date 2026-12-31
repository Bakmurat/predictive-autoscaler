package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Before the first replay there is no evidence, and the decisions go without the forecast. The operator already compares the two virtual fleets with
// the forecasts that come, and publishes that. Another process goes on with it.
func TestCentralForecastCollectsEvidenceAndIsNotUsedBeforeIt(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
	f.r.CentralForecastUse = true
	f.stub.set("eligible", 100) // an eligible bound is not what this autoscaler asked for
	var d decisionRecord
	for i := 0; i < 10; i++ {
		f.at(10 + 60*i)
		d = f.reconcile(t)
	}
	st := f.pa(t).Status.CentralForecast
	if st == nil || st.InUse || st.Reason != "EvidenceCollecting" || len(st.Days) != 0 || st.History != nil || len(st.Live) != 1 ||
		st.Live[0].Date != "2026-11-06" || st.Live[0].MeasuredSeconds != 540 || st.Live[0].ForecastSeconds < 480 {
		t.Fatalf("status.centralForecast: %+v", st)
	}
	if d.ForecastStatus == "used" || d.V2 == nil || d.V2.Central == nil || d.V2.Central.Use || d.V2.Accepted || d.DesiredReplicas != 5 {
		t.Fatalf("the decision must stay reactive: %+v central %+v", d, d.V2)
	}
	if c := f.cond(t, "PredictionReady"); c.Status != "False" || c.Reason != "EvidenceCollecting" {
		t.Fatalf("PredictionReady: %+v", c)
	}
	// base 80 rps needs 8 replicas; the cap allows 5 + min(2, 50 %) = 7: the virtual fleets differ, the target does not.
	if d.V2.Central.VirtualReplicas != 5 || d.V2.Central.VirtualReplicasWith != 7 || d.CurrentReplicas != 1 {
		t.Fatalf("virtual fleets: %+v", d.V2.Central)
	}
	// A restart: the day and both fleets go on from the status. Only the minute before the first decision is not compared.
	f.restart()
	for i := 10; i < 13; i++ {
		f.at(10 + 60*i)
		if c := f.reconcile(t).V2.Central; c.VirtualReplicas != 5 || c.VirtualReplicasWith != 7 {
			t.Fatalf("after a restart, virtual fleets: %+v", c)
		}
	}
	if st := f.pa(t).Status.CentralForecast; len(st.Live) != 1 || st.Live[0].MeasuredSeconds != 540+120 {
		t.Fatalf("after a restart: %+v", st)
	}
}

// The forecast raises the decision from 5 replicas to 7 when a replay of today says that it pays, the operator may use it, there is one, and the
// rate is known. Each of these is needed. And a loss that the operator saw yesterday itself is enough to keep the forecast out.
func TestCentralForecastRaisesTheDecisionOnlyWithEvidenceAndRelease(t *testing.T) {
	for name, tc := range map[string]struct {
		change  func(*testing.T, *v2Fixture, *centralEvidence)
		desired int32
		reason  string
	}{
		"evidence and release": {func(*testing.T, *v2Fixture, *centralEvidence) {}, 7, "NetBenefit"},
		"no bound at all: still used": {func(_ *testing.T, f *v2Fixture, _ *centralEvidence) {
			f.stub.set("collecting", 100)
		}, 7, "NetBenefit"},
		"not released": {func(_ *testing.T, f *v2Fixture, _ *centralEvidence) { f.r.CentralForecastUse = false }, 5, "NotReleased"},
		"costs as much as it saves": {func(_ *testing.T, f *v2Fixture, e *centralEvidence) {
			e.know(f.now, goodDays(f.now, 600, 72000))
		}, 5, "NoNetBenefit"},
		"saves nothing": {func(_ *testing.T, f *v2Fixture, e *centralEvidence) { e.know(f.now, goodDays(f.now, 0, 0)) }, 5, "NoNetBenefit"},
		"no replay since yesterday": {func(_ *testing.T, f *v2Fixture, e *centralEvidence) {
			yesterday := f.now.AddDate(0, 0, -1)
			e.know(yesterday, goodDays(yesterday, 600, 60000))
		}, 5, "EvidenceCollecting"},
		"the operator saw it lose yesterday": {func(_ *testing.T, f *v2Fixture, e *centralEvidence) {
			e.live = []centralDay{{utcDate(f.now.AddDate(0, 0, -1)), centralRecord{extra: 60000, measured: 86340, replicaTime: 5 * 86340}}}
		}, 5, "NoNetBenefit"},
		"no answer": {func(_ *testing.T, f *v2Fixture, _ *centralEvidence) { f.stub.set("status:503", 0) }, 5, "ForecastMissing"},
		"no measured rate": {func(t *testing.T, _ *v2Fixture, _ *centralEvidence) {
			vmServer(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
		}, 1, "RateUnavailable"},
	} {
		t.Run(name, func(t *testing.T) {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			f.r.CentralForecastUse = true
			f.stub.set("shadow", 100)
			f.reconcile(t)
			// Back to one replica, with three complete days of evidence.
			f.evidence(t).know(f.now, goodDays(f.now, 600, 60000))
			tc.change(t, f, f.evidence(t))
			scaleTo(t, f, 1)
			f.at(70)
			d, used := f.reconcile(t), tc.reason == "NetBenefit"
			if (d.ForecastStatus == "used") != used || d.DesiredReplicas != tc.desired || d.AppliedReplicas != tc.desired {
				t.Fatalf("status %s desired %d applied %d; central %+v", d.ForecastStatus, d.DesiredReplicas, d.AppliedReplicas, d.V2.Central)
			}
			st, ready := f.pa(t).Status, tc.reason
			if st.CentralForecast == nil || st.CentralForecast.InUse != used || st.CentralForecast.Reason != tc.reason || st.Prediction.Eligible != used {
				t.Fatalf("status: %+v / %+v", st.CentralForecast, st.Prediction)
			}
			if ready == "ForecastMissing" {
				ready = "DataUnavailable" // it says what the service answered
			}
			if c := f.cond(t, "PredictionReady"); c.Reason != ready || (c.Status == "True") != used {
				t.Fatalf("PredictionReady: %+v", c)
			}
		})
	}
}

// Another price judges the same evidence. With other settings it is about something else: what the replay showed and what the operator compared is
// forgotten. And nothing is kept or published when the central forecast is not asked for any more, however the reconcile ends.
func TestCentralEvidenceBelongsToOneBasis(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
	f.stub.set("shadow", 100)
	f.reconcile(t)
	basis := f.evidence(t).basis
	f.evidence(t).know(f.now, goodDays(f.now, 600, 60000))
	f.at(70)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; len(st.Days) != 3 || len(st.Live) != 1 || st.History == nil {
		t.Fatalf("published: %+v, want the three days of the replay, its report, and today", st)
	}
	// The price is not part of the evidence.
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = 10 })
	f.at(130)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st.Basis != basis || len(st.Days) != 3 || len(st.Live) != 1 || st.Live[0].MeasuredSeconds != 120 ||
		st.Reason != "NoNetBenefit" {
		t.Fatalf("a new price must judge the same evidence: %+v", st)
	}
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas++ })
	f.at(190)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st.Basis == basis || len(st.Days) != 0 || len(st.Live) != 0 || st.History != nil ||
		st.Reason != "EvidenceCollecting" {
		t.Fatalf("another policy must start again: %+v", st)
	}
	good := f.pa(t).Spec
	for i, fail := range []func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
		func(*autoscalerv1alpha1.PredictiveAutoscalerSpec) {}, // also when the reconcile ends before a decision
		withoutForecast["the metric query is invalid"],
		func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Name = "wbe" },
		func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Namespace = "elsewhere" },
	} {
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = *good.DeepCopy() })
		if f.minute(t, 4+2*i) == nil || f.r.of(f.req.String()).central == nil {
			t.Fatalf("setup: %d", i)
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Behavior.CentralForecast = nil
			fail(&a.Spec)
		})
		if st, e := f.minute(t, 5+2*i), f.r.of(f.req.String()).central; st != nil || e != nil {
			t.Errorf("%d: switched off, no evidence is kept or published: %+v, %+v", i, st, e)
		}
	}
}

// The verdict, in the order of its reasons. The table lists the days before the one in which the recording ends, oldest first: what the replay showed
// of each. Unless it says something else, that is the whole day with a forecast. The fleet has 100000 replica-seconds, of which yesterday alone may
// lose 1000.
func TestCentralVerdictTakesTheWeekAndYesterday(t *testing.T) {
	const cost, fleet, nothing = 10, 100000, -1.0
	now := time.Date(2026, 12, 29, 6, 0, 0, 0, time.UTC)
	good, idle, bad := centralRecord{saved: 1000, extra: 2000}, centralRecord{}, centralRecord{extra: 5000}
	const benefit, loss, collecting = "NetBenefit", "NoNetBenefit", "EvidenceCollecting"
	const minutes, alone, unknown = " replica-minutes of shortage saved at shortageCost 10, ", "together they pay, but 2026-12-28 alone did not",
		"the day before is not known, so the forecast stays out on 2026-12-29; measured: 2026-12-28 "
	type week []centralRecord
	for name, tc := range map[string]struct {
		days   week
		reason string
		text   string
	}{
		"Tuesday, after a quiet weekend":        {week{good, good, good, good, bad, idle, idle}, benefit, "7 days of evidence in the last 7"},
		"the same days without the week":        {week{bad, idle, idle}, loss, "3 days of evidence in the last 7"},
		"a loss of eight days ago":              {week{{extra: 1e6}, good, good, good, good, good, good, good}, benefit, "7 days of evidence"},
		"the price is met exactly":              {week{{saved: 300, extra: 3000}, idle, idle}, loss, "50 extra replica-minutes"},
		"and by one replica-second more":        {week{{saved: 300, extra: 2999}, idle, idle}, benefit, ""},
		"it saves replica-time and no shortage": {week{{extra: -1}, idle, idle}, benefit, ""},
		"Sunday, after a Saturday that lost":    {week{good, good, good, good, good, bad}, loss, alone + " (0 saved, 83 extra)"},
		"yesterday lost as much as it may":      {week{good, good, good, {extra: 1000}}, benefit, ""},
		"yesterday lost a little more":          {week{good, good, good, {extra: 1001}}, loss, alone},
		"yesterday made the shortage worse":     {week{good, good, good, {saved: -101}}, loss, alone},
		"yesterday saved more than it cost":     {week{good, good, good, {saved: 500, extra: 5000}}, benefit, ""},
		"only yesterday paid":                   {week{bad, bad, bad, {saved: 1000}}, loss, "4 days of evidence in the last 7"},
		"the days lost, and so did yesterday":   {week{bad, bad, bad}, loss, "250 extra replica-minutes"},
		"a tenth of yesterday is missing":       {week{good, good, good, {measured: 77760}}, benefit, "4 days of evidence in the last 7"},
		"a second more, and the rest of it paid": {week{good, good, good, {saved: 1e6, measured: 77759}}, collecting,
			"3 days of evidence in the last 7: 50" + minutes + "100 extra replica-minutes; but " + unknown + "89 % (2.4 h missing)"},
		"a second more of the day before": {week{good, good, good, {measured: 77759}, idle}, benefit, "4 days of evidence in the last 7: 50"},
		"nothing of yesterday is known":   {week{good, good, good, {measured: nothing}}, collecting, unknown + "0 % (24.0 h missing)"},
		"nor do the other days pay":       {week{bad, bad, bad, {measured: nothing}}, collecting, unknown},
		"an hour of yesterday lost it all": {week{good, good, good, {extra: 50000, measured: 3600}}, collecting,
			"3 days of evidence in the last 7 and a loss on 1 more: 50" + minutes + "933 extra replica-minutes; but " + unknown + "4 % (23.0 h missing)"},
		"two days of evidence, one of them lost":  {week{good, bad}, collecting, "2 of the last 7"},
		"two of them, and yesterday is not known": {week{good, good, {measured: 77759}}, collecting, "2 of the last 7"},
		"nothing yet": {nil, collecting, "0 of the last 7"},
		// There was no forecast for half of the day or more: such a day is known, but no evidence.
		"no forecast yesterday": {week{good, good, good, {forecast: nothing}}, benefit, "3 days of evidence in the last 7: 50"},
		"for a second less than half of it, but for more than half of the measured time": {week{good, good, good, {measured: 80000, forecast: 43199}},
			benefit, "3 days of evidence in the last 7: 50"},
		"for half of it": {week{good, good, good, {measured: 80000, forecast: 43200}}, benefit, "4 days of evidence in the last 7: 50"},
		"what it saved with fewer does not count": {week{idle, idle, idle, {saved: 1e6, forecast: 43199}}, loss,
			"3 days of evidence in the last 7: 0 replica-minutes of shortage saved"},
		"nor is it a third day of evidence": {week{good, good, {saved: 1000, forecast: 43199}}, collecting, "2 of the last 7"},
		"what yesterday lost with fewer keeps it out": {week{good, good, good, {extra: 1320, forecast: 43199}}, loss,
			"3 days of evidence in the last 7 and a loss on 1 more: 50" + minutes + "122 extra replica-minutes; " + alone + " (0 saved, 22 extra)"},
		// Of a day that is no evidence a loss counts, however little of it is known.
		"half a day with a benefit": {week{good, good, good, {saved: 1e6, measured: 43200}, idle}, benefit, "4 days of evidence in the last 7: 50"},
		"half a day with a loss": {week{good, good, good, {extra: 24000, measured: 43200}, idle}, loss,
			"4 days of evidence in the last 7 and a loss on 1 more: 50" + minutes + "500 extra replica-minutes"},
		"a second less, and the rest pay": {week{good, good, good, {extra: 23999, measured: 43200}, idle}, benefit,
			"4 days of evidence in the last 7 and a loss on 1 more"},
		"what was saved on a day that lost counts with it": {week{good, good, good, {saved: 100, extra: 24999, measured: 43200}, idle}, benefit,
			"4 days of evidence in the last 7 and a loss on 1 more: 52"},
		"at this price it lost nothing": {week{good, good, good, {saved: 100, extra: 1000, measured: 43200}, idle}, benefit,
			"4 days of evidence in the last 7: 50"},
		"the loss of a minute": {week{good, good, good, {extra: 24000, measured: 60}, idle}, loss, "and a loss on 1 more"},
		"a loss with hardly a forecast": {week{good, good, good, {extra: 24000, forecast: 1}, idle}, loss,
			"4 days of evidence in the last 7 and a loss on 1 more"},
	} {
		var days []centralDay
		for i, d := range tc.days {
			if d.measured == nothing {
				continue
			}
			if d.measured == 0 {
				d.measured = 86400
			}
			switch d.forecast {
			case 0:
				d.forecast = d.measured
			case nothing:
				d.forecast = 0
			}
			d.replicaTime = fleet
			days = append(days, centralDay{utcDate(now.AddDate(0, 0, i-len(tc.days))), d})
		}
		e := &centralEvidence{}
		e.know(now, days)
		use, reason, detail := e.verdict(now, cost)
		if use != (tc.reason == benefit) || reason != tc.reason || !strings.Contains(detail, tc.text) ||
			strings.Contains(detail, alone) != strings.Contains(tc.text, alone) { // only when the days together pay
			t.Errorf("%s: %v %s (%s), want %s and %q", name, use, reason, detail, tc.reason, tc.text)
		}
	}
}

// What the user reads: which day falls short, of measured time or of forecasts, and by how much.
func TestCentralVerdictSaysWhatIsMissing(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 5, 0, time.UTC)
	for name, tc := range map[string]struct {
		edit      func([]centralDay) []centralDay
		reason    string
		want, not []string
	}{
		"a day with a gap, a day without an entry": {func(d []centralDay) []centralDay {
			d[1].measured, d[2].measured = 77759, 86340 // the whole day: the time before midnight is never compared
			return d[1:]
		}, "EvidenceCollecting",
			[]string{"1 of the last 7", "3 are needed", "2026-12-21 0 % (24.0 h missing)", "2026-12-22 89 % (2.4 h missing)", "2026-12-23 100 %"},
			[]string{"2026-12-24", "2026-12-20", "100 % (", "no forecast"}},
		"nothing yet": {func([]centralDay) []centralDay { return nil }, "EvidenceCollecting",
			[]string{"0 of the last 7", "2026-12-21 0 %", "2026-12-22 0 %", "2026-12-23 0 %", "without a recorded request rate",
				"a quarter of the pods or more out of service", "0 replicas"}, nil},
		"days without forecasts": {func(d []centralDay) []centralDay {
			d[0].forecast, d[1].forecast, d[2].forecast = 0, 43200, 21600
			d[1].measured = 86000
			return d
		}, "EvidenceCollecting",
			[]string{"1 of the last 7", "2026-12-21 100 % (no forecast for 24.0 h)", "2026-12-22 99 %,",
				"2026-12-23 100 % (no forecast for 18.0 h)", "the day before has no data"}, nil},
		"no benefit, forecasts for half of the time": {func(d []centralDay) []centralDay {
			for i := range d {
				d[i].forecast = 43200
			}
			return d
		}, "NoNetBenefit", []string{"replica-minutes of shortage saved"}, []string{"missing", "no forecast"}},
	} {
		e := &centralEvidence{}
		e.know(now, tc.edit(goodDays(now, 0, 0)))
		_, reason, detail := e.verdict(now, 1)
		if reason != tc.reason {
			t.Errorf("%s: %s (%s), want %s", name, reason, detail, tc.reason)
		}
		for _, w := range tc.want {
			if !strings.Contains(detail, w) {
				t.Errorf("%s: %q does not say %q", name, detail, w)
			}
		}
		for _, w := range tc.not {
			if strings.Contains(detail, w) {
				t.Errorf("%s: %q must not say %q", name, detail, w)
			}
		}
	}
}

// An outage at the time of the daily rise hides what the forecast saves, for the rate in it is no measure of the demand. When the forecast does
// not pay, the message says how much of the days that decide is listed as one, whatever part of it lies in them. The first one of a full list
// may be many, with the time between them, and is left out.
func TestTheVerdictNamesTheOutages(t *testing.T) {
	now := time.Date(2026, 12, 29, 6, 0, 0, 0, time.UTC)
	midnight := now.Truncate(24 * time.Hour)
	minutes := func(from, until int) timeSpan {
		return timeSpan{midnight.Add(time.Duration(from) * time.Minute), midnight.Add(time.Duration(until) * time.Minute)}
	}
	listed := regexp.MustCompile(`; at least (\d+) minutes of the last 7 days are listed as outages \(a quarter of the pods or more out of service, or 0 replicas\)`)
	said := func(detail string) int {
		if m := listed.FindStringSubmatch(detail); m != nil {
			n, _ := strconv.Atoi(m[1])
			return n
		}
		return 0
	}
	full := make(timeSpans, centralMaxOutages)
	for i := range full {
		full[i] = minutes(60*(i-2*centralMaxOutages), 60*(i-2*centralMaxOutages)+2)
	}
	full[0].from = midnight.AddDate(0, 0, -6)
	lost := centralRecord{extra: 90000, measured: 86400, forecast: 86400, replicaTime: 100000}
	for _, tc := range []struct {
		outages      timeSpans
		saved, extra float64
		want         int // minutes; 0: nothing is said
	}{
		{nil, 0, 5000, 0},
		{timeSpans{minutes(-2000, -1988), minutes(-600, -588)}, 0, 5000, 24},
		{timeSpans{minutes(-7*1440-30, -7*1440+15), minutes(-10, 200)}, 0, 5000, 25},
		{full, 0, 5000, 98},
		{timeSpans{minutes(-9*1440, -8*1440), minutes(10, 200)}, 0, 5000, 0},
		{timeSpans{minutes(-600, -588)}, 1000, 5000, 0}, // it pays
	} {
		e := &centralEvidence{outages: tc.outages}
		e.know(now, goodDays(now, tc.saved, tc.extra))
		if use, reason, detail := e.verdict(now, 120); use != (tc.saved > 0) || said(detail) != tc.want {
			t.Errorf("%v: %s (%s), want %d", tc.outages, reason, detail, tc.want)
		}
	}
	// Also when it was the last day alone that lost, and in the first hour of the next day, when the same days still decide: the text names them.
	alone := fmt.Sprintf("; together they pay, but %s alone did not (0 saved, 1500 extra), so the forecast stays out on %s;", utcDate(midnight.AddDate(0, 0, -1)), utcDate(midnight))
	e := &centralEvidence{outages: timeSpans{minutes(-7*1440, -7*1440+5), minutes(-600, -588), minutes(600, 660)}}
	e.know(now, goodDays(now, 1000, 0))
	e.days[len(e.days)-1].centralRecord = lost
	for _, at := range []time.Time{now, midnight.Add(24*time.Hour + 30*time.Minute)} {
		if _, _, detail := e.verdict(at, 120); !strings.Contains(detail, alone) || said(detail) != 17 {
			t.Errorf("at %s: %s", at, detail)
		}
	}
}

// A replay gives the verdict for the UTC day in which its recording ends, however late on that day it was made. The verdict holds until 01:00 UTC of
// the next day: in this hour the next replay is due, and can be repeated when it fails. After that nobody knows what the day before was like, and
// the forecast stays out until a replay succeeds. Before the first one there is no verdict. It is the same after a restart, and wherever the operator
// runs, also when summer time has just ended there.
func TestAVerdictHoldsUntilOneInTheMorning(t *testing.T) {
	const hour, benefit, collecting = time.Hour, "NetBenefit", "EvidenceCollecting"
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	e := &centralEvidence{last: day}
	want := func(at time.Duration, reason string, text ...string) {
		t.Helper()
		for _, zone := range []*time.Location{time.UTC, ny} {
			now := day.Add(at).In(zone)
			if e.report != nil {
				e.report.To.Time = e.report.To.In(zone)
			}
			for when, e := range map[string]*centralEvidence{"": e, " after a restart": publishedEvidence(e.status(false, "", ""), now)} {
				use, got, detail := e.verdict(now, 120)
				if got != reason || use != (reason == benefit) || slices.ContainsFunc(text, func(s string) bool { return !strings.Contains(detail, s) }) {
					t.Errorf("at %s%s: %v %s (%s), want %s %q", now, when, use, got, detail, reason, text)
				}
			}
		}
	}
	want(hour, collecting, "there is no evidence yet")
	for _, ends := range []time.Duration{0, 3 * time.Minute, 12 * hour, 24*hour - time.Second} { // the recording
		e.know(day.Add(ends), goodDays(day, 600, 60000))
		for _, at := range []time.Duration{ends, 24*hour - time.Second, 24 * hour, 25*hour - time.Second} {
			want(at, benefit)
		}
		until := day.Add(ends).Format("is of 2006-01-02 15:04 UTC, ")
		want(25*hour, collecting, until, "held until 2026-11-03 01:00 UTC")
		want(30*24*hour, collecting, until, "held until 2026-11-03 01:00 UTC")
	}
	e.know(day.Add(26*hour), goodDays(day.AddDate(0, 0, 1), 600, 60000)) // two hours late, but then the forecast is back at once
	want(26*hour, benefit)
	want(49*hour-time.Second, benefit)
	want(49*hour, collecting)
}

// A pod of a virtual fleet costs from the moment it is asked for, and it serves when its start time is over, also in the middle of a step. A
// scale-down takes the pods first that would be Ready last.
func TestShadowFleet(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	f := newShadowFleet(t0, 2)
	f.scale(t0, 5, 90*time.Second)
	if s, r := f.advance(t0, at(60), 4); s != 2*60 || r != 5*60 {
		t.Fatalf("starting pods serve nothing yet: shortage %v, replica-time %v", s, r)
	}
	if s, _ := f.advance(at(60), at(120), 4); s != 2*30 || f.ready != 5 { // ready at 90 s, inside the step
		t.Fatalf("shortage %v, ready %d", s, f.ready)
	}
	f.scale(at(180), 7, 90*time.Second)
	f.scale(at(181), 8, 90*time.Second)
	f.scale(at(182), 4, 90*time.Second) // the newest starting pods go first, then the older ones, then a ready one
	if f.count != 4 || f.ready != 4 || len(f.starting) != 0 {
		t.Fatalf("after the scale-down: %+v", f)
	}
	// A slow start is over and the delay is short again: the later pods do not wait for the earlier ones.
	f.scale(at(200), 5, 600*time.Second)
	f.scale(at(260), 7, 60*time.Second)
	if f.advance(at(260), at(330), 0); f.ready != 6 || len(f.starting) != 1 {
		t.Fatalf("a shorter startup delay: %+v", f)
	}
	f.scale(at(330), 6, 60*time.Second) // the pod that would be ready last goes first
	if f.count != 6 || f.ready != 6 || len(f.starting) != 0 {
		t.Fatalf("after the scale-down: %+v", f)
	}
}

// pairPolicy needs two replicas for 1200 rpm, and three of them with a high forecast: the extra is capped at half of the need.
var pairPolicy = policyParams{Min: 1, Max: 12, CapacityRPM: 600, MaxExtraReplicas: 2, MaxExtraPercent: 50}

// The two fleets decide on the same rate, and only one of them on the forecast as well. Their difference counts for the time that has a rate. It is
// time with a forecast when the decision before it had one.
func TestShadowPairComparesOnlyAtARate(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	now := t0
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	s := shadowPair{without: newShadowFleet(now, 2), with: newShadowFleet(now, 2)}
	decide := func(sec int, rpm, forecast *float64, without, with int32) {
		t.Helper()
		now = t0.Add(time.Duration(sec) * time.Second)
		if s.decide(r, pairPolicy, 90*time.Second, rpm, forecast); s.without.count != without || s.with.count != with {
			t.Fatalf("at %d s: %d and %d replicas, want %d and %d", sec, s.without.count, s.with.count, without, with)
		}
	}
	pass := func(from, until int, rpm *float64, want centralRecord) {
		t.Helper()
		if got := s.pass(t0.Add(time.Duration(from)*time.Second), t0.Add(time.Duration(until)*time.Second), rpm, pairPolicy); got != want {
			t.Fatalf("%d to %d s: %+v, want %+v", from, until, got, want)
		}
	}
	// Only the second fleet uses the forecast. Its third pod is not Ready yet, but after 90 s it is.
	decide(0, f64(1200), f64(100), 2, 3)
	pass(0, 60, f64(2400), centralRecord{saved: 0, extra: 60, measured: 60, forecast: 60, shortage: 120, replicaTime: 120})
	pass(60, 120, f64(2400), centralRecord{saved: 30, extra: 60, measured: 60, forecast: 60, shortage: 120, replicaTime: 120})
	// Without a rate both hold, and nothing is compared.
	decide(120, nil, f64(100), 2, 3)
	pass(120, 180, nil, centralRecord{})
	// Without a forecast the count falls only after its holds, but the time after this decision had none.
	decide(180, f64(1200), nil, 2, 3)
	pass(180, 240, f64(1800), centralRecord{saved: 60, extra: 60, measured: 60, shortage: 60, replicaTime: 120})
}

// After a time without a rate the fleet with the forecast has the pods of the other one, as far as they are, and those that it has more begin
// to start. While pods take long to start one of them may be ready later than these: then the time in between counts with the pods that are.
func TestThePodsThatTheForecastHasMoreBeginToStartAnew(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	later := func(minutes int) time.Time { return now.Add(time.Duration(minutes) * time.Minute) }
	for _, gap := range []time.Duration{5 * time.Minute, 5*time.Minute + time.Second} {
		s := shadowPair{without: newShadowFleet(now, 5), with: newShadowFleet(now, 8), measured: now.Add(-gap)}
		s.without.ready, s.without.starting = 4, []startingPods{{later(6), 1}}
		s.without.state.belowCurrentSince, s.with.state.belowCurrentSince = later(-20), later(-20)
		anew := gap > centralMaxGap
		if s.resume(now, 2*time.Minute); s.without.state.belowCurrentSince.IsZero() != anew || s.with.state.belowCurrentSince.IsZero() != anew {
			t.Errorf("after %s both wait a new window before they remove a pod: %v", gap, anew)
		}
		if !anew {
			if s.with.ready != 8 || len(s.with.starting) != 0 {
				t.Errorf("after %s: %+v", gap, s.with)
			}
			continue
		}
		if s.with.count != 8 || s.with.ready != 4 || !slices.Equal(s.with.starting, []startingPods{{later(2), 3}, {later(6), 1}}) ||
			!slices.Equal(s.without.starting, []startingPods{{later(6), 1}}) {
			t.Errorf("after %s: %+v beside %+v", gap, s.with, s.without)
		}
		// Eight are needed for ten minutes: the one is short of four for six minutes and then of three, the other of one from the second to the sixth.
		if got := s.pass(now, later(10), f64(8*600), pairPolicy); got.shortage != 60*(6*4+4*3) || got.saved != 60*(6*4+4*3-2*4-4*1) {
			t.Errorf("after %s: %+v", gap, got)
		}
	}
}

// Nobody knows what the fleets would have done in more than five minutes without a rate. So the pods that the one with the forecast has more
// begin to start only after them: with a demand that has grown in the meantime, they would look like something the forecast saved. Up to
// five minutes change nothing, but a restart in them does, for then nobody knows which pods were starting. That holds however the time was
// spent, and for a replay.
func TestAGapWithoutARateSavesNothing(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	for _, gap := range []int{2, 5, 6, 40} { // minutes from the last rate to the next one
		check := func(how string, restarted bool, saved float64) {
			t.Helper()
			if (saved > 0) != (gap <= 5 && !restarted) || saved < 0 {
				t.Errorf("%d minutes without a rate, %s: the forecast saved %v replica-seconds", gap, how, saved)
			}
		}
		for how, without := range map[string]func(*evidenceRun){
			"unmeasured":         func(v *evidenceRun) { v.decide(nil, f64(50), false) },
			"paused":             func(v *evidenceRun) { v.skip(false) },
			"with a wrong query": func(v *evidenceRun) { v.idle(false) },
			"away":               func(*evidenceRun) {},
		} {
			for restart := -1; restart <= gap; restart++ {
				v := newEvidenceRun(start, 120)
				v.startup = 90
				v.every(time.Minute, start.Add(4*time.Minute), func() { v.decide(f64(1200), f64(50), false) })
				if f := v.evidence().fleets; f.without.count != 2 || f.with.count != 3 {
					t.Fatalf("setup: %d and %d replicas", f.without.count, f.with.count)
				}
				for m := 1; m < gap; m++ {
					if m == restart {
						v.restart()
					}
					without(v)
					v.now = v.now.Add(time.Minute)
				}
				if restart == gap {
					v.restart()
				}
				v.every(time.Minute, v.now.Add(5*time.Minute), func() { v.decide(f64(3000), f64(50), false) })
				check(fmt.Sprintf("%s, restart in minute %d", how, restart), restart > 0, recordOf(v.evidence().live, utcDate(start)).saved)
			}
		}
		h := &centralHistory{Start: start.Unix(), Interval: 60}
		for i, back := 0, 3000+gap; i < back+5; i++ { // on the second whole day: the first one has no forecast
			var rps *float64
			switch {
			case i <= 3000:
				rps = f64(20)
			case i >= back:
				rps = f64(50)
			}
			h.RPS, h.Base = append(h.RPS, rps), append(h.Base, f64(50))
		}
		saved := 0.0
		days, _ := h.run(centralRun{p: pairPolicy, startup: 90 * time.Second, period: 60})
		for _, d := range days {
			saved += d.saved
		}
		check("in a replay", false, saved)
	}
}

// The forecast sees a burst one minute ahead, and pods take five minutes to start: it saves two pods for one minute. When the operator is
// restarted between the two, or somebody sets its clock, back or forward, nobody knows which pods were starting. If they were ready then, the
// forecast would save four minutes more. So they begin to start anew: that saves nothing, and costs the same. Only the time over the event is
// not counted, and nothing waits until the clock is where it was.
func TestNoPodIsReadySoonerAfterARestartOrAnotherClock(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	burst := func(between func(*evidenceRun)) centralRecord {
		v := newEvidenceRun(withMonotonic(start, 0), 120)
		v.startup, v.current = 300, 5
		v.every(time.Minute, start.Add(10*time.Minute), func() { v.decide(f64(3000), f64(50), false) })
		v.decide(f64(3000), f64(70), false)
		if f := v.evidence().fleets; f.without.count != 5 || f.with.count != 7 || f.with.ready != 5 {
			t.Fatalf("setup: %+v", f)
		}
		between(v)
		v.every(time.Minute, start.Add(30*time.Minute), func() { v.decide(f64(4200), f64(70), false) })
		return recordOf(v.evidence().live, utcDate(start)).whole()
	}
	// A minute goes by, and in it the clock is set. Its monotonic reading knows nothing of that.
	set := func(v *evidenceRun, by time.Duration) {
		next := v.now.Add(time.Minute)
		v.now = withMonotonic(next.Add(by), next.Sub(withMonotonic(start, 0)))
	}
	usual := burst(func(v *evidenceRun) { set(v, 0) })
	if usual.saved != 120 || usual.measured != 29*60 {
		t.Fatalf("setup: %+v", usual)
	}
	if got := burst(func(v *evidenceRun) { set(v, time.Second) }); got.saved != 122 { // two pods for 61 seconds
		t.Errorf("a clock that is put right by a second is none that was set: %+v", got)
	}
	for _, by := range []time.Duration{0, -5 * time.Minute, -4 * time.Minute, -70 * time.Second, -time.Minute, -30 * time.Second, 2 * time.Second,
		30 * time.Second, 2 * time.Minute, 4 * time.Minute} {
		for _, restart := range []bool{true, false} {
			got := burst(func(v *evidenceRun) {
				if set(v, by); restart {
					v.restart()
				}
			})
			before, after := 600., 60*math.Ceil((19*time.Minute-by).Minutes())    // so long on the new clock, of which the first minute is not counted
			if by == -5*time.Minute || !restart && max(by, -by) > 3*time.Minute { // what was compared before is forgotten. Another process sees the minute less
				before = 0
			}
			if (restart || by != 0) && (got.saved != 0 || got.extra < 0 || got.measured != before+after-60) {
				t.Errorf("a restart %v, the clock is set by %v: %+v, without that %+v", restart, by, got, usual)
			}
		}
	}
}

// The permission to use central forecasts is one exact word. A typing error is an error, and not a no.
func TestCentralForecastUseFromEnv(t *testing.T) {
	for v, want := range map[string]struct{ use, fail bool }{"": {}, "enabled": {use: true}, "true": {fail: true}, "Enabled": {fail: true}} {
		t.Setenv(CentralForecastUseEnv, v)
		if use, err := CentralForecastUseFromEnv(); use != want.use || (err != nil) != want.fail {
			t.Errorf("%q: %v %v", v, use, err)
		}
	}
}

// The comparison must be what ml-engine/forecasting/policy_sim.py computes for the same demand (replay and window_costs,
// the code the offline study used). This test generates the cases and checks the committed file;
// ml-engine/tests/test_policy_sim.py recomputes the days in Python. Regenerate with UPDATE_V2_POLICY_FIXTURES=1.
const centralParityFile = "testdata/central-evidence-parity.json"

type centralParityCase struct {
	Policy         policyParams `json:"policy"`
	StartupSeconds int64        `json:"startup_seconds"`
	RPM            []float64    `json:"rpm"`
	CentralRPS     []*float64   `json:"central_rps"`
	Saved          []float64    `json:"saved"`
	Extra          []float64    `json:"extra"`
}

func centralParityCases() []centralParityCase {
	rng := rand.New(rand.NewSource(2412))
	var out []centralParityCase
	for c, startup := range []int64{0, 90, 300} {
		k := centralParityCase{Policy: policyParams{Min: 1, Max: 12, CapacityRPM: 1050, HeadroomPercent: []int32{10, 0, 10}[c],
			MaxExtraReplicas: 2, MaxExtraPercent: 50, DemandMemorySeconds: []int32{0, 600, 600}[c]}, StartupSeconds: startup}
		start := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
		now := start
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		e := &centralEvidence{fleets: shadowPair{without: newShadowFleet(now, 1), with: newShadowFleet(now, 1)}}
		for i := 0; i <= 2*1440; i++ {
			day := math.Sin(2*math.Pi*float64(i)/1440) + 1.2
			rpm := math.Round(day * 3000 * math.Exp(rng.NormFloat64()*0.12))
			k.RPM = append(k.RPM, rpm)
			var central *float64
			if i%97 != 0 {
				v := math.Round((math.Sin(2*math.Pi*float64(i+10)/1440) + 1.2) * 3000 / 60 * 1.5)
				central = &v
			}
			k.CentralRPS = append(k.CentralRPS, central)
			now = start.Add(time.Duration(i) * time.Minute)
			e.step(r, r.now(), k.Policy, time.Duration(startup)*time.Second, podCount{ready: 1, current: 1}, &rpm, central)
		}
		for _, d := range e.live {
			k.Saved, k.Extra = append(k.Saved, round3(d.saved)), append(k.Extra, round3(d.extra))
		}
		out = append(out, k)
	}
	return out
}

func TestCentralEvidenceParityFixture(t *testing.T) {
	got := centralParityCases()
	for i, k := range got {
		if len(k.Saved) != 2 || k.Saved[0] <= 0 || k.Extra[0] <= 0 {
			t.Fatalf("case %d does not exercise the comparison: %v %v", i, k.Saved, k.Extra)
		}
	}
	if os.Getenv("UPDATE_V2_POLICY_FIXTURES") == "1" {
		blob, _ := json.Marshal(got)
		if err := os.WriteFile(centralParityFile, append(blob, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(centralParityFile)
	if err != nil {
		t.Fatal(err)
	}
	var file []centralParityCase
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(file, got) {
		t.Fatalf("%s is stale: review the change, then regenerate with UPDATE_V2_POLICY_FIXTURES=1", centralParityFile)
	}
}

// The answer of the service takes so long that nobody can act on it any more. Then the decision goes without the forecast.
func TestAnExpiredCentralForecastIsNotUsed(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	f.r.CentralForecastUse = true
	f.stub.set("shadow", 100)
	f.reconcile(t)
	f.evidence(t).know(f.now, goodDays(f.now, 600, 60000))
	f.at(70)
	f.stub.mu.Lock()
	f.stub.after = func() { f.at(118) } // the answer arrives when its first target is two seconds away
	f.stub.mu.Unlock()
	d := f.reconcile(t)
	st := f.pa(t).Status.CentralForecast
	if d.ForecastStatus == "used" || d.DesiredReplicas != 5 || st.InUse || st.Reason != "ForecastMissing" {
		t.Fatalf("status %s desired %d; %+v", d.ForecastStatus, d.DesiredReplicas, st)
	}
}

// The evidence is published as it is judged: over the days of the last seven that a replay measured, with whether a decision may use it.
func TestTheCentralEvidenceIsExported(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
	ns, name := f.req.Namespace, f.req.Name
	t.Cleanup(func() { forgetConditionMetrics(ns, name) })
	f.r.CentralForecastUse = true
	f.stub.set("shadow", 100)
	want := func(when string, inUse, days float64, sums ...float64) {
		t.Helper()
		wantOnly(t, when+": in use", seriesOf(t, centralInUseGauge, ns, name), "", inUse)
		wantOnly(t, when+": days", seriesOf(t, centralDaysGauge, ns, name), "", days)
		if len(sums) == 0 { // no measured day: a sum of 0 would say that nothing was saved
			wantAbsent(t, when+": saved", seriesOf(t, centralSavedGauge, ns, name))
			wantAbsent(t, when+": extra", seriesOf(t, centralExtraGauge, ns, name))
			return
		}
		wantOnly(t, when+": saved", seriesOf(t, centralSavedGauge, ns, name), "", sums[0])
		wantOnly(t, when+": extra", seriesOf(t, centralExtraGauge, ns, name), "", sums[1])
	}
	f.reconcile(t)
	want("first decision", 0, 0)
	f.evidence(t).know(f.now, goodDays(f.now, 600, 60000))
	f.evidence(t).days[0].measured = 0.89 * 86400 // a day that does not count is not in the sums
	f.at(70)
	f.reconcile(t)
	want("two measured days", 0, 2, 1200, 120000)
	f.evidence(t).days[0].measured = 86400
	f.at(130)
	f.reconcile(t)
	want("three measured days", 1, 3, 1800, 180000)
	good := f.evidence(t).days
	for i, tc := range []struct {
		price                            int32
		saved, inUse, savedSum, extraSum float64
	}{{120, 50, 1, 1800, 180000}, {120, 40, 1, 1840, 185000}, {99, 50, 0, 1850, 185000}} {
		part := centralDay{utcDate(f.now.AddDate(0, 0, -4)), centralRecord{saved: tc.saved, extra: 5000, measured: 3600, forecast: 3600}}
		f.evidence(t).days = append([]centralDay{part}, good...)
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Behavior.CentralForecast.ShortageCost = tc.price
		})
		f.at(140 + 15*i)
		f.reconcile(t)
		want("an hour of a fourth day is known: only its loss counts, at the present price", tc.inUse, 3, tc.savedSum, tc.extraSum)
	}
	f.evidence(t).days = good
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = 120 })
	scaleTo(t, f, 0)
	f.at(190)
	f.reconcile(t)
	want("paused", 0, 3, 1800, 180000)
	scaleTo(t, f, 5)
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		withoutForecast["forecasting is switched off"](&a.Spec)
	})
	f.at(250)
	f.reconcile(t)
	want("forecasting is switched off", 0, 3, 1800, 180000)
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast = nil })
	f.at(310)
	f.reconcile(t)
	for what, g := range map[string]*prometheus.GaugeVec{"in use": centralInUseGauge, "days": centralDaysGauge,
		"saved": centralSavedGauge, "extra": centralExtraGauge} {
		wantAbsent(t, "no longer configured: "+what, seriesOf(t, g, ns, name))
	}
}

// A time in which the forecast is not judged costs this time and nothing else: a pause for maintenance, a configuration that is incomplete or
// wrong, forecasting that is switched off, decisions that are too far apart. The decisions go without the forecast then, and the status says why,
// and what to change. The days stay, published and in memory, and the operator goes on looking at the target. When it is over the forecast is in use
// at once, and the operator's own comparison goes on from its second decision.
func TestTheEvidenceSurvivesATimeWithoutTheForecast(t *testing.T) {
	spec := func(edit func(*autoscalerv1alpha1.PredictiveAutoscalerSpec)) func(*testing.T, *v2Fixture) {
		return func(t *testing.T, f *v2Fixture) {
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { edit(&a.Spec) })
		}
	}
	cadence := func(grid, update int32) func(*testing.T, *v2Fixture) {
		return func(t *testing.T, f *v2Fixture) { setCadence(t, f, grid, update) }
	}
	const slow = "set spec.prediction.sampleIntervalSeconds to 60 or 120 and spec.prediction.updateIntervalSeconds to at most 120"
	for name, tc := range map[string]struct {
		spoil        func(*testing.T, *v2Fixture)
		reason, text string
		ready        string // the reason of PredictionReady ("": there is no such condition)
	}{
		"paused": {func(t *testing.T, f *v2Fixture) { scaleTo(t, f, 0) }, "NotEvaluated", "the target is paused", "NotEvaluated"},
		"without a capacity": {spec(func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Metrics.Requests.CapacityPerReplica = nil }),
			"NotEvaluated", "it is not known what one replica can take, or the settings are not valid (see CapacityConfigured and PredictionReady)", "CapacityMissing"},
		"with an invalid horizon": {spec(func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Prediction.HorizonMinutes = 61 }),
			"NotEvaluated", "it is not known what one replica can take, or the settings are not valid (see CapacityConfigured and PredictionReady)", "SettingsInvalid"},
		"with an invalid query":            {spec(withoutForecast["the metric query is invalid"]), "NotEvaluated", "the metric query is invalid", "NotEvaluated"},
		"switched off":                     {spec(withoutForecast["forecasting is switched off"]), "NotEvaluated", "forecasting is switched off", ""},
		"on a grid of 300 s":               {cadence(300, 60), "CadenceTooSlow", slow, "CadenceTooSlow"},
		"on a grid of 180 s":               {cadence(180, 60), "CadenceTooSlow", slow, "CadenceTooSlow"},
		"with an update interval of 300 s": {cadence(60, 300), "CadenceTooSlow", slow, "CadenceTooSlow"},
	} {
		t.Run(name, func(t *testing.T) {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			withEvidence(t, f)
			good, before := f.pa(t), f.pa(t).Status.CentralForecast
			tc.spoil(t, f)
			if err := os.Truncate(f.path, 0); err != nil { // with an invalid query there is no decision
				t.Fatal(err)
			}
			for m := 5; m <= 15; m += 5 {
				f.minute(t, m)
				st := f.wantCentral(t, "without the forecast", tc.reason, 60)
				if st.Basis != before.Basis || !reflect.DeepEqual(st.Days, before.Days) || !st.LastLook.Time.Equal(f.now) ||
					!strings.Contains(st.Message, tc.text) || !strings.HasSuffix(st.Message, "; the evidence so far is kept") {
					t.Fatalf("minute %d: %+v, before %+v", m, st, before)
				}
				if raw, err := os.ReadFile(f.path); err != nil || len(raw) > 0 && lastDecision(t, f.path).ForecastStatus == "used" {
					t.Fatalf("minute %d: the decision must go without the forecast: %v, %s", m, err, raw)
				}
			}
			if p := f.pa(t).Status.Prediction; p != nil && p.Eligible || (p == nil) != (tc.ready == "") {
				t.Fatalf("status.prediction: %+v", p)
			} else if p != nil {
				if c := f.cond(t, "PredictionReady"); c.Status != "False" || c.Reason != tc.ready {
					t.Fatalf("PredictionReady: %+v, want %s", c, tc.ready)
				}
			}
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = *good.Spec.DeepCopy() })
			scaleTo(t, f, 5)
			for i, today := range []int64{60, 120} {
				f.minute(t, 20+i)
				f.wantCentral(t, "after it", "NetBenefit", today)
			}
		})
	}
	// The cadence is named from the first decision on, also when there is no evidence yet.
	f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
	setCadence(t, f, 300, 60)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st == nil || st.InUse || st.Reason != "CadenceTooSlow" || len(st.Days) != 0 || len(st.Live) != 0 {
		t.Fatalf("from the first decision on: %+v", st)
	}
}

// outagesOf are the published outages, in seconds after v2Origin.
func outagesOf(st *autoscalerv1alpha1.CentralForecastStatus) (out [][2]int) {
	for _, o := range st.Outages {
		out = append(out, [2]int{int(o.From.Sub(v2Origin).Seconds()), int(o.Until.Sub(v2Origin).Seconds())})
	}
	return out
}

// Two of seven pods stop serving and the rate counted at the others collapses. The operator holds the count, and its own comparison does
// not take the collapse for a fall and a rise of the demand: both virtual fleets hold and the time is not compared. The forecast may
// raise the decision as before. In Recommend mode, which holds nothing, the evidence is the same.
func TestAnOutageIsNoEvidence(t *testing.T) {
	for _, mode := range []string{autoscalerv1alpha1.ModeActive, autoscalerv1alpha1.ModeRecommend} {
		t.Run(mode, func(t *testing.T) {
			f := centralHarness(t, mode, "3000", 120)
			serve := serveReplicaSetPods(t, f)
			withEvidence(t, f)
			setReplicas(t, f.r, f.req, 7)
			f.at(130)
			f.reconcile(t)
			serve(lostPods(2)...)
			setReadyPods(t, f.r, f.req, 5)
			vmServer(t, rateBody(t, "600"), 200)
			for i := 3; i < 48; i++ {
				f.at(10 + 60*i)
				d := f.reconcile(t)
				if c := d.V2.Central; d.AppliedReplicas != 7 || d.ForecastStatus != "used" || c.VirtualReplicas != 5 || c.VirtualReplicasWith != 7 {
					t.Fatalf("minute %d: applied %d, forecast %s, virtual fleets %+v", i, d.AppliedReplicas, d.ForecastStatus, c)
				}
				// From the look before the first one that found it.
				if st := f.wantCentral(t, "in the outage", "NetBenefit", 120); !st.InOutage ||
					!slices.Equal(outagesOf(st), [][2]int{{130, 10 + 60*i}}) {
					t.Fatalf("minute %d: %+v", i, st)
				}
			}
			serve()
			setReadyPods(t, f.r, f.req, 7)
			vmServer(t, rateBody(t, "3000"), 200)
			for i, today := range []int64{120, 180} { // the time up to the first look after it belongs to the outage
				f.at(10 + 60*(48+i))
				f.reconcile(t)
				if st := f.wantCentral(t, "after it", "NetBenefit", today); st.InOutage || !slices.Equal(outagesOf(st), [][2]int{{130, 2890}}) {
					t.Fatalf("after it: %+v", st)
				}
			}
			// One of seven is a crash loop and no outage: the rate of the others is compared.
			serve(lostPods(1)...)
			setReadyPods(t, f.r, f.req, 6)
			f.at(10 + 60*50)
			f.reconcile(t)
			f.wantCentral(t, "with one pod lost", "NetBenefit", 240)
			// So it is while the whole count is Ready, however many extra pods of a rollout are not.
			serve(lostPods(2)...)
			setReadyPods(t, f.r, f.req, 7)
			f.at(10 + 60*51)
			f.reconcile(t)
			if st := f.wantCentral(t, "with the whole count Ready", "NetBenefit", 300); len(st.Outages) != 1 {
				t.Fatalf("no other outage: %+v", st.Outages)
			}
		})
	}
}

// A node dies with two of seven pods. After some minutes they are deleted and are no longer lost, but their successors still
// have to start, and until then the others serve less than the demand. The outage lasts until fewer than a quarter of the count is missing.
// An operator that restarts in that time sees no lost pod at all: it knows of the outage from the status.
func TestAnOutageLastsUntilTheSuccessorsServe(t *testing.T) {
	const died, deleted, back = 3, 6, 10 // the minutes in which that is seen
	for restart := died; restart <= back+1; restart++ {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
		serve := serveReplicaSetPods(t, f)
		withEvidence(t, f)
		setReplicas(t, f.r, f.req, 7)
		for m := 2; m <= back+2; m++ {
			switch m {
			case died:
				serve(lostPods(2)...)
				setReadyPods(t, f.r, f.req, 5)
				vmServer(t, rateBody(t, "600"), 200)
			case deleted:
				serve(podsStillStarting(2, deleted*time.Minute)...)
			case back:
				serve(podsStillStarting(1, deleted*time.Minute)...)
				setReadyPods(t, f.r, f.req, 6)
			}
			if m == restart {
				f.restart()
			}
			f.at(10 + 60*m)
			if d := f.reconcile(t); d.V2.Central.VirtualReplicas != 5 && m <= back {
				t.Fatalf("restart in minute %d, minute %d: the virtual fleet follows the rate of an outage: %+v", restart, m, d.V2.Central)
			}
			want, today := [][2]int(nil), int64(120)
			if m >= died {
				want = [][2]int{{130, 10 + 60*min(m, back)}}
			}
			if m > back && restart <= back {
				today += int64(60 * (m - back))
			} else if m > back+1 {
				today += 60
			}
			when := fmt.Sprintf("restart in minute %d, minute %d", restart, m)
			if st := f.wantCentral(t, when, "NetBenefit", today); st.InOutage != (m >= died && m < back) || !slices.Equal(outagesOf(st), want) {
				t.Fatalf("%s: in an outage %v, outages %v, want %v", when, st.InOutage, outagesOf(st), want)
			}
		}
	}
}

// podsStillStarting were created so long after v2Origin and are not Ready yet.
func podsStillStarting(n int, after time.Duration) (out []podSpec) {
	for i := range n {
		out = append(out, podSpec{name: fmt.Sprintf("next-%d", i), hash: "h", createdAgo: -after})
	}
	return out
}

// More than half of the pods are missing after a scale-out, but none of them ever served: the rate is the demand and is compared.
func TestAScaleOutIsNoOutage(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	serve := serveReplicaSetPods(t, f)
	setReplicas(t, f.r, f.req, 3)
	setReadyPods(t, f.r, f.req, 3)
	withEvidence(t, f)
	setReplicas(t, f.r, f.req, 7)
	serve(podsStillStarting(4, time.Minute)...)
	for m := 2; m <= 8; m++ {
		if m == 5 {
			f.restart() // that costs the minute before it
		}
		today := int64(60 * m)
		if m >= 5 {
			today -= 60
		}
		f.at(10 + 60*m)
		f.reconcile(t)
		if st := f.wantCentral(t, "while the pods start", "NetBenefit", today); st.InOutage || len(st.Outages) != 0 {
			t.Fatalf("minute %d: %+v", m, st)
		}
	}
}

// An outage is written down at every look, whether that judges the forecast or not, and it is published then: another process, with
// other settings, knows of it too. So the days of the former settings go, and the outage stays.
func TestAnOutageIsKnownWithoutAComparison(t *testing.T) {
	ways := maps.Clone(withoutForecast)
	ways["there is no capacity"] = func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Metrics.Requests.CapacityPerReplica = nil }
	ways["the decisions are too far apart"] = func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
		s.Prediction.SampleIntervalSeconds = nil
	}
	for name, spoil := range ways {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
		serve := serveReplicaSetPods(t, f)
		withEvidence(t, f)
		setReplicas(t, f.r, f.req, 7)
		serve(lostPods(2)...)
		setReadyPods(t, f.r, f.req, 5)
		good := f.pa(t).Spec
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { spoil(&a.Spec) })
		st := f.minute(t, 2)
		if !st.InOutage || !slices.Equal(outagesOf(st), [][2]int{{70, 130}}) || len(st.Days) != 3 || len(st.Live) != 1 ||
			st.Live[0].MeasuredSeconds != 60 {
			t.Fatalf("%s: %+v", name, st)
		}
		f.restart()
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec = *good.DeepCopy()
			a.Spec.MaxReplicas++
		})
		if st = f.minute(t, 3); !st.InOutage || !slices.Equal(outagesOf(st), [][2]int{{70, 190}}) || len(st.Days) != 0 || len(st.Live) != 0 {
			t.Fatalf("%s, after a restart with other settings: %+v", name, st)
		}
	}
	// The very first look finds one: it began within the time that a rate may stand for.
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	serve := serveReplicaSetPods(t, f)
	setReplicas(t, f.r, f.req, 7)
	serve(lostPods(2)...)
	setReadyPods(t, f.r, f.req, 5)
	if st := f.minute(t, 3); !st.InOutage || !slices.Equal(outagesOf(st), [][2]int{{40, 190}}) {
		t.Fatalf("at the first look: %+v", st)
	}
}

// Somebody deletes the Deployment. Nobody serves the demand then, so every look writes that down as an outage, and the evidence stays. The next
// Deployment of that name ends it when its pods serve, whatever happened to the operator meanwhile. It is the same when the autoscaler names another
// namespace: the operator does not look at the pods then. But when the API server does not say whether there is a Deployment, nothing is known, and
// nothing is written down.
func TestADeploymentThatIsNotThereIsAnOutage(t *testing.T) {
	for _, restart := range []bool{false, true} {
		f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
		withEvidence(t, f)
		setReplicas(t, f.r, f.req, 5)
		setReadyPods(t, f.r, f.req, 5)
		before := f.minute(t, 2)
		var answer error
		wrapClient(f.r, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, deployment := obj.(*appsv1.Deployment); deployment && answer != nil {
				return answer
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		look := func(m int, reason string, outages ...[2]int) *autoscalerv1alpha1.CentralForecastStatus {
			t.Helper()
			if restart {
				f.restart()
			}
			st := f.minute(t, m)
			if got := outagesOf(st); !slices.Equal(got, outages) || f.cond(t, "Ready").Reason != reason || !reflect.DeepEqual(st.Days, before.Days) ||
				!restart && !reflect.DeepEqual(st.Live, before.Live) && m <= 7 {
				t.Fatalf("a restart %v, minute %d: outages %v, want %v; %s, %+v", restart, m, got, outages, f.cond(t, "Ready").Reason, st)
			}
			// All that is said about the forecast says the same.
			p, c, available, reason, status := f.pa(t).Status.Prediction, f.cond(t, "PredictionReady"), f.cond(t, "ForecastAvailable"), st.Reason, "False"
			if st.InUse {
				reason, status = "Used", "True"
			}
			if p.Eligible != st.InUse || p.Reason != st.Reason || c.Reason != st.Reason || c.Status != status || available.Reason != reason || available.Status != status {
				t.Errorf("a restart %v, minute %d: in use %v (%s), but %v (%s), %+v, %+v", restart, m, st.InUse, st.Reason, p.Eligible, p.Reason, c, available)
			}
			if st.InUse && c.Message != "ready to activate: "+st.Message+"; Recommend mode still makes no writes" {
				t.Errorf("a restart %v, minute %d: Recommend mode says %q", restart, m, c.Message)
			}
			return st
		}
		answer = errors.New("etcdserver: request timed out")
		if st := look(3, "DeploymentNotFound"); st.InOutage || !st.LastLook.Equal(before.LastLook) || !st.InUse {
			t.Errorf("a restart %v: the API server does not answer: %+v", restart, st)
		}
		answer = apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "deployments"}, "web")
		if st := look(4, "DeploymentNotFound", [2]int{130, 250}); !st.InOutage || st.Reason != "NotEvaluated" || !strings.Contains(st.Message, "is not there") {
			t.Errorf("a restart %v: deleted: %+v", restart, st)
		}
		look(5, "DeploymentNotFound", [2]int{130, 310})
		answer = nil
		setReadyPods(t, f.r, f.req, 1)
		if st := look(6, "ReconcileCompleted", [2]int{130, 370}); !st.InOutage {
			t.Errorf("a restart %v: one of five pods serves: %+v", restart, st)
		}
		setReadyPods(t, f.r, f.req, 5)
		look(7, "ReconcileCompleted", [2]int{130, 430})
		if st := look(8, "ReconcileCompleted", [2]int{130, 430}); st.InOutage {
			t.Errorf("a restart %v: all of them serve: %+v", restart, st)
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.TargetDeployment.Namespace = "another" })
		if st := look(9, "CrossNamespaceTarget", [2]int{130, 430}, [2]int{490, 550}); !st.InOutage || st.Reason != "NotEvaluated" ||
			!strings.Contains(st.Message, "the target is in another namespace") {
			t.Errorf("a restart %v: another namespace: %+v", restart, st)
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.TargetDeployment.Namespace = a.Namespace })
		if st := look(10, "ReconcileCompleted", [2]int{130, 430}, [2]int{490, 610}); st.InOutage {
			t.Errorf("a restart %v: its own namespace again: %+v", restart, st)
		}
	}
}

// The Deployment is not there for ten minutes, or the autoscaler names another namespace. Every status write brings another reconcile, as soon as it is
// through. The time of the look is in the status, in whole seconds. So on a slow API server each write would bring the next one, for as long as it lasts.
func TestAMissingDeploymentIsLookedAtOnceAMinute(t *testing.T) {
	for i, slow := range []time.Duration{20 * time.Millisecond, 1100 * time.Millisecond, 1100 * time.Millisecond} {
		f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
		withEvidence(t, f)
		f.minute(t, 2)
		if i < 2 {
			if err := f.r.Delete(context.Background(), targetOf(t, f)); err != nil {
				t.Fatal(err)
			}
		} else {
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.TargetDeployment.Namespace = "another" })
		}
		writes := 0
		wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			return c.SubResource(sub).Update(ctx, obj, opts...)
		}})
		f.at(181)
		for end := f.now.Add(10 * time.Minute); f.now.Before(end); {
			before := writes
			res, err := f.r.Reconcile(context.Background(), f.req)
			if err != nil {
				t.Fatal(err)
			}
			if writes > before {
				f.now = f.now.Add(slow)
			} else {
				f.now = f.now.Add(max(res.RequeueAfter, time.Millisecond))
			}
		}
		if st := f.pa(t).Status.CentralForecast; writes < 10 || writes > 11 || !st.InOutage || f.now.Sub(st.LastLook.Time) > 2*time.Minute {
			t.Errorf("a write takes %s: %d in ten minutes, %+v", slow, writes, st)
		}
	}
}

// Without a configured fallback a failed list and a rollout each leave the autoscaler without a lead for a moment. That interrupts the
// evidence like a pause: the days stay and the time around the gap is not compared. After a restart the lead is there: the starts are
// published.
func TestAMomentWithoutALeadKeepsTheEvidence(t *testing.T) {
	for _, what := range []string{"a failed list", "an operator restart", "a rollout"} {
		t.Run(what, func(t *testing.T) {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.Startup = nil })
			serveCurrentReplicaSet(t, f)
			fail := false
			wrapClient(f.r, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*appsv1.ReplicaSetList); ok && fail {
					return errors.New("the server was unable to return a response in the time allotted")
				}
				return c.List(ctx, list, opts...)
			}})
			key := f.req.NamespacedName.String()
			measured := func() { // 20 starts of 60 s
				for i := 0; i < startupMinSamples; i++ {
					f.r.of(key).startup.samples[types.UID(fmt.Sprintf("pod-%d", i))] = startupSample{created: f.now.Add(-time.Hour), seconds: 60}
				}
			}
			f.reconcile(t)
			if st := f.pa(t).Status.CentralForecast; st == nil || st.Reason != "NotEvaluated" || len(st.Days) != 0 || len(st.Live) != 0 {
				t.Fatalf("no starts are measured yet: %+v", st)
			}
			measured()
			withEvidence(t, f)
			f.at(130)
			f.reconcile(t)
			f.wantCentral(t, "before", "NetBenefit", 120)

			switch what {
			case "a failed list":
				fail = true
			case "an operator restart":
				f.restart()
			case "a rollout":
				f.r.of(key).startup.rsUID = "rs-previous"
			}
			f.at(190)
			d := f.reconcile(t)
			if what == "an operator restart" {
				if f.wantCentral(t, what, "NetBenefit", 120); d.ForecastStatus != "used" || d.DesiredReplicas != 7 {
					t.Fatalf("after a restart the decision goes on with the forecast: %+v", d)
				}
				return
			}
			if d.ForecastStatus != "lead_insufficient" || d.DesiredReplicas != 5 {
				t.Fatalf("without a lead the decision is reactive: %+v", d)
			}
			if st := f.wantCentral(t, "without a lead", "NotEvaluated", 120); !strings.Contains(st.Message, "fallbackDelaySeconds") {
				t.Fatalf("the message must say why there is no lead: %q", st.Message)
			}
			if c := f.cond(t, "PredictionReady"); c.Status != "False" || c.Reason != "LeadInsufficient" {
				t.Fatalf("PredictionReady: %+v", c)
			}
			fail = false
			measured()
			for i, today := range []int64{120, 180} {
				f.at(250 + 60*i)
				f.reconcile(t)
				f.wantCentral(t, "the lead is back", "NetBenefit", today)
			}
		})
	}
}

// A pod that waits for a node raises the lead a grid step at a time. The lead basis stays, and so does the evidence: the
// forecast is not switched off in the middle of the scale-out it is for. Once the pod has started the lead is the usual one
// again: it is not frozen as for the bound. Another startup configuration starts again.
func TestALongerLeadKeepsTheEvidence(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	serve := serveReplicaSetPods(t, f)
	withEvidence(t, f)
	basis, lead := f.pa(t).Status.CentralForecast.Basis, f.pa(t).Status.Prediction.Lead.Seconds
	serve(podSpec{name: "slow", hash: "h", unschedulable: true}) // created at the origin
	for i := 2; i <= 6; i++ {
		f.at(10 + 60*i)
		f.reconcile(t)
		f.wantCentral(t, "while the pod waits", "NetBenefit", int64(60*i))
	}
	if now := f.pa(t).Status.Prediction.Lead.Seconds; now < lead+120 {
		t.Fatalf("precondition: the lead grew by more than one step, %d s after %d s", now, lead)
	}
	serve()
	f.at(430)
	f.reconcile(t)
	if st := f.wantCentral(t, "the pod started", "NetBenefit", 420); st.Basis != basis {
		t.Fatalf("basis %.8s, was %.8s", st.Basis, basis)
	}
	if p := f.pa(t).Status.Prediction; p.Lead.Seconds != lead || p.FrozenLeadSeconds != lead {
		t.Fatalf("one slow start must not lengthen the look-ahead for good: %d s (frozen %d), was %d s", p.Lead.Seconds, p.FrozenLeadSeconds, lead)
	}
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Behavior.Startup.MinimumDelaySeconds = int32Ptr(1)
	})
	f.at(490)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st.Basis == basis || len(st.Days) != 0 || len(st.Live) != 0 || st.Reason != "EvidenceCollecting" {
		t.Fatalf("another startup configuration must start again: %+v", st)
	}
}

// The forecast's window ends while the fresh Scale is read, or the clock goes back, be it only to a time after the forecast came, for a slow rate query can lie
// between that and the decision. The write is refused, and nothing that is published still says that the central forecast is in use. A clock that only goes on
// does not matter.
func TestACentralForecastThatLapsesBeforeTheWriteIsNotInUse(t *testing.T) {
	const expired, back = "expired before the write (the forecast's window can no longer be acted on: it was valid until ", "the operator's clock went back before the write"
	for _, tc := range []struct {
		decided, written float64 // seconds; the forecast comes at 130 s and is valid until 165 s
		why              string
	}{{130, 130, ""}, {130, 164.999, ""}, {130, 165, expired}, {130, 170, expired}, {130, 129, back}, {130, 0, back}, {130, -7200, back},
		{150, 150, ""}, {150, 164, ""}, {150, 165, expired}, {150, 149, back}, {150, 131, back}, {130.8, 130.8, ""}, {130.8, 130.799, back}, {130.8, 130.1, back}} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
		withEvidence(t, f)
		scaleTo(t, f, 1)
		vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			f.now = v2Origin.Add(time.Duration(tc.decided * float64(time.Second)))
			fmt.Fprint(w, rateBody(t, "3000"))
		}))
		t.Cleanup(vm.Close)
		t.Setenv("VICTORIAMETRICS_URL", vm.URL)
		f.at(130)
		wrapClient(f.r, interceptor.Funcs{SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj, out client.Object,
			opts ...client.SubResourceGetOption) error {
			if sub == "scale" {
				f.now = v2Origin.Add(time.Duration(tc.written * float64(time.Second)))
			}
			return c.SubResource(sub).Get(ctx, obj, out, opts...)
		}})
		reconcileOnce(t, f.r, f.req)
		d := lastDecision(t, f.path)
		if tc.why == "" {
			if d.Action != "scale_up" || !d.V2.Accepted || !d.V2.Central.Use {
				t.Errorf("%+v: %+v, central %+v", tc, d, d.V2.Central)
			}
			continue
		}
		if d.Action != "guard_abort" || d.ForecastStatus != "not_eligible" || d.V2.Accepted || d.V2.Verdict != "DeadlinePassed" || d.V2.Central.Use ||
			d.V2.Central.Reason != "DeadlinePassed" {
			t.Errorf("%+v: %+v, central %+v", tc, d, d.V2.Central)
		}
		if st := f.wantCentral(t, "after the refused write", "DeadlinePassed", int64(tc.decided)-10); !strings.Contains(st.Message, tc.why) {
			t.Errorf("%+v: message %q", tc, st.Message)
		}
		f.wantNoForecast(t, fmt.Sprintf("%+v", tc))
		if c := f.cond(t, "PredictionReady"); c.Status != "False" || c.Reason != "DeadlinePassed" || f.pa(t).Status.Prediction.Eligible {
			t.Errorf("%+v: PredictionReady %+v, eligible %v", tc, c, f.pa(t).Status.Prediction.Eligible)
		}
	}
}

// centralReasons brings an autoscaler into each state in which the central forecast is configured or normal, but not used.
var centralReasons = map[string]func(*testing.T, *v2Fixture){
	"EvidenceCollecting": func(*testing.T, *v2Fixture) {},
	"NoNetBenefit":       func(t *testing.T, f *v2Fixture) { f.evidence(t).know(f.now, goodDays(f.now, 0, 60000)) },
	"NotReleased":        func(t *testing.T, f *v2Fixture) { f.evidence(t).know(f.now, goodDays(f.now, 600, 60000)) },
	"NotEvaluated":       func(t *testing.T, f *v2Fixture) { scaleTo(t, f, 0) },
	"CadenceTooSlow":     func(t *testing.T, f *v2Fixture) { setCadence(t, f, 300, 60) },
}

// An operator installed without permission to use central forecasts says so whatever the evidence is, not only after three
// good days. The reasons stay what they are.
func TestEveryCentralReasonNamesTheMissingRelease(t *testing.T) {
	for reason, prepare := range centralReasons {
		for _, release := range []bool{false, true} {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			f.r.CentralForecastUse = release
			f.stub.set("shadow", 100)
			f.reconcile(t)
			prepare(t, f)
			f.at(310)
			f.reconcile(t)
			want := reason
			if reason == "NotReleased" && release {
				want = "NetBenefit"
			}
			st, ready := f.pa(t).Status.CentralForecast, f.cond(t, "PredictionReady")
			if st.Reason != want || ready.Reason != want || strings.Contains(st.Message, "operator.useCentralForecast") == release ||
				!strings.Contains(ready.Message, st.Message) {
				t.Errorf("%s, released %v: %+v; PredictionReady %+v", reason, release, st, ready)
			}
		}
	}
}

// ForecastAvailable gives the central forecast's own reason instead of the bound's trust, and these states are no faults:
// none of them is a Warning event.
func TestForecastAvailableCarriesTheCentralReason(t *testing.T) {
	for reason, prepare := range centralReasons {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
		f.stub.set("shadow", 100)
		if reason == "EvidenceCollecting" {
			f.stub.set("status:503", 0) // from another reason
		}
		f.reconcile(t)
		prepare(t, f)
		f.stub.set("shadow", 100)
		f.events()
		f.at(310)
		if d := f.reconcile(t); d.ForecastStatus != "not_eligible" {
			t.Errorf("%s: the ledger's status stays: %s", reason, d.ForecastStatus)
		}
		st, c := f.pa(t).Status.CentralForecast, f.cond(t, "ForecastAvailable")
		if c.Status != "False" || c.Reason != reason || c.Message != st.Message || st.Reason != reason {
			t.Errorf("%s: ForecastAvailable %+v, central %+v", reason, c, st)
		}
		events := f.events()
		if !hasEvent(events, "Normal "+reason+" ") || hasEvent(events, "Warning Forecast") || hasEvent(events, "Warning Prediction") {
			t.Errorf("%s: events %q", reason, events)
		}
	}
}

// One log line says what became of the forecast, after the central forecast has had its say.
func TestTheForecastLogLineIsTheFinalState(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	withEvidence(t, f)
	var lines []string
	f.r.Log = funcr.New(func(_, args string) {
		if strings.Contains(args, "Forecast v2 not used") {
			lines = append(lines, args)
		}
	}, funcr.Options{})
	f.at(130)
	if d := f.reconcile(t); d.ForecastStatus != "used" || len(lines) != 0 {
		t.Fatalf("status %s, logged %q", d.ForecastStatus, lines)
	}
	f.evidence(t).days = nil
	f.at(190)
	if f.reconcile(t); len(lines) != 1 || !strings.Contains(lines[0], `"reason"="EvidenceCollecting"`) {
		t.Fatalf("logged %q", lines)
	}
}

// The ledger line is read by other programs: these are its fields for the central forecast. The fleets began at the target's one
// pod. What they asked for in minute 0 is Ready after 120 s, and what they ask for now is not.
func TestTheLedgerLineOfTheCentralForecast(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	withEvidence(t, f)
	f.decide(t, 2)
	vmServer(t, rateBody(t, "4200"), 200) // 7 replicas, 8 with the forecast
	f.decide(t, 3)
	raw, err := os.ReadFile(f.path)
	if err != nil {
		t.Fatal(err)
	}
	var line struct {
		V2 struct {
			Central map[string]any `json:"central"`
		} `json:"v2"`
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &line); err != nil {
		t.Fatal(err)
	}
	const want = `{"reason":"NetBenefit","use":true,` +
		`"virtual_ready_with":7,"virtual_ready_without":5,"virtual_replicas_with":8,"virtual_replicas_without":7}`
	if got, _ := json.Marshal(line.V2.Central); string(got) != want {
		t.Errorf("%s, want %s", got, want)
	}
}

// A forecast that made the shortage worse by some seconds: the message does not say "-0".
func TestNoMessageSaysMinusZero(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	e := &centralEvidence{}
	e.know(now, goodDays(now, -1, 60000))
	if _, _, detail := e.verdict(now, 120); strings.Contains(detail, "-0 ") {
		t.Errorf("%s", detail)
	}
}
