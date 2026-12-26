package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

func centralHarness(t *testing.T, mode, rpm string, cost int32) *v2Fixture {
	t.Helper()
	f := v2Harness(t, mode, rpm)
	a := f.pa(t)
	sixty := int32(60)
	a.Spec.Prediction.SampleIntervalSeconds, a.Spec.Prediction.UpdateIntervalSeconds = &sixty, 60
	if cost > 0 {
		a.Spec.Behavior.CentralForecast = &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: cost}
	}
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *v2Fixture) evidence(t *testing.T) *centralEvidence {
	t.Helper()
	e := f.r.central[f.req.NamespacedName.String()]
	if e == nil {
		t.Fatal("no central evidence")
	}
	return e
}

// goodDays are the three days before now, measured whole by the operator itself.
func goodDays(now time.Time, saved, extra float64) []centralDay {
	var out []centralDay
	for i := centralEvidenceDays; i >= 1; i-- {
		out = append(out, centralDay{date: utcDate(now.AddDate(0, 0, -i)), saved: saved, extra: extra, measured: 86400, forecastPresent: 86400,
			replicaTime: 2 * 86400, observed: 86400})
	}
	return out
}

// withEvidence brings the autoscaler to three good days and one minute of today, the operator released for use and the
// central forecast (80 rps: 7 replicas under the cap) in the decision.
func withEvidence(t *testing.T, f *v2Fixture) {
	t.Helper()
	f.r.CentralForecastUse = true
	f.stub.set("shadow", 100)
	f.reconcile(t)
	f.evidence(t).days = goodDays(f.now, 600, 60000)
	f.at(70)
	f.reconcile(t)
	f.wantCentral(t, "with evidence", "NetBenefit", 60)
}

// wantCentral checks the published evidence: the reason (in use only with NetBenefit), the three days before today and
// the seconds of today that were compared.
func (f *v2Fixture) wantCentral(t *testing.T, when, reason string, today int64) *autoscalerv1alpha1.CentralForecastStatus {
	t.Helper()
	st := f.pa(t).Status.CentralForecast
	if st == nil || st.Reason != reason || st.InUse != (reason == "NetBenefit") || len(st.Days) != centralEvidenceDays+1 ||
		st.Days[centralEvidenceDays].MeasuredSeconds != today {
		t.Fatalf("%s: %+v, want %s, %d days and %d s of today", when, st, reason, centralEvidenceDays, today)
	}
	return st
}

// setCadence sets the forecast grid (0: not set) and the update interval.
func setCadence(t *testing.T, f *v2Fixture, grid, update int32) {
	t.Helper()
	a := f.pa(t)
	a.Spec.Prediction.SampleIntervalSeconds, a.Spec.Prediction.UpdateIntervalSeconds = nil, update
	if grid > 0 {
		a.Spec.Prediction.SampleIntervalSeconds = &grid
	}
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
}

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
	if st == nil || st.InUse || st.Reason != "EvidenceCollecting" || len(st.Days) != 1 || st.Days[0].MeasuredSeconds != 540 ||
		st.Days[0].Date != "2026-11-06" || st.Days[0].ForecastSeconds < 480 {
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
	// A restart: the day continues from the status, the fleets start again at the target's count.
	f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
	for i := 10; i < 13; i++ {
		f.at(10 + 60*i)
		f.reconcile(t)
	}
	if st := f.pa(t).Status.CentralForecast; len(st.Days) != 1 || st.Days[0].MeasuredSeconds != 540+120 {
		t.Fatalf("after a restart: %+v", st)
	}
}

func TestCentralForecastRaisesTheDecisionOnlyWithEvidenceAndRelease(t *testing.T) {
	for name, tc := range map[string]struct {
		release bool
		stub    string
		saved   float64
		extra   float64
		rate    bool
		used    bool
		desired int32
		reason  string
	}{
		"evidence and release":        {true, "shadow", 600, 60000, true, true, 7, "NetBenefit"},
		"no bound at all: still used": {true, "collecting", 600, 60000, true, true, 7, "NetBenefit"},
		"not released":                {false, "shadow", 600, 60000, true, false, 5, "NotReleased"},
		"costs more than it saves":    {true, "shadow", 600, 72000, true, false, 5, "NoNetBenefit"},
		"saves nothing":               {true, "shadow", 0, 0, true, false, 5, "NoNetBenefit"},
		"no answer":                   {true, "status:503", 600, 60000, true, false, 5, "DataUnavailable"},
		"no measured rate":            {true, "shadow", 600, 60000, false, false, 1, "RateUnavailable"},
	} {
		t.Run(name, func(t *testing.T) {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			f.r.CentralForecastUse = tc.release
			f.stub.set(tc.stub, 100)
			f.reconcile(t)
			// Back to one replica, with three complete days of evidence.
			f.evidence(t).days = goodDays(f.now, tc.saved, tc.extra)
			scaleTo(t, f, 1)
			f.at(70)
			if !tc.rate {
				vmServer(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
			}
			d := f.reconcile(t)
			if (d.ForecastStatus == "used") != tc.used || d.DesiredReplicas != tc.desired || d.AppliedReplicas != tc.desired {
				t.Fatalf("status %s desired %d applied %d; central %+v", d.ForecastStatus, d.DesiredReplicas, d.AppliedReplicas, d.V2.Central)
			}
			if c := f.cond(t, "PredictionReady"); c.Reason != tc.reason || (c.Status == "True") != tc.used {
				t.Fatalf("PredictionReady: %+v", c)
			}
			if st := f.pa(t).Status; st.CentralForecast == nil || st.CentralForecast.InUse != tc.used || st.Prediction.Eligible != tc.used {
				t.Fatalf("status: %+v / %+v", st.CentralForecast, st.Prediction)
			}
		})
	}
}

func scaleTo(t *testing.T, f *v2Fixture, n int32) {
	t.Helper()
	dep := targetOf(t, f)
	dep.Spec.Replicas = &n
	if err := f.r.Update(context.Background(), dep); err != nil {
		t.Fatal(err)
	}
}

func TestCentralEvidenceBelongsToOneBasis(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
	f.stub.set("shadow", 100)
	f.reconcile(t)
	basis := f.evidence(t).basis
	f.evidence(t).days = goodDays(f.now, 600, 60000)
	f.at(70)
	f.reconcile(t)
	if n := len(f.pa(t).Status.CentralForecast.Days); n != 4 {
		t.Fatalf("%d days published, want 3 and today", n)
	}
	a := f.pa(t)
	a.Spec.Behavior.CentralForecast.ShortageCost = 10 // the price is not part of the evidence
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	f.at(130)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st.Basis != basis || len(st.Days) != 4 || st.Reason != "NoNetBenefit" {
		t.Fatalf("a new price must judge the same evidence: %+v", st)
	}
	a = f.pa(t)
	a.Spec.MaxReplicas++
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	f.at(190)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st.Basis == basis || len(st.Days) != 0 || st.Reason != "EvidenceCollecting" {
		t.Fatalf("another policy must start again: %+v", st)
	}
	good := f.pa(t).Spec
	for i, fail := range []func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
		func(*autoscalerv1alpha1.PredictiveAutoscalerSpec) {}, // also when the reconcile ends before a decision
		func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
			s.Metrics.Requests.Source = ownQuery("{{ .Nme }}")
		},
		func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Name = "wbe" },
		func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Namespace = "elsewhere" },
	} {
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = *good.DeepCopy() })
		if f.minute(t, 4+2*i) == nil || len(f.r.central) != 1 {
			t.Fatalf("setup: %d", i)
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Behavior.CentralForecast = nil
			fail(&a.Spec)
		})
		if st := f.minute(t, 5+2*i); st != nil || len(f.r.central) != 0 {
			t.Errorf("%d: switched off, no evidence is kept or published: %+v, %+v", i, st, f.r.central)
		}
	}
}

func TestCentralVerdict(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 5, 0, time.UTC)
	days := func(edit func([]centralDay)) *centralEvidence {
		d := goodDays(now, 100, 9000) // price 90 per second of shortage
		edit(d)
		return &centralEvidence{days: append(d, centralDay{date: utcDate(now), saved: -1e9, extra: 1e9, measured: 5})}
	}
	none := func([]centralDay) {}
	for name, tc := range map[string]struct {
		e      *centralEvidence
		cost   int32
		use    bool
		reason string
	}{
		"above the price":                        {days(none), 91, true, "NetBenefit"},
		"exactly the price":                      {days(none), 90, false, "NoNetBenefit"},
		"one bad day outweighs two":              {days(func(d []centralDay) { d[1].saved = -200 }), 1000, false, "NoNetBenefit"},
		"a forecast that saves replica-time too": {days(func(d []centralDay) { d[0].extra, d[1].extra, d[2].extra = -1, -1, -1 }), 1, true, "NetBenefit"},
		"a day measured for less than 90 %":      {days(func(d []centralDay) { d[2].measured = 77759 }), 1000, false, "EvidenceCollecting"},
		"three days of the week":                 {days(func(d []centralDay) { d[0].date = "2026-12-17" }), 1000, true, "NetBenefit"},
		"a day older than the week":              {days(func(d []centralDay) { d[0].date = "2026-12-16" }), 1000, false, "EvidenceCollecting"},
		"nothing yet":                            {&centralEvidence{}, 1000, false, "EvidenceCollecting"},
		"a day without a forecast":               {days(func(d []centralDay) { d[0].forecastPresent = 0 }), 1000, false, "EvidenceCollecting"},
		"forecasts for half of the measured time": {days(func(d []centralDay) { d[0].measured, d[0].forecastPresent = 80000, 40000 }), 1000, true,
			"NetBenefit"},
		"forecasts for less than half of it": {days(func(d []centralDay) { d[0].measured, d[0].forecastPresent = 80000, 39999 }), 1000, false,
			"EvidenceCollecting"},
	} {
		if use, reason, _ := tc.e.verdict(now, tc.cost); use != tc.use || reason != tc.reason {
			t.Errorf("%s: %v %s, want %v %s", name, use, reason, tc.use, tc.reason)
		}
	}
	// The days are UTC days wherever the operator runs, also around the end of summer time there.
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	now = time.Date(2026, 11, 2, 0, 15, 0, 0, time.UTC)
	if use, reason, detail := (&centralEvidence{days: goodDays(now, 100, 9000)}).verdict(now.In(ny), 91); !use {
		t.Errorf("in New York: %s (%s)", reason, detail)
	}
}

// A daily forecast is wrong for a weekend and for the Monday after it. Over a week it still pays, so Tuesday is not judged
// by those days alone; and whatever the week says, a day that lost keeps the forecast out of the next one.
func TestCentralVerdictTakesTheWeekAndYesterday(t *testing.T) {
	const cost, fleet = 10, 100000 // yesterday alone may lose 1 % of the fleet's replica-time: 1000
	good, idle, bad := centralDay{saved: 1000, extra: 2000}, centralDay{}, centralDay{extra: 5000}
	for name, tc := range map[string]struct {
		days []centralDay // the days before now, oldest first
		use  bool
		text string
	}{
		"Tuesday, after a quiet weekend":             {[]centralDay{good, good, good, good, bad, idle, idle}, true, "7 measured days of the last 7"},
		"the same days without the week":             {[]centralDay{bad, idle, idle}, false, "3 measured days of the last 7"},
		"Sunday, after a Saturday that lost":         {[]centralDay{good, good, good, good, good, bad}, false, "yesterday alone did not (0 saved, 83 extra)"},
		"yesterday lost as much as it may":           {[]centralDay{good, good, good, {extra: 1000}}, true, ""},
		"yesterday lost a little more":               {[]centralDay{good, good, good, {extra: 1001}}, false, "yesterday alone did not"},
		"yesterday made the shortage worse":          {[]centralDay{good, good, good, {saved: -101}}, false, "yesterday alone did not"},
		"yesterday saved more than it cost":          {[]centralDay{good, good, good, {saved: 500, extra: 5000}}, true, ""},
		"half of yesterday is measured, and it lost": {[]centralDay{good, good, good, {extra: 501, replicaTime: fleet / 2, measured: 43200}}, false, "3 measured days of the last 7"},
		"yesterday is not measured":                  {[]centralDay{good, good, good, {measured: -1}}, false, "so it stays out until that is known, at most today; measured: 2026-12-28 0 % (24.0 h missing)"},
		"a tenth of yesterday is missing":            {[]centralDay{good, good, good, {measured: 77760}}, true, "4 measured days of the last 7"},
		"a second more, and the rest of it paid":     {[]centralDay{good, good, good, {saved: 1e6, measured: 77759}}, false, "so it stays out until that is known, at most today; measured: 2026-12-28 89 % (2.4 h missing)"},
		"a second more of the day before yesterday":  {[]centralDay{good, good, good, {measured: 77759}, idle}, true, "4 measured days of the last 7"},
		"there was no forecast yesterday":            {[]centralDay{good, good, good, {measured: 86340, forecastPresent: -1}}, true, "3 measured days of the last 7"},
		"half a day with a benefit is no evidence":   {[]centralDay{good, good, {saved: 1e6, measured: 43200}}, false, "2 of the last 7"},
		"half a day with a loss counts as one":       {[]centralDay{good, good, good, {extra: 24000, measured: 43200}, idle}, false, "4 measured days of the last 7 and a loss on 1 more: 50 replica-minutes of shortage saved at shortageCost 10, 500 extra replica-minutes"},
		"so does the loss of a minute":               {[]centralDay{good, good, good, {extra: 24000, measured: 60}, idle}, false, "and a loss on 1 more"},
		"and one with hardly a forecast":             {[]centralDay{good, good, good, {extra: 24000, forecastPresent: 1}, idle}, false, "4 measured days of the last 7 and a loss on 1 more"},
		"the others may pay for it":                  {[]centralDay{good, good, good, {extra: 23999, measured: 43200}, idle}, true, "4 measured days of the last 7 and a loss on 1 more"},
		"the service was out for half of yesterday":  {[]centralDay{good, good, good, {extra: 1320, measured: 86340, forecastPresent: 39600, recorded: centralRecording{0, 500, 86340}}}, false, "yesterday alone did not (0 saved, 22 extra)"},
		"what an hour of yesterday lost":             {[]centralDay{good, good, good, {extra: 5000, measured: 3600, replicaTime: 7200}}, false, "3 measured days of the last 7 and a loss on 1 more: 50 replica-minutes of shortage saved at shortageCost 10, 183 extra replica-minutes; together they pay, but nobody can say whether the forecast lost yesterday"},
		"only yesterday paid":                        {[]centralDay{bad, bad, bad, {saved: 1000}}, false, "4 measured days of the last 7"},
		"an outage hides yesterday":                  {[]centralDay{good, good, good, {outage: 865}}, false, "3 measured days of the last 7: 50 replica-minutes of shortage saved at shortageCost 10, 100 extra replica-minutes; together they pay, but nobody can say whether the forecast lost yesterday, so it stays out until that is known, at most today; measured: 2026-12-28 0 % (0.2 h of outage"},
		"it seems to have paid":                      {[]centralDay{good, good, good, {saved: 1000, measured: 86340, outage: 1300}}, false, "3 measured days of the last 7: 50 replica-minutes of shortage saved at shortageCost 10, 100 extra replica-minutes; together they pay, but nobody can say whether the forecast lost yesterday, so it stays out until that is known, at most today; measured: 2026-12-28 100 % (0.4 h of outage"},
		"it seems to have lost":                      {[]centralDay{good, good, good, {extra: 5000, measured: 86340, outage: 1300}}, false, "3 measured days of the last 7 and a loss on 1 more: 50 replica-minutes of shortage saved at shortageCost 10, 183 extra replica-minutes; together they pay, but nobody can say whether the forecast lost yesterday"},
		"an outage hides the day before":             {[]centralDay{good, good, good, {outage: 865}, idle}, true, "4 measured days of the last 7: 50"},
		"what it seems to have saved does not count": {[]centralDay{idle, idle, idle, {saved: 1e6, measured: 86340, outage: 865}, idle}, false, "4 measured days of the last 7: 0 replica-minutes of shortage saved"},
		"what it seems to have lost does":            {[]centralDay{good, good, good, {extra: 24000, measured: 86340, outage: 865}, idle}, false, "4 measured days of the last 7 and a loss on 1 more: 50 replica-minutes of shortage saved at shortageCost 10, 500 extra replica-minutes"},
		"also when only a part of it is known":       {[]centralDay{good, good, good, {extra: 24000, measured: 600, outage: 865}, idle}, false, "and a loss on 1 more"},
		"the others pay for it":                      {[]centralDay{good, good, good, {extra: 23999, measured: 86340, outage: 865}, idle}, true, "and a loss on 1 more"},
		"it is no third day of evidence":             {[]centralDay{good, {extra: 1, measured: 86340, outage: 865}, good}, false, "2 of the last 7"},
		"an outage of 1 % does not hide the day":     {[]centralDay{good, good, good, {saved: 1000, measured: 86340, outage: 864}}, true, "4 measured days of the last 7"},
		"nor does one that this evidence has seen":   {[]centralDay{good, good, good, {saved: 1000, measured: 78000, observed: 86340, outage: 8340}}, true, "4 measured days of the last 7"},
		// The recording of a day that the operator watched itself, but for more than 864 seconds.
		"it paid while nobody watched":              {[]centralDay{good, good, good, {measured: 43200, observed: 43200, recorded: centralRecording{1e6, 0, 86340}}, idle}, true, "4 measured days of the last 7: 50"},
		"it lost while nobody watched":              {[]centralDay{good, good, good, {measured: 43200, observed: 43200, recorded: centralRecording{0, 24000, 86340}}, idle}, false, "4 measured days of the last 7 and a loss on 1 more: 50 replica-minutes of shortage saved at shortageCost 10, 500 extra replica-minutes"},
		"a second less, and the others pay":         {[]centralDay{good, good, good, {measured: 43200, observed: 43200, recorded: centralRecording{0, 23999, 86340}}, idle}, true, "4 measured days of the last 7 and a loss on 1 more"},
		"nothing was compared, and it lost":         {[]centralDay{good, good, good, {observed: 86340, outage: 300, recorded: centralRecording{0, 24000, 86340}}, idle}, false, "and a loss on 1 more"},
		"the operator saw a profit":                 {[]centralDay{good, good, good, {saved: 1000, measured: 85475, observed: 86340, recorded: centralRecording{0, 24000, 86340}}, idle}, false, "5 measured days of the last 7: 50 replica-minutes of shortage saved at shortageCost 10, 500 extra replica-minutes"},
		"and 864 seconds of it were hidden":         {[]centralDay{good, good, good, {saved: 1000, measured: 85476, observed: 86340, recorded: centralRecording{0, 24000, 86340}}, idle}, true, "5 measured days of the last 7: 67 replica-minutes of shortage saved at shortageCost 10, 100 extra replica-minutes"},
		"the operator saw a greater loss":           {[]centralDay{good, good, good, {extra: 24000, measured: 80000, observed: 86340, recorded: centralRecording{0, 5000, 86340}}, idle}, false, "5 measured days of the last 7: 50 replica-minutes of shortage saved at shortageCost 10, 500 extra replica-minutes"},
		"so it did on a part of a day":              {[]centralDay{good, good, good, {extra: 24000, measured: 43200, observed: 86340, recorded: centralRecording{0, 5000, 86340}}, idle}, false, "4 measured days of the last 7 and a loss on 1 more: 50 replica-minutes of shortage saved at shortageCost 10, 500 extra replica-minutes"},
		"the recording shows less of a profit":      {[]centralDay{good, good, good, {saved: 1000, measured: 80000, observed: 86340, recorded: centralRecording{100, 0, 86340}}, idle}, true, "5 measured days of the last 7: 52 replica-minutes"},
		"and with what is hidden, it does not pay":  {[]centralDay{{extra: 24500}, good, good, good, {saved: 1000, measured: 80000, observed: 86340, recorded: centralRecording{49, 0, 86340}}, idle}, false, "6 measured days of the last 7: 51 replica-minutes of shortage saved at shortageCost 10, 508 extra replica-minutes"},
		"the recording shows more of a profit":      {[]centralDay{good, good, good, {saved: 100, measured: 80000, observed: 86340, recorded: centralRecording{1000, 0, 86340}}, idle}, true, "5 measured days of the last 7: 52 replica-minutes"},
		"the recording of yesterday shows a loss":   {[]centralDay{good, good, good, {saved: 1000, measured: 80000, observed: 86340, recorded: centralRecording{0, 1001, 86340}}}, false, "yesterday alone did not (0 saved, 17 extra)"},
		"of a loss as great as yesterday may have":  {[]centralDay{good, good, good, {saved: 1000, measured: 80000, observed: 86340, recorded: centralRecording{0, 1000, 86340}}}, true, "4 measured days"},
		"and of a yesterday that nobody knows else": {[]centralDay{good, good, good, {measured: 60, observed: 60, recorded: centralRecording{0, 500, 86340}}}, false, "3 measured days of the last 7 and a loss on 1 more: 50 replica-minutes of shortage saved at shortageCost 10, 108 extra replica-minutes; together they pay, but nobody can say whether the forecast lost yesterday"},
	} {
		now := time.Date(2026, 12, 29, 6, 0, 0, 0, time.UTC)
		e := &centralEvidence{}
		for i, d := range tc.days {
			if d.measured < 0 {
				continue
			}
			d.date = utcDate(now.AddDate(0, 0, i-len(tc.days)))
			if d.measured == 0 && d.outage == 0 {
				d.measured = 86400
			}
			if d.forecastPresent == 0 {
				d.forecastPresent = d.measured
			}
			if d.replicaTime == 0 {
				d.replicaTime = fleet
			}
			e.days = append(e.days, d)
		}
		use, reason, detail := e.verdict(now, cost)
		if use != tc.use || !strings.Contains(detail, tc.text) || (use && reason != "NetBenefit") {
			t.Errorf("%s: %v %s (%s), want %v and %q", name, use, reason, detail, tc.use, tc.text)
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
			d[1].measured, d[2].measured = 77759, 86341 // the whole day: the time before midnight is never compared
			return d[1:]
		}, "EvidenceCollecting",
			[]string{"1 of the last 7", "3 are needed", "2026-12-21 0 % (24.0 h missing)", "2026-12-22 89 % (2.4 h missing)", "2026-12-23 100 %"},
			[]string{"2026-12-24", "2026-12-20", "100 % ("}},
		"nothing yet": {func([]centralDay) []centralDay { return nil }, "EvidenceCollecting",
			[]string{"0 of the last 7", "2026-12-21 0 %", "2026-12-22 0 %", "2026-12-23 0 %", "without a measured request rate", "a quarter of its pods out of service", "before the autoscaler ran",
				"while the operator was away"}, nil},
		"outages before the evidence began": {func(d []centralDay) []centralDay {
			d[0], d[1].observed, d[1].outage = centralDay{date: d[0].date, outage: 7200}, 0, 865
			// Under the present settings: that time was not compared, and the rest of the day counts.
			d[2].outage = 7200
			// Not more than 1 %: this day was replayed, and it counts too.
			return append([]centralDay{{date: "2026-12-20", measured: 86340, forecastPresent: 86340, history: 86340, outage: 864}}, d...)
		}, "EvidenceCollecting",
			[]string{"2 of the last 7", "2026-12-21 0 % (2.0 h of outage while this evidence was not collected)",
				"2026-12-22 100 % (0.2 h of outage while this evidence was not collected)", "2026-12-23 100 %"},
			[]string{"h missing", "2026-12-23 100 % ("}},
		"an outage of yesterday, and three other days that pay": {func(d []centralDay) []centralDay {
			d[0].saved, d[1].saved, d[2] = 600, 600, centralDay{date: d[2].date, outage: 7200}
			return append([]centralDay{{date: "2026-12-20", measured: 86340, forecastPresent: 86340, saved: 600}}, d...)
		}, "EvidenceCollecting",
			[]string{"3 measured days of the last 7: 30 replica-minutes of shortage saved at shortageCost 1, 0 extra replica-minutes; together they pay, " +
				"but nobody can say whether the forecast lost yesterday, so it stays out until that is known, at most today; measured: 2026-12-23 0 % (2.0 h of outage while this evidence was not collected)"},
			[]string{"needed", "missing", "replayed"}},
		"the same outage, and three other days that do not pay": {func(d []centralDay) []centralDay {
			d[0].extra, d[2] = 600, centralDay{date: d[2].date, outage: 7200}
			return append([]centralDay{{date: "2026-12-20", measured: 86340, forecastPresent: 86340}}, d...)
		}, "NoNetBenefit", []string{"3 measured days of the last 7: 0 replica-minutes of shortage saved at shortageCost 1, 10 extra replica-minutes"},
			[]string{"they pay", "outage"}},
		"days without forecasts": {func(d []centralDay) []centralDay {
			d[0].forecastPresent, d[1].forecastPresent, d[2].forecastPresent = 0, 43200, 21600
			d[1].measured = 86000
			return d
		}, "EvidenceCollecting",
			[]string{"1 of the last 7", "2026-12-21 100 % (no forecast for 24.0 h)", "2026-12-22 99 %,", "2026-12-23 100 % (no forecast for 18.0 h)", "the day before has no data"}, nil},
		"no benefit, forecasts for half of the time": {func(d []centralDay) []centralDay {
			d[0].forecastPresent, d[1].forecastPresent, d[2].forecastPresent = 43200, 43200, 43200
			return d
		}, "NoNetBenefit", []string{"replica-minutes of shortage saved"}, []string{"missing", "no forecast"}},
	} {
		e := &centralEvidence{days: tc.edit(goodDays(now, 0, 0))}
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
	if s, r := f.advance(at(120), at(180), -1); s != 0 || r != 5*60 {
		t.Fatalf("an unknown demand is no shortage: %v %v", s, r)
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

func TestCentralEvidenceSkipsUnknownTime(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	p := policyParams{Min: 1, Max: 12, CapacityRPM: 600, MaxExtraReplicas: 2, MaxExtraPercent: 50}
	e := &centralEvidence{without: newShadowFleet(now, 1), with: newShadowFleet(now, 1)}
	step := func(dt time.Duration, rpm *float64) { now = now.Add(dt); e.step(r, p, 0, rpm, f64(1000)) }
	step(0, f64(1200))
	step(time.Minute, f64(1200))   // counted
	step(time.Minute, nil)         // the rate over that minute is unknown
	step(5*time.Minute, f64(1200)) // a gap: one rate cannot stand for five minutes, and nobody decided
	step(time.Minute, f64(1200))   // counted
	if len(e.days) != 1 || e.days[0].measured != 120 || e.days[0].observed != 180 || e.days[0].extra <= 0 {
		t.Fatalf("days: %+v", e.days)
	}
}

func TestCentralForecastUseFromEnv(t *testing.T) {
	for v, want := range map[string]struct{ use, fail bool }{"": {}, "enabled": {use: true}, "true": {fail: true}, "Enabled": {fail: true}} {
		t.Setenv(CentralForecastUseEnv, v)
		if use, err := CentralForecastUseFromEnv(); use != want.use || (err != nil) != want.fail {
			t.Errorf("%q: %v %v", v, use, err)
		}
	}
}

// The evidence must be what ml-engine/forecasting/policy_sim.py computes for the same demand (replay and window_costs,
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
		e := &centralEvidence{without: newShadowFleet(now, 1), with: newShadowFleet(now, 1)}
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
			e.step(r, k.Policy, time.Duration(startup)*time.Second, &rpm, central)
		}
		for _, d := range e.days {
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

func targetOf(t *testing.T, f *v2Fixture) *appsv1.Deployment {
	t.Helper()
	var dep appsv1.Deployment
	if err := f.r.Get(context.Background(), f.req.NamespacedName, &dep); err != nil {
		t.Fatal(err)
	}
	return &dep
}

func TestAnExpiredCentralForecastIsNotUsed(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	f.r.CentralForecastUse = true
	f.stub.set("shadow", 100)
	f.reconcile(t)
	f.evidence(t).days = goodDays(f.now, 600, 60000)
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

// The evidence is published as it is judged: over the measured days of the last seven, with whether a decision may use it.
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
	f.evidence(t).days = goodDays(f.now, 600, 60000)
	f.evidence(t).days[0].measured = 0.89 * 86400 // a day that does not count is not in the sums
	f.at(70)
	f.reconcile(t)
	want("two measured days", 0, 2, 1200, 120000)
	f.evidence(t).days[0].measured = 86400
	f.at(130)
	f.reconcile(t)
	want("three measured days", 1, 3, 1800, 180000)
	good := f.evidence(t).days
	hidden := centralDay{date: utcDate(f.now.AddDate(0, 0, -4)), outage: 900, measured: 86340, forecastPresent: 86340, history: 86340}
	for i, tc := range []struct{ saved, extra, savedSum, extraSum float64 }{{50, 5000, 1800, 180000}, {40, 5000, 1840, 185000}} { // at 120
		hidden.saved, hidden.extra = tc.saved, tc.extra
		f.evidence(t).days = append([]centralDay{hidden}, good...)
		f.at(140 + 20*i)
		f.reconcile(t)
		want("an outage hides a fourth day: only its loss counts", 1, 3, tc.savedSum, tc.extraSum)
	}
	f.evidence(t).days = good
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

// A pause for maintenance must not cost three days of evidence: the days stay published and in memory, the paused time is
// not compared, and the comparison goes on after the resume.
func TestAPauseKeepsTheEvidence(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	f.r.CentralForecastUse = true
	f.stub.set("shadow", 100)
	f.reconcile(t)
	f.evidence(t).days = goodDays(f.now, 600, 60000)
	f.at(70)
	f.reconcile(t)
	scaleTo(t, f, 0)
	for i := 2; i < 12; i++ {
		f.at(10 + 60*i)
		f.reconcile(t)
	}
	st := f.pa(t).Status.CentralForecast
	if st == nil || st.InUse || st.Reason != "NotEvaluated" || len(st.Days) != 4 || st.Days[3].MeasuredSeconds != 60 || st.Days[3].ObservedSeconds != 660 {
		t.Fatalf("while paused: %+v", st)
	}
	if c := f.cond(t, "PredictionReady"); c.Status != "False" || c.Reason != "NotEvaluated" {
		t.Fatalf("PredictionReady while paused: %+v", c)
	}
	scaleTo(t, f, 5)
	for i := 12; i < 14; i++ {
		f.at(10 + 60*i)
		f.reconcile(t)
	}
	if st = f.pa(t).Status.CentralForecast; !st.InUse || len(st.Days) != 4 || st.Days[3].MeasuredSeconds != 120 || st.Days[3].ObservedSeconds != 780 {
		t.Fatalf("after the resume: %+v", st)
	}
}

// Two of seven pods stop serving and the rate counted at the others collapses. The operator holds the count, and the evidence
// does not take the collapse for a fall and a rise of the demand: both virtual fleets hold and the time is not compared. The
// forecast may raise the decision as before. In Recommend mode, which holds nothing, the evidence is the same.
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
				if today := f.wantCentral(t, "in the outage", "NetBenefit", 120).Days[3]; today.OutageSeconds != int64(60*(i-2)) || today.ObservedSeconds != int64(60*i) {
					t.Fatalf("minute %d: %+v", i, today)
				}
			}
			serve()
			setReadyPods(t, f.r, f.req, 7)
			vmServer(t, rateBody(t, "3000"), 200)
			for i := 48; i < 50; i++ {
				f.at(10 + 60*i)
				f.reconcile(t)
			}
			f.wantCentral(t, "after it", "NetBenefit", 240)
			// One of seven is a crash loop and no outage: the rate of the others is compared.
			serve(lostPods(1)...)
			setReadyPods(t, f.r, f.req, 6)
			f.at(10 + 60*50)
			f.reconcile(t)
			f.wantCentral(t, "with one pod lost", "NetBenefit", 300)
			// So it is while the whole count is Ready, however many extra pods of a rollout are not.
			serve(lostPods(2)...)
			setReadyPods(t, f.r, f.req, 7)
			f.at(10 + 60*51)
			f.reconcile(t)
			f.wantCentral(t, "with the whole count Ready", "NetBenefit", 360)
		})
	}
}

// The outage is known also from a decision that is not compared (here without a capacity), and it is published then: another
// process, with other settings, knows of it too, and that it lasted from the last decision before the restart to the first after it.
func TestAnOutageIsKnownWithoutAComparison(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	serve := serveReplicaSetPods(t, f)
	withEvidence(t, f)
	setReplicas(t, f.r, f.req, 7)
	serve(lostPods(2)...)
	setReadyPods(t, f.r, f.req, 5)
	capacity := f.pa(t).Spec.Metrics.Requests.CapacityPerReplica
	set := func(to *resource.Quantity, max int32, at int) autoscalerv1alpha1.CentralForecastDay {
		t.Helper()
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Metrics.Requests.CapacityPerReplica, a.Spec.MaxReplicas = to, max
		})
		f.at(at)
		f.reconcile(t)
		days := f.pa(t).Status.CentralForecast.Days
		return days[len(days)-1]
	}
	if d := set(nil, 12, 130); d.ObservedSeconds != 120 || d.OutageSeconds != 60 || d.MeasuredSeconds != 60 {
		t.Fatalf("without a capacity: %+v", d)
	}
	f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
	if d := set(capacity, 13, 190); d.OutageSeconds != 120 || d.ObservedSeconds != 0 || d.MeasuredSeconds != 0 {
		t.Fatalf("after a restart with other settings: %+v", d)
	}
}

// Decisions further apart than one measured rate may stand for: the evidence can never grow, so the autoscaler names the
// settings to change instead of collecting for ever. The days it has are kept for when the cadence is right again.
func TestCentralForecastSaysThatTheCadenceIsTooSlow(t *testing.T) {
	for name, c := range map[string]struct{ grid, update int32 }{
		"default grid": {0, 60}, "default update interval": {60, 300}, "three-minute grid": {180, 60}} {
		t.Run(name, func(t *testing.T) {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			withEvidence(t, f)
			basis := f.pa(t).Status.CentralForecast.Basis
			setCadence(t, f, c.grid, c.update)
			for i := 1; i <= 3; i++ {
				f.at(10 + 300*i)
				if d := f.reconcile(t); d.ForecastStatus == "used" || d.DesiredReplicas != 5 {
					t.Fatalf("the decision must be reactive: %+v", d)
				}
			}
			st := f.wantCentral(t, "too slow", "CadenceTooSlow", 60)
			for _, w := range []string{"spec.prediction.sampleIntervalSeconds to 60 or 120", "spec.prediction.updateIntervalSeconds to at most 120"} {
				if !strings.Contains(st.Message, w) {
					t.Errorf("%q does not say %q", st.Message, w)
				}
			}
			if cond := f.cond(t, "PredictionReady"); st.Basis != basis || cond.Status != "False" || cond.Reason != "CadenceTooSlow" || cond.Message != st.Message {
				t.Fatalf("basis %.8s (was %.8s), PredictionReady %+v", st.Basis, basis, cond)
			}
			setCadence(t, f, 60, 60)
			for i := 0; i < 2; i++ {
				f.at(1210 + 60*i)
				f.reconcile(t)
			}
			f.wantCentral(t, "at the right cadence again", "NetBenefit", 120)
		})
	}
	// Also when it never collected anything.
	f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
	setCadence(t, f, 0, 60)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st == nil || st.InUse || st.Reason != "CadenceTooSlow" || len(st.Days) != 0 {
		t.Fatalf("from the first decision on: %+v", st)
	}
}

// Without a configured fallback a failed list, an operator restart and a rollout each leave the autoscaler without a lead
// for a moment. That interrupts the evidence like a pause: the days stay and the time around the gap is not compared.
func TestAMomentWithoutALeadKeepsTheEvidence(t *testing.T) {
	for _, what := range []string{"a failed list", "an operator restart", "a rollout"} {
		t.Run(what, func(t *testing.T) {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			a := f.pa(t)
			a.Spec.Behavior.Startup = nil
			if err := f.r.Update(context.Background(), a); err != nil {
				t.Fatal(err)
			}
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
					f.r.startupTrackers[key].samples[types.UID(fmt.Sprintf("pod-%d", i))] = startupSample{created: f.now.Add(-time.Hour), seconds: 60}
				}
			}
			f.reconcile(t)
			if st := f.pa(t).Status.CentralForecast; st == nil || st.Reason != "NotEvaluated" || len(st.Days) != 0 {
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
				f.r.central, f.r.startupTrackers, f.r.scaleStates = nil, nil, map[string]*scaleState{}
			case "a rollout":
				f.r.startupTrackers[key].rsUID = "rs-previous"
			}
			f.at(190)
			if d := f.reconcile(t); d.ForecastStatus != "lead_insufficient" || d.DesiredReplicas != 5 {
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
			f.at(250)
			f.reconcile(t)
			f.wantCentral(t, "the lead is back", "NetBenefit", 120)
			f.at(310)
			f.reconcile(t)
			f.wantCentral(t, "and the comparison goes on", "NetBenefit", 180)
		})
	}
}

// So does a configuration that is incomplete for a while: nothing is compared without a capacity or valid settings.
func TestAnIncompleteConfigurationKeepsTheEvidence(t *testing.T) {
	for want, spoil := range map[string]func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
		"CapacityMissing": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Metrics.Requests.CapacityPerReplica = nil },
		"SettingsInvalid": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Prediction.HorizonMinutes = 61 },
	} {
		t.Run(want, func(t *testing.T) {
			f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
			withEvidence(t, f)
			good := f.pa(t).Spec.DeepCopy()
			set := func(at int, edit func(*autoscalerv1alpha1.PredictiveAutoscalerSpec)) {
				t.Helper()
				a := f.pa(t)
				edit(&a.Spec)
				if err := f.r.Update(context.Background(), a); err != nil {
					t.Fatal(err)
				}
				f.at(at)
				f.reconcile(t)
			}
			set(130, spoil)
			if st := f.wantCentral(t, "incomplete", "NotEvaluated", 60); !strings.HasPrefix(st.Message, "the configuration is incomplete") {
				t.Fatalf("message %q", st.Message)
			}
			if c := f.cond(t, "ForecastAvailable"); c.Status != "False" || c.Reason != want {
				t.Fatalf("ForecastAvailable: %+v", c)
			}
			set(190, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { *s = *good })
			f.wantCentral(t, "complete again", "NetBenefit", 60)
			f.at(250)
			f.reconcile(t)
			f.wantCentral(t, "and the comparison goes on", "NetBenefit", 120)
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
	a := f.pa(t)
	one := int32(1)
	a.Spec.Behavior.Startup.MinimumDelaySeconds = &one
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	f.at(490)
	f.reconcile(t)
	if st := f.pa(t).Status.CentralForecast; st.Basis == basis || len(st.Days) != 0 || st.Reason != "EvidenceCollecting" {
		t.Fatalf("another startup configuration must start again: %+v", st)
	}
}

// The clock can step back over midnight (a correction, a new leader on a node that is behind). Each date is listed once
// and in order: status.centralForecast.days is a map by date. No minute is counted twice.
func TestCentralEvidenceListsADateOnce(t *testing.T) {
	midnight := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	now := midnight
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	p := policyParams{Min: 1, Max: 12, CapacityRPM: 600, MaxExtraReplicas: 2, MaxExtraPercent: 50}
	e := &centralEvidence{without: newShadowFleet(now, 1), with: newShadowFleet(now, 1), days: goodDays(now, 1, 1)}
	run := func(from time.Time, minutes int) {
		for i := 0; i <= minutes; i++ {
			now = from.Add(time.Duration(i) * time.Minute)
			e.step(r, p, 0, f64(1200), f64(1000))
		}
	}
	want := func(when string, first time.Time, seconds ...float64) {
		t.Helper()
		if len(e.days) != len(seconds) {
			t.Fatalf("%s: %+v", when, e.days)
		}
		for i, d := range e.days {
			if date := utcDate(first.AddDate(0, 0, i)); d.date != date || d.measured != seconds[i] {
				t.Fatalf("%s: %+v, want %s with %v s", when, e.days, date, seconds[i])
			}
		}
	}
	first := midnight.AddDate(0, 0, -centralEvidenceDays)
	run(midnight.Add(time.Minute), 2)
	want("after midnight", first, 86400, 86400, 86400, 120)
	run(midnight.Add(-3*time.Minute), 6) // the clock went back: three minutes of the 24th again, then three of the 25th
	want("after the step back", first, 86400, 86400, 86400, 120)
	run(midnight.Add(4*time.Minute), 1) // and now there is new time
	want("past the time it had reached", first, 86400, 86400, 86400, 240)
	run(midnight.AddDate(0, 0, -20), 59)
	want("a clock that is far behind for less than an hour", first, 86400, 86400, 86400, 240)
	run(midnight.AddDate(0, 0, -20), 65) // it stays: the later dates were a clock that was ahead, and the evidence begins there
	want("a date older than the list", midnight.AddDate(0, 0, -20), 300)
}

// A clock that is a month ahead for two decisions leaves a date that nobody will reach for a month, also in the published days
// that a restart continues from. It goes an hour after the clock is right again, and the time after that is recorded whole (but for
// the last minute of each day, which is never compared). It must not matter whether there was any evidence before.
func TestAClockFarAheadDoesNotStopTheEvidence(t *testing.T) {
	midnight := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	now := midnight
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	p := policyParams{Min: 1, Max: 12, CapacityRPM: 600, MaxExtraReplicas: 2, MaxExtraPercent: 50}
	evidence := func(days []centralDay) *centralEvidence {
		return &centralEvidence{without: newShadowFleet(midnight, 1), with: newShadowFleet(midnight, 1), days: days}
	}
	run := func(e *centralEvidence, from time.Time, minutes int) {
		for i := 0; i <= minutes; i++ {
			now = from.Add(time.Duration(i) * time.Minute)
			e.step(r, p, 0, f64(1200), f64(1000))
		}
	}
	for name, days := range map[string][]centralDay{"three days before": goodDays(midnight, 1, 1), "nothing before": nil} {
		for _, restart := range []bool{false, true} {
			e := evidence(slices.Clone(days))
			run(e, midnight.AddDate(0, 1, 0), 1)
			if n := len(e.days); n != len(days)+1 || e.days[n-1].date != "2027-01-25" {
				t.Fatalf("%s: precondition: %+v", name, e.days)
			}
			if restart {
				e = publishedEvidence(e.status(false, "", ""), midnight)
			}
			run(e, midnight, 8*1440)
			if len(e.days) != 8 {
				t.Fatalf("%s, restart %v: %+v", name, restart, e.days)
			}
			for i, d := range e.days {
				want := 86340.0
				if i == 0 {
					want -= 3600
				}
				if date := utcDate(midnight.AddDate(0, 0, i)); d.date != date || d.measured != want || d.replicaTime != 2*want {
					t.Fatalf("%s, restart %v: day %d is %+v, want %s with %v s", name, restart, i, d, date, want)
				}
			}
			if e.days[0].counts() != true {
				t.Fatalf("%s, restart %v: the day of the correction counts: %+v", name, restart, e.days[0])
			}
		}
	}
	// The earlier days stay, also when the date itself has no entry (the operator was away).
	e := evidence(slices.Delete(goodDays(midnight, 1, 1), 1, 2))
	e.until = midnight
	run(e, midnight.AddDate(0, 0, -2), 61)
	if len(e.days) != 2 || e.days[0].measured != 86400 || e.days[1].date != "2026-12-23" || e.days[1].measured != 60 {
		t.Fatalf("a clock that was two days ahead: %+v", e.days)
	}
}

// For some minutes the leader is a process whose clock is days behind. What the operator knows of the days it is behind stays: the
// loss that keeps the forecast out today, and an outage, which a replay would take for a low demand.
func TestAClockThatIsBehindTakesNothingAway(t *testing.T) {
	for _, minutes := range []int{2, 59} {
		for _, restart := range []bool{false, true} {
			v := newEvidenceRun(time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC), 100)
			served := func() { v.decide(f64(1200), f64(50), false) }
			served()
			e := v.evidence()
			e.days = goodDays(v.now, 1000, 2000)
			e.days[2].saved, e.days[2].extra, e.days[2].outage = 0, 60000, 7200
			v.every(time.Minute, v.now.Add(10*time.Minute), served)
			before, right := slices.Clone(v.evidence().days), v.now
			for _, days := range []int{-2, -1} {
				if restart {
					v.restart()
				}
				v.now = right.AddDate(0, 0, days)
				v.every(time.Minute, v.now.Add(time.Duration(minutes)*time.Minute), served)
			}
			if restart {
				v.restart()
			}
			v.now = right.Add(time.Duration(2*minutes) * time.Minute)
			served()
			after := v.evidence()
			for i := range before { // the report's sum is not published
				before[i] = before[i].whole()
				before[i].shortage, after.days[i].shortage = 0, 0
			}
			if reason := v.verdict(); !slices.Equal(after.days, before) || reason != "NoNetBenefit" {
				t.Errorf("behind for %d min, restart %v: %s\n%+v\nwas\n%+v", minutes, restart, reason, after.days, before)
			}
		}
	}
}

// The forecast's window ends while the fresh Scale is read. The write is refused, and nothing that is published still
// says that the central forecast is in use.
func TestACentralForecastThatExpiresBeforeTheWriteIsNotInUse(t *testing.T) {
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
	withEvidence(t, f)
	scaleTo(t, f, 1)
	f.at(130)
	wrapClient(f.r, interceptor.Funcs{SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj client.Object, out client.Object, opts ...client.SubResourceGetOption) error {
		if sub == "scale" {
			f.at(170) // valid until 165 s
		}
		return c.SubResource(sub).Get(ctx, obj, out, opts...)
	}})
	reconcileOnce(t, f.r, f.req)
	d := lastDecision(t, f.path)
	if d.Action != "guard_abort" || d.V2.Accepted || d.V2.Verdict != "DeadlinePassed" || d.V2.Central.Use || d.V2.Central.Reason != "DeadlinePassed" {
		t.Fatalf("decision %+v, central %+v", d, d.V2.Central)
	}
	if st := f.wantCentral(t, "after the refused write", "DeadlinePassed", 120); !strings.Contains(st.Message, "expired before the write") {
		t.Fatalf("message %q", st.Message)
	}
	if c := f.cond(t, "PredictionReady"); c.Status != "False" || c.Reason != "DeadlinePassed" || f.pa(t).Status.Prediction.Eligible {
		t.Fatalf("PredictionReady %+v, eligible %v", c, f.pa(t).Status.Prediction.Eligible)
	}
}

// centralReasons brings an autoscaler into each state in which the central forecast is configured or normal, but not used.
var centralReasons = map[string]func(*testing.T, *v2Fixture){
	"EvidenceCollecting": func(*testing.T, *v2Fixture) {},
	"NoNetBenefit":       func(t *testing.T, f *v2Fixture) { f.evidence(t).days = goodDays(f.now, 0, 60000) },
	"NotReleased":        func(t *testing.T, f *v2Fixture) { f.evidence(t).days = goodDays(f.now, 600, 60000) },
	"NotEvaluated":       func(t *testing.T, f *v2Fixture) { scaleTo(t, f, 0) },
	"CadenceTooSlow":     func(t *testing.T, f *v2Fixture) { setCadence(t, f, 0, 60) },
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
