package controllers

import (
	"context"
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"reflect"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"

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

func goodDays(now time.Time, saved, extra float64) []centralDay {
	var out []centralDay
	for i := centralEvidenceDays; i >= 1; i-- {
		out = append(out, centralDay{date: utcDate(now.AddDate(0, 0, -i)), saved: saved, extra: extra, measured: 86400, forecastPresent: 86400})
	}
	return out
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
	a = f.pa(t)
	a.Spec.Behavior.CentralForecast = nil
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	f.at(250)
	if f.reconcile(t); f.pa(t).Status.CentralForecast != nil || len(f.r.central) != 0 {
		t.Fatal("switched off, no evidence is kept or published")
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
		"a missing day":                          {days(func(d []centralDay) { d[0].date = "2026-12-20" }), 1000, false, "EvidenceCollecting"},
		"nothing yet":                            {&centralEvidence{}, 1000, false, "EvidenceCollecting"},
	} {
		if use, reason, _ := tc.e.verdict(now, tc.cost); use != tc.use || reason != tc.reason {
			t.Errorf("%s: %v %s, want %v %s", name, use, reason, tc.use, tc.reason)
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
	step(5*time.Minute, f64(1200)) // a gap: one rate cannot stand for five minutes
	step(time.Minute, f64(1200))   // counted
	if len(e.days) != 1 || e.days[0].measured != 120 || e.days[0].extra <= 0 {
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
	if st == nil || st.InUse || st.Reason != "NotEvaluated" || len(st.Days) != 4 || st.Days[3].MeasuredSeconds != 60 {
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
	if st = f.pa(t).Status.CentralForecast; !st.InUse || len(st.Days) != 4 || st.Days[3].MeasuredSeconds != 120 {
		t.Fatalf("after the resume: %+v", st)
	}
}
