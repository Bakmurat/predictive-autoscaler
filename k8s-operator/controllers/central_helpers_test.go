package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// What the tests of the central forecast share: a cluster with one autoscaler (v2Fixture), decisions without a cluster (evidenceRun),
// a workload's recorded demand, and pairs of operators that watch the same workload (twin).

// calculates marks a test that only calculates, and long: many worlds, or weeks of decisions one after the other. The race detector finds
// nothing in it and makes it eight times as long, so it is skipped there. scripts/verify.sh runs the package without the detector, too.
func calculates(t *testing.T) {
	t.Helper()
	if raceDetector {
		t.Skip("it only calculates: go test without -race runs it")
	}
}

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

// goodDays are the three days before now, as a replay shows them.
func goodDays(now time.Time, saved, extra float64) []centralDay {
	var out []centralDay
	for i := centralEvidenceDays; i >= 1; i-- {
		out = append(out, centralDay{utcDate(now.AddDate(0, 0, -i)), centralRecord{saved: saved, extra: extra, measured: 86400,
			forecast: 86400, replicaTime: 2 * 86400}})
	}
	return out
}

// know gives an evidence these days, as if a replay up to now had shown them.
func (e *centralEvidence) know(now time.Time, days []centralDay) {
	at := metav1.NewTime(now.UTC().Truncate(time.Second))
	e.days, e.report = days, &autoscalerv1alpha1.CentralForecastHistory{From: at, To: at, ShortageCost: 120, StartupDelaySeconds: 120}
}

// take replays a recording for the evidence with the policy of the history tests, as the operator does it (seedCentral), and returns the report.
func (e *centralEvidence) take(h *centralHistory, period int64, cost int32) *autoscalerv1alpha1.CentralForecastHistory {
	e.takeReplay(h.replay(centralRun{p: historyPolicy, startup: historyStartup, period: period, outages: e.outages}, cost))
	return e.report
}

// withEvidence brings the autoscaler to three good days and one minute of today, the operator released for use and the
// central forecast (80 rps: 7 replicas under the cap) in the decision.
func withEvidence(t *testing.T, f *v2Fixture) {
	t.Helper()
	f.r.CentralForecastUse = true
	f.stub.set("shadow", 100)
	f.reconcile(t)
	f.evidence(t).know(f.now, goodDays(f.now, 600, 60000))
	f.at(70)
	f.reconcile(t)
	f.wantCentral(t, "with evidence", "NetBenefit", 60)
}

// wantCentral checks the published evidence: the reason (in use only with NetBenefit), the three days that a replay has shown and the
// seconds of today that the operator compared itself.
func (f *v2Fixture) wantCentral(t *testing.T, when, reason string, today int64) *autoscalerv1alpha1.CentralForecastStatus {
	t.Helper()
	st := f.pa(t).Status.CentralForecast
	if st == nil || st.Reason != reason || st.InUse != (reason == "NetBenefit") || len(st.Days) != centralEvidenceDays ||
		len(st.Live) != 1 || st.Live[0].MeasuredSeconds != today {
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

func scaleTo(t *testing.T, f *v2Fixture, n int32) {
	t.Helper()
	dep := targetOf(t, f)
	dep.Spec.Replicas = &n
	if err := f.r.Update(context.Background(), dep); err != nil {
		t.Fatal(err)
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

// between is what a store has when it knows h only from one time to another. There is no forecast for its first 24 hours: it does not have the
// day before them.
func between(h *centralHistory, from, to int64) *centralHistory {
	c, a, b := *h, (from-h.Start)/h.Interval, (to-h.Start)/h.Interval+1
	c.Start, c.RPS, c.Base = from, h.RPS[a:b], slices.Clone(h.Base[a:b])
	clear(c.Base[:min(len(c.Base), int(86400/h.Interval))])
	return &c
}

// liveSteps feeds point i of h to an evidence as a decision at its origin (Reconcile starts one second later), and keeps every day of its live
// comparison.
type liveSteps struct {
	h    *centralHistory
	now  time.Time
	r    *PredictiveAutoscalerReconciler
	days map[*centralEvidence][]centralDay
}

func newLiveSteps(h *centralHistory) *liveSteps {
	l := &liveSteps{h: h, days: map[*centralEvidence][]centralDay{}}
	l.r = &PredictiveAutoscalerReconciler{Clock: func() time.Time { return l.now }}
	return l
}

func (l *liveSteps) at(i int) int64 {
	ts := l.h.Start + int64(i)*l.h.Interval
	l.now = time.Unix(ts, 0).UTC()
	return ts
}

func (l *liveSteps) fleets(count int32) *centralEvidence {
	return &centralEvidence{fleets: shadowPair{without: newShadowFleet(l.now, count), with: newShadowFleet(l.now, count)}}
}

func (l *liveSteps) step(e *centralEvidence, i int, pods podCount) {
	var rpm *float64
	if l.h.RPS[i] != nil {
		rpm = f64(*l.h.RPS[i] * 60)
	}
	e.step(l.r, l.r.now(), historyPolicy, historyStartup, pods, rpm, l.h.Base[i])
	if n := len(e.live); n > 0 {
		days := l.days[e]
		if k := len(days); k > 0 && days[k-1].date == e.live[n-1].date {
			days = days[:k-1]
		}
		l.days[e] = append(days, e.live[n-1])
	}
}

var historyT0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Unix()

// historyRecipe is the model of testdata/central-history.json, and of the stubs that answer for the service.
const historyRecipe = "seasonal-naive/daily/v2"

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

// recording is a store that holds the workload's demand of the last weeks, behind the service's /v2/history: the same
// bursts every day, so yesterday foresees them.
type recording struct {
	asked  atomic.Int32
	busy   sync.WaitGroup                           // the requests that it is at: an operator that ends does not wait for them
	before func()                                   // runs when a request arrives
	fail   func(http.ResponseWriter, *http.Request) // answers instead (nil: the history)
	edit   func(q v2Request, h *centralHistory)     // changes the history before it is sent
}

// recordingHarness is a seasonal-naive-only autoscaler on the 60 s grid, 5 replicas needed now, whose service forecasts
// 80 rps (8 replicas, 7 under the cap) and answers for a recording.
func recordingHarness(t *testing.T, mode string, edit func(*autoscalerv1alpha1.PredictiveAutoscaler)) (*v2Fixture, *recording) {
	t.Helper()
	f := centralHarness(t, mode, "3000", 120)
	f.r.CentralForecastUse = true
	f.stub.set("collecting", 100)
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Prediction.Families = []string{"seasonalNaive"}
		if edit != nil {
			edit(a)
		}
	})
	r := &recording{}
	f.stub.history = r.serve(t, func() *autoscalerv1alpha1.PredictiveAutoscaler { return f.pa(t) })
	return f, r
}

// serve answers like the service: for the live object's settings and lead, up to the newest settled point.
func (r *recording) serve(t *testing.T, live func() *autoscalerv1alpha1.PredictiveAutoscaler) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		r.busy.Add(1)
		defer r.busy.Done()
		r.asked.Add(1)
		if r.before != nil {
			r.before()
		}
		if r.fail != nil {
			r.fail(w, req)
			return
		}
		var q v2Request
		if err := json.NewDecoder(req.Body).Decode(&q); err != nil {
			t.Errorf("history request: %v", err)
		}
		origin, _ := v2ParseTS(q.DecisionOrigin, "origin")
		a := live()
		s, _ := resolveV2Settings(a.Spec)
		h := recordedDemand(origin-origin%86400-(s.HistoryDays+1)*86400, int(s.HistoryDays)+2, never, false)
		h = between(h, origin-s.SettlementSeconds-s.HistoryDays*86400+60, origin-s.SettlementSeconds)
		h.Schema, h.ModelRecipe, h.AutoscalerUID, h.Generation, h.TargetUID = centralHistorySchema, historyRecipe, q.AutoscalerUID,
			q.AutoscalerGeneration, q.TargetUID
		h.QuerySHA256, h.SettingsSHA256, h.LeadSeconds = q.MetricQuerySHA256, q.SettingsSHA256, int64(a.Status.Prediction.Lead.Seconds)
		if r.edit != nil {
			r.edit(q, h)
		}
		_ = json.NewEncoder(w).Encode(h)
	}
}

func (f *v2Fixture) edit(t *testing.T, edit func(*autoscalerv1alpha1.PredictiveAutoscaler)) {
	t.Helper()
	a := f.pa(t)
	edit(a)
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
}

// decide runs the decision of minute m (one per minute) and returns the published central forecast.
func (f *v2Fixture) decide(t *testing.T, m int) (*autoscalerv1alpha1.CentralForecastStatus, decisionRecord) {
	t.Helper()
	f.at(10 + 60*m)
	d := f.reconcile(t)
	return f.pa(t).Status.CentralForecast, d
}

// ownQuery is a query of the user, which names no Deployment. (The preset does: another Deployment is another query then.)
func ownQuery(q string) *autoscalerv1alpha1.MetricSource {
	return &autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: q}
}

// fewDays is as little history as a replay takes: it is replayed faster than the usual fourteen days.
func fewDays(a *autoscalerv1alpha1.PredictiveAutoscaler) {
	nine := int32(centralHistoryMinDays)
	a.Spec.Prediction.HistoryDays = &nine
}

// unavailable is a service that has no recorded demand now: what the evidence knows has to do.
func unavailable(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }

// dayOf is what is listed for a date.
func dayOf(days []autoscalerv1alpha1.CentralForecastDay, date string) (day autoscalerv1alpha1.CentralForecastDay) {
	for _, d := range days {
		if d.Date == date {
			day = d
		}
	}
	return day
}

// outageThenAnother is an autoscaler that saw two of its seven pods out of service for the last twenty minutes, from noon on. They are
// Ready again. Beside its Deployment there is another one with n pods, all of them Ready.
func outageThenAnother(t *testing.T, source *autoscalerv1alpha1.MetricSource, lead bool, n int32) (*v2Fixture, *recording, string) {
	t.Helper()
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		fewDays(a)
		if a.Spec.Metrics.Requests.Source = source; !lead {
			a.Spec.Behavior.Startup = nil
		}
	})
	serve := serveReplicaSetPods(t, f)
	setReplicas(t, f.r, f.req, 7)
	dep := targetOf(t, f)
	other := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: dep.Name + "-other", Namespace: dep.Namespace, UID: "other"}, Spec: *dep.Spec.DeepCopy()}
	other.Spec.Replicas = &n
	if err := f.r.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	serve(lostPods(2)...)
	setReadyPods(t, f.r, f.req, 5)
	rec.fail = unavailable
	for m := 0; m <= 20; m++ {
		f.decide(t, m)
	}
	rec.fail = nil
	serve()
	setReadyPods(t, f.r, f.req, 7)
	return f, rec, other.Name
}

// point is a change of the autoscaler: another Deployment ("": the same) and another query, with a startup budget, and so a lead.
func (f *v2Fixture) point(t *testing.T, deployment string, source *autoscalerv1alpha1.MetricSource) {
	t.Helper()
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Metrics.Requests.Source = source
		a.Spec.Behavior.Startup = &autoscalerv1alpha1.StartupBehavior{FallbackDelaySeconds: int32Ptr(120)}
		if deployment != "" {
			a.Spec.TargetDeployment.Name = deployment
		}
	})
}

// operatorProcess is what one process is and remembers.
type operatorProcess struct {
	id      string
	central map[string]*centralEvidence
	startup map[string]*startupTracker
	scale   map[string]*scaleState
}

// goOn lets another process go on, and says which one it was before.
func (f *v2Fixture) goOn(p operatorProcess) (before operatorProcess) {
	before = operatorProcess{f.r.process, f.r.central, f.r.startupTrackers, f.r.scaleStates}
	f.r.process, f.r.central, f.r.startupTrackers, f.r.scaleStates = p.id, p.central, p.startup, p.scale
	return before
}

// restart is another operator process: it knows only what is in the status.
func (f *v2Fixture) restart() (before operatorProcess) {
	return f.goOn(operatorProcess{scale: map[string]*scaleState{}})
}

// minute runs the reconcile of minute m, whatever Deployment it is about and also when it ends before a decision.
func (f *v2Fixture) minute(t *testing.T, m int) *autoscalerv1alpha1.CentralForecastStatus {
	t.Helper()
	f.at(10 + 60*m)
	reconcileOnce(t, f.r, f.req)
	return f.pa(t).Status.CentralForecast
}

// evidenceRun decides as Reconcile does with the central forecast, without a cluster: every decision publishes the evidence,
// and a restart keeps only what was published. The recording is never answered when it is asked for: a test gives the evidence its days.
type evidenceRun struct {
	r             *PredictiveAutoscalerReconciler
	a             *autoscalerv1alpha1.PredictiveAutoscaler
	target, query string
	p             policyParams
	startup       int32     // seconds
	current       int32     // the target's count, at least 2
	podsNow       *podCount // the target's pods, when they are neither all Ready nor half of them
	refused       bool      // the API server takes no status
	now           time.Time
}

func newEvidenceRun(now time.Time, cost int32) *evidenceRun {
	v := &evidenceRun{p: policyParams{Min: 1, Max: 40, CapacityRPM: 600, MaxExtraReplicas: 2, MaxExtraPercent: 50}, current: 2, now: now,
		a: &autoscalerv1alpha1.PredictiveAutoscaler{}, target: "web", query: "up"}
	v.r = &PredictiveAutoscalerReconciler{Clock: func() time.Time { return v.now }, CentralForecastUse: true, process: "of the run"}
	v.a.Spec.Behavior = &autoscalerv1alpha1.BehaviorConfig{CentralForecast: &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: cost}}
	return v
}

func (v *evidenceRun) evidence() *centralEvidence { return v.r.central["shop/web"] }

// publish writes the status, as writeStatus does.
func (v *evidenceRun) publish(c *centralOutcome) *centralOutcome {
	if !v.refused {
		v.a.Status.CentralForecast = c.status()
	}
	return c
}

// noAnswer is what follows a decision when the recording was asked for (or not) and there is no answer: the days are back in the status.
func (v *evidenceRun) noAnswer(c *centralOutcome) *centralOutcome {
	c.asking = false
	return v.publish(c)
}

// pods are the target's, all of them Ready, or in an outage half of them.
func (v *evidenceRun) pods(outage bool) podCount {
	if v.podsNow != nil {
		return *v.podsNow
	}
	if outage {
		return podCount{ready: v.current - v.current/2, lost: v.current / 2, current: v.current}
	}
	return podCount{ready: v.current, current: v.current}
}

func (v *evidenceRun) decide(rpm, central *float64, outage bool) *centralOutcome {
	out := &v2Outcome{published: autoscalerv1alpha1.PredictionStatus{Lead: &autoscalerv1alpha1.PredictionLead{StartupDelaySeconds: v.startup}},
		Settings: v2Settings{Families: []string{"seasonalNaive"}, HistoryDays: 14}, startup: &autoscalerv1alpha1.StartupStatus{}}
	if central != nil {
		out.Response = &v2Response{BaseWindowMaxRPS: *central, DecisionOrigin: v.now.Unix(), SampleIntervalSeconds: 3600, LeadSeconds: 1e6}
	} else {
		out.Err = errNoYesterday
	}
	v.a.Status.MetricSource = &autoscalerv1alpha1.MetricSourceStatus{TargetUID: v.target, SHA256: v.query, Query: v.query}
	return v.noAnswer(v.publish(v.r.runCentral("shop/web", v.a, out, v.target, v.p, v.pods(outage), rpm)))
}

// errNoYesterday is what the forecasting service answers for a minute of which the day before has no data. When these data come later, the
// recording has a forecast for this minute all the same. So it is no more than any other answer without one.
var errNoYesterday = &forecastServerError{status: http.StatusServiceUnavailable, body: `{"detail":{"error":"HistoryInsufficient"}}`}

// skip is a reconcile in which the forecast is not judged (a pause, no lead).
func (v *evidenceRun) skip(outage bool) {
	v.publish(v.r.skipCentral("shop/web", v.a, "NotEvaluated", "", v.pods(outage)))
}

// idle is a reconcile with an invalid query, which clears status.metricSource.
func (v *evidenceRun) idle(outage bool) {
	v.a.Status.MetricSource = nil
	v.skip(outage)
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

// withMonotonic is what time.Now returns when the wall clock says wall and the process has run for up (UTC drops this). The two part ways when the
// wall clock is corrected. Bits 30 to 62 of a time's first word are its seconds then, and the ones below them its nanoseconds.
func withMonotonic(wall time.Time, up time.Duration) time.Time {
	t := processStart.Add(up)
	*(*uint64)(unsafe.Pointer(&t)) += uint64(wall.Unix()-t.Unix())<<30 + uint64(wall.Nanosecond()-t.Nanosecond())
	return t
}

var processStart = time.Now()

// twinWorld is what happens to a workload: its demand, the forecasts of it, and what somebody does to its autoscaler and its operator.
type twinWorld struct {
	h       *centralHistory
	cost    int32
	install int                   // the minute of h with the first decision
	idle    []bool                // by minute: the query is invalid, or forecasting is switched off
	paused  []bool                // the target is
	away    []bool                // the operator is
	silent  []bool                // the forecasting service does not answer
	outage  []bool                // most of the pods are out, and the recording has the rate that the others served
	restart []bool                // another operator process makes this decision
	replays map[string]twinReplay // the twins often ask for the same ones
}

type twinReplay struct {
	days   []centralDay
	report *autoscalerv1alpha1.CentralForecastHistory
}

const twinPast, twinDays = 9, 6 // the days recorded before the first decision, and those after it

// twinSeeds are the worlds that are tried. CENTRAL_TWINS=N tries N of them, from CENTRAL_TWINS_FROM on.
func twinSeeds(n int64) (seeds []int64) {
	from := int64(1)
	if v, err := strconv.ParseInt(os.Getenv("CENTRAL_TWINS"), 10, 64); err == nil {
		n = v
	}
	if v, err := strconv.ParseInt(os.Getenv("CENTRAL_TWINS_FROM"), 10, 64); err == nil {
		from = v
	}
	for i := range n {
		seeds = append(seeds, from+i)
	}
	return seeds
}

func newTwinWorld(seed int64) *twinWorld {
	rng := rand.New(rand.NewSource(seed))
	turn := []int{never, twinPast + 1 + rng.Intn(4)}[rng.Intn(4)/3]
	w := &twinWorld{h: recordedDemand(historyT0, twinPast+twinDays, turn, false), cost: []int32{15, 25, 60, 120}[rng.Intn(4)],
		install: twinPast*1440 + rng.Intn(1440), replays: map[string]twinReplay{}}
	for day := 1; day < twinPast+twinDays; day++ { // on some days the forecast is far too high, for some hours or all day
		if from, hours := rng.Intn(24), []int{0, 0, 0, 0, 0, 3, 8, 24}[rng.Intn(8)]; hours > 0 {
			for i := day*1440 + from*60%(1441-60*hours+1); i < day*1440+1440 && hours > 0; i++ {
				if v := w.h.Base[i]; v != nil && i < day*1440+from*60%(1441-60*hours+1)+60*hours {
					w.h.Base[i] = f64(*v*4 + 200)
				}
			}
		}
	}
	some := func(perDay float64, lengths ...int) []bool {
		on := make([]bool, len(w.h.RPS))
		for i := range on {
			if rng.Float64() < perDay/1440 {
				for n, k := i, lengths[rng.Intn(len(lengths))]; n < min(i+k, len(on)); n++ {
					on[n] = true
				}
			}
		}
		return on
	}
	rate := []float64{0.1, 0.3, 1}[rng.Intn(3)]
	w.idle, w.paused, w.away, w.silent = some(rate, 5, 60, 700, 1440, 2000), some(rate, 5, 60, 300), some(rate, 2, 30, 600, 1500), some(rate, 5, 60, 700, 1500)
	w.outage, w.restart = some(float64(seed/4%2), 1, 4, 6, 14, 40, 200, 400), some(3, 1) // in every second group of four worlds
	for i, out := range w.outage {
		if out {
			w.h.RPS[i] = f64(*w.h.RPS[i] * 0.4)
		}
	}
	return w
}

// undisturbed is the same world for an operator that always decides: it is there, and its query and the service answer.
func (w *twinWorld) undisturbed() *twinWorld {
	calm, never := *w, make([]bool, len(w.h.RPS))
	calm.idle, calm.paused, calm.away, calm.silent, calm.restart = never, never, never, never, never
	return &calm
}

type twin struct {
	*evidenceRun
	w         *twinWorld
	restarted int
}

func (w *twinWorld) twin() *twin {
	t := &twin{newEvidenceRun(time.Unix(w.h.Start+int64(w.install)*60, 0).UTC(), w.cost), w, 0}
	t.p, t.startup, t.current = historyPolicy, int32(historyStartup/time.Second), 5
	return t
}

// minute is the reconcile of minute i of the recording, with the replay that follows a decision (seedCentral).
func (t *twin) minute(i int) {
	w, ts := t.w, t.w.h.Start+int64(i)*60
	if t.now = time.Unix(ts, 0).UTC(); w.away[i] {
		return
	}
	if w.restart[i] {
		t.restart()
		t.restarted++
	}
	switch outage := w.outage[i]; {
	case w.idle[i]:
		t.idle(outage)
		return
	case w.paused[i]:
		t.skip(outage)
		return
	case w.silent[i]:
		t.decide(f64(*w.h.RPS[i]*60), nil, outage)
		return
	default:
		if t.decide(f64(*w.h.RPS[i]*60), w.h.Base[i], outage); w.h.Base[i] == nil {
			return // without a forecast nothing is asked for (seedCentral)
		}
	}
	e := t.evidence()
	if e.report != nil && utcDate(e.report.To.Time) == utcDate(t.now) || e.report != nil && ts%86400 < 300 {
		return
	}
	key := fmt.Sprint(ts, e.outages)
	r, known := w.replays[key]
	if !known {
		r.days, r.report = between(w.h, w.h.Start, ts-120).replay(centralRun{p: t.p, startup: historyStartup, period: 60, outages: e.outages}, w.cost)
		w.replays[key] = r
	}
	e.takeReplay(r.days, r.report)
	t.publish(&centralOutcome{evidence: e})
}

// allows says whether the forecast may be used now, and whether it may at a price that is a few percent higher or lower as well.
func (t *twin) allows() (now, clearly bool) {
	at := func(cost int32) bool { use, _, _ := t.evidence().verdict(t.now, cost); return use }
	now = at(t.w.cost)
	return now, at(t.w.cost*11/10+1) == now && at(t.w.cost*9/10-1) == now
}

// withoutForecast are the reconciles that are not about the forecast: the first ends before a decision, the second decides without it.
var withoutForecast = map[string]func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
	"the metric query is invalid": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
		s.Metrics.Requests.Source = ownQuery("{{ .Nme }}")
	},
	"forecasting is switched off": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { off := false; s.Prediction.Enabled = &off },
}
