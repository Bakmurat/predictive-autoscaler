package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// recording is a store that holds the workload's demand of the last weeks, behind the service's /v2/history: the same
// bursts every day, so yesterday foresees them.
type recording struct {
	asked  atomic.Int32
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

func TestAFreshInstallUsesTheForecastFromTheRecordedDemand(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	rec.before = func() { // the decision that asks does not wait: it is written and published
		if n, st := *targetOf(t, f).Spec.Replicas, f.pa(t).Status.CentralForecast; n != 5 || st == nil || st.Reason != "EvidenceCollecting" {
			t.Errorf("asked before the decision was complete: %d replicas, status %+v", n, st)
		}
	}
	if st, d := f.decide(t, 0); st.InUse || st.History != nil || len(st.Days) != 0 || d.AppliedReplicas != 5 {
		t.Fatalf("the first decision is reactive: %+v, applied %d", st, d.AppliedReplicas)
	}
	rec.before = nil
	scaleTo(t, f, 1)
	st, d := f.decide(t, 1)
	if !st.InUse || st.Reason != "NetBenefit" || d.DesiredReplicas != 7 || d.ReactiveReplicas != 5 || d.AppliedReplicas != 7 {
		t.Fatalf("the second decision uses the forecast: %+v, desired %d", st, d.DesiredReplicas)
	}
	if d := st.Days[len(st.Days)-1]; len(st.Days) != 8 || d.Date != "2026-11-06" || d.MeasuredSeconds != 43080+60 || d.HistorySeconds != 43080 || d.ObservedSeconds != 60 {
		t.Fatalf("today is replayed up to 11:58 and goes on live from the first decision: %+v", st.Days)
	}
	for _, d := range st.Days[:7] {
		if d.MeasuredSeconds != 86340 || d.HistorySeconds != 86340 || d.ObservedSeconds != 0 || d.ShortageSavedSeconds <= 0 || d.ReplicaSeconds < d.MeasuredSeconds {
			t.Fatalf("a replayed day: %+v", d)
		}
	}
	h := st.History
	if h == nil || h.ShortageCost != 120 || h.StartupDelaySeconds != 120 || h.From.Time.UTC().Format(time.RFC3339) != "2026-10-23T11:59:00Z" ||
		h.To.Time.UTC().Format(time.RFC3339) != "2026-11-06T11:58:00Z" || len(h.Days) != 14 ||
		!strings.HasPrefix(h.Summary, "9 judged days up to 2026-11-05: the forecast would have been allowed on 9;") {
		t.Fatalf("report: %+v", h)
	}
	st, _ = f.decide(t, 2)
	if d := st.Days[7]; d.MeasuredSeconds != 43200 || d.HistorySeconds != 43080 || d.ObservedSeconds != 120 {
		t.Fatalf("today goes on live: %+v", d)
	}
	// A restart continues from the published days and report, and has nothing to ask. The minute over it is neither observed nor compared.
	f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
	if again, _ := f.decide(t, 3); !again.InUse || !reflect.DeepEqual(again.Days, st.Days) || !reflect.DeepEqual(again.History, st.History) || rec.asked.Load() != 1 {
		t.Fatalf("after a restart: asked %d, %+v", rec.asked.Load(), again)
	}
	// The operator was away for two days. The day it missed whole comes from the recording too, and so does today up to now. The
	// day it left on keeps what it saw, beside the recording of the whole of it: half of it is missing, and it does not count. The forecast
	// waits for the missed day.
	live := st.Days[7]
	if st, _ = f.decide(t, 2880); st.InUse || !strings.HasPrefix(st.Message, "5 measured days of the last 7") || rec.asked.Load() != 2 {
		t.Fatalf("after two days' absence: asked %d, %+v", rec.asked.Load(), st)
	}
	st, _ = f.decide(t, 2881)
	left := st.Days[5]
	recorded := left.Recorded
	if left.Recorded = nil; recorded == nil || recorded.MeasuredSeconds != 86340 || recorded.ShortageSavedSeconds <= live.ShortageSavedSeconds {
		t.Fatalf("the day it left on: %+v", st.Days[5])
	}
	if !st.InUse || !strings.HasPrefix(st.Message, "6 measured days") || len(st.Days) != 8 || left != live ||
		st.Days[6].Date != "2026-11-07" || st.Days[6].HistorySeconds != 86340 || st.Days[7].HistorySeconds != 43080 {
		t.Fatalf("the missed day is replayed: %+v", st)
	}
}

// The recording comes after the first decision. It fills that day up to there, also when the operator was restarted in between, and
// the whole day when nothing else of it was observed.
func TestTheDayOfTheFirstDecisionIsFilledFromTheRecording(t *testing.T) {
	for name, tc := range map[string]struct {
		restart                     bool
		before, again               int // the minutes with a decision before and after the service can answer
		day                         int // in the list, counted from the end
		history, observed, measured int64
	}{
		"a restart before it came":           {true, 1, 12, 1, 43200, 120, 43320},
		"one decision, and then a night":     {false, 0, 1440, 2, 86340, 0, 86340},
		"and a restart before the next one":  {true, 0, 1440, 2, 86340, 0, 86340},
		"no restart, and a quarter of a day": {false, 1, 360, 1, 43200, 120, 43320},
	} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil) // noon
		rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }
		for m := 0; m <= tc.before; m++ {
			f.decide(t, m)
		}
		rec.fail = nil
		if tc.restart {
			f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
		}
		if st, _ := f.decide(t, tc.again); tc.restart && !strings.HasSuffix(st.Message, "; the recorded demand is replayed with the next forecast") {
			t.Errorf("%s: %q", name, st.Message)
		}
		st, _ := f.decide(t, tc.again+1)
		d := st.Days[len(st.Days)-tc.day]
		if d.Date != "2026-11-06" || d.HistorySeconds != tc.history || d.ObservedSeconds != tc.observed || d.MeasuredSeconds != tc.measured {
			t.Errorf("%s: %+v", name, d)
		}
	}
	// So it is when there was an outage earlier on that day, before the first decision for another Deployment at half past twelve. Nothing
	// counts as observed then, but what was compared since is not replayed as well.
	for _, restart := range []bool{false, true} {
		f, rec, other := outageThenAnother(t, nil, true, 7)
		rec.fail = unavailable
		f.point(t, other, nil)
		for m := 30; m <= 40; m++ {
			if m == 40 {
				if rec.fail = nil; restart {
					f.restart()
				}
			}
			f.minute(t, m)
		}
		live := map[bool]int64{false: 11 * 60, true: 10 * 60}[restart] // the minute over a restart is not compared
		if d := dayOf(f.minute(t, 41), "2026-11-06"); d.HistorySeconds != 45000 || d.MeasuredSeconds != 45000+live || d.ObservedSeconds != 0 || d.OutageSeconds != 1200 {
			t.Errorf("after an outage, restart %v: %+v", restart, d)
		}
	}
}

// Whatever goes wrong with the request, the live evidence goes on as if nobody had asked, the message says why in the
// operator's own words and when the next try is, and the service is asked again after ten minutes and not before.
func TestAFailedHistoryRequestChangesOnlyTheMessage(t *testing.T) {
	answer := func(code int, body string) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = io.WriteString(w, body)
		}
	}
	const body = "SERVICE-TEXT"
	for name, tc := range map[string]struct {
		fail func(http.ResponseWriter, *http.Request)
		edit func(v2Request, *centralHistory)
		why  string
	}{
		"an older service":     {answer(404, `{"detail":"Not Found"}`), nil, "the forecasting service is older than the operator"},
		"a refusal":            {answer(422, `{"detail":{"error":"IdentityMismatch","message":"`+body+`"}}`), nil, "RequestRefused"},
		"an outage":            {answer(503, `{"detail":{"error":"DataUnavailable","message":"`+body+`"}}`), nil, "DataUnavailable"},
		"no JSON":              {answer(200, body), nil, "ForecastRejected"},
		"more than the limit":  {answer(200, strings.Repeat(" ", centralHistoryBytes+1)), nil, "ForecastRejected"},
		"another autoscaler's": {nil, func(_ v2Request, h *centralHistory) { h.AutoscalerUID = body }, "ForecastRejected"},
		"another model's":      {nil, func(_ v2Request, h *centralHistory) { h.ModelRecipe = body }, "ForecastRejected"},
		"no answer in time": {func(_ http.ResponseWriter, req *http.Request) {
			_, _ = io.Copy(io.Discard, req.Body) // then the server notices that the operator has gone
			<-req.Context().Done()
		}, nil, "the forecasting service did not answer in time"},
	} {
		t.Run(name, func(t *testing.T) {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
			if name == "no answer in time" {
				shortWaits(t, waitPolicy{Request: 400 * time.Millisecond, Fleet: time.Millisecond, Key: time.Millisecond, Minimum: time.Millisecond})
			}
			rec.fail, rec.edit = tc.fail, tc.edit
			for m := 0; m < 12; m++ {
				st, d := f.decide(t, m)
				next := []string{"12:10", "12:30"}[m/11] // asked again at 12:10, and after the second failure twenty minutes later
				noted := strings.HasSuffix(st.Message, fmt.Sprintf("; no replay of the recorded demand: %s; the next try is after %s UTC", tc.why, next))
				if st.Reason != "EvidenceCollecting" || noted != (m > 0) || strings.Contains(st.Message, "\n") || st.History != nil ||
					d.AppliedReplicas != 5 || d.V2.Request != "answered" {
					t.Fatalf("minute %d: %+v, applied %d", m, st, d.AppliedReplicas)
				}
				if m > 0 && (len(st.Days) != 1 || st.Days[0].MeasuredSeconds != int64(60*m) || st.Days[0].HistorySeconds != 0) {
					t.Fatalf("minute %d: the live evidence must go on: %+v", m, st.Days)
				}
				if want := int32(1 + m/10); rec.asked.Load() != want {
					t.Fatalf("minute %d: asked %d times, want %d", m, rec.asked.Load(), want)
				}
				if raw, _ := json.Marshal(f.pa(t).Status); strings.Contains(string(raw), body) {
					t.Fatalf("the service's text is in the status: %s", raw)
				}
			}
		})
	}
}

// What a request could not change is not asked for; the message says what to do, and once it is done the very next
// decision asks.
func TestNoHistoryIsAskedForThatCannotBeReplayed(t *testing.T) {
	four := int32(4)
	for name, tc := range map[string]struct {
		edit func(*autoscalerv1alpha1.PredictiveAutoscaler)
		why  string
	}{
		"both families": {func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.Families = nil },
			"set spec.prediction.families to [seasonalNaive]"},
		"too few days": {func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.HistoryDays = &four },
			"spec.prediction.historyDays is 4 and a replay needs at least 5"},
		"a query that looks ahead": {func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Metrics.Requests.Source = &autoscalerv1alpha1.MetricSource{Preset: "prometheus", Query: `sum(rate(a{b="SECRET"}[5m] offset -5m))`}
		}, `the query uses "offset"`},
	} {
		t.Run(name, func(t *testing.T) {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, tc.edit)
			for m := 0; m < 3; m++ {
				if st, _ := f.decide(t, m); strings.Contains(st.Message, "is replayed") {
					t.Fatalf("minute %d announces a replay that cannot come: %q", m, st.Message)
				}
			}
			st := f.pa(t).Status.CentralForecast
			if rec.asked.Load() != 0 || st.Reason != "EvidenceCollecting" || !strings.Contains(st.Message, tc.why) || strings.Contains(st.Message, "SECRET") ||
				st.Days[0].MeasuredSeconds != 120 {
				t.Fatalf("asked %d: %+v", rec.asked.Load(), st)
			}
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				a.Spec.Prediction.Families, a.Spec.Prediction.HistoryDays, a.Spec.Metrics.Requests.Source = []string{"seasonalNaive"}, nil, nil
			})
			f.decide(t, 3)
			if st, _ = f.decide(t, 4); rec.asked.Load() != 1 || st.Reason != "NetBenefit" || st.History == nil {
				t.Fatalf("after the change: asked %d: %+v", rec.asked.Load(), st)
			}
		})
	}
	// Without a verified forecast there is nothing to replay for, and an answer would come from the same service.
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil)
	f.stub.set("status:503", 0)
	for m := 0; m < 12; m++ {
		f.decide(t, m)
	}
	if rec.asked.Load() != 0 {
		t.Fatalf("asked %d times without a forecast", rec.asked.Load())
	}
	f.stub.set("collecting", 100)
	if f.decide(t, 12); rec.asked.Load() != 1 {
		t.Fatalf("asked %d times after the first forecast", rec.asked.Load())
	}
	// Nothing can be compared at the default cadence, live or replayed.
	f, rec = recordingHarness(t, autoscalerv1alpha1.ModeRecommend, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Prediction.SampleIntervalSeconds, a.Spec.Prediction.UpdateIntervalSeconds = nil, 300
	})
	for m := 0; m < 30; m += 5 {
		f.decide(t, m)
	}
	if st := f.pa(t).Status.CentralForecast; rec.asked.Load() != 0 || st == nil || st.InUse || len(st.Days) != 0 {
		t.Fatalf("on the 300 s grid: asked %d: %+v", rec.asked.Load(), st)
	}
}

// A request that found its wait allowance used up was not sent: the next decision tries again.
func TestAHistoryRequestThatWasNotSentIsTriedAgainAtOnce(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil)
	f.r.historyWait = waitAllowance{policy: &historyWaitPolicy}
	f.r.historyWait.charge("another autoscaler", historyWaitPolicy.Request)
	f.decide(t, 0)
	f.r.historyWait = waitAllowance{}
	st, d := f.decide(t, 1)
	if rec.asked.Load() != 1 || d.V2.Request != "answered" || !strings.Contains(st.Message, "the time a decision may wait for the forecasting service was used up") {
		t.Fatalf("asked %d, %+v", rec.asked.Load(), st)
	}
	if st, _ = f.decide(t, 2); st.Reason != "NetBenefit" {
		t.Fatalf("%+v", st)
	}
}

// The history of the first of four autoscalers is never answered. Its request comes after its decision and draws on an
// allowance of its own, so the others get their forecasts in the same minute. (They shared the forecasts' allowance: nobody
// behind it was asked for a forecast every time it tried.)
func TestAHangingHistoryRequestTakesNoForecastFromTheOthers(t *testing.T) {
	shortWaits(t, waitPolicy{Request: time.Second, Fleet: time.Hour, Key: time.Hour, Minimum: 100 * time.Millisecond})
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	reqs := fleet(t, f.r, f.req, 4)
	hung := 0
	rec.fail = func(w http.ResponseWriter, req *http.Request) {
		if requestName(req) != f.req.Name {
			w.WriteHeader(404)
			return
		}
		hung++
		<-req.Context().Done()
	}
	for _, q := range reqs {
		if d := runRPMReconcile(t, f.r, q, f.path); d.Application != q.Name || d.V2 == nil || d.V2.Request != "answered" {
			t.Fatalf("%s: the forecast request was %+v", q.Name, d.V2)
		}
	}
	if hung != 1 || f.r.historyWait.waited < time.Second || f.r.forecastWait.waited > time.Second || f.r.historyWait.policy != &historyWaitPolicy {
		t.Fatalf("setup: %d requests hung; the history waited %s, the forecasts %s", hung, f.r.historyWait.waited, f.r.forecastWait.waited)
	}
}

// Whatever fails once usually fails again (an older service, a query too heavy to read): the time between two requests
// doubles from ten minutes to at most two hours. An answer starts it again.
func TestRepeatedFailuresOfTheHistoryRequestWaitLonger(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil) // noon
	rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(404) }
	f.decide(t, 0)
	for i, due := range []int{10, 30, 70, 150, 270, 390, 510} { // 10, 20, 40, 80, 120, 120 and 120 minutes later
		if f.decide(t, due-1); rec.asked.Load() != int32(1+i) {
			t.Fatalf("minute %d: asked %d times, want %d", due-1, rec.asked.Load(), 1+i)
		}
		if f.decide(t, due); rec.asked.Load() != int32(2+i) {
			t.Fatalf("minute %d: asked %d times, want %d", due, rec.asked.Load(), 2+i)
		}
	}
	rec.fail = nil
	if f.decide(t, 630); rec.asked.Load() != 9 {
		t.Fatalf("asked %d times", rec.asked.Load())
	}
	if st, _ := f.decide(t, 631); st.History == nil {
		t.Fatalf("setup: the history arrived: %+v", st)
	}
	rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(404) }
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = 5000 })
	f.decide(t, 640)
	if f.decide(t, 650); rec.asked.Load() != 11 {
		t.Fatalf("after an answer the first failure waits ten minutes again: asked %d times", rec.asked.Load())
	}
}

// A short recording is an answer and no failure: its days count, the report says how short it is, and the message no longer
// names the failure before it.
func TestAShortRecordingCountsAsFarAsItGoes(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(404) }
	f.decide(t, 0)
	rec.fail = nil
	rec.edit = func(_ v2Request, h *centralHistory) { // the store holds the last three days, from 2026-11-03T12:09Z on
		for i := range h.RPS[3*1440:] {
			h.RPS[i] = nil
		}
		h.Base = naiveBase(h, 120)
	}
	if st, _ := f.decide(t, 10); !strings.Contains(st.Message, "no replay") {
		t.Fatalf("the failure is named until an answer comes: %+v", st)
	}
	st, d := f.decide(t, 11)
	if st.Reason != "EvidenceCollecting" || strings.Contains(st.Message, "no replay") || d.AppliedReplicas != 5 ||
		len(st.Days) != 3 || st.Days[0].Date != "2026-11-04" || st.Days[1].HistorySeconds != 86340 {
		t.Fatalf("%+v, applied %d", st, d.AppliedReplicas)
	}
	if want := "too little recorded traffic: 2 complete UTC days with data in the last 14 days, and a day is judged from 5 on: one to look back on, 3 as evidence, each with a forecast for at least half of it, and the day itself"; st.History.Summary != want {
		t.Fatalf("%s\nwant %s", st.History.Summary, want)
	}
}

// With complete evidence the history is asked for again once every UTC day, as soon as it can end in that day (five minutes
// after midnight), and for another price. It fills the days before the operator ran; the days it measured itself are never
// touched.
func TestTheHistoryIsRefreshedEveryDay(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil) // noon
	rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(404) }
	f.decide(t, 0)
	f.evidence(t).days = goodDays(f.now, -7000, 7) // three live days that say no louder than the four recorded before them
	if st, _ := f.decide(t, 1); st.Reason != "NoNetBenefit" || strings.Contains(st.Message, "no replay") {
		t.Fatalf("complete evidence needs no replay: %+v", st)
	}
	rec.fail = nil
	f.decide(t, 10)
	st, _ := f.decide(t, 11)
	if rec.asked.Load() != 2 || st.Reason != "NoNetBenefit" || st.History == nil || st.History.ShortageCost != 120 || len(st.Days) != 8 {
		t.Fatalf("asked %d: %+v", rec.asked.Load(), st)
	}
	live := st.Days[4:7]
	untouched := func(days []autoscalerv1alpha1.CentralForecastDay) bool {
		return reflect.DeepEqual(days, live) && days[0].HistorySeconds == 0 && days[0].ShortageSavedSeconds == -7000
	}
	if today := st.Days[7]; !untouched(live) || st.Days[3].HistorySeconds != 86340 || today.HistorySeconds != 43200 || today.ObservedSeconds != 120 {
		t.Fatalf("days: %+v", st.Days)
	}
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = 5000 })
	if f.decide(t, 19); rec.asked.Load() != 2 {
		t.Fatal("a new price asks no more often than every ten minutes")
	}
	f.decide(t, 20)
	if st, _ = f.decide(t, 21); rec.asked.Load() != 3 || st.History.ShortageCost != 5000 || !untouched(st.Days[4:7]) {
		t.Fatalf("the report at another price: asked %d: %+v", rec.asked.Load(), st)
	}
	for m := 719; m < 725; m++ { // midnight is minute 720; an answer would still end yesterday
		if f.decide(t, m); rec.asked.Load() != 3 {
			t.Fatalf("asked at minute %d", m)
		}
	}
	f.decide(t, 725)
	if st, _ = f.decide(t, 726); rec.asked.Load() != 4 || utcDate(st.History.To.Time) != "2026-11-07" || len(st.Days) != 8 || !untouched(st.Days[3:6]) ||
		st.Days[6].HistorySeconds != 43200 { // the day the evidence began on: up to its first decision, once
		t.Fatalf("after midnight: asked %d: %+v", rec.asked.Load(), st)
	}
	for _, m := range []int{735, 736, 1000, 1441, 2159, 2164} {
		if f.decide(t, m); rec.asked.Load() != 4 {
			t.Fatalf("asked a second time that day, at minute %d", m)
		}
	}
	if f.decide(t, 2165); rec.asked.Load() != 5 {
		t.Fatalf("the next day: asked %d", rec.asked.Load())
	}
	// Samples that count as final only later move the daily request too: an answer must end in the new day.
	settlement := int32(600)
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.SettlementSeconds = &settlement })
	f.decide(t, 2180)
	if f.decide(t, 3612); rec.asked.Load() != 6 {
		t.Fatalf("with a settlement of ten minutes: asked %d by 00:12", rec.asked.Load())
	}
	if f.decide(t, 3613); rec.asked.Load() != 7 {
		t.Fatalf("with a settlement of ten minutes: asked %d by 00:13", rec.asked.Load())
	}
	if f.decide(t, 3630); rec.asked.Load() != 7 {
		t.Fatalf("with a settlement of ten minutes: asked %d by 00:30", rec.asked.Load())
	}
}

// A new basis starts the evidence again. Tuned twice within ten minutes, the autoscaler is without evidence for one decision
// each time: the replay for the old basis does not delay the one for the new. A request that failed is not repeated sooner for
// it. While a replay is due, the message says when it comes.
func TestANewBasisIsReplayedAtOnceUnlessTheLastRequestFailed(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	tune := func() { f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas++ }) }
	want := func(m int, asked int32, reason, message string) {
		t.Helper()
		st, d := f.decide(t, m)
		if rec.asked.Load() != asked || st.Reason != reason || !strings.HasSuffix(st.Message, message) || (st.History != nil) != (reason == "NetBenefit") ||
			(reason == "NetBenefit" && (!st.InUse || d.AppliedReplicas != 7)) {
			t.Fatalf("minute %d: asked %d, applied %d, %+v; want %d, %s and %q", m, rec.asked.Load(), d.AppliedReplicas, st, asked, reason, message)
		}
	}
	const due = "; the recorded demand is replayed with the next forecast"
	want(0, 1, "EvidenceCollecting", due)
	want(1, 1, "NetBenefit", "")
	tune()
	want(2, 2, "EvidenceCollecting", due)
	want(3, 2, "NetBenefit", "")
	tune()
	rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }
	want(4, 3, "EvidenceCollecting", due)
	want(5, 3, "EvidenceCollecting", "; no replay of the recorded demand: DataUnavailable; the next try is after 12:14 UTC")
	rec.fail = nil
	for m := 6; m < 14; m++ {
		tune()
		want(m, 3, "EvidenceCollecting", "; the recorded demand is replayed after 12:14 UTC")
	}
	want(14, 4, "EvidenceCollecting", "; the recorded demand is replayed after 12:14 UTC")
	want(15, 4, "NetBenefit", "")
	// A restart continues from the published evidence: nothing is due, and nothing is announced.
	f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
	want(16, 4, "NetBenefit", "")
	f.evidence(t).days = nil
	if st, _ := f.decide(t, 17); st.Reason != "EvidenceCollecting" || strings.Contains(st.Message, "the recorded demand") {
		t.Fatalf("nothing is due: %+v", st)
	}
}

// One pod has been waiting ten minutes for a node when a replay is due. For this decision its age is the startup budget, but it
// is no measure for the past days, and a replayed day stays for a week: the replay waits until no start takes longer than usual.
func TestTheReplayWaitsForASlowStart(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	serve := serveReplicaSetPods(t, f)
	serve(podSpec{name: "stuck", hash: "h", createdAgo: 10 * time.Minute, unschedulable: true})
	for m := 0; m < 3; m++ {
		st, _ := f.decide(t, m)
		if rec.asked.Load() != 0 || st.Reason != "EvidenceCollecting" || *f.pa(t).Status.Prediction.Startup.DelaySeconds != int32(610+60*m) {
			t.Fatalf("minute %d: asked %d, %+v", m, rec.asked.Load(), st)
		}
		if m > 0 && !strings.HasSuffix(st.Message, fmt.Sprintf("; the recorded demand is replayed when the pod that has been starting for %d s is Ready or gone", 550+60*m)) {
			t.Fatalf("minute %d: %q", m, st.Message)
		}
	}
	serve(podSpec{name: "young", hash: "h", createdAgo: -170 * time.Second}) // an ordinary start does not delay it
	f.decide(t, 3)
	st, _ := f.decide(t, 4)
	if rec.asked.Load() != 1 || st.Reason != "NetBenefit" || st.History.StartupDelaySeconds != 120 {
		t.Fatalf("asked %d, %+v", rec.asked.Load(), st)
	}
}

// A replay that is due waits while the decisions are not compared, and while the days reach further than the clock, which went
// back: what it would be put beside is not known then.
func TestNoHistoryIsAskedForWhileTheEvidenceStands(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil)
	f.decide(t, 0)
	f.decide(t, 1)
	price := func(cost int32) { // a new price makes a replay due
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = cost })
	}
	for _, c := range []struct {
		minute   int
		cost     int32
		replicas int32
		asked    int32
	}{
		{29, 120, 5, 1}, {30, 120, 5, 1}, {25, 130, 5, 1}, {29, 130, 5, 1}, {30, 130, 5, 2}, // back by five minutes, until 12:30 comes again
		{50, 140, 0, 2}, {51, 140, 0, 2}, {52, 140, 5, 3}, // paused, and resumed
	} {
		price(c.cost)
		scaleTo(t, f, c.replicas)
		if f.decide(t, c.minute); rec.asked.Load() != c.asked {
			t.Fatalf("minute %d: asked %d times, want %d", c.minute, rec.asked.Load(), c.asked)
		}
	}
	if st, _ := f.decide(t, 53); st.History.ShortageCost != 140 || st.Reason != "NetBenefit" {
		t.Fatalf("%+v", st)
	}
}

// Codex's probe: for its first twenty minutes a new autoscaler has no lead, and the operator sees two of its seven pods out of
// service. The pods come back, another process takes over, and the next day there is a lead. That day would be the third one with
// a profit, but its recorded rate is what five pods could serve: it is replayed, and it is no evidence. It changes nothing when the
// operator is restarted again and again in the outage, or when its clock is far ahead for two minutes after it.
func TestAnOutageBeforeTheFirstLeadIsNoEvidence(t *testing.T) {
	for _, tc := range []struct {
		outage, restart, ahead int // minutes: how long, how often (0: not once) and how far (0: the clock is right)
		reason                 string
	}{
		{20, 0, 0, "EvidenceCollecting"}, {16, 5, 0, "EvidenceCollecting"}, {20, 1, 0, "EvidenceCollecting"},
		{20, 0, 90, "EvidenceCollecting"}, {20, 0, 125, "EvidenceCollecting"}, {20, 3, 720, "EvidenceCollecting"},
		{14, 0, 0, "NetBenefit"}, {14, 3, 720, "NetBenefit"}, // 14 minutes are less than 1 % of the day
	} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			five := int32(5)
			a.Spec.Prediction.HistoryDays, a.Spec.Behavior.Startup = &five, nil
		})
		serve := serveReplicaSetPods(t, f)
		setReplicas(t, f.r, f.req, 7)
		serve(lostPods(2)...)
		setReadyPods(t, f.r, f.req, 5)
		restart := func() { f.r.central, f.r.startupTrackers, f.r.scaleStates = nil, nil, map[string]*scaleState{} }
		for m := 0; m <= tc.outage; m++ {
			if tc.restart > 0 && m%tc.restart == 0 {
				restart()
			}
			st, _ := f.decide(t, m)
			if m == 0 {
				if len(st.Days) != 0 || st.ObservedFrom == nil || !st.ObservedFrom.Time.Equal(f.now) {
					t.Fatalf("the first decision: %+v", st)
				}
				continue
			}
			observed := 60 * m // but for the minutes over the restarts
			if tc.restart > 0 {
				observed -= 60 * (m / tc.restart)
			}
			want := autoscalerv1alpha1.CentralForecastDay{Date: "2026-11-06", ObservedSeconds: int64(observed), OutageSeconds: int64(60 * m)}
			if st.Reason != "NotEvaluated" || st.Basis != "" || len(st.Days) != 1 || st.Days[0] != want || !st.ObservedUntil.Time.Equal(f.now) {
				t.Fatalf("minute %d without a lead: %+v", m, st)
			}
		}
		serve()
		setReadyPods(t, f.r, f.req, 7)
		for m := tc.outage + 1; tc.ahead > 0 && m <= tc.outage+70; m++ { // an hour later the operator knows which clock is right
			wrong := 0
			if m <= tc.outage+2 {
				wrong = tc.ahead
			}
			f.decide(t, m+wrong)
		}
		restart()
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Behavior.Startup = &autoscalerv1alpha1.StartupBehavior{FallbackDelaySeconds: int32Ptr(120)}
		})
		st, _ := f.decide(t, 1440)
		if want := (autoscalerv1alpha1.CentralForecastDay{Date: "2026-11-06", OutageSeconds: int64(60 * tc.outage)}); st.Basis == "" ||
			!st.ObservedFrom.Time.Equal(f.now) || len(st.Days) != 1 || st.Days[0] != want {
			t.Fatalf("%+v: the first basis begins with the outage: %+v", tc, st)
		}
		st, d := f.decide(t, 1441)
		replayed := map[string]int64{}
		for _, day := range st.Days {
			replayed[day.Date] = day.HistorySeconds
			if day.Date == "2026-11-06" && (day.OutageSeconds != int64(60*tc.outage) || day.ObservedSeconds != 0) {
				t.Errorf("%+v: %+v", tc, day)
			}
		}
		if rec.asked.Load() != 1 || st.Reason != tc.reason || (d.DesiredReplicas == 7) != (tc.reason == "NetBenefit") || replayed["2026-11-05"] != 86340 ||
			replayed["2026-11-06"] != 86340 {
			t.Errorf("%+v: %d are asked for, %+v", tc, d.DesiredReplicas, st)
		}
		if excluded := strings.Contains(st.Message, "2026-11-06 100 % (0.3 h of outage while this evidence was not collected)"); excluded != (tc.reason != "NetBenefit") {
			t.Errorf("%+v: %q", tc, st.Message)
		}
	}
}

// ownQuery is a query of the user, which names no Deployment. (The preset does: another Deployment is another query then.)
func ownQuery(q string) *autoscalerv1alpha1.MetricSource {
	return &autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: q}
}

// fewDays is as much history as these tests need: four whole days before today, or three when yesterday is not one of them. They are
// replayed faster than the usual fourteen.
func fewDays(a *autoscalerv1alpha1.PredictiveAutoscaler) {
	six := int32(6)
	a.Spec.Prediction.HistoryDays = &six
}

// unavailable is a service that has no recorded demand now: what the evidence knows has to do.
func unavailable(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }

// dayOf is what st knows of a date.
func dayOf(st *autoscalerv1alpha1.CentralForecastStatus, date string) (day autoscalerv1alpha1.CentralForecastDay) {
	for _, d := range st.Days {
		if d.Date == date {
			day = d
		}
	}
	return day
}

// watched completes a day as if the operator had decided until its end, the need had never changed and the forecast had been right.
func (f *v2Fixture) watched(t *testing.T, date string) {
	t.Helper()
	d := f.evidence(t).entry(date)
	if d == nil {
		t.Fatalf("nothing is known of %s", date)
	}
	rest := 86340 - d.measured
	if !d.spoiled() {
		rest = max(rest-d.outage, 0) // which was not compared
		d.observed += rest
	}
	d.measured, d.forecastPresent, d.replicaTime = d.measured+rest, d.forecastPresent+rest, d.replicaTime+5*rest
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

// restart is another operator process: it knows only what is in the status.
func (f *v2Fixture) restart() {
	f.r.central, f.r.startupTrackers, f.r.scaleStates = nil, nil, map[string]*scaleState{}
}

// minute runs the reconcile of minute m, whatever Deployment it is about and also when it ends before a decision.
func (f *v2Fixture) minute(t *testing.T, m int) *autoscalerv1alpha1.CentralForecastStatus {
	t.Helper()
	f.at(10 + 60*m)
	reconcileOnce(t, f.r, f.req)
	return f.pa(t).Status.CentralForecast
}

// An outage that was written down stays for its week, whatever the autoscaler is pointed at: another Deployment, another query, or
// both. Nobody finds out which of these recordings it is in. So what the replay says of its day is no evidence, and the forecast stays
// out on the day after it, for nobody can say whether it lost.
func TestAnOutageStaysWhateverIsScaled(t *testing.T) {
	own := ownQuery("sum(rate(requests_total[2m]))")
	for name, tc := range map[string]struct {
		before, after *autoscalerv1alpha1.MetricSource // nil: the preset, which names the Deployment
		retarget      bool
	}{
		"another Deployment":                       {nil, nil, true},
		"another Deployment behind the same query": {own, own, true},
		"another query of the same Deployment":     {nil, own, false},
	} {
		for _, lead := range []bool{false, true} { // before the first lead, and after it
			for _, restart := range []bool{false, true} {
				f, _, other := outageThenAnother(t, tc.before, lead, 7)
				if !tc.retarget {
					other = ""
				}
				f.point(t, other, tc.after)
				if restart {
					f.restart()
				}
				f.decide(t, 30) // the pause after the failed request is over
				for _, on := range []struct {
					minute int // of the day of the outage, and of the next one
					reason string
				}{{31, "NetBenefit"}, {1470, "EvidenceCollecting"}} {
					st, d := f.decide(t, on.minute)
					if day := dayOf(st, "2026-11-06"); day.OutageSeconds != 1200 || day.HistorySeconds != 43080+30*60 || day.ObservedSeconds != 0 ||
						dayOf(st, "2026-11-05").HistorySeconds != 86340 {
						t.Errorf("%s, with a lead %v, restart %v, minute %d: %+v", name, lead, restart, on.minute, st.Days)
					}
					if used := on.reason == "NetBenefit"; st.Reason != on.reason || st.InUse != used || (d.DesiredReplicas == 7) != used ||
						strings.HasSuffix(st.Message, "so it stays out until that is known, at most today; measured: 2026-11-06 100 % (0.3 h of outage while this evidence was not collected)") == used {
						t.Errorf("%s, with a lead %v, restart %v, minute %d: %d are asked for, %s (%s)", name, lead, restart, on.minute, d.DesiredReplicas, st.Reason, st.Message)
					}
					f.watched(t, "2026-11-06")
				}
			}
		}
	}
}

// Codex's probe: twenty minutes of outage before the first lead, and the next day the autoscaler scales another Deployment by another
// query, whose recording says that the forecast lost yesterday. Whichever way leads there, the outage and that loss are known, and the
// forecast stays out today. (Through an invalid query, which clears status.metricSource, the outage came along and hid the loss: seven
// pods where five were right.) Tomorrow the week decides, and the loss is still part of it: at a lower price it is more than the other
// days pay for.
func TestEveryWayToAnotherWorkloadEndsTheSame(t *testing.T) {
	const before, after, invalid = "sum(rate(requests_total[2m]))", "sum(rate(other_total[2m]))", `sum(rate(other_total{app="{{ .Nme }}"}[2m]))`
	type step struct {
		retarget bool
		query    string
	}
	ways := []struct {
		name  string
		steps []step
	}{
		{"at once", nil},
		{"through an invalid query", []step{{false, invalid}}},
		{"through an invalid query for the other Deployment", []step{{true, invalid}}},
		{"the query first", []step{{false, after}}},
		{"the Deployment first", []step{{true, before}}},
		{"the Deployment first, then an invalid query", []step{{true, before}, {true, invalid}}},
	}
	var want [3]*autoscalerv1alpha1.CentralForecastStatus
	for _, way := range ways {
		for _, restart := range []bool{false, true} {
			f, rec, other := outageThenAnother(t, ownQuery(before), false, 5)
			rec.edit = func(_ v2Request, h *centralHistory) { // yesterday needed the same all day, and the forecast asked for more
				for i := range h.RPS {
					if utcDate(time.Unix(h.Start+int64(i)*h.Interval, 0)) == "2026-11-06" {
						h.RPS[i], h.Base[i] = f64(50), f64(80)
					}
				}
			}
			for i, s := range append(slices.Clone(way.steps), step{true, after}) {
				if f.point(t, map[bool]string{true: other}[s.retarget], ownQuery(s.query)); restart {
					f.restart()
				}
				if f.minute(t, 1440-len(way.steps)+i); (f.pa(t).Status.MetricSource == nil) != (s.query == invalid) {
					t.Fatalf("setup: %s, step %d: %+v", way.name, i, f.pa(t).Status.MetricSource)
				}
			}
			for i, on := range []struct {
				minute int // of that day, and of the next one, first at a price of 120 and then at 20
				reason string
				pods   int32
			}{{1441, "EvidenceCollecting", 5}, {2880, "NetBenefit", 7}, {2881, "NoNetBenefit", 5}} {
				if i == 2 {
					f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = 20 })
				}
				st, d := f.minute(t, on.minute), lastDecision(t, f.path)
				if rec.fail = unavailable; want[i] == nil {
					want[i] = st
				}
				if st.Reason != on.reason || st.InUse != (on.pods == 7) || d.DesiredReplicas != on.pods || !reflect.DeepEqual(st, want[i]) {
					t.Errorf("%s, restart %v, minute %d: %d are asked for, %s (%s), want %d and %s\n%+v\n%+v", way.name, restart, on.minute, d.DesiredReplicas, st.Reason, st.Message,
						on.pods, on.reason, st.Days, want[i].Days)
				}
				if day := dayOf(st, "2026-11-06"); day.OutageSeconds != 1200 || day.HistorySeconds != 86340 || day.ExtraReplicaSeconds < 80000 || dayOf(st, "2026-11-05").HistorySeconds != 86340 {
					t.Errorf("%s, restart %v, minute %d: %+v", way.name, restart, on.minute, st.Days)
				}
				f.watched(t, "2026-11-07")
			}
		}
	}
}

// On the first day a user corrects a typing error in the query, and no pod was out of service. It costs nothing: the recorded demand
// is asked for with the first forecast for the right query, and the next decision uses it. So it is when the error comes later.
func TestACorrectedQueryLosesNothing(t *testing.T) {
	const right = "sum(rate(requests_total[2m]))"
	for name, wrong := range map[string]string{
		"a metric that does not exist": "sum(rate(request_total[2m]))",
		"an invalid query":             `sum(rate(requests_total{app="{{ .Nme }}"}[2m]))`,
	} {
		for _, restart := range []bool{false, true} {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			write := func(query string) {
				f.point(t, "", ownQuery(query))
				if f.stub.set("collecting", 100); query == wrong { // the store has no such series, and so the service no history
					f.stub.set("503 HistoryInsufficient", 0)
				}
				if restart {
					f.restart()
				}
			}
			write(wrong)
			for m := 0; m < 15; m++ {
				f.minute(t, m)
			}
			for i, m := range []int{15, 25} { // the right query, and again after an error that lasts for eight minutes
				write(right)
				f.minute(t, m)
				st, d := f.minute(t, m+1), lastDecision(t, f.path)
				if today := dayOf(st, "2026-11-06"); !st.InUse || st.Reason != "NetBenefit" || d.AppliedReplicas != 7 || dayOf(st, "2026-11-05").HistorySeconds != 86340 ||
					today.HistorySeconds < 43080+900 || today.OutageSeconds != 0 || rec.asked.Load() > int32(1+i) {
					t.Errorf("%s, restart %v, minute %d: asked %d times, %d pods, %+v", name, restart, m+1, rec.asked.Load(), d.AppliedReplicas, st)
				}
				write(wrong)
				f.minute(t, m+2)
			}
		}
	}
}

// withoutForecast are the reconciles that are not about the forecast: the first ends before a decision, the second decides without it.
var withoutForecast = map[string]func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
	"the metric query is invalid": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
		s.Metrics.Requests.Source = ownQuery("{{ .Nme }}")
	},
	"forecasting is switched off": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { off := false; s.Prediction.Enabled = &off },
}

// In an incident somebody switches forecasting off, or breaks the query. The evidence stands still, and goes on afterwards as if the
// operator had been away: nothing is asked for again. But the operator still sees the pods. The outage is written down and
// published. When the evidence starts again with other settings, the replay of its day is no evidence, and the forecast stays out on the
// next one. With the same settings the day is known but for that time, and it counts.
func TestAnOutageIsWrittenDownWithoutTheForecast(t *testing.T) {
	for why, leave := range withoutForecast {
		for _, tuned := range []bool{false, true} {
			for _, restart := range []bool{false, true} {
				f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
				serve := serveReplicaSetPods(t, f)
				setReplicas(t, f.r, f.req, 7)
				f.minute(t, 0)
				want, good := f.minute(t, 1), f.pa(t).Spec
				if !want.InUse {
					t.Fatalf("setup: %+v", want)
				}
				today := &want.Days[len(want.Days)-1]
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leave(&a.Spec) })
				want.InUse, want.Reason, want.Message = false, "NotEvaluated", why+"; the evidence so far is kept"
				st := f.minute(t, 2)
				if want.ObservedUntil = st.ObservedUntil; !st.ObservedUntil.Time.Equal(v2Origin.Add(130*time.Second)) || !reflect.DeepEqual(st, want) { // the time goes on
					t.Fatalf("%s: %+v, want %+v", why, st, want)
				}
				serve(lostPods(2)...)
				setReadyPods(t, f.r, f.req, 5)
				for m := 3; m <= 22; m++ {
					want.ObservedUntil, today.OutageSeconds = &metav1.Time{Time: v2Origin.Add(time.Duration(10+60*m) * time.Second)}, int64(60*(m-2))
					if st := f.minute(t, m); !st.ObservedUntil.Time.Equal(want.ObservedUntil.Time) || !reflect.DeepEqual(st.Days, want.Days) || st.Reason != want.Reason {
						t.Fatalf("%s, minute %d: %+v, want %+v", why, m, st, want)
					}
				}
				serve()
				setReadyPods(t, f.r, f.req, 7)
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
					if a.Spec = good; tuned {
						a.Spec.MaxReplicas++
					}
				})
				if restart {
					f.restart()
				}
				if st := f.minute(t, 23); st.InUse == tuned || (st.Basis == want.Basis) == tuned || !tuned && !reflect.DeepEqual(st.Days, want.Days) {
					t.Errorf("%s, tuned %v, restart %v: %+v", why, tuned, restart, st)
				}
				if st := f.minute(t, 24); !st.InUse || dayOf(st, today.Date).OutageSeconds != 1200 ||
					dayOf(st, today.Date).HistorySeconds != map[bool]int64{false: 43080, true: 43080 + 23*60}[tuned] ||
					rec.asked.Load() != map[bool]int32{false: 1, true: 2}[tuned] {
					t.Errorf("%s, tuned %v, restart %v: asked %d times, %+v", why, tuned, restart, rec.asked.Load(), st)
				}
				f.watched(t, today.Date)
				rec.fail = unavailable
				if st := f.minute(t, 1440); st.InUse == tuned || strings.Contains(st.Message, "(0.3 h of outage while this evidence was not collected)") != tuned ||
					dayOf(st, today.Date).OutageSeconds != 1200 {
					t.Errorf("%s, tuned %v, restart %v, the next day: %+v", why, tuned, restart, st)
				}
			}
		}
	}
}

// Codex's probe: fifteen looks at an outage with an invalid query, and the operator was restarted right before the first of them. The
// process before had looked a minute earlier, so the outage is as long as without the restart: 900 seconds, which is too much for its
// day to be evidence. So it is wherever the restart falls, and with forecasting switched off.
func TestARestartHidesNoMinuteOfAnOutage(t *testing.T) {
	for why, leave := range withoutForecast {
		for _, restart := range []int{0, 1442, 1450, 1457} {
			f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			serve := serveReplicaSetPods(t, f)
			setReplicas(t, f.r, f.req, 7)
			f.minute(t, 0)
			f.minute(t, 1)
			good := f.pa(t).Spec
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leave(&a.Spec) })
			f.minute(t, 2)
			for m := 1440; m <= 1458; m++ {
				if m == restart {
					f.restart()
				}
				if out := m >= 1442 && m <= 1456; out {
					serve(lostPods(2)...)
					setReadyPods(t, f.r, f.req, 5)
				} else {
					serve()
					setReadyPods(t, f.r, f.req, 7)
				}
				f.minute(t, m)
			}
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
			f.minute(t, 2640)
			st, d := f.minute(t, 2641), lastDecision(t, f.path)
			if day := dayOf(st, "2026-11-07"); day.OutageSeconds != 900 || day.HistorySeconds != 86340 || st.InUse || st.Reason != "EvidenceCollecting" || d.DesiredReplicas != 5 {
				t.Errorf("%s, a restart before minute %d: %d are asked for, %+v", why, restart, d.DesiredReplicas, st)
			}
		}
	}
}

// Codex's probe: the query was invalid all day, until a minute before midnight, and the recording shows that the forecast lost on that
// day. With six minutes of outage in it, and the operator restarted with the correction, the day counted as watched, no replay
// touched it, and the loss was gone. Whatever happened, two days later it is still there, also when the store lacks more than a tenth of
// that day. When the forecast paid on it, it is used on the next one, for the day is replayed up to the first decision with the right query.
func TestNothingHidesARecordedLoss(t *testing.T) {
	for why, leave := range withoutForecast {
		for _, tc := range []struct {
			lost bool
			gap  int // the first minutes of the day are not in the store
		}{{true, 0}, {true, 200}, {false, 0}} {
			for _, outage := range []bool{false, true} {
				for _, restart := range []bool{false, true} {
					for _, corrected := range []int{2158, 2160} { // minutes from noon of 2026-11-06: 23:58 and midnight
						lost := tc.lost
						name := fmt.Sprintf("%s until minute %d, %+v, an outage %v, a restart %v", why, corrected, tc, outage, restart)
						f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
							fewDays(a)
							a.Spec.Behavior.CentralForecast.ShortageCost = 20
						})
						rec.edit = func(_ v2Request, h *centralHistory) {
							for i := range h.RPS {
								if at := time.Unix(h.Start+int64(i)*h.Interval, 0).UTC(); lost && utcDate(at) == "2026-11-07" {
									if h.RPS[i], h.Base[i] = f64(50), f64(80); 60*at.Hour()+at.Minute() < tc.gap {
										h.RPS[i], h.Base[i] = nil, nil
									}
								}
							}
						}
						serve := serveReplicaSetPods(t, f)
						setReplicas(t, f.r, f.req, 7)
						f.minute(t, 0)
						if st := f.minute(t, 1); !st.InUse {
							t.Fatalf("setup: %+v", st)
						}
						good := f.pa(t).Spec
						f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leave(&a.Spec) })
						for m := corrected - 7; m < corrected; m++ {
							if m == corrected-6 && outage {
								serve(lostPods(2)...)
								setReadyPods(t, f.r, f.req, 5)
							}
							f.minute(t, m)
						}
						serve()
						setReadyPods(t, f.r, f.req, 7)
						f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
						if restart {
							f.restart()
						}
						for m := corrected; m <= 2165; m++ { // five minutes after midnight the recording is asked for
							f.minute(t, m)
						}
						st, watched := f.minute(t, 2166), map[int]int64{2158: 60}[corrected] // between two decisions
						if day := dayOf(st, "2026-11-07"); st.InUse == lost || day.OutageSeconds != map[bool]int64{true: 360}[outage] ||
							day.ObservedSeconds != watched || day.HistorySeconds < 86160-60*int64(tc.gap) || day.HistorySeconds > 86340-60*int64(tc.gap) {
							t.Errorf("%s, the day after: %s, %+v", name, st.Reason, day)
						}
						f.watched(t, "2026-11-08")
						f.minute(t, 3600)
						st = f.minute(t, 3601)
						if d := lastDecision(t, f.path); st.InUse == lost || lost && (st.Reason != "NoNetBenefit" || d.DesiredReplicas != 5) || !lost && d.DesiredReplicas != 7 {
							t.Errorf("%s, two days after: %d are asked for, %+v", name, d.DesiredReplicas, st)
						}
					}
				}
			}
		}
	}
}

// Codex's probe: an autoscaler with evidence that allows the forecast is deleted and created again under its name, and no reconcile has
// seen it gone. The other object has an empty status and evidence of its own: none, also of the outage before. It is the same for a
// process that had not known the first one.
func TestAnotherAutoscalerOfThatNameHasEvidenceOfItsOwn(t *testing.T) {
	for _, restart := range []bool{false, true} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		serve := serveReplicaSetPods(t, f)
		setReplicas(t, f.r, f.req, 7)
		f.minute(t, 0)
		serve(lostPods(2)...)
		setReadyPods(t, f.r, f.req, 5)
		f.minute(t, 1)
		serve()
		setReadyPods(t, f.r, f.req, 7)
		if st := f.minute(t, 2); !st.InUse || dayOf(st, "2026-11-06").OutageSeconds != 60 {
			t.Fatalf("setup: %+v", st)
		}
		old := f.pa(t)
		if err := f.r.Delete(context.Background(), old.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		again := &autoscalerv1alpha1.PredictiveAutoscaler{ObjectMeta: metav1.ObjectMeta{Name: old.Name, Namespace: old.Namespace, UID: "another", Generation: 1}, Spec: old.Spec}
		if err := f.r.Create(context.Background(), again); err != nil {
			t.Fatal(err)
		}
		if restart {
			f.restart()
		}
		rec.fail = unavailable
		f.minute(t, 3)
		st, d := f.minute(t, 4), lastDecision(t, f.path)
		if st.InUse || st.Reason != "EvidenceCollecting" || st.History != nil || len(st.Days) != 1 || st.Days[0].ObservedSeconds != 60 || st.Days[0].OutageSeconds != 0 ||
			!st.ObservedFrom.Time.Equal(v2Origin.Add(190*time.Second)) || d.DesiredReplicas != 5 {
			t.Errorf("a restart %v: %d are asked for, %+v", restart, d.DesiredReplicas, st)
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas++ })
		f.minute(t, 5)
		e := f.evidence(t) // it knows whose it is after a change of the settings, too
		if f.minute(t, 6); e.uid != "another" || f.evidence(t) != e || e.entry("2026-11-06").measured != 60 {
			t.Errorf("a restart %v: the evidence of %q goes on as %+v", restart, e.uid, f.evidence(t))
		}
	}
}

// So it is for a whole day and longer. The recording has it, and it is replayed: with an outage it is no evidence, and nobody can say
// whether the forecast lost on it. When the forecast went off a few minutes after midnight, the operator has watched a part of that day.
// Then it is not replayed, and nobody knows what the forecast did on the rest of it, with an outage or without. On the next day the
// forecast stays out each time, though the evidence is about the same as before, and on the day after that the others decide.
func TestADayWithoutTheForecastIsUnknownUntilItIsReplayed(t *testing.T) {
	for why, leave := range withoutForecast {
		for _, outage := range []bool{false, true} {
			for _, watched := range []bool{false, true} {
				f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
				serve := serveReplicaSetPods(t, f)
				setReplicas(t, f.r, f.req, 7)
				f.minute(t, 0)
				basis, good := f.minute(t, 1).Basis, f.pa(t).Spec
				if watched { // midnight and the three minutes after it, and in these the forecast paid
					for m := 720; m <= 723; m++ {
						f.minute(t, m)
					}
					f.evidence(t).entry("2026-11-07").saved = 100
				}
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leave(&a.Spec) })
				if outage {
					serve(lostPods(2)...)
					setReadyPods(t, f.r, f.req, 5)
				}
				for m := 1440; m <= 1470; m++ {
					f.minute(t, m)
				}
				serve()
				setReadyPods(t, f.r, f.req, 7)
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
				f.minute(t, 2640)
				for _, m := range []int{2641, 2879} { // from eight o'clock on, to the last minute before noon
					st := f.minute(t, m)
					if day := dayOf(st, "2026-11-07"); st.Basis != basis || st.InUse != (!outage && !watched) || (st.Reason == "EvidenceCollecting") == st.InUse ||
						day.OutageSeconds != map[bool]int64{true: 1800}[outage] || (day.HistorySeconds == 86340) == watched {
						t.Errorf("%s, an outage %v, a part of the day watched %v, minute %d: %+v", why, outage, watched, m, st)
					}
				}
				f.watched(t, "2026-11-08")
				if st := f.minute(t, 3600); !st.InUse {
					t.Errorf("%s, an outage %v, a part of the day watched %v, a day later: %+v", why, outage, watched, st)
				}
			}
		}
	}
}

// The operator missed yesterday whole: it was away, or the query was invalid or forecasting switched off all day. The days before it pay,
// and the recording knows whether the forecast lost on it. But it is asked for only after a decision. So the forecast waits: for one
// decision, and longer when the service fails. When more than a tenth of that day was not recorded either, nobody will ever know, and
// the forecast stays out today. Another price is no reason to doubt what is known.
func TestTheForecastWaitsUntilYesterdayIsKnown(t *testing.T) {
	ways := map[string]func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){"the operator is away": nil}
	maps.Copy(ways, withoutForecast)
	for why, leave := range ways {
		for name, tc := range map[string]struct {
			rps, base *float64 // the recorded demand of that day, and the forecast for it
			from      int      // the first minute of it that was recorded
			reason    string
			pods      int32
		}{
			"it lost":                         {f64(50), f64(80), 0, "NoNetBenefit", 5},
			"it cost nothing":                 {f64(50), f64(50), 0, "NetBenefit", 7},
			"a tenth of it is not recorded":   {f64(50), f64(50), 143, "NetBenefit", 7}, // and the minute before midnight, which never counts
			"a minute more is not recorded":   {f64(50), f64(50), 144, "EvidenceCollecting", 5},
			"nothing of it has been recorded": {f64(50), f64(50), 1440, "EvidenceCollecting", 5},
		} {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			rec.edit = func(_ v2Request, h *centralHistory) {
				for i := range h.RPS {
					if at := time.Unix(h.Start+int64(i)*h.Interval, 0).UTC(); utcDate(at) == "2026-11-07" {
						if h.RPS[i], h.Base[i] = tc.rps, tc.base; at.Hour()*60+at.Minute() <= tc.from && tc.from > 0 { // a rate is that of the minute before it
							h.RPS[i], h.Base[i] = nil, nil
						}
					}
				}
			}
			f.minute(t, 0)
			good := f.pa(t).Spec
			if st := f.minute(t, 1); !st.InUse {
				t.Fatalf("setup: %+v", st)
			}
			if leave != nil {
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leave(&a.Spec) })
				for _, m := range []int{2, 1440, 2879} {
					f.minute(t, m)
				}
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
			}
			if tc.pods == 5 {
				f.restart() // another process waits, too
			}
			rec.fail = unavailable
			for _, on := range []struct {
				minute  int
				message string
			}{{2880, ""}, {2881, "; no replay of the recorded demand: DataUnavailable; the next try is after 12:10 UTC"},
				{2890, "; no replay of the recorded demand: DataUnavailable; the next try is after 12:10 UTC"}} {
				st, d := f.minute(t, on.minute), lastDecision(t, f.path)
				if st.InUse || st.Reason != "EvidenceCollecting" || !strings.HasPrefix(st.Message, "4 measured days of the last 7") || d.DesiredReplicas != 5 ||
					!strings.HasSuffix(st.Message, "so it stays out until that is known, at most today; measured: 2026-11-07 0 % (24.0 h missing)"+on.message) {
					t.Errorf("%s, %s, minute %d: %d are asked for, %s (%s)", why, name, on.minute, d.DesiredReplicas, st.Reason, st.Message)
				}
				if on.minute == 2881 {
					rec.fail = nil
				}
			}
			for m := 2891; m <= 2893; m++ {
				if st, d := f.minute(t, m), lastDecision(t, f.path); st.Reason != tc.reason || st.InUse != (tc.pods == 7) || d.DesiredReplicas != tc.pods {
					t.Errorf("%s, %s, minute %d: asked %d times, %d are asked for, %s (%s)", why, name, m, rec.asked.Load(), d.DesiredReplicas, st.Reason, st.Message)
				}
				rec.fail = unavailable
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = 100 })
			}
		}
	}
	// The operator went away at noon, on the day on which the autoscaler was created. When it had made one decision, the morning is
	// replayed and the rest is to come. When it had made two, it has watched a part of that day, and no replay adds to it.
	for _, last := range []int{0, 1} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		for m := 0; m <= last; m++ {
			f.minute(t, m)
		}
		if st := f.minute(t, 1440); st.InUse || st.Reason != "EvidenceCollecting" || rec.asked.Load() != 2 {
			t.Errorf("away since minute %d: asked %d times, %+v", last, rec.asked.Load(), st)
		}
		for _, m := range []int{1441, 2159} { // to the end of the day
			if st := f.minute(t, m); st.InUse != (last == 0) || dayOf(st, "2026-11-06").HistorySeconds != []int64{86340, 43080}[last] ||
				last == 1 && !strings.HasSuffix(st.Message, "so it stays out until that is known, at most today; measured: 2026-11-06 49 % (12.0 h missing)") {
				t.Errorf("away since minute %d, minute %d: %+v", last, m, st)
			}
		}
		f.watched(t, "2026-11-07")
		if st := f.minute(t, 2160); !st.InUse {
			t.Errorf("away since minute %d, the day after: %+v", last, st)
		}
	}
	// It is back at midnight. Until five past, when the recording is asked for again, the last replay is all that is known: the morning.
	for _, leave := range ways {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		f.minute(t, 0)
		if good := f.pa(t).Spec; leave != nil {
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leave(&a.Spec) })
			f.minute(t, 1)
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
		}
		for m := 720; m <= 726; m++ {
			if st := f.minute(t, m); st.InUse != (m == 726) || rec.asked.Load() != map[bool]int32{false: 1, true: 2}[m >= 725] {
				t.Errorf("%d minutes after midnight: asked %d times, %+v", m-720, rec.asked.Load(), st)
			}
		}
	}
	// No replay is to come: this query gives another answer for a past time. The operator has only what it saw.
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Metrics.Requests.Source = ownQuery("sum(rate(requests_total[2m] offset 1m))")
	})
	f.minute(t, 0)
	f.evidence(t).days = goodDays(f.now, 600, 60000)
	f.minute(t, 1)
	for _, m := range []int{2880, 2881, 3599} {
		if st := f.minute(t, m); st.InUse || st.Reason != "EvidenceCollecting" || rec.asked.Load() != 0 {
			t.Errorf("without a replay, minute %d: asked %d times, %+v", m, rec.asked.Load(), st)
		}
	}
	f.watched(t, "2026-11-08")
	if st := f.minute(t, 3600); !st.InUse || lastDecision(t, f.path).DesiredReplicas != 7 {
		t.Errorf("without a replay, the day after: %+v", st)
	}
}

// Another Deployment has no lead yet. Until it has one the evidence is still what its basis says, the former one's: whoever goes back
// has lost nothing. It decides nothing, and it goes with the first lead. The new recording is asked for at once then, although
// the former report is of today.
func TestTheFormerEvidenceStaysUntilThereIsALead(t *testing.T) {
	for _, back := range []bool{false, true} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		own := f.pa(t).Spec.TargetDeployment.Name
		other := targetOf(t, f).DeepCopy()
		other.ObjectMeta = metav1.ObjectMeta{Name: own + "-other", Namespace: other.Namespace, UID: "other"}
		if err := f.r.Create(context.Background(), other); err != nil {
			t.Fatal(err)
		}
		f.minute(t, 0)
		former := f.minute(t, 1)
		if !former.InUse || former.History == nil {
			t.Fatalf("setup: %+v", former)
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.TargetDeployment.Name, a.Spec.Behavior.Startup = other.Name, nil
		})
		if st := f.minute(t, 2); st.InUse || st.Reason != "NotEvaluated" || st.Basis != former.Basis || !reflect.DeepEqual(st.History, former.History) ||
			lastDecision(t, f.path).DesiredReplicas != 5 || rec.asked.Load() != 1 {
			t.Fatalf("without a lead: %+v", st)
		}
		if back {
			f.point(t, own, nil)
			if st := f.minute(t, 3); !st.InUse || st.Basis != former.Basis || rec.asked.Load() != 1 {
				t.Errorf("back again: asked %d times, %+v", rec.asked.Load(), st)
			}
			continue
		}
		f.point(t, other.Name, nil)
		if st := f.minute(t, 3); st.InUse || st.Basis == former.Basis || st.History != nil || len(st.Days) != 0 || rec.asked.Load() != 2 {
			t.Errorf("with the first lead: asked %d times, %+v", rec.asked.Load(), st)
		}
		if st := f.minute(t, 4); !st.InUse || st.History == nil {
			t.Errorf("one decision later: %+v", st)
		}
	}
}

// The API server refuses every write, so the reconcile ends early each time. What the evidence saw meanwhile, here an outage, is
// published all the same: another process would replay the day otherwise. And the recorded demand is asked for, as the first message
// says.
func TestTheEvidenceIsPublishedWhileTheWriteFails(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	serve := serveReplicaSetPods(t, f)
	setReplicas(t, f.r, f.req, 7)
	serve(lostPods(2)...)
	setReadyPods(t, f.r, f.req, 5)
	vmServer(t, rateBody(t, "6000"), 200) // needs ten
	failingScaleWrites(f.r, -1)
	for m := 0; m <= 20; m++ {
		st, d := f.decide(t, m)
		if d.Action != "scale_error" || f.cond(t, "Ready").Reason != "ScalingError" || st == nil || st.Basis != f.evidence(t).basis || rec.asked.Load() != 1 {
			t.Fatalf("minute %d: %s, asked %d, %+v", m, d.Action, rec.asked.Load(), st)
		}
		if m == 0 {
			if st.Reason != "EvidenceCollecting" || !strings.HasSuffix(st.Message, "the recorded demand is replayed with the next forecast") {
				t.Fatalf("the first decision: %+v", st)
			}
			continue
		}
		if today := st.Days[len(st.Days)-1]; st.Reason != "NetBenefit" || st.History == nil || len(st.Days) != 8 || today.Date != "2026-11-06" ||
			today.ObservedSeconds != int64(60*m) || today.OutageSeconds != int64(60*m) {
			t.Fatalf("minute %d: %+v", m, st)
		}
	}
	serve() // the outage is over, and the demand too: the refused write is a scale-down now
	setReadyPods(t, f.r, f.req, 7)
	vmServer(t, rateBody(t, "600"), 200)
	refused := 0
	for m := 21; m <= 35; m++ {
		st, d := f.decide(t, m)
		if d.Action == "scale_error" {
			refused++
		}
		if today := st.Days[len(st.Days)-1]; !st.ObservedUntil.Time.Equal(f.now) || today.ObservedSeconds != int64(60*m) || today.OutageSeconds != 1200 {
			t.Fatalf("minute %d: %s, %+v", m, d.Action, st)
		}
	}
	if refused < 3 { // the windows, and then the cooldown after each: nobody knows whether it was applied
		t.Fatalf("setup: %d scale-downs were refused", refused)
	}
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast = nil })
	for m, action := 36, ""; action != "scale_error"; m++ { // switched off, nothing of it is published, whatever becomes of the write
		st, d := f.decide(t, m)
		if action = d.Action; st != nil || m > 45 {
			t.Fatalf("minute %d, switched off: %s, %+v", m, action, st)
		}
	}
}

// Codex's probe: an operator comes back a minute after midnight. The replay ends before midnight, so it fills yesterday and nothing
// of today. Then the clock is set back by five minutes, or by days. Yesterday is there whole and does not grow, also not for another
// process that knows only the status, and no date is listed twice.
func TestAReplayedDayDoesNotGrowWhenTheClockGoesBack(t *testing.T) {
	for _, back := range []int{5, 720, 2150} { // minutes: into yesterday, to its noon, and to the day before
		for _, restart := range []bool{false, true} {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil) // noon of 2026-11-06
			rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }
			f.decide(t, 0)
			f.decide(t, 1)
			f.r.central, f.r.scaleStates, rec.fail = nil, map[string]*scaleState{}, nil
			f.decide(t, 2161)
			yesterday := func(st *autoscalerv1alpha1.CentralForecastStatus) (day autoscalerv1alpha1.CentralForecastDay) {
				dates := map[string]bool{}
				for _, d := range st.Days {
					if dates[d.Date] {
						t.Fatalf("back by %d min, restart %v: %s is listed twice: %+v", back, restart, d.Date, st.Days)
					}
					if dates[d.Date] = true; d.Date == "2026-11-07" {
						day = d
					}
				}
				return day
			}
			var st *autoscalerv1alpha1.CentralForecastStatus
			for m := 2161 - back; m < 2161-back+4; m++ {
				if st, _ = f.decide(t, m); restart && m == 2161-back {
					f.r.central = nil
				}
				if d := yesterday(st); d.HistorySeconds != 86340 || d.MeasuredSeconds != 86340 || d.ObservedSeconds != 0 || d.OutageSeconds != 0 {
					t.Fatalf("back by %d min, restart %v, at %s: %+v", back, restart, f.now, st)
				}
			}
			if want := time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC); !st.ObservedUntil.Time.Equal(want) {
				t.Fatalf("back by %d min, restart %v: the days reach until %s, want %s", back, restart, st.ObservedUntil, want)
			}
			if back == 5 { // and the new day, of which nothing was accounted for yet, begins at midnight
				f.decide(t, 2160)
				f.decide(t, 2161)
				st, _ := f.decide(t, 2162)
				if n := len(st.Days); st.Days[n-1].Date != "2026-11-08" || st.Days[n-1].ObservedSeconds != 130 || yesterday(st).MeasuredSeconds != 86340 {
					t.Fatalf("restart %v, the new day: %+v", restart, st.Days)
				}
			}
		}
	}
}

// evidenceBasis is the identity that the evidence of a has: with the present rule's name, or (old) as it was before rules had one.
func evidenceBasis(a *autoscalerv1alpha1.PredictiveAutoscaler, old bool) string {
	id := map[string]interface{}{"schema": "central-forecast-evidence/v3", "policy_schema": v2PolicySchema,
		"target_uid": a.Status.MetricSource.TargetUID, "query_sha256": a.Status.MetricSource.SHA256,
		"settings_sha256": a.Status.Prediction.SettingsSHA256, "lead_basis": a.Status.Prediction.LeadBasis,
		"min": int64(a.Spec.MinReplicas), "max": int64(a.Spec.MaxReplicas), "capacity_rpm": v2FormatRPS(600), "headroom_percent": int64(10),
		"demand_memory_seconds": int64(0), "max_extra_replicas": int64(2), "max_extra_percent": int64(50)}
	if old {
		id["schema"] = "central-forecast-evidence/v2"
		delete(id, "policy_schema")
	}
	return v2Hash(id)
}

// The operator is upgraded, and its scale-down rule is another one. What the forecast cost under the old rule says nothing: the days
// that paid go, also those that were watched. They are replayed under the new rule, and the one with an outage is no evidence now.
func TestEvidenceOfTheOldRuleStartsAgain(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	f.decide(t, 0)
	f.evidence(t).days = goodDays(f.now, 600, 60000)
	f.evidence(t).days[0].outage = 900
	if st, _ := f.decide(t, 1); st.Reason != "NetBenefit" || !st.InUse {
		t.Fatalf("setup: %+v", st)
	}
	a := f.pa(t)
	if a.Status.CentralForecast.Basis != evidenceBasis(a, false) {
		t.Fatal("the basis is not the rule and every input of it")
	}
	a.Status.CentralForecast.Basis = evidenceBasis(a, true)
	if err := f.r.Status().Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
	scaleTo(t, f, 5)
	st, d := f.decide(t, 2)
	if want := (autoscalerv1alpha1.CentralForecastDay{Date: "2026-11-03", OutageSeconds: 900}); st.Reason != "EvidenceCollecting" || st.InUse ||
		d.DesiredReplicas != 5 || st.Basis == a.Status.CentralForecast.Basis || st.History != nil || len(st.Days) != 1 || st.Days[0] != want {
		t.Fatalf("the first decision after the upgrade: %d are asked for, %+v", d.DesiredReplicas, st)
	}
	st, _ = f.decide(t, 3)
	if rec.asked.Load() != 2 || st.Reason != "NetBenefit" || len(st.Days) != 8 || !strings.HasPrefix(st.Message, "6 measured days") {
		t.Fatalf("asked %d, %+v", rec.asked.Load(), st)
	}
	for i, d := range st.Days[:7] {
		if d.HistorySeconds != 86340 || d.ShortageSavedSeconds == 600 || d.ObservedSeconds != 0 || (d.OutageSeconds == 900) != (d.Date == "2026-11-03") {
			t.Errorf("day %d: %+v", i, d)
		}
	}
}

func TestPostV2ReadsAtMostTheLimit(t *testing.T) {
	const limit = 1000
	status, size := 200, limit
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, strings.Repeat("x", size))
	}))
	defer srv.Close()
	t.Setenv("ML_API_URL", srv.URL)
	r := &PredictiveAutoscalerReconciler{}
	post := func() ([]byte, error) { return r.postV2(context.Background(), "/v2/history", []byte("{}"), limit) }
	if raw, err := post(); err != nil || len(raw) != limit {
		t.Fatalf("an answer of the limit: %d bytes, %v", len(raw), err)
	}
	var refused *forecastRefusedError
	var server *forecastServerError
	size = limit + 1
	if _, err := post(); !errors.Is(err, errV2Refused) {
		t.Errorf("one byte more: %v", err)
	}
	if status = 404; !errors.As(func() error { _, err := post(); return err }(), &refused) || refused.status != 404 {
		t.Errorf("404: %+v", refused)
	}
	if status = 500; !errors.As(func() error { _, err := post(); return err }(), &server) || server.status != 500 {
		t.Errorf("500: %+v", server)
	}
}

// The published report is a copy: a status update decodes the API server's answer into the object it was given.
func TestThePublishedReportIsACopy(t *testing.T) {
	e := &centralEvidence{report: &autoscalerv1alpha1.CentralForecastHistory{Summary: "a", Days: []autoscalerv1alpha1.CentralForecastHistoryDay{{Date: "2026-12-05"}}}}
	st := e.status(false, "", "")
	st.History.Summary, st.History.Days[0].Date = "b", "c"
	if e.report.Summary != "a" || e.report.Days[0].Date != "2026-12-05" {
		t.Fatalf("%+v", e.report)
	}
}
