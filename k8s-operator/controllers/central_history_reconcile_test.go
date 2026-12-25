package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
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
	// A restart continues from the published days and report, and has nothing to ask. The minute over it is observed, not compared.
	f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
	st.Days[7].ObservedSeconds = 180
	if again, _ := f.decide(t, 3); !again.InUse || !reflect.DeepEqual(again.Days, st.Days) || !reflect.DeepEqual(again.History, st.History) || rec.asked.Load() != 1 {
		t.Fatalf("after a restart: asked %d, %+v", rec.asked.Load(), again)
	}
	// The operator was away for two days. The day it missed whole comes from the recording too, and so does today up to now. The
	// day it left on keeps what it saw: half of it is missing, and it does not count.
	live := st.Days[7]
	if st, _ = f.decide(t, 2880); !st.InUse || !strings.HasPrefix(st.Message, "5 measured days of the last 7") || rec.asked.Load() != 2 {
		t.Fatalf("after two days' absence: asked %d, %+v", rec.asked.Load(), st)
	}
	if st, _ = f.decide(t, 2881); !strings.HasPrefix(st.Message, "6 measured days") || len(st.Days) != 8 || st.Days[5] != live ||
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
// a profit, but its recorded rate is what five pods could serve. It changes nothing when the operator is restarted again and again
// in the outage, or when its clock is far ahead for two minutes after it.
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
			want := autoscalerv1alpha1.CentralForecastDay{Date: "2026-11-06", ObservedSeconds: int64(60 * m), OutageSeconds: int64(60 * m)}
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
			(replayed["2026-11-06"] == 86340) != (tc.reason == "NetBenefit") {
			t.Errorf("%+v: %d are asked for, %+v", tc, d.DesiredReplicas, st)
		}
		if excluded := strings.Contains(st.Message, "2026-11-06 0 % (0.3 h of outage before this evidence began)"); excluded != (tc.reason != "NetBenefit") {
			t.Errorf("%+v: %q", tc, st.Message)
		}
	}
}

// An outage belongs to a workload. When the autoscaler gets another Deployment and with it another query, what the first one went
// through is not held against the second, and its day is replayed. The recording of the same query has the outage in it, whatever
// Deployment is behind it now, and so has another query of the same Deployment.
func TestAnOutageStaysWithItsWorkload(t *testing.T) {
	const query = "sum(rate(requests_total[2m]))"
	own := &autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: query}
	for name, tc := range map[string]struct {
		before, after *autoscalerv1alpha1.MetricSource // nil: the preset, which names the Deployment
		retarget      bool
		kept          bool
	}{
		"another Deployment":                       {nil, nil, true, false},
		"another Deployment behind the same query": {own, own, true, true},
		"another query of the same Deployment":     {nil, own, false, true},
	} {
		for _, first := range []bool{true, false} { // before the first lead, and after it
			for _, restart := range []bool{false, true} {
				f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
					a.Spec.Metrics.Requests.Source = tc.before
					if first {
						a.Spec.Behavior.Startup = nil
					}
				})
				rec.fail = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }
				serve := serveReplicaSetPods(t, f)
				setReplicas(t, f.r, f.req, 7)
				dep := targetOf(t, f)
				other := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: dep.Name + "-other", Namespace: dep.Namespace, UID: "other"}, Spec: *dep.Spec.DeepCopy()}
				if err := f.r.Create(context.Background(), other); err != nil {
					t.Fatal(err)
				}
				serve(lostPods(2)...)
				setReadyPods(t, f.r, f.req, 5)
				for m := 0; m <= 20; m++ {
					f.decide(t, m)
				}
				serve()
				setReadyPods(t, f.r, f.req, 7)
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
					a.Spec.Metrics.Requests.Source = tc.after
					a.Spec.Behavior.Startup = &autoscalerv1alpha1.StartupBehavior{FallbackDelaySeconds: int32Ptr(120)}
					if tc.retarget {
						a.Spec.TargetDeployment.Name = other.Name
					}
				})
				if restart {
					f.r.central, f.r.startupTrackers, f.r.scaleStates = nil, nil, map[string]*scaleState{}
				}
				rec.fail = nil
				f.decide(t, 30) // the pause after the failed request is over
				st, _ := f.decide(t, 31)
				today := st.Days[len(st.Days)-1]
				if want := map[bool]int64{true: 1200}[tc.kept]; today.Date != "2026-11-06" || today.OutageSeconds != want || (today.HistorySeconds == 0) != tc.kept ||
					st.Days[0].HistorySeconds != 86340 {
					t.Errorf("%s, before the first lead %v, restart %v: %+v", name, first, restart, today)
				}
			}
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
			if back == 5 { // and the new day begins with its first second
				f.decide(t, 2160)
				st, _ := f.decide(t, 2161)
				if n := len(st.Days); st.Days[n-1].Date != "2026-11-08" || st.Days[n-1].ObservedSeconds != 70 || yesterday(st).MeasuredSeconds != 86340 {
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
// that paid go, also those that were watched. They are replayed under the new rule, but for the one with an outage.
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
		if whole := d.HistorySeconds == 86340 && d.ShortageSavedSeconds != 600; d.ObservedSeconds != 0 || whole == (d.Date == "2026-11-03") {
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
