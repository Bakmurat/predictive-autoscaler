package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
		h.Schema, h.ModelRecipe, h.AutoscalerUID, h.Generation, h.TargetUID = centralHistorySchema, "seasonal-naive/daily@1", // v2Wire's
			q.AutoscalerUID, q.AutoscalerGeneration, q.TargetUID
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
	if len(st.Days) != 8 || st.Days[7].Date != "2026-11-06" || st.Days[7].MeasuredSeconds != 43080 {
		t.Fatalf("days: %+v", st.Days)
	}
	for _, d := range st.Days {
		if d.HistorySeconds != d.MeasuredSeconds || d.ShortageSavedSeconds <= 0 || d.ReplicaSeconds < d.MeasuredSeconds {
			t.Fatalf("a replayed day: %+v", d)
		}
	}
	h := st.History
	if h == nil || h.ShortageCost != 120 || h.StartupDelaySeconds != 120 || h.From.Time.UTC().Format(time.RFC3339) != "2026-10-23T11:59:00Z" ||
		h.To.Time.UTC().Format(time.RFC3339) != "2026-11-06T11:58:00Z" || len(h.Days) != 14 ||
		!strings.HasPrefix(h.Summary, "9 judged days up to 2026-11-05: the forecast would have been allowed on 9;") {
		t.Fatalf("report: %+v", h)
	}
	st, _ = f.decide(t, 2) // the operator goes on where the recording ended: the gap to it is not compared
	if d := st.Days[7]; d.MeasuredSeconds != 43140 || d.HistorySeconds != 43080 {
		t.Fatalf("today goes on live: %+v", d)
	}
	// A restart continues from the published days and report, and has nothing to ask.
	f.r.central, f.r.scaleStates = nil, map[string]*scaleState{}
	if again, _ := f.decide(t, 3); !again.InUse || !reflect.DeepEqual(again.Days, st.Days) || !reflect.DeepEqual(again.History, st.History) || rec.asked.Load() != 1 {
		t.Fatalf("after a restart: asked %d, %+v", rec.asked.Load(), again)
	}
	// The operator was away for most of a day: that day comes from the recording too.
	if st, _ = f.decide(t, 1440); !st.InUse || !strings.HasPrefix(st.Message, "6 measured days of the last 7") || rec.asked.Load() != 2 {
		t.Fatalf("after a day's absence: asked %d, %+v", rec.asked.Load(), st)
	}
	if st, _ = f.decide(t, 1441); !strings.HasPrefix(st.Message, "7 measured days") || len(st.Days) != 8 || st.Days[6].Date != "2026-11-06" || st.Days[6].HistorySeconds != 86400 {
		t.Fatalf("the missed day is replayed: %+v", st)
	}
}

// Whatever goes wrong with the request, the live evidence goes on as if nobody had asked, the message says why in the
// operator's own words, and the service is asked again after ten minutes and not before.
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
				noted := strings.HasSuffix(st.Message, "; no replay of the recorded demand: "+tc.why)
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
				f.decide(t, m)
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

// A request that found the wait allowance used up was not sent: the next decision tries again.
func TestAHistoryRequestThatWasNotSentIsTriedAgainAtOnce(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil)
	clock := &fakeClock{t: time.Unix(1_800_000_000, 0)}
	f.r.forecastWait = waitAllowance{policy: &waitPolicy{Request: 5 * time.Second, Fleet: time.Hour, Key: time.Hour, Minimum: 3 * time.Second},
		now: func() time.Time { clock.t = clock.t.Add(3 * time.Second); return clock.t }} // the forecast takes three of the five seconds
	f.decide(t, 0)
	f.r.forecastWait = waitAllowance{}
	st, d := f.decide(t, 1)
	if rec.asked.Load() != 1 || d.V2.Request != "answered" || !strings.Contains(st.Message, "the time a decision may wait for the forecasting service was used up") {
		t.Fatalf("asked %d, %+v", rec.asked.Load(), st)
	}
	if st, _ = f.decide(t, 2); st.Reason != "NetBenefit" {
		t.Fatalf("%+v", st)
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
		len(st.Days) != 3 || st.Days[0].Date != "2026-11-04" || st.Days[1].HistorySeconds != 86400 {
		t.Fatalf("%+v, applied %d", st, d.AppliedReplicas)
	}
	if want := "too little recorded traffic: 2 complete UTC days with data in the last 14 days, and a day is judged from 5 on: one to look back on, 3 as evidence and the day itself"; st.History.Summary != want {
		t.Fatalf("%s\nwant %s", st.History.Summary, want)
	}
}

// With complete evidence the history is asked for again on the first decision of a UTC day and for another price. It fills
// the days before the operator ran; the days it measured itself are never touched.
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
	if !untouched(live) || st.Days[3].HistorySeconds != 86400 {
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
	if f.decide(t, 719); rec.asked.Load() != 3 {
		t.Fatal("one minute before midnight")
	}
	f.decide(t, 721)
	if st, _ = f.decide(t, 722); rec.asked.Load() != 4 || utcDate(st.History.To.Time) != "2026-11-06" || len(st.Days) != 8 || !untouched(st.Days[3:6]) ||
		st.Days[6].HistorySeconds != 86340 {
		t.Fatalf("after midnight: asked %d: %+v", rec.asked.Load(), st)
	}
	f.decide(t, 731) // the first answer ended before midnight
	if st, _ = f.decide(t, 1441); rec.asked.Load() != 5 || utcDate(st.History.To.Time) != "2026-11-07" {
		t.Fatalf("once more, then not again that day: asked %d: %+v", rec.asked.Load(), st.History.To)
	}
}

// A new basis starts the evidence again and may be replayed again, but it asks no more often than the old one did.
func TestANewBasisAsksNoMoreOften(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil)
	f.decide(t, 0)
	for m := 1; m < 10; m++ {
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas++ })
		if st, _ := f.decide(t, m); rec.asked.Load() != 1 || st.Reason != "EvidenceCollecting" || st.History != nil {
			t.Fatalf("minute %d: asked %d, %+v", m, rec.asked.Load(), st)
		}
	}
	f.decide(t, 10)
	if st, _ := f.decide(t, 11); rec.asked.Load() != 2 || st.Reason != "NetBenefit" || st.History == nil {
		t.Fatalf("asked %d, %+v", rec.asked.Load(), st)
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
