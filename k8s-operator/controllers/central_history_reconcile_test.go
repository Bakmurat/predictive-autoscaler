package controllers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Whole reconciles, with a stub of the forecasting service that answers for a recording. Minute 0 is noon of 2026-11-06, a Friday, and the clock of the
// operator is ten seconds ahead of the minute. Five pods are needed, and seven are asked for when the forecast is used.

const (
	shopMidnight = 720 // the first minute of 2026-11-07
	shopDay      = 1440

	replayIsDue = "; the recorded demand is replayed with the next forecast"
)

// askedFor is the number of pods that the last decision wants.
func (f *v2Fixture) askedFor(t *testing.T) int32 { return lastDecision(t, f.path).DesiredReplicas }

func (f *v2Fixture) shopLooks(t *testing.T, minutes ...int) {
	t.Helper()
	for _, m := range minutes {
		f.minute(t, m)
	}
}

// shopWants is a look that must publish this reason. Only with NetBenefit the forecast is in use.
func (f *v2Fixture) shopWants(t *testing.T, when string, minute int, reason string) *autoscalerv1alpha1.CentralForecastStatus {
	t.Helper()
	st, pods := f.minute(t, minute), f.askedFor(t)
	if use := reason == "NetBenefit"; st.Reason != reason || st.InUse != use || (pods == 7) != use {
		t.Errorf("%s, minute %d: %d are asked for, %s (%s), want %s", when, minute, pods, st.Reason, st.Message, reason)
	}
	return st
}

func (f *v2Fixture) shopPrice(t *testing.T, cost int32) {
	t.Helper()
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast.ShortageCost = cost })
}

// shopRecorded changes what is recorded on a UTC date: the rate (requests per second) and the forecast of every minute. nil: there is none.
func shopRecorded(h *centralHistory, date string, of func(minute int, rps, base *float64) (*float64, *float64)) {
	for i := range h.RPS {
		if at := time.Unix(h.Start+int64(i)*h.Interval, 0).UTC(); utcDate(at) == date {
			h.RPS[i], h.Base[i] = of(at.Hour()*60+at.Minute(), h.RPS[i], h.Base[i])
		}
	}
}

// replayForgotten ends the message after a replay was forgotten because the clock went back.
func replayForgotten(end string) string {
	return "; the last replay (up to " + end + " UTC) is forgotten because the operator's clock went back, and the recorded demand is asked for again with the next forecast"
}

// clockJumped begins the message while the forecast is out for a jump of the clock.
func clockJumped(at string) string {
	return "the operator's clock jumped by more than 3 minutes, to " + at + " UTC: somebody has set it, its machine was asleep, or the operator is on another node now. So it does " +
		"not know what the forecast has cost today and yesterday, and the forecast stays out until it has watched a UTC day itself for at least 90 %, as a rule until the second " +
		"midnight after that"
}

// watchedDay is what the operator itself saw of a day of the shop on which nothing was lost.
func watchedDay(date string) []centralDay {
	return []centralDay{{date, centralRecord{measured: 86340, forecast: 86340, replicaTime: 5 * 86340}}}
}

// alwaysTooHigh is a day on which five pods were enough all the time, and the forecast asked for more.
func alwaysTooHigh(int, *float64, *float64) (rps, base *float64) { return f64(50), f64(80) }

// span is a time between two looks, in minutes. The first look at all stands for the 150 seconds before it: firstLook.
func span(from, until int) autoscalerv1alpha1.CentralForecastSpan {
	at := func(m int) metav1.Time { return metav1.NewTime(v2Origin.Add(time.Duration(10+60*m) * time.Second)) }
	return autoscalerv1alpha1.CentralForecastSpan{From: at(from), Until: at(until)}
}

func firstLook(until int) autoscalerv1alpha1.CentralForecastSpan {
	s := span(0, until)
	s.From = metav1.NewTime(s.From.Add(-centralMaxStep))
	return s
}

func sameSpans(got []autoscalerv1alpha1.CentralForecastSpan, want ...autoscalerv1alpha1.CentralForecastSpan) bool {
	return slices.EqualFunc(got, want, func(a, b autoscalerv1alpha1.CentralForecastSpan) bool {
		return a.From.Time.Equal(b.From.Time) && a.Until.Time.Equal(b.Until.Time)
	})
}

// A new autoscaler decides once without the forecast. That decision does not wait for the recording: it is written and published before the
// recording is asked for, and what the replay shows is published right after it. The next one uses the forecast, on the seven whole days that were
// recorded before this one. What the operator compares itself is listed apart. After a restart everything goes on from the status, and nothing has to
// be asked for.
func TestAFreshInstallUsesTheForecastFromTheRecordedDemand(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	rec.before = func() {
		if n, st := *targetOf(t, f).Spec.Replicas, f.pa(t).Status.CentralForecast; n != 5 || st == nil || st.Reason != "EvidenceCollecting" || st.History != nil {
			t.Errorf("asked before the decision was complete: %d replicas, status %+v", n, st)
		}
	}
	if st, d := f.decide(t, 0); st.InUse || st.History == nil || len(st.Days) != 7 || len(st.Live) != 0 || d.AppliedReplicas != 5 ||
		st.Message != "there is no evidence yet"+replayIsDue {
		t.Fatalf("the first decision is reactive: %+v, applied %d", st, d.AppliedReplicas)
	}
	st, d := f.decide(t, 1)
	if !st.InUse || st.Reason != "NetBenefit" || d.DesiredReplicas != 7 || d.ReactiveReplicas != 5 || d.AppliedReplicas != 7 {
		t.Fatalf("the second decision uses the forecast: %+v, desired %d", st, d.DesiredReplicas)
	}
	if len(st.Days) != 7 || st.Days[0].Date != "2026-10-30" || st.Days[6].Date != "2026-11-05" {
		t.Fatalf("not the week before today: %+v", st.Days)
	}
	for _, d := range st.Days {
		if d.MeasuredSeconds != 86340 || d.ForecastSeconds != 86340 || d.ShortageSavedSeconds <= 0 || d.ReplicaSeconds < 86340 {
			t.Fatalf("a replayed day: %+v", d)
		}
	}
	h := st.History
	if h == nil || h.ShortageCost != 120 || h.StartupDelaySeconds != 120 || h.From.Time.UTC().Format(time.RFC3339) != "2026-10-23T11:59:00Z" ||
		h.To.Time.UTC().Format(time.RFC3339) != "2026-11-06T11:58:00Z" || len(h.Days) != 14 ||
		!strings.HasPrefix(h.Summary, "9 judged days up to 2026-11-05: the forecast would have been allowed on 9;") {
		t.Fatalf("report: %+v", h)
	}
	if st = f.minute(t, 2); len(st.Live) != 1 || st.Live[0].Date != "2026-11-06" || st.Live[0].MeasuredSeconds != 120 {
		t.Fatalf("the operator's own comparison: %+v", st.Live)
	}
	f.restart()
	again := f.minute(t, 3) // nobody compared the minute over the restart
	if again.PublishedBy == st.PublishedBy || again.PublishedBy == "" {
		t.Fatalf("the status names no process, or the former one: %q, %q", st.PublishedBy, again.PublishedBy)
	}
	again.LastLook, again.PublishedBy = st.LastLook, st.PublishedBy
	if !reflect.DeepEqual(again, st) || rec.asked.Load() != 1 {
		t.Fatalf("after a restart: asked %d times, %+v, was %+v", rec.asked.Load(), again, st)
	}
	f.restart()
	setReplicas(t, f.r, f.req, 5)
	if _, d := f.decide(t, 4); d.Action != "scale_up" || d.AppliedReplicas != 7 {
		t.Fatalf("the first decision after another restart: %s, %d pods", d.Action, d.AppliedReplicas)
	}
}

// Five minutes after midnight the samples of yesterday have settled, and the replay for the new day is made. Until then the verdict of the day before
// holds. When the service cannot say what was recorded, it holds until one o'clock and no longer. The first replay that succeeds decides again:
// by what was recorded yesterday, and when more than a tenth of yesterday is missing, the forecast stays out.
func TestTheVerdictHoldsOverMidnightUntilTheReplay(t *testing.T) {
	const paid, none = "NetBenefit", "EvidenceCollecting"
	const expired = "the last replay of the recorded demand is of 2026-11-06 11:58 UTC, and its verdict held until 2026-11-07 01:00 UTC; the next one " +
		"comes with a forecast; no replay of the recorded demand: DataUnavailable; the next try is after 01:15 UTC"
	type look struct {
		minute int
		asked  int32
		reason string
	}
	for name, tc := range map[string]struct {
		base   *float64 // the forecast for yesterday, on which five pods were needed all day
		until  int      // the last minute of it that was not recorded
		reason string
	}{
		"the forecast lost":               {f64(80), 0, "NoNetBenefit"},
		"it cost nothing":                 {f64(50), 0, paid},
		"a tenth of it is not recorded":   {f64(50), 143, paid}, // the last minute before midnight never counts
		"a minute more is not recorded":   {f64(50), 144, none},
		"nothing of it has been recorded": {f64(50), 1439, none},
	} {
		for fails, looks := range map[bool][]look{
			false: {{1, 1, paid}, {719, 1, paid}, {720, 1, paid}, {724, 1, paid}, {725, 2, paid}, {726, 2, tc.reason}, {800, 2, tc.reason}},
			true: {{1, 1, paid}, {720, 1, paid}, {725, 2, paid}, {735, 3, paid}, {755, 4, paid}, {779, 4, paid}, {780, 4, none}, {794, 4, none},
				{795, 5, none}, {796, 5, tc.reason}},
		} {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			rec.edit = func(_ v2Request, h *centralHistory) {
				shopRecorded(h, "2026-11-06", func(minute int, _, _ *float64) (*float64, *float64) {
					if tc.until > 0 && minute <= tc.until {
						return nil, nil
					}
					return f64(50), tc.base
				})
			}
			f.minute(t, 0)
			for _, l := range looks {
				if rec.fail = nil; fails && l.minute < 795 {
					rec.fail = unavailable
				}
				st := f.shopWants(t, fmt.Sprintf("%s, the service fails %v", name, fails), l.minute, l.reason)
				if late := fails && l.minute >= 780 && l.minute <= 795; rec.asked.Load() != l.asked || (st.Message == expired) != late ||
					!late && strings.Contains(st.Message, "no replay") {
					t.Errorf("%s, the service fails %v, minute %d: asked %d times, %q", name, fails, l.minute, rec.asked.Load(), st.Message)
				}
			}
		}
	}
}

// Every replay here turns the verdict. The demand of yesterday is corrected at noon, and a new price asks for it: the forecast is out. The next day it is in
// again, and out on the one after. Every look is made by another process, or one of them is, and from some look on the service refuses, or never: each look
// publishes the same reason and wants the same number of pods as without a restart. What a replay shows is published before the next decision.
func TestNoRestartBringsBackAVerdictThatWasReplaced(t *testing.T) {
	calculates(t)
	const day, next = shopMidnight, shopMidnight + shopDay
	looks := []int{0, 1, 20, 21, 659, day, day + 5, day + 6, day + 60, next, next + 5, next + 6, next + 60}
	run := func(refuses int, restarts func(look int) bool) (said []string) {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		rec.edit = func(_ v2Request, h *centralHistory) {
			yesterday := time.Unix(h.Start+int64(len(h.RPS)-1)*h.Interval, 0).AddDate(0, 0, -1)
			if today := utcDate(f.now); today == "2026-11-06" && f.now.Sub(v2Origin) > 10*time.Minute || today == "2026-11-08" {
				shopRecorded(h, utcDate(yesterday), alwaysTooHigh)
			}
		}
		for i, m := range looks {
			if i == 2 {
				f.shopPrice(t, 121)
			}
			if i == refuses {
				rec.fail = unavailable
			}
			if restarts(i) {
				f.restart()
			}
			st := f.minute(t, m)
			said = append(said, fmt.Sprintf("minute %d: %s, %d pods, %v", m, st.Reason, f.askedFor(t), st.Days))
		}
		return said
	}
	same := func(how string, got, want []string) {
		t.Helper()
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s:\n%s\nwithout a restart\n%s", how, got[i], want[i])
			}
		}
	}
	never, always := func(int) bool { return false }, func(int) bool { return true }
	for refuses := 1; refuses <= len(looks); refuses++ {
		want := run(refuses, never)
		same(fmt.Sprintf("another process at every look, and the service refuses from look %d on", refuses), run(refuses, always), want)
		for i, reason := range []string{"EvidenceCollecting, 5", "NetBenefit, 7", "NetBenefit, 7", "NoNetBenefit, 5", "NoNetBenefit, 5", "NoNetBenefit, 5",
			"NoNetBenefit, 5", "NetBenefit, 7", "NetBenefit, 7", "NetBenefit, 7", "NetBenefit, 7", "NoNetBenefit, 5", "NoNetBenefit, 5"} {
			if refuses == len(looks) && !strings.Contains(want[i], ": "+reason+" pods") { // it never does
				t.Fatalf("setup: %s, want %s", want[i], reason)
			}
		}
		for restart, m := range looks {
			if refuses%4 == 1 {
				same(fmt.Sprintf("another process from minute %d on, and the service refuses from look %d on", m, refuses),
					run(refuses, func(look int) bool { return look == restart }), want)
			}
		}
	}
}

// While the recording is asked for, the status has neither days nor a report. So whatever happens to this process then, no other one goes on with a verdict
// that the answer replaces. Right after the answer the new days are there, or the old ones when there was none. As long as the API server refuses the
// status without them, nothing is asked for, and the last verdict holds until one in the morning, as it does when the service does not answer.
func TestTheDaysLeaveTheStatusWhileTheRecordingIsAskedFor(t *testing.T) {
	const due = shopMidnight + 5
	for _, answers := range []bool{true, false} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		f.minute(t, 0)
		old := f.shopWants(t, "setup", 1, "NetBenefit")
		setReplicas(t, f.r, f.req, 4)
		failingScaleWrites(f.r, 1) // the first decision below cannot be written
		refuse := true
		wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			if a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); ok && refuse && a.Status.CentralForecast.History == nil {
				return apierrors.NewConflict(schema.GroupResource{Resource: "predictiveautoscalers"}, a.Name, errors.New("refused"))
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		}})
		for i, action := range []string{"scale_error", "scale_up"} {
			f.at(10 + 60*(due+i))
			_, err := f.r.Reconcile(context.Background(), f.req)
			if d := lastDecision(t, f.path); d.Action != action || action == "scale_error" && !apierrors.IsConflict(err) {
				t.Fatalf("setup: %s, %v, want %s", d.Action, err, action)
			}
			if st := f.pa(t).Status.CentralForecast; rec.asked.Load() != 1 || !reflect.DeepEqual(st, old) {
				t.Fatalf("refused, %s: asked %d times, %+v", action, rec.asked.Load(), st)
			}
		}
		refuse = false
		rec.before = func() {
			if st := f.pa(t).Status.CentralForecast; !st.InUse || st.Reason != "NetBenefit" || len(st.Days) != 0 || st.History != nil || !st.LastLook.Time.Equal(f.now) {
				t.Errorf("while it is asked for: %+v", st)
			}
		}
		want := "2026-11-06"
		if !answers {
			rec.fail, want = unavailable, "2026-11-05"
		}
		if st := f.shopWants(t, "the decision before the answer", due+2, "NetBenefit"); rec.asked.Load() != 2 || len(st.Days) != 7 || st.Days[6].Date != want ||
			utcDate(st.History.To.Time) == "2026-11-07" != answers {
			t.Fatalf("an answer %v: asked %d times, %+v", answers, rec.asked.Load(), st)
		}
		if refuse = true; answers {
			for m, want := range []int32{5: 7, 59: 7, 60: 5, 70: 5} {
				if want == 0 {
					continue
				}
				if f.minute(t, shopMidnight+shopDay+m); f.askedFor(t) != want || rec.asked.Load() != 2 {
					t.Errorf("refused, %d minutes after the next midnight: asked %d times, and %d pods are asked for, want %d", m, rec.asked.Load(), f.askedFor(t), want)
				}
			}
		}
	}
}

// Somebody changes the autoscaler while the service answers, so the API server refuses the status with the new days. The next decision does not wait for the
// next minute then. It comes after five seconds at the latest (in a cluster at once, for the status that was published first is a change, too), goes by the
// new replay and publishes it. When the target could not be scaled either, the reconcile fails, and that decision comes with the next attempt to scale,
// after fifteen seconds. Another process that begins in between has no verdict until it has replayed the
// recording itself. When the service did not answer, there is no hurry: the next decision comes in its time, and the old days are back with it.
func TestAReplayThatWasNotPublishedIsPublishedSoon(t *testing.T) {
	const due = shopMidnight + 15
	for _, writes := range []bool{true, false} {
		for _, restart := range []bool{false, true} {
			name := fmt.Sprintf("the target can be scaled %v, a restart %v", writes, restart)
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			f.minute(t, 0)
			f.shopWants(t, name, 1, "NetBenefit")
			rec.edit = func(_ v2Request, h *centralHistory) { shopRecorded(h, "2026-11-06", alwaysTooHigh) }
			soon := staleDecisionRetry
			if !writes {
				setReplicas(t, f.r, f.req, 4)
				failingScaleWrites(f.r, -1)
				soon = failedWriteRetry
			}
			look := func(after time.Duration) (*autoscalerv1alpha1.CentralForecastStatus, time.Duration, error) {
				f.at(10 + 60*due + int(after/time.Second))
				res, err := f.r.Reconcile(context.Background(), f.req)
				return f.pa(t).Status.CentralForecast, res.RequeueAfter, err
			}
			rec.fail = unavailable
			rec.before = func() {
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
					a.Labels = map[string]string{"changed": f.now.String()}
				})
			}
			if st, wait, err := look(-10 * time.Minute); rec.asked.Load() != 2 || st.History != nil || err != nil || writes && wait <= soon {
				t.Fatalf("%s, no answer: asked %d times, the next look in %s, %v, %+v", name, rec.asked.Load(), wait, err, st)
			}
			if st := f.shopWants(t, name+", the decision after it", due-9, "NetBenefit"); rec.asked.Load() != 2 || len(st.Days) != 7 || st.History == nil {
				t.Fatalf("%s, the old days are not back: asked %d times, %+v", name, rec.asked.Load(), st)
			}
			rec.fail = nil
			st, wait, err := look(0)
			if rec.asked.Load() != 3 || len(st.Days) != 0 || st.History != nil || apierrors.IsConflict(err) == writes || writes && wait != soon {
				t.Fatalf("%s, not published: asked %d times, the next look in %s, %v, %+v", name, rec.asked.Load(), wait, err, st)
			}
			reason, asked := "NoNetBenefit", int32(3)
			if restart {
				f.restart()
				rec.fail, rec.before, reason, asked = unavailable, nil, "EvidenceCollecting", 4
			}
			st, wait, err = look(soon)
			if st.Reason != reason || st.InUse || f.askedFor(t) != 5 || err != nil || writes && wait <= soon || (len(st.Days) == 7 && st.Days[6].Date == "2026-11-06") == restart {
				t.Fatalf("%s, %s later: the next look in %s, %v, %+v", name, soon, wait, err, st)
			}
			f.restart()
			if f.shopWants(t, name+", then another process", due+1, reason); !restart && rec.asked.Load() != asked {
				t.Errorf("%s: asked %d times", name, rec.asked.Load())
			}
		}
	}
}

// recordingRead calls done when an answer with the recording has been read to its end.
type recordingRead struct{ done func() }

func (x recordingRead) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || req.URL.Path != "/v2/history" {
		return resp, err
	}
	defer x.done()
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	return resp, err
}

// The operator is told to stop when the answer of the service has come, or when it is about to publish what the replay shows. It still does, and the next
// process goes by that. So it is when the API server refuses to scale the target.
func TestAProcessThatStopsPublishesItsReplay(t *testing.T) {
	for i := range 4 {
		writes, read := i%2 == 0, i < 2
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		f.minute(t, 0)
		f.shopWants(t, "setup", 1, "NetBenefit")
		rec.edit = func(_ v2Request, h *centralHistory) { shopRecorded(h, "2026-11-06", alwaysTooHigh) }
		if !writes {
			setReplicas(t, f.r, f.req, 4)
			failingScaleWrites(f.r, -1)
		}
		ctx, stop := context.WithCancel(context.Background())
		wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			if a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); ok && a.Status.CentralForecast.History != nil {
				stop()
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		}})
		if read {
			f.r.MLAPI = &mlAPIClient{timeout: mlAPITimeout, now: time.Now, client: &http.Client{Timeout: mlAPITimeout, Transport: recordingRead{stop}}}
		}
		f.at(10 + 60*(shopMidnight+5))
		if _, err := f.r.Reconcile(ctx, f.req); err != nil || ctx.Err() == nil {
			t.Fatalf("setup: %v, stopped %v", err, ctx.Err() != nil)
		}
		if action := lastDecision(t, f.path).Action; (action == "scale_error") == writes {
			t.Fatalf("setup: %s", action)
		}
		f.restart()
		rec.fail = unavailable
		if f.shopWants(t, fmt.Sprintf("the target can be scaled %v, stopped after the answer %v", writes, read), shopMidnight+6, "NoNetBenefit"); rec.asked.Load() != 2 {
			t.Errorf("asked %d times", rec.asked.Load())
		}
	}
}

// An operator that ends while it asks for the recording leaves neither the old days nor new ones, whether it was told to stop or killed, and also when the
// target cannot be scaled. The next one has no verdict until its own replay. All else stays in the status: when the forecasts that really came lost
// yesterday, which only the operator saw, they are kept out after that replay, too.
func TestAnOperatorThatEndsWhileItAsksLeavesNoVerdict(t *testing.T) {
	const due = shopMidnight + 5
	for _, killed := range []bool{false, true} {
		for _, writes := range []bool{true, false} {
			for _, lost := range []bool{false, true} {
				name := fmt.Sprintf("killed %v, the target can be scaled %v, the forecast lost yesterday %v", killed, writes, lost)
				f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
				f.minute(t, 0)
				f.shopWants(t, name, 1, "NetBenefit")
				reason := "NetBenefit"
				if lost {
					f.evidence(t).live = []centralDay{{"2026-11-06", centralRecord{extra: 60000, measured: 86000, forecast: 86000, replicaTime: 432000}}}
					reason = "NoNetBenefit"
				}
				before := f.shopWants(t, name, due-1, reason)
				if !writes {
					setReplicas(t, f.r, f.req, 4)
					failingScaleWrites(f.r, -1)
				}
				ctx, stop := context.WithCancel(context.Background())
				gone := false
				wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
					opts ...client.SubResourceUpdateOption) error {
					if gone {
						return errors.New("the process is gone")
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				}})
				rec.before = func() {
					if gone = killed; !killed {
						stop()
						time.Sleep(100 * time.Millisecond) // the operator hears of it before the answer
					}
				}
				f.at(10 + 60*due)
				_, _ = f.r.Reconcile(ctx, f.req)
				rec.busy.Wait()
				st := f.pa(t).Status.CentralForecast
				if rec.asked.Load() != 2 || len(st.Days) != 0 || st.History != nil || !st.LastLook.Time.Equal(f.now) {
					t.Fatalf("%s: asked %d times, it leaves %+v", name, rec.asked.Load(), st)
				}
				if st.Basis != before.Basis || !reflect.DeepEqual(st.Outages, before.Outages) || st.ServedReplicas == 0 || st.VirtualReplicas == 0 ||
					recordOf(knownDays(st.Live), "2026-11-06") != recordOf(knownDays(before.Live), "2026-11-06") {
					t.Fatalf("%s: it leaves %+v, before %+v", name, st, before)
				}
				f.restart()
				gone, rec.before, rec.fail = false, nil, unavailable
				f.shopWants(t, name+", the next one, without an answer", due+1, "EvidenceCollecting")
				rec.fail = nil
				f.minute(t, due+11)
				f.shopWants(t, name+", after its own replay", due+12, reason)
			}
		}
	}
}

// apiView is what a process sees of its autoscaler.
type apiView struct {
	cached, read *autoscalerv1alpha1.PredictiveAutoscaler // as it was before: for the next read from the cache, and for the next one past it
	refusal      error                                    // of every read past the cache
}

// behind lets the cache show an autoscaler as it was before, and the API server refuse the reads past the cache, or answer one before something else happens. It
// answers like a real one: what the answer does not name stays as it was in the object that it is read into.
func (f *v2Fixture) behind(t *testing.T) *apiView {
	t.Helper()
	v := &apiView{}
	f.r.APIReader = interceptor.NewClient(f.r.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey,
		obj client.Object, opts ...client.GetOption) error {
		a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler)
		if !ok {
			return c.Get(ctx, key, obj, opts...)
		}
		stored := &autoscalerv1alpha1.PredictiveAutoscaler{}
		err := errors.Join(v.refusal, c.Get(ctx, key, stored, opts...))
		if v.read != nil {
			stored, v.read = v.read, nil
		}
		if err == nil {
			raw, _ := json.Marshal(stored)
			err = json.Unmarshal(raw, a)
		} else if !apierrors.IsNotFound(v.refusal) {
			select { // it says nothing
			case <-ctx.Done():
			case <-time.After(10 * time.Second):
				t.Error("the read has no end")
			}
		}
		return err
	}})
	wrapClient(f.r, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); ok && v.cached != nil {
			v.cached.DeepCopyInto(a)
			v.cached = nil
			return nil
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	return v
}

// The evidence goes on from the status that the API server has. The cache of a new process can be behind that, and still have the days that a replay has
// replaced, or that the process before had taken out to ask for them. Another process can have replayed and published in between, for two may believe for a
// moment that they lead, even in the second of this one's own look. The first decision goes by what is published, not by the cache or by what the process
// remembers.
func TestTheEvidenceGoesOnFromWhatIsPublished(t *testing.T) {
	const due = shopMidnight + 5
	for name, reason := range map[string]string{"a new process": "NoNetBenefit", "another process in between": "NoNetBenefit",
		"another process in the same second": "NoNetBenefit", "another process of a version that names nobody": "NoNetBenefit",
		"a new process, after one that ended while it asked": "EvidenceCollecting"} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		rec.edit = func(_ v2Request, h *centralHistory) { shopRecorded(h, "2026-11-06", alwaysTooHigh) }
		view := f.behind(t)
		f.minute(t, 0)
		f.shopWants(t, name, 1, "NetBenefit")
		f.minute(t, due-1)
		before, goesOn := f.pa(t), strings.HasPrefix(name, "another process")
		if name == "another process in the same second" { // this one has no answer
			rec.fail = unavailable
			f.shopWants(t, name+", its own look", due, "NetBenefit")
			rec.fail = nil
		}
		if goesOn {
			mine := f.restart()
			f.minute(t, due)
			f.goOn(mine)
		} else {
			f.minute(t, due)
			f.restart()
			view.cached = before
		}
		a := &autoscalerv1alpha1.PredictiveAutoscaler{}
		if err := f.r.reader().Get(context.Background(), f.req.NamespacedName, a); err != nil {
			t.Fatal(err)
		}
		if reason == "EvidenceCollecting" {
			a.Status.CentralForecast.Days, a.Status.CentralForecast.History = nil, nil
		} else if strings.HasSuffix(name, "names nobody") {
			a.Status.CentralForecast.PublishedBy = ""
		}
		if err := f.r.Status().Update(context.Background(), a); err != nil {
			t.Fatal(err)
		}
		rec.fail = unavailable
		asked := rec.asked.Load()
		if st := f.shopWants(t, name, due+1, reason); rec.asked.Load() != asked && reason != "EvidenceCollecting" || !st.LastLook.Time.Equal(f.now) {
			t.Errorf("%s: asked %d times more, %+v", name, rec.asked.Load()-asked, st)
		}
	}
}

// A process reads the autoscaler and stands still. Meanwhile another one looks, replays and publishes. The first one goes on and decides by what it remembers, or by what it
// has read when it has just begun. But the last check before the write reads the autoscaler once more, and stops it, also when both look in the same second, and when
// the other one has published before, too. The next decision comes within seconds and goes by what is published.
func TestNoPodIsWrittenByWhatAnotherProcessHasReplaced(t *testing.T) {
	const due = shopMidnight + 5
	for i := range 4 {
		later, begins := i%2, i > 1
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		rec.edit = func(_ v2Request, h *centralHistory) { shopRecorded(h, "2026-11-06", alwaysTooHigh) }
		view := f.behind(t)
		f.minute(t, 0)
		f.shopWants(t, "setup", 1, "NetBenefit")
		f.minute(t, due-1)
		read, stands := f.pa(t), operatorProcess{}
		if !begins {
			stands = f.restart()
		}
		f.minute(t, due)
		setReplicas(t, f.r, f.req, 5)
		f.goOn(stands)
		view.cached, view.read, rec.fail = read, read, unavailable
		f.minute(t, due+later)
		if d := lastDecision(t, f.path); d.DesiredReplicas != 7 || d.Action != "guard_abort" || *targetOf(t, f).Spec.Replicas != 5 {
			t.Errorf("%d minutes later, it has just begun %v: %d are wanted, %s, %d are asked for", later, begins, d.DesiredReplicas, d.Action, *targetOf(t, f).Spec.Replicas)
		}
		f.shopWants(t, fmt.Sprintf("%d minutes later, it has just begun %v, the next decision", later, begins), due+2, "NoNetBenefit")
	}

	// So it is when somebody removes the evidence from the status meanwhile, also at the first decision of a process.
	f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	view := f.behind(t)
	f.minute(t, 0)
	f.shopWants(t, "setup", 1, "NetBenefit")
	read, removed := f.pa(t), f.pa(t)
	removed.Status.CentralForecast = nil
	if err := f.r.Status().Update(context.Background(), removed); err != nil {
		t.Fatal(err)
	}
	setReplicas(t, f.r, f.req, 5)
	f.restart()
	view.cached, view.read = read, read
	f.minute(t, 2)
	if d := lastDecision(t, f.path); d.DesiredReplicas != 7 || d.Action != "guard_abort" || *targetOf(t, f).Spec.Replicas != 5 {
		t.Errorf("removed meanwhile: %d are wanted, %s, %d are asked for", d.DesiredReplicas, d.Action, *targetOf(t, f).Spec.Replicas)
	}

	// And when another one publishes while that last check reads the target, for the autoscaler is read after it: a replay that says the opposite, or the first
	// status of all, for a decision that goes by the rate alone.
	for _, first := range []bool{false, true} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		rec.edit = func(_ v2Request, h *centralHistory) { shopRecorded(h, "2026-11-06", alwaysTooHigh) }
		pods, want := int32(5), int32(7)
		if first {
			pods, want = 2, 5
		} else {
			f.minute(t, 0)
			f.shopWants(t, "setup", 1, "NetBenefit")
			f.minute(t, due-1)
		}
		setReplicas(t, f.r, f.req, pods)
		other := &PredictiveAutoscalerReconciler{Client: f.r.Client, Scheme: f.r.Scheme, Log: f.r.Log, Clock: f.r.Clock, WriteAllowlist: &WriteAllowlist{}} // it may write no pods
		checks := false
		f.r.APIReader = interceptor.NewClient(f.r.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey,
			obj client.Object, opts ...client.GetOption) error {
			if _, target := obj.(*appsv1.Deployment); target && checks && other.of(f.req.String()).central == nil {
				reconcileOnce(t, other, f.req)
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		wrapClient(f.r, interceptor.Funcs{SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj, out client.Object,
			opts ...client.SubResourceGetOption) error {
			checks = checks || sub == "scale"
			return c.SubResource(sub).Get(ctx, obj, out, opts...)
		}})
		f.at(10 + 60*due)
		f.r.of(f.req.String()).lastReconcile = time.Time{}
		res := reconcileOnce(t, f.r, f.req)
		if d := lastDecision(t, f.path); other.of(f.req.String()).central == nil || d.DesiredReplicas != want || d.Action != "guard_abort" || *targetOf(t, f).Spec.Replicas != pods ||
			res.RequeueAfter != staleDecisionRetry {
			t.Errorf("published during the last check (%v), the first status %v: %d are wanted, %s, %d are asked for, again after %s", other.of(f.req.String()).central != nil, first,
				d.DesiredReplicas, d.Action, *targetOf(t, f).Spec.Replicas, res.RequeueAfter)
		}
		f.shopWants(t, fmt.Sprintf("published during the last check, the first status %v, the next decision", first), due+1, "NoNetBenefit")
	}
}

// Without a status nobody knows anything. A process has seen an outage, and its requests for the recording failed, so that the next one is due hours later. Then another
// process sees the autoscaler without spec.behavior.centralForecast and removes the evidence. When it is set again, nothing of what the first one remembers comes back.
func TestRemovedEvidenceDoesNotComeBack(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	rec.fail = unavailable
	setReplicas(t, f.r, f.req, 5)
	f.minute(t, 0)
	setReplicas(t, f.r, f.req, 0)
	f.minute(t, 1)
	setReplicas(t, f.r, f.req, 5)
	for _, m := range []int{2, 12, 34, 76, 158} {
		f.minute(t, m)
	}
	pa := f.pa(t)
	if st := pa.Status.CentralForecast; len(st.Outages) != 1 || st.History != nil || rec.asked.Load() != 5 {
		t.Fatalf("setup: asked %d times, %+v", rec.asked.Load(), st)
	}
	set := func(behavior *autoscalerv1alpha1.CentralForecastBehavior) {
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Behavior.CentralForecast = behavior
			a.Generation++
		})
	}
	first := f.restart()
	set(nil)
	if st := f.minute(t, 160); st != nil {
		t.Fatalf("setup: %+v", st)
	}
	set(pa.Spec.Behavior.CentralForecast)
	f.goOn(first)
	rec.fail = nil
	if st := f.minute(t, 161); len(st.Outages) != 0 || st.History == nil || rec.asked.Load() != 6 {
		t.Fatalf("asked %d times, %+v", rec.asked.Load(), st)
	}
}

// Two processes believe that they lead, and look in the same second, when the replay of the day is due. Both have read the same status, so both take the days out of it
// with the same words. The API server takes the one of the first; the service answers that the forecast does not pay, but somebody changes the object right then, so that
// is not published. The status of the second one is refused. What is published says the same as this one, but for the process that it names: the verdict that the
// second one remembers does not come back, nor does it after a restart.
func TestWhatAnotherProcessHasPublishedIsNotTakenForItsOwn(t *testing.T) {
	const due = shopMidnight + 5
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	rec.edit = func(_ v2Request, h *centralHistory) { shopRecorded(h, "2026-11-06", alwaysTooHigh) }
	view := f.behind(t)
	f.minute(t, 0)
	f.shopWants(t, "setup", 1, "NetBenefit")
	f.minute(t, due-1)
	read, sent := f.pa(t), []*autoscalerv1alpha1.CentralForecastStatus{}
	wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
		opts ...client.SubResourceUpdateOption) error {
		if a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); ok {
			sent = append(sent, a.Status.CentralForecast.DeepCopy())
		}
		return c.SubResource(sub).Update(ctx, obj, opts...)
	}})
	rec.before = func() {
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Labels = map[string]string{"changed": "meanwhile"} })
	}
	f.restart()
	f.minute(t, due)
	published := f.pa(t)
	if len(sent) != 2 || published.Status.CentralForecast.History != nil || sent[1].Reason != "NetBenefit" || sent[1].History == nil {
		t.Fatalf("setup, the first one: %d sent, %+v", len(sent), published.Status.CentralForecast)
	}
	rec.before, rec.fail, sent = nil, unavailable, nil
	f.restart()
	view.cached, view.read = read, read
	f.minute(t, due)
	if len(sent) != 1 || sent[0].PublishedBy == published.Status.CentralForecast.PublishedBy || f.pa(t).ResourceVersion != published.ResourceVersion {
		t.Fatalf("setup, the second one: %d sent, %+v, published %+v", len(sent), sent, published.Status.CentralForecast)
	}
	if sent[0].PublishedBy = published.Status.CentralForecast.PublishedBy; !equality.Semantic.DeepEqual(sent[0], published.Status.CentralForecast) {
		t.Fatalf("setup, the second one says something else: %+v, want %+v", sent[0], published.Status.CentralForecast)
	}
	f.shopWants(t, "the second one, afterwards", due+1, "EvidenceCollecting")
	f.restart()
	f.shopWants(t, "a third one", due+2, "EvidenceCollecting")
}

// While the service answers one process, another one begins, reads the autoscaler without the days, and asks, too. It is told that the forecast does not pay, but somebody
// changes the object right then, so that is not published. The first one gets no answer. What is published then is of the same second and has no days either, like the
// status that the first one has published. But it gives another reason: the first one goes on from it, and the verdict that it remembers does not come back, nor does it
// after a restart.
func TestAProcessNoticesAnotherOneThatAskedMeanwhile(t *testing.T) {
	const due = shopMidnight + 5
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	rec.edit = func(_ v2Request, h *centralHistory) { shopRecorded(h, "2026-11-06", alwaysTooHigh) }
	f.minute(t, 0)
	f.shopWants(t, "setup", 1, "NetBenefit")
	f.minute(t, due-1)
	other := &PredictiveAutoscalerReconciler{Client: f.r.Client, Scheme: f.r.Scheme, Log: f.r.Log, Clock: f.r.Clock, CentralForecastUse: true}
	rec.before = func() {
		if other.of(f.req.String()).central != nil { // it is the one that asks
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Labels = map[string]string{"changed": "meanwhile"} })
			return
		}
		if _, err := other.Reconcile(context.Background(), f.req); err != nil {
			t.Error(err)
		}
		rec.fail = unavailable
	}
	asked := rec.asked.Load()
	st := f.minute(t, due)
	report := other.of(f.req.String()).central.report
	if rec.asked.Load() != asked+2 || st.History != nil || st.Reason != "EvidenceCollecting" || !st.LastLook.Time.Equal(f.evidence(t).last) ||
		f.evidence(t).report == nil || report == nil || utcDate(report.To.Time) != "2026-11-07" {
		t.Fatalf("setup: asked %d times, published %+v, the first one %+v, the other one %+v", rec.asked.Load()-asked, st, f.evidence(t), report)
	}
	rec.before = nil
	f.shopWants(t, "the first one, afterwards", due+1, "EvidenceCollecting")
	f.restart()
	f.shopWants(t, "a third one", due+2, "EvidenceCollecting")
}

// Two processes begin with an autoscaler that has no evidence yet, the second one while the first one waits for the recording. So both publish the same words in the
// same second, and both are answered: the first one that the forecast pays, and the second one, which has asked after it, that it does not. Somebody changes the
// object right then, so neither answer is published. The last status is the one of the second process, though it says nothing new. So the first one forgets its
// answer, and what it decides next is not decided by it, nor is it after a restart.
func TestOfTwoProcessesThatBeginTogetherTheLastOneToAskCounts(t *testing.T) {
	const due = shopMidnight + 5
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	setReplicas(t, f.r, f.req, 5) // as many as the rate needs now
	other := &PredictiveAutoscalerReconciler{Client: f.r.Client, Scheme: f.r.Scheme, Log: f.r.Log, Clock: f.r.Clock, CentralForecastUse: true}
	var first *autoscalerv1alpha1.CentralForecastStatus
	rec.before = func() {
		if first != nil { // the second one asks
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Labels = map[string]string{"changed": "meanwhile"} })
			return
		}
		first = f.pa(t).Status.CentralForecast
		if _, err := other.Reconcile(context.Background(), f.req); err != nil {
			t.Error(err)
		}
	}
	answers := 0
	rec.edit = func(_ v2Request, h *centralHistory) {
		if answers++; answers == 1 { // the second one is answered first
			shopRecorded(h, "2026-11-06", alwaysTooHigh)
		}
	}
	st := f.minute(t, due)
	mine, others := f.evidence(t), other.of(f.req.String()).central
	if use, _, _ := mine.verdict(f.now, 120); !use || others.report == nil || st.History != nil || rec.asked.Load() != 2 {
		t.Fatalf("setup: asked %d times, the first one %+v, the second one %+v, published %+v", rec.asked.Load(), mine.report, others.report, st)
	}
	if use, reason, _ := others.verdict(f.now, 120); use || reason != "NoNetBenefit" || st.PublishedBy != other.process || first.PublishedBy != f.r.process {
		t.Fatalf("setup: the second one says %s; first published %+v, then %+v", reason, first, st)
	}
	if first.PublishedBy = st.PublishedBy; !equality.Semantic.DeepEqual(first, st) {
		t.Fatalf("setup: the two say different things: %+v, %+v", first, st)
	}
	rec.before, rec.edit, rec.fail = nil, nil, unavailable
	f.shopWants(t, "the first one, afterwards", due+1, "EvidenceCollecting")
	f.restart()
	f.shopWants(t, "a third one", due+2, "EvidenceCollecting")
}

// The API server can make something else of a status than what was sent, by an admission webhook for example, and its answer can be lost. The process goes on from what is
// published then, and loses nothing: the live comparison counts all the time, and a request that failed is not repeated sooner.
func TestTheEvidenceGoesOnFromTheAnswer(t *testing.T) {
	want := map[bool][]autoscalerv1alpha1.CentralForecastDay{}
	for i, answer := range []string{"as sent", "another message", "lost", "as sent", "another message", "lost"} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		fails := i >= 3
		if fails {
			rec.fail = unavailable
		}
		wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler)
			if ok = ok && a.Status.CentralForecast != nil; ok && answer == "another message" {
				a.Status.CentralForecast.Message = "changed"
			}
			err := c.SubResource(sub).Update(ctx, obj, opts...)
			if ok && answer == "lost" && err == nil && f.now.Minute()%2 == 1 {
				err = context.DeadlineExceeded
			}
			return err
		}})
		for m := range 9 {
			f.minute(t, m)
		}
		st := f.pa(t).Status.CentralForecast
		if i%3 == 0 {
			want[fails] = st.Live
		}
		if (st.History == nil) != fails || (st.Message == "changed") != (answer == "another message") || rec.asked.Load() != 1 || len(st.Live) != 1 ||
			st.Live[0].MeasuredSeconds != 480 || !reflect.DeepEqual(st.Live, want[fails]) {
			t.Errorf("the service fails %v, the answer is %s: asked %d times, %+v, want %+v", fails, answer, rec.asked.Load(), st, want[fails])
		}
	}
}

// The cache of a process shows an older look than its own last one, and right then its status is refused, or only the answer to that write is lost. What it has found
// meanwhile is in the next one. It is so for decisions and for reconciles that end before one.
func TestACacheThatIsBehindTakesNothing(t *testing.T) {
	const accepted, refused, unanswered = 0, 1, 2
	for i := range 18 {
		behind, end, valid := i%3, i/3%3, i < 9
		name := fmt.Sprintf("behind by %d looks, the status is %s, a valid query %v", behind, []string{"accepted", "refused", "accepted without an answer"}[end], valid)
		f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		view := f.behind(t)
		good := f.pa(t).Spec
		var looks []*autoscalerv1alpha1.PredictiveAutoscaler
		for m := range 4 {
			if m == 2 && !valid {
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
					withoutForecast["the metric query is invalid"](&a.Spec)
				})
			}
			f.minute(t, m)
			looks = append(looks, f.pa(t))
		}
		now := end
		wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler)
			if ok && now == refused {
				return apierrors.NewConflict(schema.GroupResource{Resource: "predictiveautoscalers"}, a.Name, errors.New("refused"))
			}
			err := c.SubResource(sub).Update(ctx, obj, opts...)
			if ok && now == unanswered && err == nil {
				err = context.DeadlineExceeded
			}
			return err
		}})
		at := wallClock(f.now)
		f.evidence(t).outages = timeSpans{{at.Add(-2 * time.Hour), at.Add(-time.Hour)}}
		view.cached = looks[len(looks)-1-behind]
		f.at(10 + 60*4)
		f.r.of(f.req.String()).lastReconcile = time.Time{}
		_, err := f.r.Reconcile(context.Background(), f.req)
		if st := f.pa(t).Status.CentralForecast; (end == refused) == st.LastLook.Time.Equal(f.now) || (err != nil) != (end != accepted && !valid) {
			t.Errorf("%s: %v, %+v", name, err, st)
		}
		now = accepted
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
		if st := f.shopWants(t, name+", afterwards", 5, "NetBenefit"); len(st.Outages) != 1 || !st.LastLook.Time.Equal(f.now) {
			t.Errorf("%s, afterwards: %+v", name, st)
		}
	}
}

// The API server takes the status of a look, and only the answer is lost. The cache does not show it yet at the next two. At the first one two pods are out, and at the
// second one somebody has scaled the target down. The outage is in the status, and the pods are asked for.
func TestAfterALostAnswerNothingWaitsForTheCache(t *testing.T) {
	f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	serve, view, lost := serveReplicaSetPods(t, f), f.behind(t), false
	wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
		opts ...client.SubResourceUpdateOption) error {
		err := c.SubResource(sub).Update(ctx, obj, opts...)
		if _, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); ok && lost {
			err = context.DeadlineExceeded
		}
		return err
	}})
	setReplicas(t, f.r, f.req, 7)
	f.minute(t, 0)
	f.shopWants(t, "setup", 1, "NetBenefit")
	before := f.pa(t)
	lost = true
	f.minute(t, 2)
	lost, view.cached = false, before
	serve(lostPods(2)...)
	setReadyPods(t, f.r, f.req, 5)
	f.minute(t, 3)
	view.cached = before
	serve()
	setReplicas(t, f.r, f.req, 4)
	setReadyPods(t, f.r, f.req, 4)
	st := f.minute(t, 4)
	if pods := *targetOf(t, f).Spec.Replicas; !sameSpans(st.Outages, span(2, 4)) || pods != 7 || !st.LastLook.Time.Equal(f.now) {
		t.Errorf("%d pods are asked for, %+v", pods, st)
	}
}

// The API server does not say what it has, to a new process or to one that has decided before, or that the autoscaler is gone. Then nothing is decided, and the read
// has an end. It is tried again after five seconds, however long this lasts.
func TestNothingIsDecidedWithoutThePublishedEvidence(t *testing.T) {
	defer func(d time.Duration) { identityGuardTimeout = d }(identityGuardTimeout)
	identityGuardTimeout = 300 * time.Millisecond
	gone := apierrors.NewNotFound(schema.GroupResource{Resource: "predictiveautoscalers"}, "web")
	for i := range 4 {
		refused, again := errors.New("it does not answer"), staleDecisionRetry
		if i%2 == 1 {
			refused, again = gone, 0
		}
		f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		view := f.behind(t)
		f.minute(t, 0)
		f.shopWants(t, "setup", 1, "NetBenefit")
		if i < 2 {
			f.restart()
		}
		decisions := func() int { raw, _ := os.ReadFile(f.path); return len(raw) }
		before, looked := decisions(), f.pa(t).Status.CentralForecast.LastLook
		view.refusal = refused
		for k := range 3 {
			f.at(10 + 60*2 + 5*k)
			if res, err := f.r.Reconcile(context.Background(), f.req); err != nil || res.RequeueAfter != again || before == 0 || decisions() != before ||
				!f.pa(t).Status.CentralForecast.LastLook.Equal(looked) {
				t.Errorf("%v: %v, again after %s, %d bytes of decisions, before %d", refused, err, res.RequeueAfter, decisions(), before)
			}
		}
		view.refusal = nil
		f.shopWants(t, "it answers again", 3, "NetBenefit")
	}
}

// The API server takes a status and never says anything. Every such write has an end, so the worker goes on. After the one with the answer the next decision
// comes soon.
func TestEveryStatusWriteHasAnEnd(t *testing.T) {
	defer func(d time.Duration) { scaleWriteTimeout = d }(scaleWriteTimeout)
	scaleWriteTimeout = 300 * time.Millisecond
	for i, what := range []string{"the query", "the lead", "the decision", "the answer"} {
		f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		writes := 0
		wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); ok {
				if writes++; writes == i+1 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(10 * time.Second):
						t.Errorf("%s: the write has no end", what)
					}
				}
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		}})
		f.at(10)
		if res, err := f.r.Reconcile(context.Background(), f.req); writes != i+1 || errors.Is(err, context.DeadlineExceeded) != (i < 2) ||
			(res.RequeueAfter == staleDecisionRetry) != (i == 3) {
			t.Errorf("%s: %d writes, %+v, %v", what, writes, res, err)
		}
	}

	// So has the one of a reconcile that ends before a decision: there is no target.
	f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	if err := f.r.Delete(context.Background(), targetOf(t, f)); err != nil {
		t.Fatal(err)
	}
	writes := 0
	wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, _ client.Client, _ string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
		writes++
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
			t.Error("no target: the write has no end")
			return nil
		}
	}})
	f.at(10)
	if _, err := f.r.Reconcile(context.Background(), f.req); writes != 1 || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("no target: %d writes, %v", writes, err)
	}
}

// The clock is ahead over midnight, and the replay of the next day lets the forecast in. It is put right while a decision reads the target's scale. Then the pods that
// this decision wants are not written, and it is decided again within seconds: by a clock that went back by more than three minutes, or to before the end of that
// replay, without the forecast. A decision that writes nothing is followed by the next one after the usual wait at most, however far the clock went back.
func TestNoPodIsWrittenAfterTheClockWentBack(t *testing.T) {
	const now = shopMidnight + 6
	for by, then := range map[int]string{1: "NetBenefit", 2: "NetBenefit", 4: "EvidenceCollecting", 10: "EvidenceCollecting", 180: "EvidenceCollecting"} {
		for _, writes := range []bool{true, false} {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			f.minute(t, 0)
			f.shopWants(t, "setup", 1, "NetBenefit")
			f.minute(t, now-1)
			if st := f.pa(t).Status.CentralForecast; st.History == nil || utcDate(st.History.To.Time) != "2026-11-07" {
				t.Fatalf("setup: %+v", st)
			}
			rec.fail = unavailable
			pods := int32(7)
			if writes {
				pods = 5
			}
			setReplicas(t, f.r, f.req, pods)
			right := func() { f.at(10 + 60*(now-by)) }
			wrapClient(f.r, interceptor.Funcs{SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj, out client.Object,
				opts ...client.SubResourceGetOption) error {
				if sub == "scale" {
					right()
				}
				return c.SubResource(sub).Get(ctx, obj, out, opts...)
			}, SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				err := c.SubResource(sub).Update(ctx, obj, opts...)
				if !writes {
					right()
				}
				return err
			}})
			f.at(10 + 60*now)
			f.r.of(f.req.String()).lastReconcile = time.Time{}
			res, err := f.r.Reconcile(context.Background(), f.req)
			d, st := lastDecision(t, f.path), f.pa(t).Status.CentralForecast
			if err != nil || d.DesiredReplicas != 7 || *targetOf(t, f).Spec.Replicas != pods || st.InUse == writes || (d.Action == "guard_abort") != writes ||
				(res.RequeueAfter == staleDecisionRetry) != writes || res.RequeueAfter > time.Minute+v2ScheduleOffset {
				t.Errorf("back by %d minutes, it writes %v: %v, again after %s, %s, %d pods, %+v", by, writes, err, res.RequeueAfter, d.Action, *targetOf(t, f).Spec.Replicas, st)
			}
			right = func() {}
			f.at(15 + 60*(now-by))
			f.r.of(f.req.String()).lastReconcile = time.Time{}
			reconcileOnce(t, f.r, f.req)
			if then == "NetBenefit" {
				pods = 7
			}
			if st := f.pa(t).Status.CentralForecast; st.Reason != then || *targetOf(t, f).Spec.Replicas != pods {
				t.Errorf("back by %d minutes, it writes %v, the next decision: %d pods, %+v", by, writes, *targetOf(t, f).Spec.Replicas, st)
			}
		}
	}
}

// Right after an hour or a day has begun a decision asks for its forecast. Then the clock goes back by a second and a half, so it is the hour or the day before
// again when the decision looks, and its verdict still holds. The scale read takes a second more, and then it holds no longer. No pod is written by it: the forecast
// is for a time that had not come when the decision was made. So it is at one o'clock without a replay of the new day, and at midnight after a day on which the operator
// itself saw the forecast lose.
func TestNoPodIsWrittenByAVerdictThatHasEnded(t *testing.T) {
	for name, at := range map[string]int{"one o'clock": 780, "midnight": 720} {
		for _, back := range []time.Duration{0, 1500 * time.Millisecond} {
			for _, slow := range []time.Duration{0, 1200 * time.Millisecond} {
				f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
				f.minute(t, 0)
				f.shopWants(t, name, 1, "NetBenefit")
				rec.fail = unavailable // no replay of the new day
				for _, m := range []int{719, 720, 725, 735, 755, 779} {
					if m < at {
						f.shopWants(t, name, m, "NetBenefit")
					}
				}
				if name == "midnight" {
					f.evidence(t).live = []centralDay{{"2026-11-06", centralRecord{extra: 8640, measured: 86340, forecast: 86340, replicaTime: 5 * 86400}}} // 2 %
				}
				setReplicas(t, f.r, f.req, 5)
				f.stub.after = func() { f.now = f.now.Add(-back) }
				wrapClient(f.r, interceptor.Funcs{SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj, out client.Object,
					opts ...client.SubResourceGetOption) error {
					if sub == "scale" {
						f.now = f.now.Add(slow)
					}
					return c.SubResource(sub).Get(ctx, obj, out, opts...)
				}})
				f.at(1 + 60*at)
				f.r.of(f.req.String()).lastReconcile = time.Time{}
				reconcileOnce(t, f.r, f.req)
				d, st := lastDecision(t, f.path), f.pa(t).Status.CentralForecast
				want := map[bool]string{true: "ForecastMissing", false: map[string]string{"midnight": "NoNetBenefit", "one o'clock": "EvidenceCollecting"}[name]}[back > 0]
				if d.DesiredReplicas != 5 || *targetOf(t, f).Spec.Replicas != 5 || st.Reason != want {
					t.Errorf("%s, back by %s, slow by %s: %s, %d wanted, %d pods, %+v", name, back, slow, d.Action, d.DesiredReplicas, *targetOf(t, f).Spec.Replicas, st)
				}
			}
		}
	}
}

// The clock jumps six minutes ahead, over midnight, and is put right while a decision waits for its forecast. The origin of that decision is a time of the next day then.
// The last replay is forgotten, but the recording is not asked for up to that time: the replay would end in the future and take the present day for complete. The next
// decision asks.
func TestNoRecordingIsAskedForThatEndsInTheFuture(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	ahead := time.Duration(0)
	f.r.Clock = func() time.Time { return withMonotonic(f.now, f.now.Sub(v2Origin)-ahead+100*time.Hour) }
	f.minute(t, 0)
	f.shopWants(t, "setup", 1, "NetBenefit")
	ahead = 6 * time.Minute
	if st := f.shopWants(t, "setup, ahead", shopMidnight+1, "EvidenceCollecting"); st.Message != clockJumped("2026-11-07 00:01") || st.History == nil {
		t.Fatalf("setup, ahead: %+v", st)
	}
	f.stub.after = func() { f.now, ahead = f.now.Add(-ahead), 0 }
	st := f.minute(t, shopMidnight+2)
	if f.stub.after = nil; st.Reason != "EvidenceCollecting" || st.History != nil || rec.asked.Load() != 1 || utcDate(f.now) != "2026-11-06" {
		t.Fatalf("at %s: asked %d times, %+v", f.now, rec.asked.Load(), st)
	}
	if st = f.minute(t, shopMidnight-3); rec.asked.Load() != 2 || st.History == nil || st.History.To.After(f.now) || len(st.Days) != 7 || st.Days[6].Date != "2026-11-05" {
		t.Fatalf("the next decision: asked %d times, %+v", rec.asked.Load(), st)
	}
}

// The look, the check of the forecast and the verdict of one decision are of one time. Here the clock goes on by seventeen seconds at one of its readings, over the end
// of the forecast's window and of the verdict: a decision has looked before it and may use the forecast, or after it and may not.
func TestADecisionLooksAndJudgesAtOneTime(t *testing.T) {
	seen := map[string]bool{}
	for reading := range 8 {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, fewDays)
		f.minute(t, 0)
		f.shopWants(t, "setup", 1, "NetBenefit")
		rec.fail = unavailable
		for _, m := range []int{720, 725, 735, 755, 778} {
			f.shopWants(t, "setup", m, "NetBenefit")
		}
		before := v2Origin.Add(779*time.Minute + 44*time.Second)
		f.now = before
		readings := -1
		vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			readings = 0
			fmt.Fprint(w, rateBody(t, "3000"))
		}))
		t.Cleanup(vm.Close)
		t.Setenv("VICTORIAMETRICS_URL", vm.URL)
		clock := f.r.Clock
		f.r.Clock = func() time.Time {
			if readings >= 0 {
				if readings++; readings == reading+1 {
					f.now = before.Add(17 * time.Second)
				}
			}
			return clock()
		}
		f.r.of(f.req.String()).lastReconcile = time.Time{}
		reconcileOnce(t, f.r, f.req)
		st := f.pa(t).Status.CentralForecast
		want := map[bool]string{true: "NetBenefit", false: "EvidenceCollecting"}[st.LastLook.Time.Equal(before)]
		if seen[want] = true; st.Reason != want || st.InUse != (want == "NetBenefit") {
			t.Errorf("the clock goes on at reading %d: a look at %s, %+v", reading, st.LastLook.UTC().Format(time.TimeOnly), st)
		}
	}
	if len(seen) != 2 {
		t.Errorf("setup: %v", seen)
	}
}

// Ten minutes before midnight all clocks go ahead by a quarter of an hour. So the present day, on which the forecast pays, is replayed as a complete one,
// and the forecast, which is out because of yesterday, comes in, as it should on the next day only. The clocks are put right before midnight, or two
// minutes before the end of that replay. Then it says nothing any more: from the first decision on the forecast is out, for another process, too. The
// recording is asked for again at once, and for the next day as always. When the service does not answer any more, the forgotten replay does not come
// back when its day begins. And because the clocks have gone back, the forecast stays out until the operator has watched a whole day anew, whatever is replayed.
func TestAReplayOfTomorrowSaysNothingAboutToday(t *testing.T) {
	const day = shopMidnight
	for right, then := range map[int][]int{day - 8: {day - 7, day, day + 3, day + 5}, day + 1: {day + 2, day + 5, day + 11}} {
		for _, restart := range []bool{false, true} {
			for _, answers := range []bool{true, false} {
				name := fmt.Sprintf("right at minute %d, a restart %v, the service answers %v", right, restart, answers)
				f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
				ahead := false
				rec.edit = func(_ v2Request, h *centralHistory) {
					shopRecorded(h, "2026-11-05", alwaysTooHigh)
					for i := range h.RPS {
						if at := (h.Start + int64(i)*h.Interval - v2Origin.Unix()) / 60; ahead && at > day-10 { // the time that the clocks have left out
							h.RPS[i], h.Base[i] = nil, nil
						}
					}
				}
				f.minute(t, 0)
				f.shopWants(t, name, 1, "NoNetBenefit")
				f.shopWants(t, name, day-10, "NoNetBenefit")
				ahead = true
				f.minute(t, day+5)
				if st := f.shopWants(t, name+", ahead", day+6, "NetBenefit"); st.Days[6].Date != "2026-11-06" || rec.asked.Load() != 2 {
					t.Fatalf("%s, ahead: asked %d times, %+v", name, rec.asked.Load(), st.Days)
				}
				if ahead = false; restart {
					f.restart()
				}
				today, replayed := "NoNetBenefit", "2026-11-06"
				if !answers {
					rec.fail, today, replayed = unavailable, "EvidenceCollecting", ""
				}
				message := clockJumped(map[bool]string{false: "2026-11-06 23:52", true: "2026-11-07 00:01"}[right > day])
				wants := func(when string, m int) *autoscalerv1alpha1.CentralForecastStatus {
					return f.shopWants(t, name+when, m, "EvidenceCollecting")
				}
				st, ends := wants("", right), ""
				if st.History != nil {
					ends = utcDate(st.History.To.Time)
				}
				if rec.asked.Load() != 3 || st.Message != message+replayForgotten("2026-11-07 00:03") || ends != replayed || (len(st.Days) == 7) != answers {
					t.Fatalf("%s: asked %d times, a replay up to %q, %+v", name, rec.asked.Load(), ends, st)
				}
				for i, m := range then {
					// The jump hides it in the status: by the replay alone the forecast is out as well, or there is none. The last of these decisions asks for the one of the day.
					if wants(", then", m); f.evidence(t).jumped.IsZero() {
						t.Fatalf("%s: the jump is forgotten in minute %d", name, m)
					}
					alone := *f.evidence(t)
					alone.jumped = time.Time{}
					if answers && i == len(then)-1 {
						today = "NetBenefit"
					}
					if _, reason, detail := alone.verdict(f.now, 120); reason != today {
						t.Errorf("%s: without the jump it is %s in minute %d (%s)", name, reason, m, detail)
					}
				}
				if !answers {
					wants(", then", day+20)
					rec.fail = nil
				}
				f.minute(t, day+60)
				if st := wants(", the next day", day+61); st.Days[6].Date != "2026-11-06" || st.Days[6].MeasuredSeconds != 86340 {
					t.Errorf("%s, the next day: %+v", name, st.Days)
				}
				wants(", at the end of the day", day+shopDay-1)
				f.evidence(t).live = watchedDay("2026-11-07")
				f.minute(t, day+shopDay+5)
				f.shopWants(t, name+", at last", day+shopDay+6, "NetBenefit")
			}
		}
	}
}

// All clocks are ahead by two hours and twenty minutes, and five minutes after their midnight the present day is replayed as a complete one. What is missing in it
// is its end, in which the forecast asks for pods that nobody needs. The clocks are put right only when the right time is past the end of that replay. It is
// forgotten all the same, and made anew with the next forecast, or ten minutes later when the service fails. Until then the forecast is out, and then the operator
// knows the same days as one whose clock was always right. It is so for another process, also for one that begins only after the first look on the right clock.
func TestAReplayOnAWrongClockDoesNotOutliveIt(t *testing.T) {
	const day, ahead = shopMidnight, 140
	const replayed = day + 5 - ahead // the right time of the replay
	run := func(right, restart int, fails bool) *autoscalerv1alpha1.CentralForecastStatus {
		name := fmt.Sprintf("right again at minute %d, a restart before look %d, a failure %v", right, restart, fails)
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		wrong := false
		rec.edit = func(_ v2Request, h *centralHistory) {
			for i := range h.RPS {
				switch at := int(h.Start+int64(i)*h.Interval-v2Origin.Unix()) / 60; {
				case wrong && at > replayed: // the clocks have left it out
					h.RPS[i], h.Base[i] = nil, nil
				case at > replayed && at < day:
					h.RPS[i], h.Base[i] = f64(50), f64(80)
				case at >= day-shopDay && at < day:
					h.RPS[i], h.Base[i] = f64(50), f64(50)
				}
			}
		}
		f.minute(t, 0)
		f.shopWants(t, name, 1, "NetBenefit")
		if right == 0 {
			f.minute(t, day+5)
			return f.shopWants(t, name, day+90, "NoNetBenefit")
		}
		wrong = true
		f.minute(t, replayed+ahead)
		if st := f.shopWants(t, name+", ahead", right-1+ahead, "NetBenefit"); st.Days[6].Date != "2026-11-06" || rec.asked.Load() != 2 {
			t.Fatalf("%s, ahead: asked %d times, %+v", name, rec.asked.Load(), st.Days)
		}
		wrong = false
		if fails {
			rec.fail = unavailable
		}
		asked := int32(3)
		for look, m := range []int{right, right + 1, right + 5} {
			if look == restart {
				if f.restart(); look > 0 && fails { // it does not know when the last request was
					asked++
				}
			}
			if st := f.shopWants(t, name, m, "EvidenceCollecting"); rec.asked.Load() != asked || look == 0 && !strings.HasSuffix(st.Message, replayForgotten("2026-11-07 00:03")) {
				t.Fatalf("%s, minute %d: asked %d times, want %d, %+v", name, m, rec.asked.Load(), asked, st)
			}
		}
		if fails {
			rec.fail = nil
			f.shopWants(t, name+", it is asked for again", right+20, "EvidenceCollecting")
		}
		return f.shopWants(t, name+", later", day+90, "EvidenceCollecting")
	}
	want := run(0, 0, false)
	if d := want.Days[6]; d.Date != "2026-11-06" || d.MeasuredSeconds != 86340 || 100*d.ExtraReplicaSeconds < d.ReplicaSeconds {
		t.Fatalf("setup: %+v", want.Days)
	}
	for _, right := range []int{day + 4, day + 60} {
		for restart := range 4 { // 3: never
			for _, fails := range []bool{false, true} {
				if st := run(right, restart, fails); !reflect.DeepEqual(st.Days, want.Days) {
					t.Errorf("right again at minute %d, a restart before look %d, a failure %v: %+v, want %+v", right, restart, fails, st.Days, want.Days)
				}
			}
		}
	}
}

// The pods are out for an hour on the day on which the forecast loses, and only that outage keeps the forecast out on the next day (the first row of
// TestNoOutageLetsTheForecastIn). In the evening all clocks are ahead by nine days for two decisions, and the recording that is replayed then begins after the
// outage. When the clocks are right again, the operator still knows it.
func TestAReplayOnAWrongClockForgetsNoOutage(t *testing.T) {
	const evening = shopLoss + 1200
	for _, restart := range []bool{false, true} {
		w := newShopRun(t, 200)
		w.from, w.to = shopLoss+540, shopLoss+600
		w.watchOutage(t)
		w.looks(t, evening+9*shopDay, evening+9*shopDay+1, 1)
		if h := w.pa(t).Status.CentralForecast.History; !h.From.After(span(0, w.to).Until.Time) {
			t.Fatalf("setup: replayed from %s on", h.From)
		}
		if restart {
			w.restart()
		}
		w.looks(t, evening+2, evening+3, 1)
		st := w.nextDay(t)
		if st.Reason != "EvidenceCollecting" || w.askedFor(t) != 5 || !sameSpans(st.Outages, span(w.from-1, w.to)) {
			t.Errorf("a restart %v: %d are asked for, %s (%s), outages %+v", restart, w.askedFor(t), st.Reason, st.Message, st.Outages)
		}
		alone := *w.evidence(t) // without the jump of the clock
		alone.jumped = time.Time{}
		if use, reason, detail := alone.verdict(w.now, 120); use || reason != "NoNetBenefit" {
			t.Errorf("a restart %v: the outage is to keep the forecast out: %s (%s)", restart, reason, detail)
		}
	}
}

// At five in the morning the forecast has cost more than it may on one day, so five pods are asked for and not seven. Then the operator's clock is wrong for two
// decisions: six hours behind, on the day before, or 22 hours ahead, on the day after. When it is right again, five pods are asked for all day long, whatever the
// recording says. It is so for another process, too, wherever it begins. When the operator has watched the next day, the forecast is in use again. Only a process that
// begins on the clock that is ahead may use the forecast there: to it the operator was away.
func TestAWrongClockLetsNoForecastInThatHasCostTooMuch(t *testing.T) {
	const day, five = shopMidnight, shopMidnight + 300
	for _, wrong := range []int{-360, 1320} {
		for restart := range 5 { // before this one of the four decisions around the two jumps; 4: never
			name := fmt.Sprintf("the clock is wrong by %d minutes, a restart before decision %d", wrong, restart)
			f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			ahead := 0
			f.r.Clock = func() time.Time {
				return withMonotonic(f.now, f.now.Sub(v2Origin)-time.Duration(ahead)*time.Minute+100*time.Hour)
			}
			f.minute(t, day+5)
			f.shopWants(t, name, day+6, "NetBenefit")
			f.evidence(t).live = []centralDay{{"2026-11-07", centralRecord{extra: 36000, measured: 18000, forecast: 18000, replicaTime: 90000}}}
			f.shopWants(t, name, five, "NoNetBenefit")
			for decision := range 4 {
				if ahead = 0; decision < 2 {
					ahead = wrong
				}
				if decision == restart {
					f.restart()
				}
				st, unaware := f.minute(t, five+1+decision+ahead), decision < 2 && restart == 0 && wrong > 0
				if !unaware && (st.InUse || f.askedFor(t) != 5) {
					t.Errorf("%s, decision %d: %d are asked for, %s (%s), %+v", name, decision, f.askedFor(t), st.Reason, st.Message, st.Live)
				}
			}
			for _, m := range []int{305, 315, 400, 401, 720, 721, shopDay - 1, shopDay, shopDay + 5, shopDay + 6, shopDay + 720, 2*shopDay - 1} {
				if st := f.minute(t, day+m); st.InUse || f.askedFor(t) != 5 {
					t.Errorf("%s, minute %d of the two days: %d are asked for, %s (%s)", name, m, f.askedFor(t), st.Reason, st.Message)
				}
			}
			f.evidence(t).live = watchedDay("2026-11-08")
			f.minute(t, day+2*shopDay+5)
			if st := f.shopWants(t, name+", then", day+2*shopDay+6, "NetBenefit"); st.ClockJumped != nil {
				t.Errorf("%s, then: %+v", name, st.ClockJumped)
			}
		}
	}
}

// The recording is asked for with the first forecast, and then once every UTC day, as soon as its answer ends in that day: five minutes after midnight, and
// later when the samples settle later. Another price judges the same days at once. The report is made again for it, but not within ten minutes of the last
// request.
func TestTheHistoryIsRefreshedEveryDay(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, fewDays)
	var st *autoscalerv1alpha1.CentralForecastStatus
	asked := func(want int32, minutes ...int) {
		t.Helper()
		for _, m := range minutes {
			if st = f.minute(t, m); rec.asked.Load() != want {
				t.Fatalf("minute %d: asked %d times, want %d", m, rec.asked.Load(), want)
			}
		}
	}
	asked(1, 0, 1)
	before := st
	if f.shopPrice(t, 1); st.Reason != "NetBenefit" {
		t.Fatalf("setup: %+v", st)
	}
	if asked(1, 2, 9); st.Reason != "NoNetBenefit" || st.History.ShortageCost != 120 || !reflect.DeepEqual(st.Days, before.Days) {
		t.Fatalf("another price: %+v", st)
	}
	if asked(2, 10, 11, 300, 719, 720, 724); st.Reason != "NoNetBenefit" || st.History.ShortageCost != 1 || !reflect.DeepEqual(st.Days, before.Days) {
		t.Fatalf("the report at another price: %+v", st)
	}
	if asked(3, 725, 726, 735, 1000, 1441, 2159, 2160, 2164); utcDate(st.History.To.Time) != "2026-11-07" || st.Days[6].Date != "2026-11-06" {
		t.Fatalf("after midnight: %+v", st)
	}
	asked(4, 2165)
	settlement := int32(600)
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.SettlementSeconds = &settlement })
	asked(5, 2180, 3600, 3612) // the first time for another setting
	asked(6, 3613, 3630)

	// An autoscaler that is created a minute after midnight is judged by a recording that ends yesterday, until the next one, ten minutes later.
	f, rec = recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	if asked(1, shopMidnight+1, shopMidnight+2, shopMidnight+10); !st.InUse || st.Days[6].Date != "2026-11-05" {
		t.Fatalf("the first replay: %+v", st)
	}
	if asked(2, shopMidnight+11, shopMidnight+12, shopMidnight+700); !st.InUse || st.Days[6].Date != "2026-11-06" {
		t.Fatalf("the second one: %+v", st)
	}
}

// Whatever goes wrong with the request, the decision is made as if nobody had asked, and the operator's own comparison goes on. The message says
// why in the operator's own words and when the next try is. The service is asked again after ten minutes and not before.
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
				const ms = time.Millisecond
				shortWaits(t, waitPolicy{Request: 400 * ms, Fleet: ms, Key: ms, Minimum: ms})
			}
			rec.fail, rec.edit = tc.fail, tc.edit
			for m := 0; m < 12; m++ {
				st, d := f.decide(t, m)
				next := []string{"12:10", "12:30"}[m/11] // asked again at 12:10, and after the second failure twenty minutes later
				want := fmt.Sprintf("there is no evidence yet; no replay of the recorded demand: %s; the next try is after %s UTC", tc.why, next)
				if m == 0 {
					want = "there is no evidence yet" + replayIsDue
				}
				if st.Reason != "EvidenceCollecting" || st.Message != want || st.History != nil || len(st.Days) != 0 || d.AppliedReplicas != 5 ||
					d.V2.Request != "answered" {
					t.Fatalf("minute %d: %+v, applied %d", m, st, d.AppliedReplicas)
				}
				if m > 0 && (len(st.Live) != 1 || st.Live[0].MeasuredSeconds != int64(60*m)) {
					t.Fatalf("minute %d: the operator's own comparison must go on: %+v", m, st.Live)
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

// Whatever fails once usually fails again (an older service, a query too heavy to read): the time between two requests doubles from ten minutes to
// at most two hours. An answer starts it again.
func TestRepeatedFailuresOfTheHistoryRequestWaitLonger(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, fewDays)
	rec.fail = unavailable
	f.minute(t, 0)
	for i, due := range []int{10, 30, 70, 150, 270, 390, 510} { // 10, 20, 40, 80, 120, 120 and 120 minutes later
		if f.minute(t, due-1); rec.asked.Load() != int32(1+i) {
			t.Fatalf("minute %d: asked %d times, want %d", due-1, rec.asked.Load(), 1+i)
		}
		if f.minute(t, due); rec.asked.Load() != int32(2+i) {
			t.Fatalf("minute %d: asked %d times, want %d", due, rec.asked.Load(), 2+i)
		}
	}
	rec.fail = nil
	if f.minute(t, 630); rec.asked.Load() != 9 || f.minute(t, 631).History == nil {
		t.Fatalf("setup: asked %d times, and the history arrived", rec.asked.Load())
	}
	rec.fail = unavailable
	f.shopPrice(t, 5000)
	if f.shopLooks(t, 640, 650); rec.asked.Load() != 11 {
		t.Fatalf("after an answer the first failure waits ten minutes again: asked %d times", rec.asked.Load())
	}
}

// The clock shows a time before the end of the last recording, a minute after a request for the recording has failed. It is asked for again at once, so the
// message does not say that the next try comes later. It says what became of the last replay, until that request fails, too, or is answered.
func TestTheMessageAfterAForgottenReplay(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	f.minute(t, 0)
	f.shopWants(t, "setup", 1, "NetBenefit")
	rec.fail = unavailable
	f.shopPrice(t, 121)
	if f.minute(t, 60); rec.asked.Load() != 2 {
		t.Fatalf("setup: asked %d times", rec.asked.Load())
	}
	if st := f.shopWants(t, "forgotten", -30, "EvidenceCollecting"); rec.asked.Load() != 3 || st.Message != clockJumped("2026-11-06 11:30")+replayForgotten("2026-11-06 11:58") {
		t.Fatalf("asked %d times, %q", rec.asked.Load(), st.Message)
	}
	if st := f.shopWants(t, "no answer", -29, "EvidenceCollecting"); rec.asked.Load() != 3 || !strings.Contains(st.Message, "; no replay of the recorded demand: ") ||
		!strings.HasSuffix(st.Message, "; the next try is after 11:40 UTC") {
		t.Fatalf("asked %d times, %q", rec.asked.Load(), st.Message)
	}
	rec.fail = nil
	f.minute(t, -20)
	if st := f.shopWants(t, "answered", -19, "EvidenceCollecting"); st.Message != clockJumped("2026-11-06 11:30") || st.History == nil {
		t.Fatalf("%q", st.Message)
	}
	for why, leave := range withoutForecast { // nothing is judged, and it says so all the same
		f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		f.minute(t, 0)
		f.shopWants(t, "setup", 1, "NetBenefit")
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leave(&a.Spec) })
		if kept, st := f.minute(t, 2).Message, f.minute(t, -30); !strings.HasSuffix(kept, "; the evidence so far is kept") ||
			st.Message != strings.TrimSuffix(kept, "; the evidence so far is kept")+replayForgotten("2026-11-06 11:58") {
			t.Errorf("%s: %q, then %q", why, kept, st.Message)
		}
	}
}

// A request that found its wait allowance used up was not sent: the next decision tries again. The days that were there are back at once.
func TestAHistoryRequestThatWasNotSentIsTriedAgainAtOnce(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	f.minute(t, 0)
	old := f.shopWants(t, "setup", 1, "NetBenefit")
	f.r.historyWait = waitAllowance{policy: &historyWaitPolicy}
	f.r.historyWait.charge("another autoscaler", historyWaitPolicy.Request)
	if st := f.minute(t, shopMidnight+5); rec.asked.Load() != 1 || !reflect.DeepEqual(st.Days, old.Days) || !reflect.DeepEqual(st.History, old.History) {
		t.Fatalf("not sent: asked %d times, %+v", rec.asked.Load(), st)
	}

	f, rec = recordingHarness(t, autoscalerv1alpha1.ModeRecommend, nil)
	f.r.historyWait = waitAllowance{policy: &historyWaitPolicy}
	f.r.historyWait.charge("another autoscaler", historyWaitPolicy.Request)
	f.minute(t, 0)
	f.r.historyWait = waitAllowance{}
	st, d := f.decide(t, 1)
	if rec.asked.Load() != 1 || d.V2.Request != "answered" || !strings.HasSuffix(st.Message, "; no replay of the recorded demand: the time a decision "+
		"may wait for the forecasting service was used up; the next decision tries again") {
		t.Fatalf("asked %d, %+v", rec.asked.Load(), st)
	}
	f.shopWants(t, "asked again", 2, "NetBenefit")
}

// The recording of the first of four autoscalers is never answered. Its request comes after its decision and draws on an allowance of its own, so
// the others get their forecasts in the same minute.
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
	if h, w := &f.r.historyWait, &f.r.forecastWait; hung != 1 || h.waited < time.Second || w.waited > time.Second || h.policy != &historyWaitPolicy {
		t.Fatalf("setup: %d requests hung; the history waited %s, the forecasts %s", hung, h.waited, w.waited)
	}
}

// What a request could not change is not asked for. The message says from the first decision on what to do, and once it is done the very next
// decision asks.
func TestNoHistoryIsAskedForThatCannotBeReplayed(t *testing.T) {
	eight := int32(8)
	for name, tc := range map[string]struct {
		edit func(*autoscalerv1alpha1.PredictiveAutoscaler)
		why  string
	}{
		"both families": {func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Prediction.Families = []string{"seasonalNaive", "statistical"}
		},
			"only the seasonal-naive forecast can be replayed: set spec.prediction.families to [seasonalNaive]"},
		"too few days": {func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.HistoryDays = &eight },
			"spec.prediction.historyDays is 8 and a replay needs at least 9: the week that is judged, the day before it and the current one"},
		"a query that looks ahead": {func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Metrics.Requests.Source = ownQuery(`sum(rate(a{b="SECRET"}[5m] offset -5m))`)
		}, `the query uses "offset", which is not known to give for a past time what it gave then`},
	} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, tc.edit)
		for m := 0; m < 3; m++ {
			st := f.shopWants(t, name, m, "EvidenceCollecting")
			if rec.asked.Load() != 0 || st.Message != "there is no evidence yet; no replay of the recorded demand: "+tc.why ||
				m == 2 && st.Live[0].MeasuredSeconds != 120 {
				t.Errorf("%s, minute %d: asked %d times, %+v", name, m, rec.asked.Load(), st)
			}
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Prediction.Families, a.Spec.Prediction.HistoryDays, a.Spec.Metrics.Requests.Source = []string{"seasonalNaive"}, nil, nil
		})
		f.minute(t, 3)
		if f.shopWants(t, name+", after the change", 4, "NetBenefit"); rec.asked.Load() != 1 {
			t.Errorf("%s, after the change: asked %d times", name, rec.asked.Load())
		}
	}
}

// While the forecast is not judged, or there is none, nothing is asked for: a replay would decide nothing, and its settings may be the wrong ones. It
// is so before the first replay and when the next one is due. The first decision with a forecast asks.
func TestNoHistoryIsAskedForWhileNothingIsJudged(t *testing.T) {
	type change func(*autoscalerv1alpha1.PredictiveAutoscalerSpec)
	for name, tc := range map[string]struct {
		spec          change
		pods          int32  // of the target
		answer        string // of the forecasting service
		reason, later string // before the first replay, and while the verdict of one holds
	}{
		"the metric query is invalid": {withoutForecast["the metric query is invalid"], 1, "collecting", "NotEvaluated", "NotEvaluated"},
		"forecasting is switched off": {withoutForecast["forecasting is switched off"], 1, "collecting", "NotEvaluated", "NotEvaluated"},
		"there is no lead": {func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Behavior.Startup = nil }, 1, "collecting",
			"NotEvaluated", "NotEvaluated"},
		"a decision every five minutes": {func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
			s.Prediction.SampleIntervalSeconds, s.Prediction.UpdateIntervalSeconds = nil, 300
		}, 1, "collecting", "CadenceTooSlow", "CadenceTooSlow"},
		"the target is paused":        {nil, 0, "collecting", "NotEvaluated", "NotEvaluated"},
		"the service does not answer": {nil, 1, "status:503", "EvidenceCollecting", "ForecastMissing"},
	} {
		for _, replayed := range []bool{false, true} {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, fewDays)
			good, from, asked, reason := f.pa(t).Spec, 0, int32(0), tc.reason
			if replayed { // the next one is due after midnight
				f.shopLooks(t, 0, shopMidnight-1)
				from, asked, reason = shopMidnight, 1, tc.later
			}
			if tc.spec != nil {
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { tc.spec(&a.Spec) })
			}
			setReplicas(t, f.r, f.req, tc.pods)
			f.stub.set(tc.answer, 100)
			for _, m := range []int{from, from + 10, from + 30} {
				if st := f.minute(t, m); rec.asked.Load() != asked || st.Reason != reason || st.InUse {
					t.Errorf("%s, a replay before it %v, minute %d: asked %d times, %s (%s)", name, replayed, m, rec.asked.Load(), st.Reason, st.Message)
				}
			}
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
			setReplicas(t, f.r, f.req, 1)
			f.stub.set("collecting", 100)
			f.minute(t, from+31)
			if f.shopWants(t, name+", afterwards", from+32, "NetBenefit"); rec.asked.Load() != asked+1 {
				t.Errorf("%s, a replay before it %v, afterwards: asked %d times", name, replayed, rec.asked.Load())
			}
		}
	}
}

// One pod has been waiting ten minutes for a node when a replay is due. For this decision its age is the startup budget, but it is no measure for the
// past days: the replay waits until no start takes longer than usual.
func TestTheReplayWaitsForASlowStart(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	serve := serveReplicaSetPods(t, f)
	serve(podSpec{name: "stuck", hash: "h", createdAgo: 10 * time.Minute, unschedulable: true})
	for m := 0; m < 3; m++ {
		st := f.shopWants(t, "a pod waits", m, "EvidenceCollecting")
		note := fmt.Sprintf("; the recorded demand is replayed when the pod that has been starting for %d s is Ready or gone", 550+60*m)
		if rec.asked.Load() != 0 || *f.pa(t).Status.Prediction.Startup.DelaySeconds != int32(610+60*m) || m > 0 && !strings.HasSuffix(st.Message, note) {
			t.Fatalf("minute %d: asked %d times, %q", m, rec.asked.Load(), st.Message)
		}
	}
	serve(podSpec{name: "young", hash: "h", createdAgo: -170 * time.Second}) // an ordinary start does not delay it
	f.minute(t, 3)
	if st := f.shopWants(t, "it is gone", 4, "NetBenefit"); rec.asked.Load() != 1 || st.History.StartupDelaySeconds != 120 {
		t.Fatalf("asked %d, %+v", rec.asked.Load(), st)
	}
}

// Other settings start the evidence again. Changed twice within ten minutes, the autoscaler is without evidence for one decision each time: the replay
// for the settings before does not delay the next one. A request that failed is not repeated sooner for them. While a replay is due, the message says
// when it comes. After a restart nothing is due, and nothing is announced.
func TestANewBasisIsReplayedAtOnceUnlessTheLastRequestFailed(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	tune := func() { f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas++ }) }
	want := func(m int, asked int32, reason, message string) {
		t.Helper()
		before := rec.asked.Load()
		st := f.shopWants(t, "tuned", m, reason)
		answered := asked > before && rec.fail == nil // then the replay is already published
		if rec.asked.Load() != asked || !strings.HasSuffix(st.Message, message) || (st.History != nil) != (answered || reason == "NetBenefit") {
			t.Fatalf("minute %d: asked %d times, %+v; want %d and %q", m, rec.asked.Load(), st, asked, message)
		}
	}
	want(0, 1, "EvidenceCollecting", replayIsDue)
	want(1, 1, "NetBenefit", "")
	tune()
	want(2, 2, "EvidenceCollecting", replayIsDue)
	want(3, 2, "NetBenefit", "")
	tune()
	rec.fail = unavailable
	want(4, 3, "EvidenceCollecting", replayIsDue)
	want(5, 3, "EvidenceCollecting", "; no replay of the recorded demand: DataUnavailable; the next try is after 12:14 UTC")
	rec.fail = nil
	for m := 6; m < 14; m++ {
		tune()
		want(m, 3, "EvidenceCollecting", "; the recorded demand is replayed after 12:14 UTC")
	}
	want(14, 4, "EvidenceCollecting", "; the recorded demand is replayed after 12:14 UTC")
	want(15, 4, "NetBenefit", "")
	f.restart()
	want(16, 4, "NetBenefit", "")
	f.evidence(t).days = nil
	if st := f.shopWants(t, "nothing is due", 17, "EvidenceCollecting"); strings.Contains(st.Message, "replay") {
		t.Fatalf("nothing is due: %+v", st)
	}
}

// A short recording is an answer and no failure: its days count, the report says how short it is, and the message no longer names the failure before it.
func TestAShortRecordingCountsAsFarAsItGoes(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	rec.fail = unavailable
	f.minute(t, 0)
	rec.fail = nil
	rec.edit = func(_ v2Request, h *centralHistory) { // the store holds the last three days, from 2026-11-03T12:09Z on
		clear(h.RPS[:len(h.RPS)-3*1440])
		h.Base = naiveBase(h, 120)
	}
	if st := f.minute(t, 10); !strings.Contains(st.Message, "no replay of the recorded demand:") {
		t.Fatalf("the failure is named until an answer comes: %+v", st)
	}
	st := f.shopWants(t, "three days", 11, "EvidenceCollecting")
	if len(st.Days) != 3 || st.Days[0].Date != "2026-11-03" || st.Days[1].MeasuredSeconds != 86340 || strings.Contains(st.Message, "no replay") ||
		!strings.HasPrefix(st.Message, "1 of the last 7 UTC days ") ||
		!strings.Contains(st.Message, "2026-11-03 49 % (12.2 h missing), 2026-11-04 100 % (no forecast for 12.1 h), 2026-11-05 100 %") {
		t.Fatalf("%+v", st)
	}
	if want := "too little to judge: 2 of the last 14 UTC days were measured for at least 90 %, without the outages; a day is judged after 3 as evidence, each with a " +
		"forecast for at least half of it, which comes from the same hours of the day before"; st.History.Summary != want {
		t.Fatalf("%s\nwant %s", st.History.Summary, want)
	}
}

// shopWorld is an operator, with its cluster and the forecasting service, to which something happens.
type shopWorld struct {
	*v2Fixture
	rec *recording
	t   *testing.T
}

func (w shopWorld) looks(minutes ...int) { w.t.Helper(); w.shopLooks(w.t, minutes...) }

// Whatever happens to the operator in a night and a day, afterwards it knows the same days as one to which nothing happened, for all of them come from the
// recording, and it decides the same. Nothing of an earlier replay is among them. It is so for another process, too.
func TestWhateverHappensToTheOperatorItKnowsTheSameDays(t *testing.T) {
	calculates(t)
	const day, next = shopMidnight, shopMidnight + shopDay // the first minutes of 2026-11-07, on which it happens, and of the day after it
	allDay := []int{2, 3, day, day + 5, day + 700, next - 1, next, next + 10}
	otherwise := func(change func(*autoscalerv1alpha1.PredictiveAutoscalerSpec)) func(shopWorld) {
		return func(w shopWorld) {
			good := w.pa(w.t).Spec
			w.edit(w.t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { change(&a.Spec) })
			w.looks(allDay...)
			w.edit(w.t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
		}
	}
	// For a quarter of an hour at noon of the day the clock is wrong by so many minutes. When it is the operator's alone, the service refuses. When it is
	// everybody's, the store has nothing for the time that it skips. After it was put right the recording is asked for again. Because it went back, before or after that, the
	// forecast is out until the operator has watched a whole day.
	out := false
	wrongClock := func(minutes int, everybody bool) func(shopWorld) {
		return func(w shopWorld) {
			w.looks(day+5, day+700)
			right := w.rec.edit
			if w.stub.set("status:422", 0); everybody {
				w.stub.set("collecting", 100)
				w.rec.edit = func(q v2Request, h *centralHistory) {
					right(q, h)
					for i := range h.RPS {
						if at := (h.Start + int64(i)*h.Interval - v2Origin.Unix()) / 60; at > day+700 && at <= day+700+int64(minutes) {
							h.RPS[i], h.Base[i] = nil, nil
						}
					}
				}
			}
			w.looks(day+701+minutes, day+702+minutes, day+714+minutes)
			w.rec.edit = right
			w.stub.set("collecting", 100)
			w.looks(day+716, day+730, day+731)
			out = true
		}
	}
	var want *autoscalerv1alpha1.CentralForecastStatus
	for _, tc := range []struct {
		name    string
		happens func(shopWorld)
	}{
		{"nothing", func(w shopWorld) { w.looks(day+5, day+700, next+5) }},
		{"it is away for the night", func(w shopWorld) { w.looks(60, day+400, day+401) }},
		{"it is away all the time", func(shopWorld) {}},
		{"it is restarted before every decision at midnight", func(w shopWorld) {
			for _, m := range []int{next - 1, next, next + 5, next + 6} {
				w.restart()
				w.looks(m)
			}
		}},
		{"its clock is two days ahead", wrongClock(2*shopDay, false)},
		{"its clock is ten days behind", wrongClock(-10*shopDay, false)},
		{"all clocks are ahead over midnight", wrongClock(750, true)},
		{"all clocks are ten days behind", wrongClock(-10*shopDay, true)},
		{"the query is invalid", otherwise(withoutForecast["the metric query is invalid"])},
		{"forecasting is switched off", otherwise(withoutForecast["forecasting is switched off"])},
		{"other settings", otherwise(func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.MaxReplicas++ })},
		{"central forecasts are switched off", otherwise(func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Behavior.CentralForecast = nil })},
		{"the service does not answer", func(w shopWorld) {
			w.stub.set("status:503", 0)
			w.looks(allDay...)
			w.stub.set("collecting", 100)
		}},
		{"the service has no recorded demand", func(w shopWorld) {
			w.rec.fail = unavailable
			w.looks(day+5, day+700)
			w.rec.fail = nil
		}},
		{"the operator cannot read the rate", func(w shopWorld) {
			vmServer(w.t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
			w.looks(allDay...)
			vmServer(w.t, rateBody(w.t, "3000"), 200)
		}},
		{"the store had lost its past, and has it again", func(w shopWorld) {
			right := w.rec.edit
			w.rec.edit = func(_ v2Request, h *centralHistory) { clear(h.RPS[:len(h.RPS)-600]); clear(h.Base) }
			w.looks(day+5, day+700)
			w.rec.edit = right
		}},
	} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		rec.edit = func(_ v2Request, h *centralHistory) { // on this day the store has a gap, and the forecast is too high for a while
			shopRecorded(h, "2026-11-07", func(minute int, rps, base *float64) (*float64, *float64) {
				switch {
				case minute >= 600 && minute < 700:
					return nil, nil
				case minute >= 300 && minute < 330:
					return f64(50), f64(80)
				}
				return rps, base
			})
		}
		f.minute(t, 0)
		f.shopWants(t, "setup", 1, "NetBenefit")
		out = false
		tc.happens(shopWorld{f, rec, t})
		f.minute(t, next+20)
		at := next + 31
		if out {
			f.shopWants(t, tc.name, at, "EvidenceCollecting")
			f.evidence(t).live = watchedDay("2026-11-07")
			at++
		}
		st := f.shopWants(t, tc.name, at, "NetBenefit")
		if want == nil {
			if d := dayOf(st.Days, "2026-11-07"); len(st.Days) != 7 || d.MeasuredSeconds != 86340-100*60 || d.ExtraReplicaSeconds < 2*1800 {
				t.Fatalf("setup: %+v", st.Days)
			}
			want = st
		}
		if !reflect.DeepEqual(st.Days, want.Days) || !reflect.DeepEqual(st.History.Days[:8], want.History.Days[:8]) || len(st.Outages) != 0 {
			t.Errorf("%s: it knows %+v, want %+v; outages %+v", tc.name, st.Days, want.Days, st.Outages)
		}
		asked := rec.asked.Load()
		f.restart()
		if again := f.shopWants(t, tc.name+", after a restart", at+1, "NetBenefit"); !reflect.DeepEqual(again.Days, st.Days) || rec.asked.Load() != asked {
			t.Errorf("%s, after a restart: asked %d times, was %d, %+v", tc.name, rec.asked.Load(), asked, again.Days)
		}
	}
}

// Somebody switches forecasting off, or breaks the query, or there is no lead, and pods go out of service. The evidence stands still, but the operator still
// sees the pods: the outage is written down and published from the look before it to the look after it, also when the operator is restarted right before it,
// in it or right after it. So it is before the first lead, when nothing was ever replayed. An outage at the very first look begins 150 seconds before that.
// A clock that is ahead at the look after it makes it seem longer, which can only keep the forecast out. On the next day nothing that was recorded in it
// counts.
func TestAnOutageIsWrittenDownWithoutTheForecast(t *testing.T) {
	calculates(t)
	const noLead = "there is no lead"
	leaves := maps.Clone(withoutForecast)
	leaves[noLead] = func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Behavior.Startup = nil }
	type row struct {
		why            string
		first          bool // the outage is there at the first look, and nothing was ever replayed
		restart, ahead int  // before this minute (0: never), and how many minutes the clock is ahead at the look after the outage
	}
	rows := []row{{noLead, true, 0, 0}, {noLead, true, 1, 0}, {noLead, true, 5, 90}, {noLead, true, 0, 690}}
	for why := range leaves {
		for _, restart := range []int{0, 3, 7, 12} {
			rows = append(rows, row{why, false, restart, 0})
		}
	}
	for _, tc := range rows {
		f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		serve := serveReplicaSetPods(t, f)
		setReplicas(t, f.r, f.req, 7)
		good, before := f.pa(t).Spec, &autoscalerv1alpha1.CentralForecastStatus{ServedReplicas: 5}
		from, begins, outage := 0, -2, firstLook // the look that finds the outage, and the first minute of the recording that touches it
		if !tc.first {
			f.minute(t, 0)
			before = f.shopWants(t, "setup", 1, "NetBenefit")
			from, begins, outage = 3, 3, func(until int) autoscalerv1alpha1.CentralForecastSpan { return span(2, until) }
		}
		if f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { leaves[tc.why](&a.Spec) }); !tc.first {
			f.minute(t, 2)
		}
		serve(lostPods(2)...)
		setReadyPods(t, f.r, f.req, 5)
		for m := from; m <= 12; m++ {
			if m == tc.restart {
				f.restart()
			}
			at, want := m, before.DeepCopy()
			if want.InOutage = m < 12; m == 12 {
				serve()
				setReadyPods(t, f.r, f.req, 7)
				at, want.ServedReplicas = m+tc.ahead, 7
			}
			st := f.minute(t, at)
			want.InUse, want.Reason, want.Message, want.LastLook, want.Outages, want.PublishedBy = false, "NotEvaluated", st.Message, st.LastLook, st.Outages, f.r.process
			if !reflect.DeepEqual(st, want) || strings.HasSuffix(st.Message, "; the evidence so far is kept") == tc.first || !st.LastLook.Time.Equal(f.now) ||
				!sameSpans(st.Outages, outage(at)) { // nothing else goes on
				t.Fatalf("%+v, minute %d: %+v, want %+v", tc, m, st, want)
			}
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
		if !tc.first {
			if st := f.shopWants(t, fmt.Sprintf("%+v, afterwards", tc), 13, "NetBenefit"); !reflect.DeepEqual(st.Days, before.Days) {
				t.Errorf("%+v, afterwards: %+v", tc, st.Days)
			}
		}
		seconds, reason := 86340-60*int64(13+tc.ahead-begins+1), "NetBenefit" // the last minute that touches it is the one after the last look
		if seconds < centralMinMeasured {
			reason = "EvidenceCollecting"
		}
		f.minute(t, shopMidnight+5)
		st := f.shopWants(t, fmt.Sprintf("%+v, the next day", tc), shopMidnight+6, reason)
		if got := dayOf(st.Days, "2026-11-06").MeasuredSeconds; got != seconds || !sameSpans(st.Outages, outage(12+tc.ahead)) {
			t.Errorf("%+v, the next day: %d s, want %d, %+v", tc, got, seconds, st.Outages)
		}
	}
}

// Twenty minutes of outage, and the next day the autoscaler scales another Deployment by another query, whose recording says that the forecast lost
// yesterday. Nobody finds out which of the recordings the outage is in. Whichever way leads there, before the first lead or after it, the week is
// replayed anew, the outage is still known, and the forecast stays out today. Tomorrow the week decides, and the loss is still part of it: at a lower
// price it is more than the other days pay for.
func TestEveryWayToAnotherWorkloadEndsTheSame(t *testing.T) {
	calculates(t)
	const before, after, invalid = "sum(rate(requests_total[2m]))", "sum(rate(other_total[2m]))", `sum(rate(other_total{app="{{ .Nme }}"}[2m]))`
	type step struct {
		retarget bool
		query    string
	}
	want := map[int]*autoscalerv1alpha1.CentralForecastStatus{}
	for name, steps := range map[string][]step{
		"at once":                  nil,
		"through an invalid query": {{false, invalid}},
		"through an invalid query for the other Deployment": {{true, invalid}},
		"the query first":                             {{false, after}},
		"the Deployment first":                        {{true, before}},
		"the Deployment first, then an invalid query": {{true, before}, {true, invalid}},
	} {
		for _, lead := range []bool{false, true} { // before it; without one, the operator is restarted before every step
			f, rec, other := outageThenAnother(t, ownQuery(before), lead, 5)
			rec.edit = func(_ v2Request, h *centralHistory) { // yesterday needed the same all day, and the forecast asked for more
				shopRecorded(h, "2026-11-06", func(int, *float64, *float64) (*float64, *float64) { return f64(50), f64(80) })
			}
			f.minute(t, 21) // the look that ends the outage
			for i, s := range append(slices.Clone(steps), step{true, after}) {
				if f.point(t, map[bool]string{true: other}[s.retarget], ownQuery(s.query)); !lead {
					f.restart()
				}
				if f.minute(t, 1440-len(steps)+i); (f.pa(t).Status.MetricSource == nil) != (s.query == invalid) {
					t.Fatalf("setup: %s, step %d: %+v", name, i, f.pa(t).Status.MetricSource)
				}
			}
			for _, on := range []struct {
				minute int
				reason string
			}{{1441, "NoNetBenefit"}, {2881, "NetBenefit"}, {2882, "NoNetBenefit"}} {
				if on.minute == 2881 {
					f.minute(t, 2880)
				} else if on.minute == 2882 {
					f.shopPrice(t, 20)
				}
				st := f.shopWants(t, fmt.Sprintf("%s, a lead %v", name, lead), on.minute, on.reason)
				if st.PublishedBy = ""; want[on.minute] == nil {
					want[on.minute] = st
				}
				if day := dayOf(st.Days, "2026-11-06"); !reflect.DeepEqual(st, want[on.minute]) || !sameSpans(st.Outages, firstLook(21)) ||
					day.MeasuredSeconds != 86340-25*60 || day.ExtraReplicaSeconds < 80000 || dayOf(st.Days, "2026-11-05").MeasuredSeconds != 86340 {
					t.Errorf("%s, a lead %v, minute %d: outages %+v, days %+v, want %+v", name, lead, on.minute, st.Outages, st.Days, want[on.minute])
				}
			}
		}
	}
}

// Somebody makes a typing error in the name of the Deployment or in the query, and corrects it later. The pods have served all the time. A new
// autoscaler loses nothing by it: the recorded demand is asked for with the first forecast for what is right, and the next decision uses it. So it is
// when a later change has the error in the query. When it has it in the name, that is an outage for as long as nobody sees the pods.
func TestACorrectedErrorLosesNothing(t *testing.T) {
	const noDeployment = "a Deployment that does not exist"
	for name, wrong := range map[string]func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
		"a metric that does not exist": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
			s.Metrics.Requests.Source = ownQuery("sum(rate(request_total[2m]))")
		},
		"an invalid query": withoutForecast["the metric query is invalid"],
		noDeployment:       func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Name = "wbe" },
	} {
		for _, restart := range []bool{false, true} {
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				fewDays(a)
				a.Spec.Metrics.Requests.Source = ownQuery("sum(rate(requests_total[2m]))")
			})
			setReplicas(t, f.r, f.req, 5)
			good := f.pa(t).Spec
			write := func(spec func(*autoscalerv1alpha1.PredictiveAutoscalerSpec), answer string) {
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { spec(&a.Spec) })
				if f.stub.set(answer, 100); restart {
					f.restart()
				}
			}
			var outages []autoscalerv1alpha1.CentralForecastSpan
			correct := func(asked int32, minute int, yesterday string, seconds int64) {
				write(func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { *s = good }, "collecting")
				f.minute(t, minute)
				st := f.shopWants(t, fmt.Sprintf("%s, a restart %v", name, restart), minute+1, "NetBenefit")
				if got := dayOf(st.Days, yesterday).MeasuredSeconds; rec.asked.Load() > asked || !sameSpans(st.Outages, outages...) || got != seconds {
					t.Errorf("%s, a restart %v, minute %d: asked %d times, %+v, %d s of yesterday", name, restart, minute+1, rec.asked.Load(), st.Outages, got)
				}
			}
			write(wrong, "503 HistoryInsufficient") // the store has no such series
			for m := 0; m < 15; m += 2 {
				if st := f.minute(t, m); st == nil || st.InUse || len(st.Days)+len(st.Outages) != 0 {
					t.Fatalf("%s, minute %d: %+v", name, m, st)
				}
			}
			correct(1, 15, "2026-11-05", 86340)
			write(wrong, "503 HistoryInsufficient")
			f.minute(t, 17)
			today := int64(86340)
			if name == noDeployment {
				outages, today = append(outages, span(16, 25)), today-10*60
			}
			correct(2, 25, "2026-11-05", 86340)
			correct(3, 1440, "2026-11-06", today)
		}
	}
}

// An autoscaler with evidence that allows the forecast, and an outage that goes on, is deleted and created again under its name, and no reconcile has seen
// it gone. The other object has evidence of its own: none, also for a process that had not known the first one. But when a backup brings its status
// back with it, everything goes on.
func TestAnotherAutoscalerOfThatNameHasEvidenceOfItsOwn(t *testing.T) {
	for _, backup := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			name := fmt.Sprintf("a backup %v, a restart %v", backup, restart)
			f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			serve := serveReplicaSetPods(t, f)
			setReplicas(t, f.r, f.req, 7)
			f.minute(t, 0)
			serve(lostPods(2)...)
			setReadyPods(t, f.r, f.req, 5)
			if st := f.shopWants(t, "setup", 1, "NetBenefit"); !st.InOutage || !sameSpans(st.Outages, span(0, 1)) {
				t.Fatalf("setup: %+v", st)
			}
			serve()
			setReadyPods(t, f.r, f.req, 7)
			ctx, old := context.Background(), f.pa(t)
			if err := f.r.Delete(ctx, old.DeepCopy()); err != nil {
				t.Fatal(err)
			}
			next := &autoscalerv1alpha1.PredictiveAutoscaler{Spec: old.Spec}
			next.ObjectMeta = metav1.ObjectMeta{Name: old.Name, Namespace: old.Namespace, UID: "another", Generation: 1}
			if err := f.r.Create(ctx, next); err != nil {
				t.Fatal(err)
			}
			if backup {
				next.Status = old.Status
				if err := f.r.Status().Update(ctx, next); err != nil {
					t.Fatal(err)
				}
			}
			if restart {
				f.restart()
			}
			rec.fail = unavailable
			f.minute(t, 3)
			if backup {
				if st := f.shopWants(t, name, 4, "NetBenefit"); len(st.Days) != 7 || !sameSpans(st.Outages, span(0, 3)) || rec.asked.Load() != 1 {
					t.Errorf("%s: asked %d times, %+v", name, rec.asked.Load(), st)
				}
			} else if st := f.shopWants(t, name, 4, "EvidenceCollecting"); st.History != nil || len(st.Days)+len(st.Outages) != 0 || len(st.Live) != 1 ||
				st.Live[0].MeasuredSeconds != 60 {
				t.Errorf("%s: %+v", name, st)
			}
			f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas++ })
			f.minute(t, 5)
			e := f.evidence(t) // it knows whose it is after a change of the settings, too
			if f.minute(t, 6); e.uid != "another" || f.evidence(t) != e {
				t.Errorf("%s: the evidence of %q goes on as %+v", name, e.uid, f.evidence(t))
			}
		}
	}
}

// evidenceBasis is the identity that the evidence of a has: with the present rule's name, or (old) with the one before.
func evidenceBasis(a *autoscalerv1alpha1.PredictiveAutoscaler, old bool) string {
	id := map[string]interface{}{"schema": "central-forecast-evidence/v5", "policy_schema": v2PolicySchema,
		"target_uid": a.Status.MetricSource.TargetUID, "query_sha256": a.Status.MetricSource.SHA256,
		"settings_sha256": a.Status.Prediction.SettingsSHA256, "lead_basis": a.Status.Prediction.LeadBasis,
		"min": int64(a.Spec.MinReplicas), "max": int64(a.Spec.MaxReplicas), "capacity_rpm": v2FormatRPS(600), "headroom_percent": int64(10),
		"demand_memory_seconds": int64(0), "max_extra_replicas": int64(2), "max_extra_percent": int64(50)}
	if old {
		id["schema"] = "central-forecast-evidence/v4"
	}
	return v2Hash(id)
}

// The operator is upgraded, and it judges by other rules. What the days said under the old ones says nothing: the days that paid go, and what the
// operator had compared itself. The week is replayed under the new rules, and the outages are still known.
func TestEvidenceOfTheOldRuleStartsAgain(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	f.minute(t, 0)
	f.evidence(t).know(f.now, goodDays(f.now, 600, 60000))
	noon := time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)
	f.evidence(t).outages = timeSpans{{noon, noon.Add(15 * time.Minute)}}
	if st := f.shopWants(t, "setup", 1, "NetBenefit"); len(st.Days) != 3 || len(st.Live) != 1 {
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
	f.restart()
	rec.before = func() {
		if st := f.pa(t).Status.CentralForecast; st.Basis != evidenceBasis(a, false) || st.History != nil || len(st.Days)+len(st.Live) != 0 || len(st.Outages) != 1 {
			t.Errorf("the first decision after the upgrade: %+v", st)
		}
	}
	f.shopWants(t, "after the upgrade", 2, "EvidenceCollecting")
	st := f.shopWants(t, "after the upgrade", 3, "NetBenefit")
	if rec.asked.Load() != 2 || len(st.Days) != 7 {
		t.Fatalf("asked %d times, %+v", rec.asked.Load(), st)
	}
	for _, d := range st.Days {
		want := int64(86340)
		if d.Date == "2026-11-03" {
			want -= 15 * 60
		}
		if d.MeasuredSeconds != want || d.ShortageSavedSeconds == 600 {
			t.Errorf("replayed: %+v", d)
		}
	}
}

// A new autoscaler replays the week with the fallback of five minutes for the start of a pod. By midnight the operator has watched twenty starts of
// twenty seconds. The next replay judges every day of its week by that, also those that were judged before: with pods that start sooner there is less for
// a forecast to save.
func TestAnotherStartTimeJudgesEveryDayAnew(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		fewDays(a)
		a.Spec.Behavior.Startup = &autoscalerv1alpha1.StartupBehavior{FallbackDelaySeconds: int32Ptr(300)}
	})
	rec.edit = func(_ v2Request, h *centralHistory) { // every day is the same, with twice the demand from six to seven in the evening
		for i := range h.RPS {
			h.RPS[i] = f64(50)
			if at := (h.Start + int64(i)*h.Interval) % 86400; at >= 64800 && at < 68400 {
				h.RPS[i] = f64(100)
			}
		}
		h.Base = naiveBase(h, 120)
	}
	serveCurrentReplicaSet(t, f)
	f.minute(t, 0)
	first := f.minute(t, 1)
	for i := range 20 {
		f.r.of(f.req.String()).startup.samples[types.UID(fmt.Sprintf("pod-%d", i))] = startupSample{created: f.now, seconds: 20}
	}
	f.minute(t, shopMidnight+5)
	second := f.minute(t, shopMidnight+6)
	if a, b := first.History.StartupDelaySeconds, second.History.StartupDelaySeconds; a != 300 || b != 25 || len(first.Days) != 7 || len(second.Days) != 7 {
		t.Fatalf("setup: replayed with %d and %d s, %+v, %+v", a, b, first.Days, second.Days)
	}
	for i := range 7 {
		// Both have six pods, for a scale-down leaves room, and the forecast one more: in the minute of the rise, and until the next ones are Ready.
		if a, b := first.Days[i], second.Days[i]; a.ShortageSavedSeconds != 60+300 || b.ShortageSavedSeconds != 60+25 {
			t.Errorf("with 300 s for a start %+v, with 25 s %+v", a, b)
		}
	}
}

// The API server refuses every write, so the reconcile ends early each time. The forecast is in use all the same, and all that is said about it says so.
// What the evidence saw meanwhile, here an outage, is published: another process goes on from it. The recorded demand is asked for, as the first
// message says. When central forecasts are switched off, nothing of it is published any more.
func TestTheEvidenceIsPublishedWhileTheWriteFails(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
	serve := serveReplicaSetPods(t, f)
	setReplicas(t, f.r, f.req, 7)
	vmServer(t, rateBody(t, "6000"), 200) // needs ten
	f.stub.set("collecting", 200)
	failingScaleWrites(f.r, -1)
	for m := 0; m <= 30; m++ {
		var outages []autoscalerv1alpha1.CentralForecastSpan
		switch m {
		case 10:
			serve(lostPods(2)...)
			setReadyPods(t, f.r, f.req, 5)
		case 15:
			f.restart()
		case 20:
			serve()
			setReadyPods(t, f.r, f.req, 7)
		}
		if m >= 10 {
			outages = append(outages, span(9, min(m, 20)))
		}
		st, p, c := f.minute(t, m), f.pa(t).Status.Prediction, f.cond(t, "PredictionReady")
		if action := lastDecision(t, f.path).Action; action != "scale_error" || f.cond(t, "Ready").Reason != "ScalingError" {
			t.Fatalf("setup, minute %d: %s, %+v", m, action, f.cond(t, "Ready"))
		}
		live := int64(60 * (min(m, 9) + max(0, m-20))) // nothing is compared from the look before the outage on up to the look after it
		if !st.LastLook.Time.Equal(f.now) || rec.asked.Load() != 1 || !sameSpans(st.Outages, outages...) || st.InOutage != (m >= 10 && m < 20) ||
			dayOf(st.Live, "2026-11-06").MeasuredSeconds != live {
			t.Fatalf("minute %d: asked %d times, live %+v, want %d s, %+v", m, rec.asked.Load(), st.Live, live, st.Outages)
		}
		if want := m > 0; st.InUse != want || p.Eligible != want || (c.Status == "True") != want || p.Reason != st.Reason || c.Reason != st.Reason ||
			want && c.Message != "the central forecast may raise the decision: "+st.Message || !want && !strings.HasSuffix(st.Message, replayIsDue) {
			t.Fatalf("minute %d: in use %v (%s), eligible %v (%s), %+v", m, st.InUse, st.Reason, p.Eligible, p.Reason, c)
		}
	}
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Behavior.CentralForecast = nil })
	if st := f.minute(t, 31); st != nil || f.cond(t, "Ready").Reason != "ScalingError" {
		t.Fatalf("switched off: %+v, %+v", st, f.cond(t, "Ready"))
	}
}

// The Deployment is at 0 for a weekend. The day after it has no forecast for the hours that had no traffic on the day before, and when more than a tenth of
// it is missing itself, nobody can say what the forecast would have done. So the forecast is in use again from the first day on whose yesterday is
// known and that has three days of evidence in the week before it: on Tuesday, or on Wednesday when the Deployment is at 0 from Friday evening to
// Monday morning.
func TestAfterAWeekendAtZeroTheForecastComesBack(t *testing.T) {
	const saturday, monday = shopMidnight, shopMidnight + 2*shopDay
	for _, tc := range []struct {
		from, until int      // the Deployment is at 0
		zero        *float64 // what the store has for that time
		used        []bool   // from Monday to Friday, in the morning
	}{
		{0, 0, nil, []bool{true, true, true, true, true}},
		{saturday, monday, nil, []bool{false, true, true, true, true}},
		{saturday, monday, f64(0), []bool{false, true, true, true, true}},
		{360, monday + 360, f64(0), []bool{false, false, true, true, true}},
	} {
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		rec.edit = func(_ v2Request, h *centralHistory) {
			for i := range h.RPS {
				if m := int(h.Start+int64(i)*h.Interval-v2Origin.Unix()) / 60; m > tc.from && m <= tc.until {
					h.RPS[i] = tc.zero
				}
			}
			h.Base = naiveBase(h, 120)
		}
		setReplicas(t, f.r, f.req, 7)
		f.minute(t, 0)
		f.shopWants(t, "setup", 1, "NetBenefit")
		if tc.until > 0 {
			f.minute(t, tc.from-1)
			setReplicas(t, f.r, f.req, 0)
			for _, m := range []int{tc.from, tc.from + 700, tc.until - 1} {
				if st := f.minute(t, m); st.Reason != "NotEvaluated" || !st.InOutage {
					t.Fatalf("at 0: %+v", st)
				}
			}
			setReplicas(t, f.r, f.req, 7)
			f.minute(t, tc.until)
		}
		for i, used := range tc.used {
			at, reason := monday+i*shopDay+480, "EvidenceCollecting"
			if used {
				reason = "NetBenefit"
			}
			f.minute(t, at)
			f.shopWants(t, fmt.Sprintf("%+v, day %d from Monday on", tc, i), at+1, reason)
		}
	}
}

// A new application has no yesterday. Until its traffic is a day old the forecasting service answers that it knows none. The first whole day is evidence
// when it has a forecast for at least half of the day, so when the application came before noon. After three days of evidence the forecast is used.
func TestANewApplicationHasTheForecastAfterThreeWholeDays(t *testing.T) {
	for came, days := range map[int]int{10: 4, 13: 5} { // the hour of 2026-11-06, and how many days later the forecast is used first
		f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
		rec.edit = func(_ v2Request, h *centralHistory) {
			for i := range h.RPS {
				if h.Start+int64(i)*h.Interval < v2Origin.Unix()+int64(came-12)*3600 {
					h.RPS[i] = nil
				}
			}
			h.Base = naiveBase(h, 120)
		}
		f.stub.set("503 HistoryInsufficient", 0)
		f.shopLooks(t, 60, 61, 62, shopMidnight+5)
		if rec.asked.Load() != 0 {
			t.Fatalf("without a yesterday: asked %d times", rec.asked.Load())
		}
		f.stub.set("collecting", 100)
		for day := range days { // the look is right after the application is so many days old
			at, reason := shopMidnight+day*shopDay+60*came+5, "EvidenceCollecting"
			if day == days-1 {
				reason = "NetBenefit"
			}
			f.minute(t, at)
			if st := f.shopWants(t, fmt.Sprintf("it came at %d h", came), at+1, reason); !strings.HasPrefix(st.Message, fmt.Sprint(max(0, day+4-days), " ")) {
				t.Errorf("it came at %d h, day %d: %s", came, day, st.Message)
			}
		}
	}
}

// One of three pods is not Ready for six minutes on every day, and the two others serve all of the traffic meanwhile. The days are replayed without and
// with these minutes, and they stay evidence.
func TestAPodThatRestartsEveryDayHidesNoDay(t *testing.T) {
	f, _ := recordingHarness(t, autoscalerv1alpha1.ModeRecommend, fewDays)
	serve := serveReplicaSetPods(t, f)
	setReplicas(t, f.r, f.req, 3)
	for day := range 4 {
		for m := 120; m <= 128; m++ {
			if serve(); m > 120 && m < 127 {
				serve(lostPods(1)...)
				setReadyPods(t, f.r, f.req, 2)
			} else {
				setReadyPods(t, f.r, f.req, 3)
			}
			f.minute(t, day*shopDay+m)
		}
	}
	f.minute(t, 4*shopDay)
	st := f.shopWants(t, "a pod restarts every day", 4*shopDay+1, "NetBenefit")
	if !strings.HasPrefix(st.Message, "7 days of evidence") || len(st.Outages) != 4 {
		t.Errorf("%s, %+v", st.Message, st.Outages)
	}
	for _, date := range []string{"2026-11-06", "2026-11-07", "2026-11-08", "2026-11-09"} {
		if d := dayOf(st.Days, date); d.MeasuredSeconds != 86340-8*60 { // from 14:00:10 to 14:07:10
			t.Errorf("%+v", d)
		}
	}
}

// Ten hours of a day are missing in the store. Whether that day is known, and which days were judged at all, does not depend on the price: the
// report says for each one the same reason for the day after it, the same number of judged days, and the same price from which on the forecast,
// used on all of them, would have paid.
func TestThePriceDoesNotDecideWhichDaysAreJudged(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	rec.edit = func(_ v2Request, h *centralHistory) {
		shopRecorded(h, "2026-10-31", func(minute int, rps, base *float64) (*float64, *float64) {
			if minute >= 300 && minute < 900 {
				return nil, nil
			}
			return rps, base
		})
		h.Base = naiveBase(h, 120)
	}
	summary := regexp.MustCompile(`^(\d+) judged days up to 2026-11-05: .* from a shortageCost of (\d+) on$`)
	var want []string
	reasons := map[string]bool{}
	for i, price := range []int32{120, 1, 7, 5000} {
		f.shopPrice(t, price)
		f.minute(t, 60+10*i) // the first whole day has no forecast before one o'clock, so it is no evidence for any of them
		h := f.minute(t, 60+10*i+1).History
		if h == nil || h.ShortageCost != price {
			t.Fatalf("setup, a price of %d: %+v", price, h)
		}
		got := summary.FindStringSubmatch(h.Summary)
		if got == nil {
			t.Fatalf("a price of %d: %s", price, h.Summary)
		}
		if got = got[1:]; want == nil {
			want = got
		}
		var judged int
		for _, d := range h.Days {
			if reasons[d.Reason] = true; d.Reason != "EvidenceCollecting" && d.MeasuredSeconds >= centralMinMeasured { // a whole day
				judged++
			}
			if d.Date == "2026-11-01" && d.Reason != "EvidenceCollecting" {
				t.Errorf("a price of %d: %s on the day after one that is not known", price, d.Reason)
			}
		}
		if !slices.Equal(got, want) || got[0] != fmt.Sprint(judged) {
			t.Errorf("a price of %d: %d days were judged: %s, want %v", price, judged, h.Summary, want)
		}
	}
	if len(reasons) != 3 {
		t.Errorf("setup: %v", reasons)
	}
}

// shopRun is a shop, through Reconcile, from noon of 2026-11-06 on. The recording, the live rate and the live forecast come from its demand. While pods are
// out, those that are left serve 40 % of it.
type shopRun struct {
	*v2Fixture
	serve    func(...podSpec)
	demand   func(m, ofDay int) float64 // in pods, in minute m, which is this one of its day
	from, to int                        // the pods are out from this minute on, and all of them are back at that one
	gone     int                        // the pods that are out are deleted after so many minutes
	window   int64                      // the minutes over which the query takes the rate
	calm     bool                       // no pod is ever out
	unseen   bool                       // they are out, and to the operator all of them look Ready
	silent   func(m int) bool           // the forecasting service does not answer (nil: it always does)
	last     bool                       // the last decision: five pods are needed, and the forecast asks for more
	lead     int64                      // in seconds, how far the forecast looks ahead (0: not known before the first look)
}

const shopLoss = shopMidnight + shopDay // the first minute of 2026-11-08

// shopWave is a daily wave of 14 to 26 pods with a rise of 40 % for 25 minutes at six in the evening, which yesterday foresees. On 2026-11-07 there are
// 50 % more visitors from noon to four, and on the day after it the forecast waits for them in vain: it loses.
func shopWave(m, ofDay int) float64 {
	pods := 20 + 6*math.Sin(2*math.Pi*float64(ofDay-480)/1440)
	if ofDay >= 1080 && ofDay < 1105 {
		pods *= 1.4
	}
	if m >= shopLoss-720 && m < shopLoss-480 {
		pods *= 1.5
	}
	return pods
}

// shopRises needs five pods, and twice as many for 25 minutes every three hours, first at one in the morning. On 2026-11-07 it needs twice as many from six
// to ten, too, and on the day after it the forecast waits for that in vain.
func shopRises(m, ofDay int) float64 {
	if rise := ofDay % 180; rise >= 60 && rise < 85 || m >= shopMidnight+360 && m < shopMidnight+600 {
		return 10
	}
	return 5
}

func newShopRun(t *testing.T, price int32) *shopRun {
	t.Helper()
	// The allowances for waiting are in real time, and here a day passes in seconds.
	shortWaits(t, waitPolicy{Request: 5 * time.Second, Fleet: time.Millisecond, Key: time.Millisecond, Minimum: time.Millisecond})
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		fewDays(a)
		a.Spec.MaxReplicas, a.Spec.Behavior.CentralForecast.ShortageCost = 60, price
	})
	w := &shopRun{v2Fixture: f, serve: serveReplicaSetPods(t, f), demand: shopWave, gone: 5, window: 1}
	rec.edit = func(_ v2Request, h *centralHistory) {
		for i := range h.RPS {
			h.RPS[i] = f64(w.rate(h.Start + int64(i)*h.Interval))
		}
		h.Base = naiveBase(h, 120)
	}
	store := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		v := 50.0
		if !w.last {
			v = w.rate(f.now.Truncate(time.Minute).Unix())
		}
		_, _ = fmt.Fprintf(rw, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%g"]}]}}`, v)
	}))
	t.Cleanup(store.Close)
	t.Setenv("VICTORIAMETRICS_URL", store.URL)
	setReplicas(t, f.r, f.req, 7)
	return w
}

// rate is what the store has for a time, in requests per second: the mean of what was served in the last minutes.
func (w *shopRun) rate(at int64) (sum float64) {
	for ts := at; ts > at-60*w.window; ts -= 60 {
		m := int(ts-v2Origin.Unix()) / 60
		pods := w.demand(m, int(ts/60%1440))
		if !w.calm && m >= w.from && m < w.to {
			pods *= 0.4
		}
		sum += 10 * pods / float64(w.window)
	}
	return sum
}

// look is the reconcile of minute m, and what it publishes.
func (w *shopRun) look(t *testing.T, m int) *autoscalerv1alpha1.CentralForecastStatus {
	t.Helper()
	w.looks(t, m, m, 1)
	return w.pa(t).Status.CentralForecast
}

func (w *shopRun) looks(t *testing.T, from, to, step int) {
	t.Helper()
	for m := from; m <= to; m += step {
		w.at(10 + 60*m)
		if !w.calm && !w.unseen {
			w.servePods(t, m)
		}
		forecast := 80.0
		if !w.last {
			forecast = 0
			for k := int64(1); k <= max(w.lead, 60)/60; k++ { // yesterday's highest rate of the window
				forecast = max(forecast, w.rate(w.now.Truncate(time.Minute).Unix()-86400+60*k))
			}
		}
		if w.stub.set("collecting", forecast/0.8); w.now.Before(v2Origin) { // the service's own clock is right, and it refuses
			w.stub.set("status:422", 0)
		} else if w.silent != nil && w.silent(m) {
			w.stub.set("status:503", 0)
		}
		w.events()
		if reconcileOnce(t, w.r, w.req); w.lead == 0 {
			w.lead = int64(w.pa(t).Status.Prediction.Lead.Seconds)
		}
	}
}

// servePods makes a third of the pods not Ready while they are out. After some minutes these are deleted, as those of a node that died, and their
// successors start.
func (w *shopRun) servePods(t *testing.T, m int) {
	t.Helper()
	var pods []podSpec
	ready := int(*targetOf(t, w.v2Fixture).Spec.Replicas)
	if m >= w.from && m < w.to {
		pods = lostPods((ready + 2) / 3)
		ready -= len(pods)
		for i := range pods {
			if m >= w.from+w.gone {
				pods[i].terminating = true
				pods = append(pods, podSpec{name: fmt.Sprintf("new-%d", i), hash: "h", createdAgo: -time.Duration(w.from+w.gone) * time.Minute})
			}
		}
	}
	w.serve(pods...)
	setReadyPods(t, w.r, w.req, ready)
}

// watchOutage are the looks from right before the outage to the one after it.
func (w *shopRun) watchOutage(t *testing.T) {
	t.Helper()
	w.looks(t, w.from-2, w.from, 1)
	w.looks(t, w.from+1, w.to-1, max(1, (w.to-w.from)/10))
	w.look(t, w.to)
}

// nextDay is the verdict of 2026-11-09.
func (w *shopRun) nextDay(t *testing.T) *autoscalerv1alpha1.CentralForecastStatus {
	t.Helper()
	w.last = true
	w.look(t, shopLoss+shopDay+30)
	return w.look(t, shopLoss+shopDay+31)
}

// allowedFrom is the lowest shortageCost at which the forecast may be used now.
func (w *shopRun) allowedFrom(t *testing.T) int32 {
	for price := int32(1); price <= 2000; price++ {
		if use, _, _ := w.evidence(t).verdict(w.now, price); use {
			return price
		}
	}
	return 2001
}

// Every three hours there is a rise that pays for the forecast: so the recording says. In truth the forecasting service did not answer around any of them
// on a day on which the forecast also waited in vain for more visitors, and so it lost. The operator saw the whole day itself. So the forecast stays out
// on the next day, from midnight on, before the replay and after it, also for another process, and also when no write had succeeded. On the day after that
// only the replay decides. When the service answers, the operator's own comparison shows what the recording shows. Whatever it saw, it knows the same days.
func TestALossThatOnlyTheOperatorSawKeepsTheForecastOut(t *testing.T) {
	calculates(t)
	const next = shopLoss + shopDay // the first minute of 2026-11-09
	var days []autoscalerv1alpha1.CentralForecastDay
	for _, silent := range []bool{false, true} {
		w := newShopRun(t, 120)
		w.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.UpdateIntervalSeconds = 120 })
		w.calm, w.demand = true, shopRises
		if silent {
			w.silent = func(m int) bool { return m%180 >= 50 && m%180 < 65 } // from ten minutes before a rise on, until five after it has begun
			failingScaleWrites(w.r, -1)
			w.looks(t, shopLoss-20, next-2, 2)
			w.silent = nil
		} else { // the day up to half past five, and then a replay of the same hours
			w.looks(t, shopLoss-20, shopLoss+330, 2)
			w.shopPrice(t, 121)
			w.look(t, shopLoss+332)
			st := w.look(t, shopLoss+334)
			replayed, live := st.History.Days[len(st.History.Days)-1], dayOf(st.Live, "2026-11-08")
			if saved := replayed.ShortageSeconds - replayed.ShortageWithForecastSeconds; replayed.Date != live.Date || saved < 400 ||
				saved != live.ShortageSavedSeconds || replayed.ReplicaWithForecastSeconds-replayed.ReplicaSeconds != live.ExtraReplicaSeconds {
				t.Errorf("replayed %+v, compared live %+v", replayed, live)
			}
		}
		for _, m := range []int{next, next + 4, next + 6, next + 8, next + 10, next + shopDay + 6, next + shopDay + 8} {
			if m == next+10 {
				w.restart()
			}
			st, out := w.look(t, m), silent && m <= next+10
			if want := map[bool]string{false: "NetBenefit", true: "NoNetBenefit"}[out]; st.Reason != want || st.InUse == out ||
				strings.Contains(st.Message, "; but on 2026-11-08 it lost in the operator's own comparison, with the forecasts that came") != out {
				t.Errorf("a silent service %v, minute %d: %s (%s), want %s; live %+v", silent, m, st.Reason, st.Message, want, st.Live)
			}
			if m == next+8 {
				if days == nil {
					days = st.Days
				}
				if use, reason, detail := w.evidence(t).judge(st.History.To.Time, 120); !use || !reflect.DeepEqual(st.Days, days) {
					t.Errorf("a silent service %v: the replay alone says %s (%s), %+v, want %+v", silent, reason, detail, st.Days, days)
				}
			}
		}
	}
}

// Pods were out for some minutes, on the day on which the forecast lost or right before it. The low rate that is recorded in that time makes
// both virtual fleets smaller, and after it the one with the forecast is short of less: that looks like something the forecast saved. On the
// next day the forecast is out without the outage, and it would be in use if nobody had seen the outage. The operator saw it, so the
// forecast stays out, and no lower price lets it in than without the outage. It is so whatever the operator decided at that time, and whatever
// happened to it. A target that is not there, or at 0, serves nobody either.
func TestNoOutageLetsTheForecastIn(t *testing.T) {
	calculates(t)
	type verdict struct {
		st   *autoscalerv1alpha1.CentralForecastStatus
		pods int32 // that are asked for
		from int32 // the lowest price at which the forecast may be used
	}
	controls := map[string]verdict{} // some rows have the same ones: they depend on the recording alone
	watched := func(t *testing.T, w *shopRun) { w.watchOutage(t) }
	for _, tc := range []struct {
		name                string
		from, minutes, gone int // of the outage
		window              int64
		price               int32
		seen                func(*testing.T, *shopRun)
	}{
		{"an hour on the day of the loss", shopLoss + 540, 60, 5, 1, 200, watched},
		{"ten minutes over midnight", shopLoss - 5, 10, 5, 1, 350, watched},
		{"a node dies, and its pods are gone before their successors serve", shopLoss + 400, 8, 5, 1, 200, watched},
		{"a node is drained: its pods are gone at once", shopLoss + 400, 8, 0, 1, 200, watched},
		{"five minutes, and a rate over four", shopLoss + 400, 5, 5, 4, 50, watched},
		{"the operator goes away in it and comes back in it", shopLoss - 60, 90, 5, 1, 200, func(t *testing.T, w *shopRun) {
			w.looks(t, shopLoss-62, shopLoss-50, 1)
			w.restart()
			w.looks(t, shopLoss+20, shopLoss+31, 1)
		}},
		{"the query is invalid meanwhile", shopLoss + 540, 60, 5, 1, 200, func(t *testing.T, w *shopRun) {
			good := w.pa(t).Spec
			w.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				withoutForecast["the metric query is invalid"](&a.Spec)
			})
			w.lead = 300
			w.watchOutage(t)
			w.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
		}},
		{"there is no Deployment of that name for an hour", shopLoss + 540, 60, 5, 1, 200, func(t *testing.T, w *shopRun) {
			name := w.pa(t).Spec.TargetDeployment.Name
			rename := func(name string) {
				w.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.TargetDeployment.Name = name })
			}
			w.looks(t, w.from-2, w.from-1, 1)
			rename("wbe")
			w.looks(t, w.from, w.to-1, 5)
			rename(name)
			w.looks(t, w.to, w.to+1, 1)
		}},
		{"somebody scales the target to 0 for an hour", shopLoss + 540, 60, 5, 1, 200, func(t *testing.T, w *shopRun) {
			w.looks(t, w.from-2, w.from-1, 1)
			pods := *targetOf(t, w.v2Fixture).Spec.Replicas
			setReplicas(t, w.r, w.req, 0)
			w.looks(t, w.from, w.to-1, 5)
			setReplicas(t, w.r, w.req, pods)
			w.looks(t, w.to, w.to+1, 1)
		}},
		{"the clock is ten days behind for a while after it, and the operator is restarted", shopLoss + 540, 60, 5, 1, 200, func(t *testing.T, w *shopRun) {
			w.watchOutage(t)
			w.looks(t, shopLoss+720-14400, shopLoss+740-14400, 5)
			w.restart()
			w.looks(t, shopLoss+741-14400, shopLoss+745-14400, 1)
			w.evidence(t).live = watchedDay("2026-11-08") // else the forecast is out because of the jump
		}},
	} {
		run := func(kind string) verdict {
			key := map[string]string{"calm": fmt.Sprint(tc.window), "unseen": fmt.Sprint(tc.window, tc.from, tc.minutes)}[kind]
			if v, known := controls[key]; known {
				return v
			}
			w := newShopRun(t, tc.price)
			w.from, w.to, w.gone, w.window, w.calm, w.unseen = tc.from, tc.from+tc.minutes, tc.gone, tc.window, kind == "calm", kind == "unseen"
			if kind == "seen" {
				tc.seen(t, w)
			}
			v := verdict{w.nextDay(t), w.askedFor(t), w.allowedFrom(t)}
			if key != "" {
				controls[key] = v
			}
			return v
		}
		calm, unseen, seen := run("calm"), run("unseen"), run("seen")
		if calm.pods != 5 || calm.from <= tc.price || !unseen.st.InUse || unseen.pods != 7 {
			t.Errorf("setup: %s: without it %d are asked for, and the forecast is allowed from a price of %d on; when nobody saw it %d are asked for, %s",
				tc.name, calm.pods, calm.from, unseen.pods, unseen.st.Reason)
		}
		if seen.st.InUse || seen.st.Reason != "NoNetBenefit" || seen.pods != 5 || seen.from < calm.from {
			t.Errorf("%s: %d are asked for, %s (%s), and the forecast is allowed from a price of %d on, without the outage from %d on", tc.name,
				seen.pods, seen.st.Reason, seen.st.Message, seen.from, calm.from)
		}
		if n := len(seen.st.Outages); n != 1 || !seen.st.Outages[0].From.Time.Equal(span(tc.from-1, 0).From.Time) ||
			seen.st.Outages[0].Until.Time.Before(span(0, tc.from+tc.minutes).Until.Time) {
			t.Errorf("%s: %+v", tc.name, seen.st.Outages)
		}
	}
}

// Pods are out for two hours from noon on, and in this time the forecast loses. How much it lost nobody knows, for the rate is not the demand.
// But even on the low rate that is recorded it asked for pods in vain, and that counts: the replay with the rates of the outage has the larger
// cost. Without it half of the loss would be gone, and at this price the forecast would be in use.
func TestALossInAnOutageCounts(t *testing.T) {
	w := newShopRun(t, 225)
	w.from, w.to = shopLoss+720, shopLoss+850
	w.watchOutage(t)
	st := w.nextDay(t)
	if d := dayOf(st.Days, "2026-11-08"); d.MeasuredSeconds != 86340-132*60 || d.ExtraReplicaSeconds < 30000 || st.Reason != "NoNetBenefit" ||
		w.askedFor(t) != 5 {
		t.Errorf("%d are asked for, %s (%s), %+v", w.askedFor(t), st.Reason, st.Message, d)
	}
}

// The forecast is too high until four, and its two pods more stay for another hour and a half: a scale-down leaves 10 % of room, so 22 pods
// are not too many for 20. Ten minutes of an outage at twenty past four, or ten minutes without the operator, do not end that: the two pods begin
// to start anew then, and they go on costing, in the replay and in the operator's own comparison. Only the time in which nothing is compared is free.
func TestAGapDoesNotEndWhatTheForecastCosts(t *testing.T) {
	const from, to = shopLoss + 980, shopLoss + 990
	var calm [2]autoscalerv1alpha1.CentralForecastDay
	for _, tc := range []struct {
		name          string
		outage, looks bool
		missing       [2]bool // is time missing in the replay, and in the operator's own comparison?
	}{
		{"no gap", false, true, [2]bool{false, false}},
		{"an outage", true, true, [2]bool{true, true}},
		{"ten minutes without the operator", false, false, [2]bool{false, true}},
	} {
		w := newShopRun(t, 300)
		w.from, w.to, w.calm = from, to, !tc.outage
		if w.looks(t, from-40, from, 2); tc.looks {
			w.looks(t, from+2, to, 2)
		}
		w.looks(t, to+2, shopLoss+1070, 2)
		st := w.nextDay(t)
		days := [2]autoscalerv1alpha1.CentralForecastDay{dayOf(st.Days, "2026-11-08"), dayOf(st.Live, "2026-11-08")}
		if tc.name == "no gap" {
			calm = days
		}
		for i, day := range days {
			missing := calm[i].MeasuredSeconds - day.MeasuredSeconds
			if day.ExtraReplicaSeconds != calm[i].ExtraReplicaSeconds-2*missing || (missing > 0) != tc.missing[i] || calm[i].ExtraReplicaSeconds < 2*3600 {
				t.Errorf("%s, %s: %+v, without a gap %+v", tc.name, []string{"replayed", "compared live"}[i], day, calm[i])
			}
		}
	}
}

// The rate is gone for twenty minutes, or pods are out. The virtual fleet with the forecast had two pods more before it, and afterwards two more
// are needed: that saved nothing, for nobody knows what the two fleets would have done in that time. These two pods begin to start anew, also when the
// operator was restarted right before the end and has looked a minute ago.
func TestAGapSavesNothing(t *testing.T) {
	for _, outage := range []bool{false, true} {
		for _, restart := range []int{0, 29} { // before this minute (0: never)
			f, _ := recordingHarness(t, autoscalerv1alpha1.ModeActive, fewDays)
			serve := serveReplicaSetPods(t, f)
			setReplicas(t, f.r, f.req, 5)
			today := func(from, until int) (d autoscalerv1alpha1.CentralForecastDay) {
				for m := from; m < until; m++ {
					if m == restart && m > 0 {
						f.restart()
					}
					d = dayOf(f.minute(t, m).Live, "2026-11-06")
				}
				return d
			}
			today(0, 10)
			if st := f.pa(t).Status.CentralForecast; st.VirtualReplicas != 5 || st.VirtualReplicasWithForecast != 7 {
				t.Fatalf("setup: %+v", st)
			}
			if outage {
				serve(lostPods(3)...)
				setReadyPods(t, f.r, f.req, 4)
			} else {
				vmServer(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
			}
			before := today(10, 30)
			serve()
			setReadyPods(t, f.r, f.req, 7)
			vmServer(t, rateBody(t, "4200"), 200)
			after := today(30, 40)
			// After an outage the first look compares nothing: the outage lasts up to it.
			if n := after.MeasuredSeconds - before.MeasuredSeconds; n != map[bool]int64{false: 600, true: 540}[outage] ||
				after.ShortageSavedSeconds != before.ShortageSavedSeconds {
				t.Errorf("an outage %v, a restart before minute %d: %d s compared, before the gap %+v, afterwards %+v", outage, restart, n, before, after)
			}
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
	e := &centralEvidence{report: &autoscalerv1alpha1.CentralForecastHistory{Summary: "a",
		Days: []autoscalerv1alpha1.CentralForecastHistoryDay{{Date: "2026-12-05"}}}}
	st := e.status(false, "", "")
	st.History.Summary, st.History.Days[0].Date = "b", "c"
	if e.report.Summary != "a" || e.report.Days[0].Date != "2026-12-05" {
		t.Fatalf("%+v", e.report)
	}
}

// The pods take 20 seconds, and the fallback for them is 300. A restart does not bring the fallback back, neither for the lead nor for the
// virtual pods, for which the forecast would then seem to save more than it does.
func TestARestartKeepsTheMeasuredStarts(t *testing.T) {
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		fewDays(a)
		a.Spec.Behavior.Startup = &autoscalerv1alpha1.StartupBehavior{FallbackDelaySeconds: int32Ptr(300)}
	})
	serveReplicaSetPods(t, f)()
	setReplicas(t, f.r, f.req, 7)
	f.minute(t, 0)
	for i := range 20 {
		f.r.of(f.req.String()).startup.samples[types.UID(fmt.Sprintf("pod-%d", i))] = startupSample{created: f.now.Add(-time.Hour), seconds: 20}
	}
	for m := 1; m <= 1450; m++ {
		if m > 3 && m < 1438 {
			continue
		}
		if m == 2 || m == 1442 {
			f.restart()
		}
		st, l := f.minute(t, m), f.pa(t).Status.Prediction
		if l.Lead.Method != "measured" || l.Lead.StartupDelaySeconds != 25 || l.Startup.SampleCount != 20 || len(l.Startup.Starts) != 20 {
			t.Fatalf("minute %d: %+v, %+v", m, l.Lead, l.Startup)
		}
		if m > 1445 && (st.History.StartupDelaySeconds != 25 || rec.asked.Load() < 2) {
			t.Fatalf("minute %d: the replay takes %d s for a pod", m, st.History.StartupDelaySeconds)
		}
	}
}
