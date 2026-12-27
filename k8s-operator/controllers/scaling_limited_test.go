package controllers

import (
	"context"
	"strings"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// ScalingLimited: the need is above maxReplicas, so the replica count stops following it. The names are the
// HorizontalPodAutoscaler's.

func TestTheNeedIsTakenBeforeTheMaximum(t *testing.T) {
	damped := int32(20)
	for _, tc := range []struct {
		name string
		d    decisionRecord
		want int32
	}{
		{"no forecast", decisionRecord{ForecastStatus: "unavailable", ReactiveReplicas: 5, PredictedReplicas: 9, MaxReplicas: 12}, 5},
		{"a discarded forecast", decisionRecord{ForecastStatus: "sanity_rejected", ReactiveReplicas: 5, PredictedReplicas: 5, MaxReplicas: 12}, 5},
		{"the rate needs more than the forecast", decisionRecord{ForecastStatus: "used", ReactiveReplicas: 100, PredictedReplicas: 9, MaxReplicas: 12}, 100},
		{"the v2 term is not clamped", decisionRecord{ForecastStatus: "used", ReactiveReplicas: 11, PredictedReplicas: 13, MaxReplicas: 12}, 13},
		{"the v1 forecast before its clamp", decisionRecord{ForecastStatus: "used", ReactiveReplicas: 5, PredictedReplicas: 12, MaxReplicas: 12,
			ConfidenceAdj: &damped, Safeguards: []string{"max_clamp"}}, 20},
		{"the overestimate cap lowered the clamped forecast", decisionRecord{ForecastStatus: "used", ReactiveReplicas: 5, PredictedReplicas: 6, MaxReplicas: 12,
			ConfidenceAdj: &damped, Safeguards: []string{"max_clamp", "overestimate_cap"}}, 6},
	} {
		if got := tc.d.need(); got != tc.want {
			t.Errorf("%s: need %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestScalingLimitedInBothModes(t *testing.T) {
	for _, mode := range []string{autoscalerv1alpha1.ModeActive, autoscalerv1alpha1.ModeRecommend} {
		t.Run(mode, func(t *testing.T) {
			r, req, path, rec := recommendHarness(t, mode, "7200") // 12 at 600 rpm per replica: exactly the maximum
			t.Cleanup(func() { forgetConditionMetrics(req.Namespace, req.Name) })
			step := func(rpm, status, reason, message string) {
				t.Helper()
				if rpm == "" {
					vmServer(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
				} else {
					vmServer(t, rateBody(t, rpm), 200)
				}
				runRPMReconcile(t, r, req, path)
				c := condition(t, r, req.NamespacedName, "ScalingLimited")
				if string(c.Status) != status || c.Reason != reason || !strings.Contains(c.Message, message) {
					t.Fatalf("at %q rpm: %+v", rpm, c)
				}
				wantSeries(t, conditionSeries(t, req.Namespace, req.Name, "ScalingLimited"), status)
				if got := seriesOf(t, conditionReasonGauge, req.Namespace, req.Name); got["reason="+reason+",type=ScalingLimited"] != 1 {
					t.Fatalf("the reason must be exported by name: %v", got)
				}
			}
			step("7200", "False", "DesiredWithinRange", "maxReplicas 12")
			step("60000", "True", "TooManyReplicas", "needs 100 replicas and maxReplicas is 12")
			step("30000", "True", "TooManyReplicas", "needs 50 replicas and maxReplicas is 12")
			step("", "False", "NotMeasured", "not known")
			step("60", "False", "DesiredWithinRange", "")
			ev := strings.Join(drain(rec), "\n")
			if strings.Count(ev, "Warning ScalingLimited TooManyReplicas: ") != 1 || strings.Count(ev, "ScalingLimited") != 1 {
				t.Fatalf("one Warning when it becomes True and no other event: %s", ev)
			}
		})
	}
}

// In the evening the demand moves 3 % around what maxReplicas serves, so the condition turns True every few minutes. That is
// one thing to know, not one for each time: the event comes at most once an hour, for each autoscaler. The condition and its
// metric still follow every decision.
func TestDemandAroundTheMaximumWarnsOnceAnHour(t *testing.T) {
	r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "7200")
	reqs := fleet(t, r, req, 2)
	now := v2Origin
	r.Clock = func() time.Time { return now }
	limited := func(from, to int) map[string]int {
		t.Helper()
		events := map[string]int{}
		for minute := from; minute < to; minute += 5 {
			now = v2Origin.Add(time.Duration(minute) * time.Minute)
			short := minute%10 == 0
			vmServer(t, rateBody(t, map[bool]string{true: "7416", false: "6984"}[short]), 200) // 12 replicas serve 7200
			for _, q := range reqs {
				runRPMReconcile(t, r, q, path)
				if c := condition(t, r, q.NamespacedName, "ScalingLimited"); (c.Status == "True") != short {
					t.Fatalf("minute %d: %+v", minute, c)
				}
				for _, ev := range drain(rec) {
					if strings.Contains(ev, "Warning ScalingLimited ") {
						events[q.Name]++
					}
				}
			}
		}
		return events
	}
	for _, step := range []struct{ from, to, events int }{{0, 30, 1}, {30, 60, 0}, {60, 90, 1}, {90, 120, 0}, {120, 150, 1}} {
		got := limited(step.from, step.to)
		for _, q := range reqs {
			if got[q.Name] != step.events {
				t.Fatalf("minutes %d to %d: %d events for %s, want %d", step.from, step.to, got[q.Name], q.Name, step.events)
			}
		}
	}
	// A deleted autoscaler is forgotten: the next one of its name warns at once.
	a := getPA(t, r, req)
	if err := r.Delete(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, req)
	a.ResourceVersion, a.Status = "", autoscalerv1alpha1.PredictiveAutoscalerStatus{}
	if err := r.Create(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	if got := limited(150, 160); got[req.Name] != 1 || got[reqs[1].Name] != 0 {
		t.Fatalf("after one was created again: %v", got)
	}
}

func TestScalingLimitedWithoutACapacityIsNotMeasured(t *testing.T) {
	r, req, path, _ := capacityHarness(t, autoscalerv1alpha1.ModeActive, "60000", nil)
	runRPMReconcile(t, r, req, path)
	if c := condition(t, r, req.NamespacedName, "ScalingLimited"); c.Status != "False" || c.Reason != "NotMeasured" {
		t.Fatalf("ScalingLimited: %+v", c)
	}
}

// Nothing is wanted of a paused target, whatever rate is still counted for it.
func TestAPausedTargetIsNotLimited(t *testing.T) {
	r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "60000")
	setReplicas(t, r, req, 0)
	runRPMReconcile(t, r, req, path)
	if c := condition(t, r, req.NamespacedName, "ScalingLimited"); c.Status != "False" || c.Reason != "DesiredWithinRange" {
		t.Fatalf("ScalingLimited: %+v", c)
	}
	if ev := strings.Join(drain(rec), "\n"); strings.Contains(ev, "ScalingLimited") {
		t.Fatalf("events: %s", ev)
	}
}

// The forecast can be what exceeds the maximum, on both forecast paths.
func TestAForecastAboveTheMaximumLimitsTheScaling(t *testing.T) {
	t.Run("statistical", func(t *testing.T) {
		f := v2Harness(t, autoscalerv1alpha1.ModeActive, "6600") // R = 11
		f.stub.set("eligible", 1000)                             // P = 11 + 2
		if d := f.reconcile(t); d.DesiredReplicas != 12 || d.PredictedReplicas != 13 {
			t.Fatalf("precondition: %+v", d)
		}
		if c := f.cond(t, "ScalingLimited"); c.Status != "True" || !strings.Contains(c.Message, "needs 13 replicas and maxReplicas is 12") {
			t.Fatalf("ScalingLimited: %+v", c)
		}
	})
	t.Run("legacy", func(t *testing.T) {
		r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000") // 5
		a := getPA(t, r, req)
		a.Spec.MaxReplicas = 10
		if err := r.Update(context.Background(), a); err != nil {
			t.Fatal(err)
		}
		forecastServer(t).Store(9000.0) // 15, clamped to 10
		if d := runRPMReconcile(t, r, req, path); d.ForecastStatus != "used" || d.DesiredReplicas != 10 {
			t.Fatalf("precondition: %+v", d)
		}
		if c := condition(t, r, req.NamespacedName, "ScalingLimited"); c.Status != "True" || !strings.Contains(c.Message, "needs 15 replicas and maxReplicas is 10") {
			t.Fatalf("ScalingLimited: %+v", c)
		}
	})
}
