package controllers

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The scale-down hold of a target that cannot serve: a rate counted at the pods collapses when they lose readiness.

func TestReadinessFloor(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		ready, lost, reactive, current, max int32
		want                                int32
	}{
		{"no pod Ready, no rate", 0, 0, 0, 10, 12, 10},
		{"no pod Ready, a rate is still counted", 0, 0, 3, 10, 12, 10},
		{"the ready pods are saturated", 2, 0, 2, 10, 12, 10},
		{"the ready pods are overloaded", 2, 0, 3, 10, 12, 10},
		{"more ready pods than the need: pending pods hide no demand", 4, 0, 3, 10, 12, 0},
		{"one ready pod and a measured zero", 1, 0, 0, 10, 12, 0},
		{"every pod Ready", 10, 0, 2, 10, 12, 0},
		{"every pod Ready and all of them needed", 10, 0, 10, 10, 12, 0},
		{"a rollout's extra pods are Ready too", 12, 0, 12, 10, 12, 0},
		{"a lowered maximum still applies", 0, 0, 0, 10, 6, 6},
		{"half of the pods stopped serving, the others serve less than usual", 10, 10, 9, 20, 40, 20},
		{"a quarter of the pods, whatever the rate says", 15, 5, 0, 20, 40, 20},
		{"fewer than a quarter: the rate decides", 16, 4, 3, 20, 40, 0},
		{"one crash-looping pod of twenty", 19, 1, 3, 20, 40, 0},
		{"a pod too many has lost readiness: the count is Ready", 4, 1, 1, 4, 12, 0},
		{"a lowered maximum still applies in such an outage", 10, 10, 9, 20, 12, 12},
	} {
		if got := readinessFloor(tc.ready, tc.lost, tc.reactive, tc.current, tc.max); got != tc.want {
			t.Errorf("%s: floor %d, want %d", tc.name, got, tc.want)
		}
	}
}

type readinessFixture struct {
	r    *PredictiveAutoscalerReconciler
	req  ctrl.Request
	path string
	rec  *events.FakeRecorder
	now  time.Time
}

// readinessHarness: Active, ten Ready pods serving 6000 rpm at 600 rpm each, the clock in the test's hands and every
// scale-down hold long over.
func readinessHarness(t *testing.T) *readinessFixture {
	t.Helper()
	r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "6000")
	t.Cleanup(func() { forgetConditionMetrics(req.Namespace, req.Name) })
	f := &readinessFixture{r: r, req: req, path: path, rec: rec, now: v2Origin}
	r.Clock = func() time.Time { return f.now }
	setReplicas(t, r, req, 10)
	if d := f.after(t, 0); d.Action != "at_target" {
		t.Fatalf("precondition: %+v", d)
	}
	st := f.state()
	st.lastScaleUp, st.lastScaleDown = f.now.Add(-time.Hour), f.now.Add(-time.Hour)
	drain(rec)
	return f
}

func (f *readinessFixture) state() *scaleState { return f.r.scaleStates[f.req.NamespacedName.String()] }

func (f *readinessFixture) after(t *testing.T, d time.Duration) decisionRecord {
	t.Helper()
	f.now = f.now.Add(d)
	return runRPMReconcile(t, f.r, f.req, f.path)
}

// becomes sets the Ready pods and the rate measured from now on.
func (f *readinessFixture) becomes(t *testing.T, ready int, rpm string) {
	t.Helper()
	setReadyPods(t, f.r, f.req, ready)
	vmServer(t, rateBody(t, rpm), 200)
}

func (f *readinessFixture) condition(t *testing.T) (status, reason, message string) {
	t.Helper()
	c := condition(t, f.r, f.req.NamespacedName, "ScaleDownReadiness")
	return string(c.Status), c.Reason, c.Message
}

// A failed dependency takes every pod out of service and the rate counted at them falls to zero: the count stays until
// the pods are back, however long that takes.
func TestACollapseToNoReadyPodsKeepsTheCount(t *testing.T) {
	f := readinessHarness(t)
	f.becomes(t, 0, "0")
	for i := 0; i < 60; i++ {
		d := f.after(t, time.Minute)
		if d.Action != "hold_not_ready" || d.AppliedReplicas != 10 || d.ReadyReplicas == nil || *d.ReadyReplicas != 0 {
			t.Fatalf("minute %d: %+v", i+1, d)
		}
		if !f.state().belowCurrentSince.IsZero() {
			t.Fatalf("minute %d: the hold must restart the stabilization window", i+1)
		}
	}
	status, reason, message := f.condition(t)
	if status != "True" || reason != "TargetNotReady" || !strings.Contains(message, "0 of 10 pods are Ready") || !strings.Contains(message, "holding 10") {
		t.Fatalf("ScaleDownReadiness: %s %s %s", status, reason, message)
	}
	ns, name := f.req.Namespace, f.req.Name
	wantOnly(t, "decision", seriesOf(t, decisionActionGauge, ns, name), "action=hold_not_ready", 1)
	wantSeries(t, conditionSeries(t, ns, name, "ScaleDownReadiness"), "True")
	if got := seriesOf(t, conditionReasonGauge, ns, name); got["reason=TargetNotReady,type=ScaleDownReadiness"] != 1 {
		t.Fatalf("the reason must be exported by name: %v", got)
	}
	for _, typ := range []string{"Ready", "ScalingActive"} {
		if c := condition(t, f.r, f.req.NamespacedName, typ); c.Status != "True" {
			t.Fatalf("a readiness hold is no failure of the operator: %+v", c)
		}
	}
	if s := getPA(t, f.r, f.req).Status; s.CalculatedReplicas != 1 || s.StabilizedReplicas != 10 {
		t.Fatalf("status: %+v", s)
	}
	ev := strings.Join(drain(f.rec), "\n")
	if strings.Count(ev, "Warning ScaleDownHeld TargetNotReady: ") != 1 || strings.Contains(ev, "ScaleDownHoldEnded") {
		t.Fatalf("one Warning when the hold starts: %s", ev)
	}
}

// Most pods crash-loop and the survivors serve what they can: the rate shows their capacity, not the demand.
func TestSaturatedSurvivorsAreNotScaledDown(t *testing.T) {
	f := readinessHarness(t)
	f.becomes(t, 2, "1190")
	for i := 0; i < 20; i++ {
		if d := f.after(t, time.Minute); d.Action != "hold_not_ready" || d.AppliedReplicas != 10 || d.ReactiveReplicas != 2 {
			t.Fatalf("minute %d: %+v", i+1, d)
		}
	}
}

// lostPods are n pods that served for weeks and stopped being Ready ten minutes before the harness's clock starts.
func lostPods(n int) []podSpec {
	var out []podSpec
	for i := 0; i < n; i++ {
		out = append(out, podSpec{name: fmt.Sprintf("lost-%d", i), hash: "h", createdAgo: 30 * 24 * time.Hour, readyAfter: 20 * time.Second,
			lostReadyAgo: 10 * time.Minute})
	}
	return out
}

// A slow dependency takes some pods out of service, and the others serve 80 % of what they usually do. Their rate looks like
// spare capacity, but the demand still needs every pod: while a quarter of them or more stopped serving, none is removed.
func TestAnOutageThatSlowsTheOtherPodsRemovesNone(t *testing.T) {
	for _, tc := range []struct {
		lost  int
		rpm   string // of the pods that are left
		count int32  // after an hour
	}{
		{5, "2400", 10}, {3, "3360", 10},
		{2, "3840", 8}, {1, "1000", 2}, // fewer: the rate decides, as when one pod crash-loops
	} {
		t.Run(fmt.Sprintf("%d of 10", tc.lost), func(t *testing.T) {
			f := readinessHarness(t)
			serveReplicaSetPods(t, &v2Fixture{r: f.r, req: f.req})(lostPods(tc.lost)...)
			f.becomes(t, 10-tc.lost, tc.rpm)
			held := tc.count == 10
			var d decisionRecord
			for i := 0; i < 60; i++ {
				if d = f.after(t, time.Minute); (d.Action == "hold_not_ready") != held {
					t.Fatalf("minute %d: %+v", i+1, d)
				}
			}
			if d.AppliedReplicas != tc.count {
				t.Fatalf("after an hour: %+v, want %d", d, tc.count)
			}
			status, reason, message := f.condition(t)
			if !held {
				if status != "False" || reason != "NotHolding" {
					t.Fatalf("ScaleDownReadiness: %s %s", status, reason)
				}
				return
			}
			if want := fmt.Sprintf("%d of 10 pods were Ready and are not now", tc.lost); status != "True" || reason != "TargetNotReady" ||
				!strings.Contains(message, want) || !strings.Contains(message, "holding 10") {
				t.Fatalf("ScaleDownReadiness: %s %s %q", status, reason, message)
			}
			// The pods are back: an ordinary stabilization window, then the scale-down.
			serveReplicaSetPods(t, &v2Fixture{r: f.r, req: f.req})()
			f.becomes(t, 10, "600")
			for i := 0; i < 5; i++ {
				if d = f.after(t, time.Minute); d.Action != "hold_stabilizing" {
					t.Fatalf("minute %d after the outage: %+v", i+1, d)
				}
			}
			if d = f.after(t, time.Minute); d.Action != "scale_down" {
				t.Fatalf("after the window: %+v", d)
			}
		})
	}
}

// Somebody rolls out a fix in the middle of an outage. Until the new ReplicaSet exists no pod can be attributed to a start,
// but the lost ones still count: the fleet stays.
func TestAChangedTemplateDoesNotEndAnOutage(t *testing.T) {
	f := readinessHarness(t)
	serveReplicaSetPods(t, &v2Fixture{r: f.r, req: f.req})(lostPods(5)...)
	f.becomes(t, 5, "2400")
	for i := 0; i < 12; i++ {
		if i == 2 {
			var dep appsv1.Deployment
			if err := f.r.Get(context.Background(), f.req.NamespacedName, &dep); err != nil {
				t.Fatal(err)
			}
			dep.Spec.Template.Spec.Containers = append(dep.Spec.Template.Spec.Containers, corev1.Container{Name: "fix", Image: "nginx:2"})
			if err := f.r.Update(context.Background(), &dep); err != nil {
				t.Fatal(err)
			}
		}
		if d := f.after(t, time.Minute); d.Action != "hold_not_ready" || d.AppliedReplicas != 10 {
			t.Fatalf("minute %d: %+v", i+1, d)
		}
	}
}

// Six of ten pods never start, and the four that serve are more than the demand needs: nothing is hidden.
func TestPendingPodsDoNotBlockAScaleDownOfLowDemand(t *testing.T) {
	f := readinessHarness(t)
	f.becomes(t, 4, "1000") // needs 2, and 2 keep the headroom
	var applied []int32
	for i := 0; i < 20; i++ {
		d := f.after(t, time.Minute)
		if d.Action == "hold_not_ready" {
			t.Fatalf("minute %d: %+v", i+1, d)
		}
		if n := len(applied); n == 0 || applied[n-1] != d.AppliedReplicas {
			applied = append(applied, d.AppliedReplicas)
		}
	}
	if want := []int32{10, 8, 6, 4, 2}; len(applied) != len(want) || applied[1] != 8 || applied[4] != 2 {
		t.Fatalf("counts %v, want %v", applied, want)
	}
	if status, reason, _ := f.condition(t); status != "False" || reason != "NotHolding" {
		t.Fatalf("ScaleDownReadiness: %s %s", status, reason)
	}
}

// After the recovery an ordinary stabilization window comes first, whatever passed during the hold.
func TestARecoveredTargetWaitsTheOrdinaryWindow(t *testing.T) {
	f := readinessHarness(t)
	f.becomes(t, 0, "0")
	for i := 0; i < 30; i++ {
		f.after(t, time.Minute)
	}
	drain(f.rec)
	f.becomes(t, 10, "600") // needs 1, 2 with the headroom
	for i := 0; i < 5; i++ {
		if d := f.after(t, time.Minute); d.Action != "hold_stabilizing" || d.AppliedReplicas != 10 {
			t.Fatalf("minute %d after the recovery: %+v", i+1, d)
		}
	}
	if d := f.after(t, time.Minute); d.Action != "scale_down" || d.AppliedReplicas != 8 {
		t.Fatalf("after the window: %+v", d)
	}
	if ev := strings.Join(drain(f.rec), "\n"); strings.Count(ev, "Normal ScaleDownHoldEnded") != 1 || strings.Contains(ev, "Warning ScaleDownHeld") {
		t.Fatalf("one Normal event when the hold ends: %s", ev)
	}
}

// For twenty minutes no reconcile comes to a decision, and nobody knows whether the need stayed below the count or the pods were out.
// So an ordinary window comes first after them, also when the forecast overestimates once more and its override skips the window.
func TestReconcilesWithoutADecisionStartTheWindowAgain(t *testing.T) {
	for name, spoil := range map[string]func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
		"an invalid query": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
			s.Metrics.Requests.Source = ownQuery("{{ .Nme }}")
		},
		"no such Deployment":   func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Name = "wbe" },
		"in another namespace": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Namespace = "elsewhere" },
	} {
		for _, override := range []bool{false, true} {
			f := readinessHarness(t)
			if override {
				forecastServer(t).Store(6000.0) // the 10 replicas in place
			}
			f.becomes(t, 10, "600") // needs 1, 2 with the headroom
			for i := 0; i < 2; i++ {
				if d := f.after(t, time.Minute); (d.ForecastStatus == "used") != override || d.AppliedReplicas != 10 || (d.Action == "hold_stabilizing") == override {
					t.Fatalf("setup: %s, %+v", name, d)
				}
			}
			good := getPA(t, f.r, f.req).Spec
			set := func(edit func(*autoscalerv1alpha1.PredictiveAutoscalerSpec)) {
				a := getPA(t, f.r, f.req)
				edit(&a.Spec)
				if err := f.r.Update(context.Background(), a); err != nil {
					t.Fatal(err)
				}
			}
			set(spoil)
			for i := 0; i < 20; i++ {
				f.now = f.now.Add(time.Minute)
				reconcileOnce(t, f.r, f.req)
			}
			if c := condition(t, f.r, f.req.NamespacedName, "Ready"); c.Status != "False" {
				t.Fatalf("setup: %s, %+v", name, c)
			}
			set(func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { *s = good })
			for i := 0; i < 5; i++ {
				if d := f.after(t, time.Minute); d.Action != "hold_stabilizing" || d.AppliedReplicas != 10 || f.state().overrideActive != override {
					t.Errorf("%s, override %v, minute %d after it: %s, %d pods (override %v)", name, override, i+1, d.Action, d.AppliedReplicas, f.state().overrideActive)
				}
			}
			if d := f.after(t, time.Minute); d.Action != "scale_down" || d.AppliedReplicas != 8 {
				t.Errorf("%s, override %v, after the window: %s, %d pods", name, override, d.Action, d.AppliedReplicas)
			}
		}
	}
}

// The virtual fleets of the central forecast show what the target would do, so they wait again when it does. The need falls at minute 7,
// and from minute 9 on no reconcile comes to a decision for six minutes. In every minute the target, which uses no forecast here, and
// the virtual fleet without one have the same count.
func TestTheVirtualFleetsWaitAsTheTargetDoes(t *testing.T) {
	for name, spoil := range map[string]func(*autoscalerv1alpha1.PredictiveAutoscalerSpec){
		"nothing":              func(*autoscalerv1alpha1.PredictiveAutoscalerSpec) {},
		"an invalid query":     withoutForecast["the metric query is invalid"],
		"no such Deployment":   func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Name = "wbe" },
		"in another namespace": func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Namespace = "elsewhere" },
	} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "6000", 120)
		f.stub.set("shadow", 100)
		setReplicas(t, f.r, f.req, 10)
		setReadyPods(t, f.r, f.req, 10)
		good, counts := f.pa(t).Spec, []int32{}
		for m := 0; m < 30; m++ {
			switch m {
			case 7:
				vmServer(t, rateBody(t, "600"), 200) // needs 1, 2 with the headroom
			case 9:
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { spoil(&a.Spec) })
			case 15:
				f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec = good })
			}
			f.minute(t, m)
			var dep appsv1.Deployment
			if err := f.r.Get(context.Background(), types.NamespacedName{Namespace: f.req.Namespace, Name: good.TargetDeployment.Name}, &dep); err != nil {
				t.Fatal(err)
			}
			if e := f.evidence(t).fleets; e.without.count != *dep.Spec.Replicas || e.with.count < e.without.count {
				t.Errorf("%s, minute %d: the target has %d pods, the virtual fleets %d and %d", name, m, *dep.Spec.Replicas, e.without.count, e.with.count)
			}
			counts = append(counts, *dep.Spec.Replicas)
		}
		if waits := name != "nothing"; (counts[19] == 10) != waits || counts[29] > 2 {
			t.Fatalf("setup: %s: %v", name, counts)
		}
	}
}

// The legacy forecast still expects the normal load while the rate has collapsed, which looks like a forecast that
// overestimates. The override for that skips the stabilization window, but not the first one after such an outage: the
// rate needs a moment to rise again once the pods are back.
func TestTheOverestimateOverrideWaitsTheWindowAfterAnOutage(t *testing.T) {
	for _, minutes := range []int{2, 3, 4} { // the third overestimate starts the override: after, at and before the recovery
		f := readinessHarness(t)
		forecastServer(t).Store(6000.0) // the 10 replicas in place
		f.becomes(t, 2, "1200")
		for i := 0; i < minutes; i++ {
			if d := f.after(t, time.Minute); d.ForecastStatus != "used" || d.AppliedReplicas != 10 {
				t.Fatalf("minute %d: %+v", i+1, d)
			}
		}
		setReadyPods(t, f.r, f.req, 10) // the pods are back, the rate still shows the outage
		for i := 0; i < 5; i++ {
			if d := f.after(t, time.Minute); d.AppliedReplicas != 10 || !f.state().overrideActive {
				t.Fatalf("%d minutes of outage, minute %d after it: %+v (override %v)", minutes, i+1, d, f.state().overrideActive)
			}
		}
		if d := f.after(t, time.Minute); d.Action != "scale_down" || d.AppliedReplicas != 8 {
			t.Fatalf("%d minutes of outage, after the window: %+v", minutes, d)
		}
		// The window is due once: afterwards the override works as always, with the cooldown only.
		f.state().belowCurrentSince = time.Time{}
		if d := f.after(t, scaleDownCooldown); minutes == 2 && d.Action != "scale_down" {
			t.Fatalf("the next step under the override: %+v", d)
		}
	}
}

// The override skips the stabilization, so after a step only the cooldown holds, and the ledger says that. No time below the
// count is taken then, from which the reason used to be guessed.
func TestTheCooldownUnderTheOverrideIsNamed(t *testing.T) {
	f := readinessHarness(t)
	forecastServer(t).Store(6000.0)
	vmServer(t, rateBody(t, "600"), 200)
	var actions []string
	for i := 0; i < 6; i++ {
		actions = append(actions, f.after(t, time.Minute).Action)
	}
	if want := "at_target at_target scale_down hold_cooldown scale_down hold_cooldown"; strings.Join(actions, " ") != want {
		t.Fatalf("%v, want %s", actions, want)
	}
}

// With every pod gone the series can disappear as well: the count is held for the missing measurement then, and the
// window after the outage is the same.
func TestTheWindowIsDueAlsoAfterAnOutageWithoutAMeasurement(t *testing.T) {
	f := readinessHarness(t)
	forecastServer(t).Store(6000.0)
	setReadyPods(t, f.r, f.req, 0)
	vmServer(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
	for i := 0; i < 5; i++ {
		if d := f.after(t, time.Minute); d.Action != "keep_current" {
			t.Fatalf("minute %d: %+v", i+1, d)
		}
	}
	f.becomes(t, 10, "1200")
	var down int
	for i := 1; down == 0 && i <= 15; i++ {
		if d := f.after(t, time.Minute); d.AppliedReplicas < 10 {
			down = i
		} else if i >= 3 && (d.Action != "hold_stabilizing" || !f.state().overrideActive) {
			t.Fatalf("minute %d after the outage: %+v (override %v)", i, d, f.state().overrideActive)
		}
	}
	if down != 8 { // the third overestimate starts the override, and five minutes follow it
		t.Fatalf("scaled down after %d minutes", down)
	}
}

func TestALoweredMaximumIsAppliedToATargetThatIsNotReady(t *testing.T) {
	f := readinessHarness(t)
	f.becomes(t, 0, "0")
	setBounds(t, f.r, f.req, 1, 6)
	var last decisionRecord
	for i := 0; i < 20; i++ {
		last = f.after(t, time.Minute)
	}
	if last.Action != "hold_not_ready" || last.AppliedReplicas != 6 {
		t.Fatalf("lowered to the maximum and held there: %+v", last)
	}
}

// One pod is missing and the others are at the headroom floor: both reasons hold, and the one that questions the rate
// itself is reported.
func TestReadinessIsReportedBeforeTheHeadroom(t *testing.T) {
	f := readinessHarness(t)
	f.becomes(t, 9, "5400") // needs 9; 10 keep the headroom
	d := f.after(t, time.Minute)
	if d.Action != "hold_not_ready" || d.ScaleDownHeadroomFloor == nil || *d.ScaleDownHeadroomFloor != 10 {
		t.Fatalf("decision: %+v", d)
	}
	if c := condition(t, f.r, f.req.NamespacedName, "ScaleDownHeadroom"); c.Status != "False" || c.Reason != "NotHolding" {
		t.Fatalf("ScaleDownHeadroom: %+v", c)
	}
	setReadyPods(t, f.r, f.req, 10)
	if d = f.after(t, time.Minute); d.Action != "hold_headroom" {
		t.Fatalf("with every pod Ready the headroom holds: %+v", d)
	}
}

func TestRecommendModeHasNoReadinessHold(t *testing.T) {
	r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeRecommend, "0")
	setReplicas(t, r, req, 10)
	setReadyPods(t, r, req, 0)
	if d := runRPMReconcile(t, r, req, path); d.Action != "recommend" || d.DesiredReplicas != 1 || d.ReadyReplicas != nil {
		t.Fatalf("decision: %+v", d)
	}
	if c := condition(t, r, req.NamespacedName, "ScaleDownReadiness"); c.Status != "False" || c.Reason != "RecommendMode" {
		t.Fatalf("ScaleDownReadiness: %+v", c)
	}
	if ev := strings.Join(drain(rec), "\n"); strings.Contains(ev, "ScaleDownHeld") {
		t.Fatalf("nothing is held in Recommend mode: %s", ev)
	}
}
