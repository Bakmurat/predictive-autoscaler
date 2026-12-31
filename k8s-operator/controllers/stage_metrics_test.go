package controllers

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The stage metrics: mode, reasons, the last decision, the replica count from the calculation to the Ready pods,
// every write attempt's outcome, the configured capacity and the forecast the operator looked at. A value that does
// not exist has no series, and no label carries free text.

// seriesOf returns one autoscaler's series of a collector as "label=value,..." (without namespace and autoscaler; ""
// when there is no other label) -> value, without creating any series.
func seriesOf(t *testing.T, c prometheus.Collector, ns, name string) map[string]float64 {
	t.Helper()
	ch := make(chan prometheus.Metric)
	go func() { c.Collect(ch); close(ch) }()
	out := map[string]float64{}
	for m := range ch {
		var d dto.Metric
		if err := m.Write(&d); err != nil {
			t.Fatal(err)
		}
		labels, other := map[string]string{}, []string{}
		for _, p := range d.GetLabel() {
			labels[p.GetName()] = p.GetValue()
			if p.GetName() != "namespace" && p.GetName() != "autoscaler" {
				other = append(other, p.GetName()+"="+p.GetValue())
			}
		}
		if labels["namespace"] != ns || labels["autoscaler"] != name {
			continue
		}
		sort.Strings(other)
		v := d.GetGauge().GetValue()
		if d.GetCounter() != nil {
			v = d.GetCounter().GetValue()
		}
		out[strings.Join(other, ",")] = v
	}
	return out
}

func wantOnly(t *testing.T, what string, got map[string]float64, key string, value float64) {
	t.Helper()
	if len(got) != 1 || got[key] != value {
		t.Fatalf("%s: want exactly {%s: %v}, got %v", what, key, value, got)
	}
}

func wantAbsent(t *testing.T, what string, got map[string]float64) {
	t.Helper()
	if len(got) != 0 {
		t.Fatalf("%s: want no series, got %v", what, got)
	}
}

func wantWrites(t *testing.T, got map[string]float64, counted map[string]float64) {
	t.Helper()
	if len(got) != len(writeResults) {
		t.Fatalf("every outcome must have a series from the first reconcile on, got %v", got)
	}
	for _, r := range writeResults {
		if got["result="+r] != counted[r] {
			t.Fatalf("result %s = %v, want %v: %v", r, got["result="+r], counted[r], got)
		}
	}
}

func stageHarness(t *testing.T, mode, rpm string) (*PredictiveAutoscalerReconciler, ctrl.Request, string) {
	t.Helper()
	r, req, path, _ := recommendHarness(t, mode, rpm)
	t.Cleanup(func() { forgetConditionMetrics(req.Namespace, req.Name) })
	return r, req, path
}

func TestRecommendPublishesTheCalculationAndRequestsNothing(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeRecommend, "3000") // 3000 req/min at 600 per replica: 5
	setReadyPods(t, r, req, 0)
	runRPMReconcile(t, r, req, path)
	ns, name := req.Namespace, req.Name
	if got := seriesOf(t, modeGauge, ns, name); len(got) != 2 || got["mode=Recommend"] != 1 || got["mode=Active"] != 0 {
		t.Fatalf("mode: %v", got)
	}
	wantOnly(t, "decision", seriesOf(t, decisionActionGauge, ns, name), "action=recommend", 1)
	wantOnly(t, "calculated", seriesOf(t, calculatedReplicasGauge, ns, name), "", 5)
	wantOnly(t, "target", seriesOf(t, targetReplicasGauge, ns, name), "", 1)
	wantOnly(t, "ready", seriesOf(t, targetReadyReplicasGauge, ns, name), "application="+name+",kind=Deployment", 0)
	wantAbsent(t, "requested (Recommend asks for nothing)", seriesOf(t, requestedReplicasGauge, ns, name))
	wantAbsent(t, "applied", seriesOf(t, appliedReplicasGauge, ns, name))
	wantAbsent(t, "applied timestamp", seriesOf(t, appliedTimestampGauge, ns, name))
	wantWrites(t, seriesOf(t, scaleWritesTotal, ns, name), nil)
	wantOnly(t, "capacity", seriesOf(t, capacityPerReplicaGauge, ns, name), "source=targetRPS", 10)
	reasons := seriesOf(t, conditionReasonGauge, ns, name)
	if reasons["reason=RecommendMode,type=ScalingActive"] != 1 || reasons["reason=ReconcileCompleted,type=Ready"] != 1 {
		t.Fatalf("condition reasons: %v", reasons)
	}
	perType := map[string]int{}
	for k := range reasons {
		perType[k[strings.Index(k, "type="):]]++
	}
	for typ, n := range perType {
		if n != 1 {
			t.Fatalf("%s has %d reason series, want one: %v", typ, n, reasons)
		}
	}
	wantAbsent(t, "no forecast was verified", seriesOf(t, selectedFamilyGauge, ns, name))
	wantAbsent(t, "no forecast was verified", seriesOf(t, predictionLeadGauge, ns, name))
}

func TestAConfirmedWriteBecomesTheAppliedStage(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	ns, name := req.Namespace, req.Name
	if d := runRPMReconcile(t, r, req, path); d.Action != "scale_up" {
		t.Fatalf("setup: %+v", d)
	}
	if got := seriesOf(t, modeGauge, ns, name); got["mode=Active"] != 1 || got["mode=Recommend"] != 0 {
		t.Fatalf("mode: %v", got)
	}
	wantOnly(t, "decision", seriesOf(t, decisionActionGauge, ns, name), "action=scale_up", 1)
	wantOnly(t, "calculated", seriesOf(t, calculatedReplicasGauge, ns, name), "", 5)
	wantOnly(t, "requested", seriesOf(t, requestedReplicasGauge, ns, name), "", 5)
	wantOnly(t, "applied", seriesOf(t, appliedReplicasGauge, ns, name), "", 5)
	wantOnly(t, "target as read before the write", seriesOf(t, targetReplicasGauge, ns, name), "", 1)
	if at := seriesOf(t, appliedTimestampGauge, ns, name)[""]; at <= 0 {
		t.Fatalf("applied timestamp: %v", at)
	}
	wantWrites(t, seriesOf(t, scaleWritesTotal, ns, name), map[string]float64{writeApplied: 1})
	// The next reconcile holds at the target: it asks for the current count, writes nothing, and the last confirmed
	// write stays what it was.
	if d := runRPMReconcile(t, r, req, path); d.Action != "at_target" {
		t.Fatalf("second reconcile: %+v", d)
	}
	wantOnly(t, "decision", seriesOf(t, decisionActionGauge, ns, name), "action=at_target", 1)
	wantOnly(t, "requested", seriesOf(t, requestedReplicasGauge, ns, name), "", 5)
	wantOnly(t, "target", seriesOf(t, targetReplicasGauge, ns, name), "", 5)
	wantOnly(t, "applied", seriesOf(t, appliedReplicasGauge, ns, name), "", 5)
	wantWrites(t, seriesOf(t, scaleWritesTotal, ns, name), map[string]float64{writeApplied: 1})
}

func TestAWriteThatWasNotConfirmedIsNeverCountedAsApplied(t *testing.T) {
	scale := schema.GroupResource{Group: "apps", Resource: "deployments"}
	for _, c := range []struct {
		name   string
		err    error
		result string
	}{
		{"conflict", apierrors.NewConflict(scale, "x", fmt.Errorf("changed")), writeStale},
		{"forbidden", apierrors.NewForbidden(scale, "x", fmt.Errorf("no")), writeRejected},
		{"gateway timeout", apierrors.NewTimeoutError("no answer in time", 1), writeUnknown},
		{"internal error", apierrors.NewInternalError(fmt.Errorf("boom")), writeUnknown},
		{"deadline", context.DeadlineExceeded, writeUnknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, req, _ := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
			wrapClient(r, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if sub == "scale" {
						return c.err
					}
					return cl.SubResource(sub).Update(ctx, obj, opts...)
				},
			})
			r.of(req.NamespacedName.String()).lastReconcile = time.Time{}
			_, _ = r.Reconcile(context.Background(), req) // a failed write ends the reconcile with its error
			ns, name := req.Namespace, req.Name
			wantWrites(t, seriesOf(t, scaleWritesTotal, ns, name), map[string]float64{c.result: 1})
			wantOnly(t, "requested (the attempt's target)", seriesOf(t, requestedReplicasGauge, ns, name), "", 5)
			wantAbsent(t, "applied", seriesOf(t, appliedReplicasGauge, ns, name))
			wantAbsent(t, "applied timestamp", seriesOf(t, appliedTimestampGauge, ns, name))
		})
	}
}

func TestWriteFailureKeepsAnUnknownOutcomeUnknown(t *testing.T) {
	gr := schema.GroupResource{Group: "apps", Resource: "deployments"}
	for _, c := range []struct {
		err  error
		want string
	}{
		{apierrors.NewConflict(gr, "x", fmt.Errorf("rv")), writeStale},
		{fmt.Errorf("%w: not listed", errWriteNotAllowed), writeNotAllowed},
		{apierrors.NewForbidden(gr, "x", fmt.Errorf("no")), writeRejected},
		{apierrors.NewNotFound(gr, "x"), writeRejected},
		{apierrors.NewTooManyRequests("slow down", 1), writeRejected},
		{fmt.Errorf("update: %w", apierrors.NewForbidden(gr, "x", fmt.Errorf("no"))), writeRejected},
		{apierrors.NewTimeoutError("no answer", 1), writeUnknown},
		{apierrors.NewServerTimeout(gr, "update", 1), writeUnknown},
		{apierrors.NewInternalError(fmt.Errorf("boom")), writeUnknown},
		{apierrors.NewServiceUnavailable("down"), writeUnknown},
		{context.DeadlineExceeded, writeUnknown},
		{fmt.Errorf("connection reset by peer"), writeUnknown},
	} {
		if got := writeFailure(c.err); got != c.want {
			t.Errorf("%v: got %s, want %s", c.err, got, c.want)
		}
	}
}

func TestARefusedTargetRequestsNothingAndAttemptsNoWrite(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	r.WriteAllowlist = allowlistFor(t, req.Namespace, "another-deployment", "abc")
	if d := runRPMReconcile(t, r, req, path); d.Action != "target_not_allowed" {
		t.Fatalf("setup: %+v", d)
	}
	ns, name := req.Namespace, req.Name
	wantOnly(t, "decision", seriesOf(t, decisionActionGauge, ns, name), "action=target_not_allowed", 1)
	wantOnly(t, "calculated", seriesOf(t, calculatedReplicasGauge, ns, name), "", 5)
	wantAbsent(t, "requested", seriesOf(t, requestedReplicasGauge, ns, name))
	wantWrites(t, seriesOf(t, scaleWritesTotal, ns, name), nil)
	if got := seriesOf(t, conditionReasonGauge, ns, name); got["reason=TargetNotAllowed,type=ScalingActive"] != 1 {
		t.Fatalf("the hold reason must be exported: %v", got)
	}
}

func TestTheCapacityIsPublishedInRequestsPerSecondWithItsSource(t *testing.T) {
	t.Cleanup(func() { forgetStageMetrics("ns-c", "pa-c") })
	q := resource.MustParse("17500m")
	spec := autoscalerv1alpha1.PredictiveAutoscalerSpec{Metrics: autoscalerv1alpha1.MetricsConfig{
		Requests: &autoscalerv1alpha1.RequestsMetric{CapacityPerReplica: &q}}}
	rpm, source, ok := perReplicaCapacityRPM(spec)
	recordCapacity("ns-c", "pa-c", rpm, source, ok)
	wantOnly(t, "capacity", seriesOf(t, capacityPerReplicaGauge, "ns-c", "pa-c"), "source=capacityPerReplica", 17.5)
	spec.Metrics.Requests = &autoscalerv1alpha1.RequestsMetric{TargetRPS: 10} // the source changes: one series
	rpm, source, ok = perReplicaCapacityRPM(spec)
	recordCapacity("ns-c", "pa-c", rpm, source, ok)
	wantOnly(t, "capacity", seriesOf(t, capacityPerReplicaGauge, "ns-c", "pa-c"), "source=targetRPS", 10)
	spec.Metrics.Requests = nil
	rpm, source, ok = perReplicaCapacityRPM(spec)
	recordCapacity("ns-c", "pa-c", rpm, source, ok)
	wantAbsent(t, "no capacity resolves", seriesOf(t, capacityPerReplicaGauge, "ns-c", "pa-c"))
}

func TestTheForecastWindowIsPublishedAlsoWhenUntrustedAndTheUsedFamilyOnlyWhenAccepted(t *testing.T) {
	ns, name := "ns-w", "pa-w"
	t.Cleanup(func() { forgetStageMetrics(ns, name) })
	resp := &v2Response{SelectedCandidate: "seasonal_naive", ModelFamily: "seasonal_naive", TrustState: "Shadow",
		LeadSeconds: 600, IssuedAtMs: 1_794_000_030_500, WindowStart: 1_794_000_600, WindowEnd: 1_794_000_660,
		ValidUntil: 1_794_000_540}
	recordPredictionWindow(ns, name, resp, false) // a shadow candidate: shown, not used
	wantOnly(t, "selected", seriesOf(t, selectedFamilyGauge, ns, name), "family=seasonal_naive", 1)
	wantAbsent(t, "used", seriesOf(t, usedFamilyGauge, ns, name))
	wantOnly(t, "lead", seriesOf(t, predictionLeadGauge, ns, name), "", 600)
	wantOnly(t, "issued", seriesOf(t, predictionIssuedGauge, ns, name), "", 1_794_000_030.5)
	wantOnly(t, "window start", seriesOf(t, predictionWindowStartGauge, ns, name), "", 1_794_000_600)
	wantOnly(t, "window end", seriesOf(t, predictionWindowEndGauge, ns, name), "", 1_794_000_660)
	wantOnly(t, "valid until", seriesOf(t, predictionValidUntilGauge, ns, name), "", 1_794_000_540)
	resp.SelectedCandidate, resp.ModelFamily = "statistical", "statistical"
	recordPredictionWindow(ns, name, resp, true) // accepted: the obsolete selection is gone, not left at 1 or 0
	wantOnly(t, "selected", seriesOf(t, selectedFamilyGauge, ns, name), "family=statistical", 1)
	wantOnly(t, "used", seriesOf(t, usedFamilyGauge, ns, name), "family=statistical", 1)
	recordPredictionWindow(ns, name, resp, false)
	wantAbsent(t, "used (no longer accepted)", seriesOf(t, usedFamilyGauge, ns, name))
	resp.SelectedCandidate = "something new"
	recordPredictionWindow(ns, name, resp, false)
	wantOnly(t, "an unknown family is not a label", seriesOf(t, selectedFamilyGauge, ns, name), "family=Other", 1)
	recordPredictionWindow(ns, name, nil, false) // no verified forecast: nothing is shown
	for what, c := range map[string]prometheus.Collector{"selected": selectedFamilyGauge, "lead": predictionLeadGauge,
		"issued": predictionIssuedGauge, "start": predictionWindowStartGauge, "end": predictionWindowEndGauge,
		"valid": predictionValidUntilGauge} {
		wantAbsent(t, what, seriesOf(t, c, ns, name))
	}
}

func TestLabelsNeverCarryFreeText(t *testing.T) {
	ns, name := "ns-l", "pa-l"
	t.Cleanup(func() { forgetConditionMetrics(ns, name) })
	for _, text := range []string{`Get "https://10.0.0.1": dial tcp: i/o timeout`, "UserSuppliedValue123", "", "ready"} {
		recordConditionMetrics(ns, name, "Active", true, []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, Reason: text}})
		wantOnly(t, "reason "+text, seriesOf(t, conditionReasonGauge, ns, name), "reason=Other,type=Ready", 1)
	}
	recordConditionMetrics(ns, name, "Active", true, []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "ReconcileCompleted"}})
	wantOnly(t, "the previous reason is removed", seriesOf(t, conditionReasonGauge, ns, name), "reason=ReconcileCompleted,type=Ready", 1)
	recordDecisionAction(ns, name, "rm -rf / ; made up")
	wantOnly(t, "action", seriesOf(t, decisionActionGauge, ns, name), "action=Other", 1)
	recordWrite(ns, name, "made up", 3, 1)
	if got := seriesOf(t, scaleWritesTotal, ns, name); len(got) != 1 || got["result=Other"] != 1 {
		t.Fatalf("write result: %v", got)
	}
	wantAbsent(t, "an unknown result is not a confirmed write", seriesOf(t, appliedReplicasGauge, ns, name))
}

func TestADeletedAutoscalerLeavesNoStageSeries(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	runRPMReconcile(t, r, req, path)
	recordPredictionWindow(req.Namespace, req.Name, &v2Response{SelectedCandidate: "statistical", ModelFamily: "statistical"}, true)
	evidence := &centralEvidence{}
	evidence.know(r.now(), goodDays(r.now(), 600, 60000))
	recordCentral(req.Namespace, req.Name, true, evidence, 120)
	collectors := map[string]prometheus.Collector{"mode": modeGauge, "reason": conditionReasonGauge, "action": decisionActionGauge,
		"calculated": calculatedReplicasGauge, "requested": requestedReplicasGauge, "applied": appliedReplicasGauge,
		"applied at": appliedTimestampGauge, "target": targetReplicasGauge, "ready": targetReadyReplicasGauge,
		"writes": scaleWritesTotal, "capacity": capacityPerReplicaGauge, "selected": selectedFamilyGauge, "used": usedFamilyGauge,
		"lead": predictionLeadGauge, "issued": predictionIssuedGauge, "start": predictionWindowStartGauge,
		"end": predictionWindowEndGauge, "valid": predictionValidUntilGauge, "central in use": centralInUseGauge,
		"central days": centralDaysGauge, "central saved": centralSavedGauge, "central extra": centralExtraGauge,
		"last decision": lastDecisionGauge}
	for what, c := range collectors {
		if len(seriesOf(t, c, req.Namespace, req.Name)) == 0 {
			t.Fatalf("setup: %s has no series", what)
		}
	}
	a := getPA(t, r, req)
	if err := r.Delete(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	r.of(req.NamespacedName.String()).lastReconcile = time.Time{}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	for what, c := range collectors {
		wantAbsent(t, what+" after the autoscaler was deleted", seriesOf(t, c, req.Namespace, req.Name))
	}
}

// exported returns the operator's metrics that have a series of the autoscaler ("": not asked), or of the target ("": not
// asked), which carries it as the label application.
func exported(t *testing.T, ns, autoscaler, application string) []string {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range families {
		for _, m := range f.GetMetric() {
			l := map[string]string{}
			for _, p := range m.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			if l["namespace"] == ns && ((autoscaler != "" && l["autoscaler"] == autoscaler) || (application != "" && l["application"] == application)) {
				out = append(out, f.GetName())
				break
			}
		}
	}
	return out
}

// Nothing of a deleted autoscaler stays on a dashboard as if it were alive, and nothing of a target it no longer has.
func TestADeletedAutoscalerAndAFormerTargetLeaveNoSeriesAtAll(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	ns, name := req.Namespace, req.Name
	forecastServer(t).Store(6000.0)
	perTarget := 0
	for _, file := range []string{"metrics.go", "stage_metrics.go"} {
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		perTarget += len(regexp.MustCompile(`\[\]string\{[^}]*"application"`).FindAllString(string(source), -1))
	}
	published := func(target string) {
		t.Helper()
		if d := runRPMReconcile(t, r, req, path); d.Application != target || d.ForecastStatus != "used" {
			t.Fatalf("setup: %+v", d)
		}
		for _, c := range []*prometheus.CounterVec{sanityRejectionsTotal, overestimateOverridesTotal} { // events of other decisions
			c.WithLabelValues(target, ns, name).Inc()
		}
		if got := exported(t, ns, "", target); len(got) != perTarget {
			t.Fatalf("setup: %d metrics are labelled with the target, %d of them exported for %s: %v", perTarget, len(got), target, got)
		}
	}
	gone := func(what, autoscaler, target string) {
		t.Helper()
		if got := exported(t, ns, autoscaler, target); len(got) != 0 {
			t.Fatalf("%s: still exported: %v", what, got)
		}
	}
	var dep appsv1.Deployment
	if err := r.Get(context.Background(), req.NamespacedName, &dep); err != nil {
		t.Fatal(err)
	}
	other := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name + "-other", Namespace: ns, UID: "other"}, Spec: *dep.Spec.DeepCopy()}
	if err := r.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	published(name)
	a := getPA(t, r, req)
	a.Spec.TargetDeployment.Name = other.Name
	if err := r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	published(other.Name)
	gone("the former target", "", name)

	// A second autoscaler of the same target (one in Recommend mode beside the Active one) has series of its own.
	beside := getPA(t, r, req)
	beside.Name, beside.ResourceVersion, beside.UID, beside.Spec.Mode = name+"-beside", "", "beside", autoscalerv1alpha1.ModeRecommend
	if err := r.Create(context.Background(), beside); err != nil {
		t.Fatal(err)
	}
	second := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: beside.Name}}
	reconcileOnce(t, r, second)
	of := func(q ctrl.Request) (n int) { // the metrics with the target's name that this autoscaler publishes
		for _, m := range exported(t, ns, q.Name, "") {
			if slices.Contains(exported(t, ns, "", other.Name), m) {
				n++
			}
		}
		return n
	}
	was := of(second)
	remove := func(q ctrl.Request) {
		t.Helper()
		if err := r.Delete(context.Background(), getPA(t, r, q)); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, q)
	}
	remove(req)
	gone("the first autoscaler", name, "")
	if n := of(second); n != was || n < 7 {
		t.Fatalf("the other autoscaler still has this target: %d of its %d metrics", n, was)
	}
	remove(second)
	gone("after both were deleted", second.Name, other.Name)
}

// To try other settings somebody makes a second autoscaler for the same Deployment, in mode Recommend beside the one that scales it. Each has its numbers under
// its own name: neither writes over the other's, and one that cannot measure removes only its own. So does the ledger: a line says who decided.
func TestTwoAutoscalersOfOneDeploymentHaveTheirOwnNumbers(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000") // needs 5 at the capacity of the harness
	beside := getPA(t, r, req)
	beside.Name, beside.ResourceVersion, beside.UID, beside.Spec.Mode = req.Name+"-beside", "", "beside", autoscalerv1alpha1.ModeRecommend
	beside.Spec.MinReplicas = 9
	if err := r.Create(context.Background(), beside); err != nil {
		t.Fatal(err)
	}
	second := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: req.Namespace, Name: beside.Name}}
	t.Cleanup(func() { forgetConditionMetrics(second.Namespace, second.Name) })
	numbers := func(when string, first, other float64) {
		t.Helper()
		for q, want := range map[ctrl.Request]float64{req: first, second: other} {
			got := seriesOf(t, desiredReplicasGauge, q.Namespace, q.Name)
			if len(got) != 1 || got["application="+req.Name] != want {
				t.Errorf("%s: desired_replicas of %s: %v, want %v", when, q.Name, got, want)
			}
		}
	}
	for range 2 { // in both orders
		for _, q := range []ctrl.Request{req, second} {
			reconcileOnce(t, r, q)
			if d := lastDecision(t, path); d.AutoscalerName != q.Name || d.Application != req.Name {
				t.Fatalf("the line of %s says %q and %q", q.Name, d.AutoscalerName, d.Application)
			}
		}
	}
	numbers("both have decided", 5, 9)
	for q, want := range map[ctrl.Request]metav1.ConditionStatus{req: metav1.ConditionFalse, second: metav1.ConditionTrue} {
		if c := condition(t, r, q.NamespacedName, "ConflictDetected"); c.Status != want { // only one that scales is in the way of another
			t.Errorf("ConflictDetected of %s: %s %s: %s", q.Name, c.Status, c.Reason, c.Message)
		}
	}
	if d := getPA(t, r, second); d.Status.CalculatedReplicas != 9 {
		t.Errorf("Calculated of the second one: %d", d.Status.CalculatedReplicas)
	}

	vmServer(t, "", 500) // the second one's store answers no more
	reconcileOnce(t, r, second)
	if d := lastDecision(t, path); d.AutoscalerName != second.Name || d.TelemetryStatus != "unavailable" {
		t.Fatalf("setup: %+v", d)
	}
	if got := seriesOf(t, currentRpmGauge, second.Namespace, second.Name); len(got) != 0 {
		t.Errorf("the second one has no rate: %v", got)
	}
	if got := seriesOf(t, currentRpmGauge, req.Namespace, req.Name); got["application="+req.Name] != 3000 {
		t.Errorf("the first one's rate went with it: %v", got)
	}
}

// The time of the last completed decision is what tells an operator that still answers its scrape but decides nothing any
// more. Every decision sets it, also one that only holds or recommends; a reconcile that decides nothing leaves it alone.
func TestTheLastDecisionIsStamped(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	now := v2Origin
	r.Clock = func() time.Time { return now }
	stamped := func(what string, want time.Time) {
		t.Helper()
		wantOnly(t, what, seriesOf(t, lastDecisionGauge, req.Namespace, req.Name), "", float64(want.Unix()))
	}
	runRPMReconcile(t, r, req, path)
	stamped("a scale-up", now)
	first := now
	now = now.Add(time.Minute)
	if _, err := r.Reconcile(context.Background(), req); err != nil { // throttled: not due yet
		t.Fatal(err)
	}
	stamped("no decision", first)
	vmServer(t, "", 500)
	if d := runRPMReconcile(t, r, req, path); d.Action != "keep_current" {
		t.Fatalf("setup: %+v", d)
	}
	stamped("a hold", now)
	now = now.Add(time.Minute)
	setReplicas(t, r, req, 0)
	if d := runRPMReconcile(t, r, req, path); d.Action != "paused" {
		t.Fatalf("setup: %+v", d)
	}
	stamped("a paused target", now)
	last := now
	now = now.Add(time.Minute)
	if err := r.Delete(context.Background(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: req.Name, Namespace: req.Namespace}}); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, req)
	if c := condition(t, r, req.NamespacedName, "Ready"); c.Reason != "DeploymentNotFound" {
		t.Fatalf("setup: %+v", c)
	}
	stamped("a reconcile that ended before it decided", last)
}

// The reasons are an explicit list, so the list must keep up with the code: every reason literal the operator's
// sources pass to a condition is in it. (A reason that is missing would be exported as Other, never as free text.)
func TestEveryReasonTheOperatorSetsIsExportedByName(t *testing.T) {
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`\bset(?:Status)?\("[A-Za-z]+", [A-Za-z.]+, "([A-Za-z0-9]+)"`), // set("Type", ok, "Reason"
		regexp.MustCompile(`updateStatusWithError\(ctx, [^,]+, "([A-Za-z0-9]+)"`),         // a failed reconcile
		regexp.MustCompile(`v2Verdict\{(?:Eligible: true, )?Reason: "([A-Za-z0-9]+)"`),    // the operator's verdicts
		regexp.MustCompile(`return (?:true|false), "([A-Za-z0-9]+)"`),                     // readiness, capacityCondition
		regexp.MustCompile(`\bBlocked(?:, obs\.BlockedMsg)? = "([A-Za-z0-9]+)"`),          // ScaleOutBlocked
		regexp.MustCompile(`"[a-z_]+":\s+"([A-Z][A-Za-z0-9]+)"`),                          // forecastReasons
		regexp.MustCompile(`\breason = "([A-Z][A-Za-z0-9]+)"`),                            // a reason set in a variable
		regexp.MustCompile(`(?m)^\s+return "([A-Z][A-Za-z0-9]+)"$`),                       // v2FailureReason
		regexp.MustCompile(`const v2[A-Za-z]+ = "([A-Z][A-Za-z0-9]+)"`),                   // a reason held in a constant
		regexp.MustCompile(`= false, "([A-Z][A-Za-z0-9]+)"`),                              // the central forecast's outcome
		regexp.MustCompile(`return "([A-Z][A-Za-z0-9]+)", `),                              // centralGap
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range patterns {
			for _, m := range p.FindAllStringSubmatch(string(raw), -1) {
				found[m[1]] = f
			}
		}
	}
	if len(found) < 40 {
		t.Fatalf("the scan found only %d reasons: its patterns no longer match the sources", len(found))
	}
	for _, r := range []string{"NotEligible", "ForecastRejected", "RequestRefused", "DataUnavailable", v2AutoscalerLimitReached,
		"NotReleased", "NotEvaluated"} {
		if found[r] == "" {
			t.Errorf("the scan no longer finds %s: a reason set this way would be missed", r)
		}
	}
	for _, r := range append(append([]string{"Unavailable"}, v2Reasons...), v2ServiceErrors...) {
		found[r] = "the forecast contract"
	}
	// The documentation is the second witness: every reason the configuration reference names for a condition is
	// exported by name. (Its row also names the condition types and the statuses, which are not reasons.)
	doc, err := os.ReadFile(filepath.Join("..", "..", "docs", "configuration.md"))
	if err != nil {
		t.Fatal(err)
	}
	var row string
	for _, line := range strings.Split(string(doc), "\n") {
		if strings.HasPrefix(line, "| `conditions` |") {
			row = line
		}
	}
	notReasons := map[string]bool{"Unknown": true, "Off": true, "True": true, "False": true}
	for _, typ := range conditionMetricTypes {
		notReasons[typ] = true
	}
	documented := regexp.MustCompile("`([A-Z][A-Za-z0-9]+)`").FindAllStringSubmatch(row, -1)
	if len(documented) < 40 {
		t.Fatalf("the conditions row of docs/configuration.md names only %d terms: the row was not found", len(documented))
	}
	for _, m := range documented {
		if !notReasons[m[1]] {
			found[m[1]] = "docs/configuration.md"
		}
	}
	for reason, where := range found {
		if oneOf(reason, conditionReasons) != reason {
			t.Errorf("reason %s (%s) is not in conditionReasons: it would be exported as Other", reason, where)
		}
	}
	seen := map[string]bool{}
	for _, r := range conditionReasons {
		if seen[r] || r == otherLabel {
			t.Errorf("conditionReasons lists %s twice or reserves the fallback label", r)
		}
		seen[r] = true
	}
}

// A forecast that was accepted into the calculation but expired before the write was rejected by the final check:
// it is not the used family.
func TestAForecastRejectedByTheFinalCheckIsNotTheUsedFamily(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	f.stub.set("eligible", 1000)
	f.at(284)
	t.Cleanup(func() { forgetConditionMetrics(f.req.Namespace, f.req.Name) })
	wrapClient(f.r, interceptor.Funcs{
		SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj client.Object, out client.Object, opts ...client.SubResourceGetOption) error {
			if sub == "scale" {
				f.at(286) // the forecast's validity ends while the fresh Scale is read
			}
			return c.SubResource(sub).Get(ctx, obj, out, opts...)
		},
	})
	reconcileOnce(t, f.r, f.req)
	if d := lastDecision(t, f.path); d.V2 == nil || d.V2.Accepted {
		t.Fatalf("setup: the forecast must have expired before the write: %+v", d.V2)
	}
	ns, name := f.req.Namespace, f.req.Name
	wantAbsent(t, "used family after the final rejection", seriesOf(t, usedFamilyGauge, ns, name))
	if got := seriesOf(t, selectedFamilyGauge, ns, name); len(got) != 1 {
		t.Fatalf("the forecast in view is still shown: %v", got)
	}
	wantWrites(t, seriesOf(t, scaleWritesTotal, ns, name), map[string]float64{writeGuardAbort: 1})
}

// The last confirmed write belongs to the objects it was made for.
func TestTheAppliedStageDoesNotOutliveItsTargetOrItsAutoscaler(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	ns, name := req.Namespace, req.Name
	runRPMReconcile(t, r, req, path)
	wantOnly(t, "applied", seriesOf(t, appliedReplicasGauge, ns, name), "", 5)
	// A switch to Recommend keeps it, with its time: it is still the last write to this target.
	a := getPA(t, r, req)
	a.Spec.Mode = autoscalerv1alpha1.ModeRecommend
	if err := r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	at := seriesOf(t, appliedTimestampGauge, ns, name)[""]
	runRPMReconcile(t, r, req, path)
	wantOnly(t, "applied after a switch to Recommend", seriesOf(t, appliedReplicasGauge, ns, name), "", 5)
	wantOnly(t, "its time is unchanged", seriesOf(t, appliedTimestampGauge, ns, name), "", at)
	// The Deployment is replaced under its name: nothing was written to the new object.
	var dep appsv1.Deployment
	if err := r.Get(context.Background(), req.NamespacedName, &dep); err != nil {
		t.Fatal(err)
	}
	dep.UID = types.UID("replacement")
	if err := r.Update(context.Background(), &dep); err != nil {
		t.Fatal(err)
	}
	runRPMReconcile(t, r, req, path)
	wantAbsent(t, "applied after the target was replaced", seriesOf(t, appliedReplicasGauge, ns, name))
	wantAbsent(t, "applied timestamp after the target was replaced", seriesOf(t, appliedTimestampGauge, ns, name))
	// The autoscaler is deleted and created again between two reconciles (no reconcile saw it missing).
	recordWrite(ns, name, writeApplied, 7, 1)
	recordIdentity(ns, name, "autoscaler-1", "replacement")
	recordWrite(ns, name, writeApplied, 7, 1)
	recordIdentity(ns, name, "autoscaler-1", "replacement")
	wantOnly(t, "the same objects keep it", seriesOf(t, appliedReplicasGauge, ns, name), "", 7)
	recordIdentity(ns, name, "autoscaler-2", "replacement")
	wantAbsent(t, "applied after the autoscaler was recreated", seriesOf(t, appliedReplicasGauge, ns, name))
}

// A reconcile that ends before its decision leaves nothing standing that only a completed reconcile can say.
func TestAReconcileThatEndsEarlyRemovesTheStagesOfThePreviousOne(t *testing.T) {
	r, req, path := stageHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	ns, name := req.Namespace, req.Name
	runRPMReconcile(t, r, req, path)
	wantOnly(t, "applied", seriesOf(t, appliedReplicasGauge, ns, name), "", 5)
	var dep appsv1.Deployment
	if err := r.Get(context.Background(), req.NamespacedName, &dep); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(context.Background(), &dep); err != nil {
		t.Fatal(err)
	}
	r.of(req.NamespacedName.String()).lastReconcile = time.Time{}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	for what, c := range map[string]prometheus.Collector{"target": targetReplicasGauge, "ready": targetReadyReplicasGauge,
		"calculated": calculatedReplicasGauge, "requested": requestedReplicasGauge, "decision": decisionActionGauge,
		"capacity": capacityPerReplicaGauge, "applied (the target is gone)": appliedReplicasGauge,
		"applied timestamp": appliedTimestampGauge} {
		wantAbsent(t, what+" after a reconcile without a target", seriesOf(t, c, ns, name))
	}
	// What is still true stays: the mode, why the reconcile failed, and the count of past writes.
	if got := seriesOf(t, modeGauge, ns, name); got["mode=Active"] != 1 {
		t.Fatalf("mode: %v", got)
	}
	if got := seriesOf(t, conditionReasonGauge, ns, name); got["reason=DeploymentNotFound,type=Ready"] != 1 {
		t.Fatalf("the failure reason must be exported: %v", got)
	}
	wantWrites(t, seriesOf(t, scaleWritesTotal, ns, name), map[string]float64{writeApplied: 1})
}

// The service's own reason for a 503 is the condition's, and only by its exact code: anything else is DataUnavailable.
func TestTheServicesReasonForA503IsPassedOn(t *testing.T) {
	limit := `{"detail": {"error": "AutoscalerLimitReached", "message": "the service's registration limit is reached: 8 autoscalers are already registered"}}`
	coded := func(code string) error {
		return &forecastServerError{status: 503, body: fmt.Sprintf(`{"detail": {"error": %q, "message": "x"}}`, code)}
	}
	// The allowlist is what the service really answers with a 503, no more and no less.
	answered := map[string]bool{}
	for _, f := range []string{filepath.Join("forecasting", "service.py"), filepath.Join("api", "statistical.py")} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "ml-engine", f))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(`ServiceError\(503, "([A-Za-z]+)"`).FindAllStringSubmatch(string(raw), -1) {
			answered[m[1]] = true
		}
	}
	for code := range answered {
		if got := v2FailureReason(coded(code)); got != code || oneOf(got, conditionReasons) != got {
			t.Errorf("a 503 %s became %s", code, got)
		}
	}
	for _, code := range v2ServiceErrors {
		if !answered[code] {
			t.Errorf("the service has no 503 %s", code)
		}
	}
	for _, c := range []struct {
		err  error
		want string
	}{
		{coded("Ready"), "DataUnavailable"}, // a reason, but not one of a failed request
		{coded("AuthUnavailable"), "DataUnavailable"},
		{coded("SomethingNew"), "DataUnavailable"},
		{coded(""), "DataUnavailable"},
		{&forecastServerError{status: 503, body: limit}, "AutoscalerLimitReached"},
		{fmt.Errorf("forecast: %w", &forecastServerError{status: 503, body: limit}), "AutoscalerLimitReached"},
		{&forecastServerError{status: 503, body: `AutoscalerLimitReached`}, "DataUnavailable"}, // not the service's body
		{&forecastServerError{status: 503, body: `{"detail": "AutoscalerLimitReached"}`}, "DataUnavailable"},
		{&forecastServerError{status: 503, body: ``}, "DataUnavailable"},
		{&forecastServerError{status: 500, body: limit}, "DataUnavailable"}, // only on a 503
		{&forecastRefusedError{status: 422, body: limit}, "RequestRefused"},
		{fmt.Errorf("%w: bad window", errV2Refused), "ForecastRejected"},
		{context.DeadlineExceeded, "DataUnavailable"},
	} {
		got := v2FailureReason(c.err)
		if got != c.want {
			t.Errorf("%v: got %s, want %s", c.err, got, c.want)
		}
		if oneOf(got, conditionReasons) != got {
			t.Errorf("%s would be exported as Other", got)
		}
	}
}

// End to end: the service refuses the autoscaler at its limit. The autoscaler stays reactive, says why in a reason of
// its own (also as a metric label), warns once, and recovers when the service answers again.
func TestAnAutoscalerRefusedAtTheServiceLimitSaysSoAndStaysReactive(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	t.Cleanup(func() { forgetConditionMetrics(f.req.Namespace, f.req.Name) })
	f.stub.set("limit", 0)
	d := f.reconcile(t)
	if d.AppliedReplicas != 5 || d.Action != "scale_up" {
		t.Fatalf("the reactive need is still served: %+v", d)
	}
	c := f.cond(t, "PredictionReady")
	if c.Status != "False" || c.Reason != "AutoscalerLimitReached" || !strings.Contains(c.Message, "registration limit") {
		t.Fatalf("PredictionReady: %+v", c)
	}
	if ev := strings.Join(f.events(), "\n"); !strings.Contains(ev, "Warning PredictionNotReady AutoscalerLimitReached") {
		t.Fatalf("the limit must warn: %s", ev)
	}
	reasons := seriesOf(t, conditionReasonGauge, f.req.Namespace, f.req.Name)
	if reasons["reason=AutoscalerLimitReached,type=PredictionReady"] != 1 {
		t.Fatalf("the reason must be a metric label of its own: %v", reasons)
	}
	f.stub.set("status:503", 0) // another 503 is the transient kind
	f.at(310)
	f.reconcile(t)
	if c := f.cond(t, "PredictionReady"); c.Reason != "DataUnavailable" {
		t.Fatalf("an ordinary 503 stays DataUnavailable: %+v", c)
	}
}

// What the service says about a request it cannot answer yet reaches the user: its reason, and how far it is.
// Often the service has no forecast because the metrics store does not answer, and then it says of itself that it is busy. When the operator has
// got no rate either, its condition sends the reader to the store first; when it has one, it does not.
func TestV2SendsTheReaderToTheMetricsStoreFirst(t *testing.T) {
	const first = "was not measured either (TelemetryAvailable): look at the metrics store first"
	for name, c := range map[string]struct {
		service string
		store   bool // it answers the operator
		want    bool
	}{
		"both have no answer":        {"503 StateUnavailable", false, true},
		"only the service has none":  {"503 StateUnavailable", true, false},
		"only the operator has none": {"", false, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
			t.Cleanup(func() { forgetConditionMetrics(f.req.Namespace, f.req.Name) })
			if c.service != "" {
				f.stub.mode.Store(v2Mode{Kind: c.service, Message: "the service is at capacity"})
			}
			if !c.store {
				vmServer(t, "", 503)
			}
			f.reconcile(t)
			if got := f.cond(t, "PredictionReady"); got.Status != "False" || strings.Contains(got.Message, first) != c.want {
				t.Errorf("PredictionReady: %+v", got)
			}
			if got := f.cond(t, "TelemetryAvailable"); (got.Status == "True") != c.store {
				t.Errorf("TelemetryAvailable: %+v", got)
			}
		})
	}
}

func TestV2SaysWhyTheServiceHasNoForecastYet(t *testing.T) {
	for _, c := range []struct{ code, message string }{
		{"DataUnavailable", "the history is being loaded from the metrics store: 6 of 15 days so far"},
		{"HistoryInsufficient", "no forecast family has the history it needs: the rate at 2026-11-05T12:03:00Z, one season " +
			"before 2026-11-06T12:03:00Z, is not known"},
		{"StateUnavailable", "the service is at capacity"},
	} {
		t.Run(c.code, func(t *testing.T) {
			f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
			t.Cleanup(func() { forgetConditionMetrics(f.req.Namespace, f.req.Name) })
			f.stub.mode.Store(v2Mode{Kind: "503 " + c.code, Message: c.message})
			d := f.reconcile(t)
			if d.AppliedReplicas != 5 || d.DesiredSource != "reactive" || d.V2.Accepted || d.V2.Verdict != c.code {
				t.Fatalf("decision: %+v / %+v", d, d.V2)
			}
			if got := f.cond(t, "PredictionReady"); got.Status != "False" || got.Reason != c.code || !strings.Contains(got.Message, c.message) {
				t.Fatalf("PredictionReady: %+v", got)
			}
			if p := f.pa(t).Status.Prediction; p.Reason != c.code {
				t.Fatalf("status.prediction: %+v", p)
			}
			reasons := seriesOf(t, conditionReasonGauge, f.req.Namespace, f.req.Name)
			if reasons["reason="+c.code+",type=PredictionReady"] != 1 {
				t.Fatalf("the reason must be a metric label of its own: %v", reasons)
			}
			if ev := strings.Join(f.events(), "\n"); strings.Contains(ev, "Warning PredictionNotReady") {
				t.Fatalf("a passing cause is not a warning: %s", ev)
			}
		})
	}
}

// An autoscaler that was deleted and created again under its name, before a reconcile saw that it was gone, is another one: it has nothing of what the operator remembers of the
// former, and none of its series. Nor does one whose new target cannot be read go on showing what the forecast added for the old one, and how far it was trusted.
func TestNothingOfAFormerAutoscalerOrTargetStays(t *testing.T) {
	ctx := context.Background()
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	ns, name, key := req.Namespace, req.Name, req.String()
	t.Cleanup(func() { forgetConditionMetrics(ns, name) })
	forecast := func() { // as a decision with a forecast leaves them
		forecastRpmGauge.WithLabelValues(name, ns, name, "1").Set(9)
		modelInfoGauge.WithLabelValues(name, ns, name, "m", "1").Set(1)
		scaleEventsTotal.WithLabelValues(name, ns, name, "up").Inc()
		predictiveExtraReplicasGauge.WithLabelValues(ns, name).Set(2)
		predictiveCappedGauge.WithLabelValues(ns, name).Set(1)
		predictionGateGauge.WithLabelValues(ns, name, "Trusted").Set(1)
	}
	left := func() (all []string) {
		for what, c := range map[string]prometheus.Collector{"forecast": forecastRpmGauge, "model": modelInfoGauge, "events": scaleEventsTotal, "extra": predictiveExtraReplicasGauge,
			"capped": predictiveCappedGauge, "gate": predictionGateGauge} {
			if len(seriesOf(t, c, ns, name)) > 0 {
				all = append(all, what)
			}
		}
		slices.Sort(all)
		return all
	}
	again := func(uid types.UID) {
		t.Helper()
		a := getPA(t, r, req)
		if err := r.Delete(ctx, a); err != nil {
			t.Fatal(err)
		}
		a.ResourceVersion, a.UID, a.Status = "", uid, autoscalerv1alpha1.PredictiveAutoscalerStatus{}
		if err := r.Create(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	again("uid-first")
	reconcileOnce(t, r, req)
	forecast()
	reconcileOnce(t, r, req)
	if got := left(); !slices.Equal(got, []string{"events", "forecast", "model"}) { // no forecast for this decision, so it added nothing. The rest is of the older engine, with its times
		t.Errorf("the same autoscaler: %v", got)
	}
	forecast()
	r.of(key).lastReconcile, r.of(key).retryAt = time.Now(), time.Now().Add(time.Hour)
	again("uid-second")
	if _, err := r.Reconcile(ctx, req); err != nil { // the former one had just been decided, and was to try something again later: this one does not wait for that
		t.Fatal(err)
	}
	if got := left(); len(got) > 0 || len(seriesOf(t, currentRpmGauge, ns, name)) != 1 || r.of(key).uid != "uid-second" {
		t.Errorf("another one of its name: %v, %v", got, r.of(key).uid)
	}
	// The Deployment was deleted and created again under its name, and nobody has looked in between.
	forecast()
	var d appsv1.Deployment
	if err := r.Get(ctx, req.NamespacedName, &d); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, &d); err != nil {
		t.Fatal(err)
	}
	d.ResourceVersion, d.UID = "", "uid-of-the-next-deployment"
	if err := r.Create(ctx, &d); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, req)
	if got := left(); len(got) > 0 || len(seriesOf(t, currentRpmGauge, ns, name)) != 1 || r.of(key).scale.targetUID != "uid-of-the-next-deployment" {
		t.Errorf("another Deployment of its name: %v, %v", got, r.of(key).scale.targetUID)
	}
	forecast()
	a := getPA(t, r, req)
	a.Spec.TargetDeployment.Name = "gone"
	if err := r.Update(ctx, a); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, req)
	if got := left(); len(got) > 0 || condition(t, r, req.NamespacedName, "Ready").Reason != "DeploymentNotFound" {
		t.Errorf("a target that is not there: %v", got)
	}
	// The API server has the next one of the name already, and the cache still shows that one: until it has the next one, everything stays as it is.
	forecast()
	a = getPA(t, r, req)
	a.Spec.Behavior = &autoscalerv1alpha1.BehaviorConfig{CentralForecast: &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120}}
	if err := r.Update(ctx, a); err != nil {
		t.Fatal(err)
	}
	r.of(key).lastReconcile = time.Time{}
	r.APIReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
		opts ...client.GetOption) error {
		err := c.Get(ctx, key, obj, opts...)
		if a, ok := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); ok {
			a.UID = "uid-third"
		}
		return err
	}})
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := left(); len(got) != 6 || r.of(key).uid != "uid-second" {
		t.Errorf("one that the cache does not show yet: %v, %v", got, r.of(key).uid)
	}
}

// An autoscaler was deleted and made again under its name, and the operator's cache still shows the former one. Until the cache has the new one, nothing is decided, written or forgotten. So what
// the operator remembers is never of an object that the cache does not have yet, and the retry after a failed write, for one, comes when it is due.
func TestACacheThatShowsTheFormerAutoscalerForAWhile(t *testing.T) {
	ctx := context.Background()
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120) // five pods
	view, key := f.behind(t), f.req.NamespacedName.String()
	next := func(uid types.UID) *autoscalerv1alpha1.PredictiveAutoscaler {
		a := f.pa(t)
		if err := f.r.Delete(ctx, a.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		a.ResourceVersion, a.UID, a.Status = "", uid, autoscalerv1alpha1.PredictiveAutoscalerStatus{}
		if err := f.r.Create(ctx, a); err != nil {
			t.Fatal(err)
		}
		return f.pa(t)
	}
	former := next("uid-former")
	f.reconcile(t)
	next("uid-next")
	d := targetOf(t, f)
	d.Spec.Replicas = ptrTo(int32(1))
	if err := f.r.Update(ctx, d); err != nil {
		t.Fatal(err)
	}
	before := f.stub.requests.Load()
	look := func(second int, cached *autoscalerv1alpha1.PredictiveAutoscaler, wait time.Duration, uid types.UID, decided bool, pods int32) {
		t.Helper()
		f.at(second)
		if cached != nil {
			view.cached = cached.DeepCopy()
		}
		res, err := f.r.Reconcile(ctx, f.req)
		if asked := f.stub.requests.Load() > before; err != nil || res.RequeueAfter != wait || asked != decided || f.r.of(key).uid != uid || replicasOf(t, f.r, f.req.NamespacedName) != pods {
			t.Errorf("at %d: %v, %v; a forecast was asked for: %t; it remembers %s; %d pods", second, res, err, asked, f.r.of(key).uid, replicasOf(t, f.r, f.req.NamespacedName))
		}
	}
	for _, second := range []int{70, 75, 130} {
		look(second, former, staleDecisionRetry, former.UID, false, 1)
	}
	failingScaleWrites(f.r, 1)
	look(135, nil, failedWriteRetry, "uid-next", true, 1)
	look(140, nil, 10*time.Second, "uid-next", true, 1)
	if up := seriesOf(t, scaleEventsTotal, f.req.Namespace, f.req.Name); len(up) > 0 {
		t.Errorf("scale events of the former one: %v", up)
	}
	look(150, nil, 31*time.Second, "uid-next", true, 5)
	if up := seriesOf(t, scaleEventsTotal, f.req.Namespace, f.req.Name); len(up) != 1 {
		t.Errorf("scale events: %v", up)
	}
}
