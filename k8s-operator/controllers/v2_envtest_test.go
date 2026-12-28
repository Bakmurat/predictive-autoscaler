package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Forecast contract v2 against a real API server: the CRD schema of the v2 settings and the startup budget, the
// published lead as the forecasting service would read it, and Recommend writing nothing in any v2 state.

// v2EnvFixture's clock starts 10 s into v2Origin; next() moves it to the next grid origin (a new forecast window).
func v2EnvFixture(t *testing.T, mode string) (*envFixture, *v2Stub, func()) {
	t.Helper()
	f := envHarness(t, mode)
	now := v2Origin.Add(10 * time.Second)
	f.r.Clock = func() time.Time { return now }
	next := func() { now = now.Add(300 * time.Second) }
	ctx := context.Background()
	var pa autoscalerv1alpha1.PredictiveAutoscaler
	if err := f.c.Get(ctx, f.req.NamespacedName, &pa); err != nil {
		t.Fatal(err)
	}
	capacity := resource.MustParse("10")
	fallback := int32(120)
	pa.Spec.Metrics.Requests = &autoscalerv1alpha1.RequestsMetric{Enabled: true, CapacityPerReplica: &capacity}
	pa.Spec.Prediction.ForecastV2Settings = fiveMinuteSettings()
	pa.Spec.Behavior = &autoscalerv1alpha1.BehaviorConfig{Startup: &autoscalerv1alpha1.StartupBehavior{FallbackDelaySeconds: &fallback}}
	if err := f.c.Update(ctx, &pa); err != nil {
		t.Fatal(err)
	}
	stub := startV2Stub(t, f.c, f.r.now)
	return f, stub, next
}

func TestEnvtestV2RecommendNeverWritesInAnyState(t *testing.T) {
	f, stub, next := v2EnvFixture(t, autoscalerv1alpha1.ModeRecommend) // 3000 rpm at 10 rps per replica: 5 needed
	for _, kind := range []string{"collecting", "shadow", "status:503", "status:422", "malformed", "wrong-epoch", "eligible"} {
		next() // each state on its own origin: one answer per window
		stub.set(kind, 1000)
		reconcileOnce(t, f.r, f.req)
		d := lastDecision(t, f.path)
		if d.Action != "recommend" || *f.deployment(t).Spec.Replicas != 1 {
			t.Fatalf("%s: Recommend wrote: %+v (replicas %d)", kind, d, *f.deployment(t).Spec.Replicas)
		}
	}
	var pa autoscalerv1alpha1.PredictiveAutoscaler
	if err := f.c.Get(context.Background(), f.req.NamespacedName, &pa); err != nil {
		t.Fatal(err)
	}
	c := meta.FindStatusCondition(pa.Status.Conditions, "PredictionReady")
	if c == nil || c.Status != "True" || !strings.Contains(c.Message, "Recommend mode still makes no writes") ||
		pa.Status.CalculatedReplicas != 7 || pa.Status.Prediction == nil || !pa.Status.Prediction.Eligible {
		t.Fatalf("ready to activate with a recommendation of 7: %+v / %+v", c, pa.Status)
	}
	// The lead as stored by the API server: exactly the keys contracts.resolve_lead requires, zeros included.
	var u unstructured.Unstructured
	u.SetGroupVersionKind(autoscalerv1alpha1.GroupVersion.WithKind("PredictiveAutoscaler"))
	if err := f.c.Get(context.Background(), f.req.NamespacedName, &u); err != nil {
		t.Fatal(err)
	}
	lead, _, _ := unstructured.NestedMap(u.Object, "status", "prediction", "lead")
	raw, _ := json.Marshal(lead)
	if want := `{"actuationAllowanceSeconds":15,"method":"configured","observedGeneration":` +
		jsonInt(pa.Generation) + `,"sampleCount":0,"seconds":900,"startupDelaySeconds":120}`; string(raw) != want {
		t.Fatalf("stored lead %s, want %s", raw, want)
	}
}

func jsonInt(v int64) string { b, _ := json.Marshal(v); return string(b) }

func TestEnvtestV2ActiveWritesOnlyAVerifiedForecast(t *testing.T) {
	f, stub, next := v2EnvFixture(t, autoscalerv1alpha1.ModeActive)
	stub.set("shadow", 1000)
	reconcileOnce(t, f.r, f.req)
	if got := *f.deployment(t).Spec.Replicas; got != 5 {
		t.Fatalf("an untrusted forecast leaves the reactive 5, got %d", got)
	}
	next()
	stub.set("eligible", 1000) // P = 5 + min(2, ceil(2.5)) = 7
	reconcileOnce(t, f.r, f.req)
	if got := *f.deployment(t).Spec.Replicas; got != 7 {
		t.Fatalf("a verified forecast raises the count to the capped 7, got %d", got)
	}
}

// The CRD's rule on spec.prediction and the operator's resolver decide historyDays alike: engine statistical, also as the
// default, needs two days (the calibration scale is fitted from residuals one day apart), the legacy engine keeps one.
func TestEnvtestV2HistoryDaysAdmissionMatchesResolver(t *testing.T) {
	f := envHarness(t, autoscalerv1alpha1.ModeRecommend)
	ctx := context.Background()
	for _, c := range []struct {
		name     string
		pred     map[string]interface{}
		admitted bool
	}{
		{"hist-statistical-1", map[string]interface{}{"engine": "statistical", "historyDays": int64(1)}, false},
		{"hist-statistical-2", map[string]interface{}{"engine": "statistical", "historyDays": int64(2)}, true},
		{"hist-legacy-1", map[string]interface{}{"engine": "legacyLstm", "sampleIntervalSeconds": int64(600), "historyDays": int64(1)}, true},
		{"hist-no-engine-1", map[string]interface{}{"historyDays": int64(1)}, false},
		{"hist-no-engine-2", map[string]interface{}{"historyDays": int64(2)}, true},
	} {
		u := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": autoscalerv1alpha1.GroupVersion.String(), "kind": "PredictiveAutoscaler",
			"metadata": map[string]interface{}{"name": c.name, "namespace": f.req.Namespace},
			"spec": map[string]interface{}{"targetDeployment": map[string]interface{}{"name": "web", "namespace": f.req.Namespace},
				"minReplicas": int64(1), "maxReplicas": int64(3), "prediction": c.pred}}}
		err := f.c.Create(ctx, u)
		if (err == nil) != c.admitted {
			t.Errorf("%s: admission accepted=%v, want %v (%v)", c.name, err == nil, c.admitted, err)
		}
		if err != nil && !strings.Contains(err.Error(), "historyDays must be at least 2 with engine statistical") {
			t.Errorf("%s: the refusal does not name the rule: %v", c.name, err)
		}
		raw, _ := json.Marshal(c.pred)
		var spec autoscalerv1alpha1.PredictiveAutoscalerSpec
		if jerr := json.Unmarshal(raw, &spec.Prediction); jerr != nil {
			t.Fatal(jerr)
		}
		if _, rerr := resolveV2Settings(spec); (rerr == nil) != c.admitted {
			t.Errorf("%s: the resolver accepted=%v but admission accepted=%v (%v)", c.name, rerr == nil, c.admitted, rerr)
		}
	}
}

// The CRD's rules on spec and the operator's own check agree on which settings let the central forecast's evidence grow. What
// is left out has a default that fits: nothing of spec.prediction is needed. The rules concern only an autoscaler that sets
// centralForecast.
func TestEnvtestCentralForecastAdmissionMatchesTheOperator(t *testing.T) {
	f := envHarness(t, autoscalerv1alpha1.ModeRecommend)
	// The interval may be one that nobody wrote: the CRD of earlier revisions stored 300 in every autoscaler with a prediction.
	const engine, cadence = "behavior.centralForecast needs prediction.engine statistical",
		"behavior.centralForecast needs prediction.sampleIntervalSeconds 60 or 120 and prediction.updateIntervalSeconds at most 120 " +
			"(60 is the default of both, but an autoscaler from before CRD revision 11 has updateIntervalSeconds 300 stored: write 60)"
	create := func(name string, prediction, behavior map[string]interface{}) (*unstructured.Unstructured, error) {
		spec := map[string]interface{}{"targetDeployment": map[string]interface{}{"name": "web", "namespace": f.req.Namespace},
			"minReplicas": int64(1), "maxReplicas": int64(3)}
		if prediction != nil {
			spec["prediction"] = prediction
		}
		if behavior != nil {
			spec["behavior"] = behavior
		}
		u := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": autoscalerv1alpha1.GroupVersion.String(), "kind": "PredictiveAutoscaler",
			"metadata": map[string]interface{}{"name": name, "namespace": f.req.Namespace}, "spec": spec}}
		return u, f.c.Create(context.Background(), u)
	}
	statistical := func(grid, update int64) map[string]interface{} { // 0: not set
		m := map[string]interface{}{"engine": "statistical"}
		if grid > 0 {
			m["sampleIntervalSeconds"] = grid
		}
		if update > 0 {
			m["updateIntervalSeconds"] = update
		}
		return m
	}
	for name, c := range map[string]struct {
		prediction map[string]interface{}
		refusal    string // "": accepted
	}{
		"grid-60-update-60":   {statistical(60, 60), ""},
		"grid-60-update-120":  {statistical(60, 120), ""},
		"grid-120-update-60":  {statistical(120, 60), ""},
		"grid-120-update-120": {statistical(120, 120), ""},
		"grid-default":        {statistical(0, 60), ""},
		"grid-180":            {statistical(180, 60), cadence},
		"grid-300-no-engine":  {map[string]interface{}{"sampleIntervalSeconds": int64(300)}, cadence},
		"update-default":      {statistical(60, 0), ""},
		"update-121":          {statistical(60, 121), cadence},
		"update-300-alone":    {statistical(0, 300), cadence},
		"no-prediction":       {nil, ""},
		"empty-prediction":    {map[string]interface{}{}, ""},
		"no-engine":           {map[string]interface{}{"sampleIntervalSeconds": int64(60), "updateIntervalSeconds": int64(60)}, ""},
		"legacy-engine":       {map[string]interface{}{"engine": "legacyLstm", "sampleIntervalSeconds": int64(60), "updateIntervalSeconds": int64(60)}, engine},
		"legacy-engine-alone": {map[string]interface{}{"engine": "legacyLstm"}, engine},
	} {
		_, err := create(name, c.prediction, map[string]interface{}{"centralForecast": map[string]interface{}{"shortageCost": int64(120)}})
		if (err == nil) != (c.refusal == "") || (err != nil && !strings.Contains(err.Error(), c.refusal)) {
			t.Errorf("%s: %v, want %q", name, err, c.refusal)
		}
		plain, err := create(name+"-plain", c.prediction, map[string]interface{}{"scaleDown": map[string]interface{}{}})
		if err != nil {
			t.Errorf("%s: without centralForecast it must be accepted: %v", name, err)
			continue
		}
		if c.refusal == engine {
			continue
		}
		raw, _ := json.Marshal(plain.Object["spec"]) // as stored, defaults included
		var spec autoscalerv1alpha1.PredictiveAutoscalerSpec
		if err := json.Unmarshal(raw, &spec); err != nil {
			t.Fatal(err)
		}
		out := &v2Outcome{published: autoscalerv1alpha1.PredictionStatus{Lead: &autoscalerv1alpha1.PredictionLead{}}}
		out.Settings, out.SettingsErr = resolveV2Settings(spec)
		if reason, detail := centralGap(out, true, false); reason != map[bool]string{true: "CadenceTooSlow"}[c.refusal == cadence] {
			t.Errorf("%s: the operator says %q (%s), admission %q", name, reason, detail, c.refusal)
		}
	}
}

// What the operator publishes about the central forecast is accepted by the API server and stored whole: what it saw while there
// is no lead, and so no basis, the days after the clock stepped back over midnight, when it has jumped, and the longest lists. It keys the
// days by date, so a date in the list twice would cost the autoscaler its whole status.
func TestEnvtestCentralForecastStatusIsAccepted(t *testing.T) {
	f, _, _ := v2EnvFixture(t, autoscalerv1alpha1.ModeRecommend)
	ctx := context.Background()
	read := func() *autoscalerv1alpha1.PredictiveAutoscaler {
		var pa autoscalerv1alpha1.PredictiveAutoscaler
		if err := f.c.Get(ctx, f.req.NamespacedName, &pa); err != nil {
			t.Fatal(err)
		}
		return &pa
	}
	pa, sixty := read(), int32(60)
	pa.Spec.Prediction.SampleIntervalSeconds, pa.Spec.Prediction.UpdateIntervalSeconds = &sixty, 60
	pa.Spec.Behavior = &autoscalerv1alpha1.BehaviorConfig{CentralForecast: &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120}} // no startup budget: no lead
	if err := f.c.Update(ctx, pa); err != nil {
		t.Fatal(err)
	}
	now := v2Origin.Add(10 * time.Second)
	f.r.Clock = func() time.Time { return now }
	for range 2 {
		now = now.Add(time.Minute)
		reconcileOnce(t, f.r, f.req)
	}
	st := read().Status.CentralForecast
	if st == nil || st.Reason != "NotEvaluated" || st.Basis != "" || len(st.Days) != 0 || !st.LastLook.Time.Equal(now) || st.PublishedBy != f.r.process ||
		!f.r.knowsEvidence(f.req.String(), read()) {
		t.Fatalf("status.centralForecast without a lead: %+v", st)
	}
	restarted := publishedEvidence(st, now)
	if restarted.process = st.PublishedBy; !equality.Semantic.DeepEqual(restarted.status(false, st.Reason, st.Message), st) {
		t.Fatalf("status.centralForecast without a lead, after a restart: %+v", st)
	}

	now = time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	e := &centralEvidence{basis: "b", fleets: shadowPair{without: newShadowFleet(now, 1), with: newShadowFleet(now, 2)}}
	e.know(now.Add(-time.Hour), goodDays(now, 1, 1))
	step := func(minutes int, pods podCount) {
		now = now.Add(time.Duration(minutes) * time.Minute)
		e.step(r, r.now(), policyParams{Min: 1, Max: 12, CapacityRPM: 600}, 0, pods, f64(1200), f64(20))
	}
	for _, minutes := range []int{0, 1, -3, 1, 1, 1, 1, 1, 1, 1} { // so little back does not take the replay along
		step(minutes, podCount{ready: 2, current: 2})
	}
	step(1, podCount{ready: 1, lost: 1, current: 2})
	update := func(st *autoscalerv1alpha1.CentralForecastStatus) error {
		pa := read()
		pa.Status.CentralForecast = st
		return f.c.Status().Update(ctx, pa)
	}
	accepted := func(what string) *autoscalerv1alpha1.CentralForecastStatus {
		st := e.status(false, "EvidenceCollecting", "")
		if err := update(st); err != nil {
			t.Fatalf("%s: %v, %+v", what, err, st)
		}
		if again := publishedEvidence(read().Status.CentralForecast, now).status(false, "EvidenceCollecting", ""); !equality.Semantic.DeepEqual(again, st) {
			t.Fatalf("%s, after a restart: %+v, was %+v", what, again, st)
		}
		return st
	}
	if st := accepted("after the clock stepped back"); len(st.Days) != 3 || len(st.Live) != 2 || st.Live[1].MeasuredSeconds != 300 || st.VirtualReplicas != 2 ||
		!st.InOutage || len(st.Outages) != 1 || st.ClockJumped != nil || !st.LastLook.Time.Equal(now) {
		t.Fatalf("%+v", st)
	}
	step(-10, podCount{ready: 2, current: 2})
	if st := accepted("after the clock has jumped"); st.ClockJumped == nil || !st.ClockJumped.Time.Equal(now) || len(st.Live) != 0 {
		t.Fatalf("%+v", st)
	}
	for range 2 * centralMaxOutages { // an outage every five hours, after which some minutes are compared
		step(1, podCount{ready: 1, lost: 1, current: 2})
		for range 5 {
			step(1, podCount{ready: 2, current: 2})
		}
		step(300, podCount{ready: 2, current: 2})
	}
	h := &centralHistory{Start: (now.Unix()/60 - 10*1440) * 60, Interval: 60, RPS: make([]*float64, 10*1440), Base: make([]*float64, 10*1440)}
	e.take(h, 60, 120)
	accepted("the report of a recording without a rate")
	for i := range h.RPS {
		h.RPS[i] = f64(10)
	}
	e.take(h, 60, 120)
	st = accepted("the longest lists")
	if len(st.Days) != centralWindowDays || len(st.Live) != 2 || len(st.Outages) != centralMaxOutages {
		t.Fatalf("setup: %d days, %d live, %d outages", len(st.Days), len(st.Live), len(st.Outages))
	}
	st.Days[2].Date = st.Days[3].Date
	if err := update(st); err == nil {
		t.Fatal("precondition: the API server must reject a date that is listed twice")
	}
}

// Another process goes on from the starts that the API server has stored. So the CRD has all of a start, with the UID of its pod, which would be dropped
// without a word otherwise, and it lets in as many as the operator keeps. A start without a UID, as an operator from before the UIDs writes it, is
// let in as well: it must cost neither that operator its whole status, nor anybody a change of an autoscaler that has one stored.
func TestEnvtestTheMeasuredStartsAreStored(t *testing.T) {
	f, _, next := v2EnvFixture(t, autoscalerv1alpha1.ModeRecommend)
	ctx := context.Background()
	read := func() *autoscalerv1alpha1.PredictiveAutoscaler {
		t.Helper()
		var pa autoscalerv1alpha1.PredictiveAutoscaler
		if err := f.c.Get(ctx, f.req.NamespacedName, &pa); err != nil {
			t.Fatal(err)
		}
		return &pa
	}
	reconcileOnce(t, f.r, f.req)
	for i := range startupMaxSamples + 1 { // ten of each second
		f.r.of(f.req.String()).startup.samples[types.UID(fmt.Sprintf("0b7a9c1e-5d1f-4c7a-9f5e-%012d", i))] = startupSample{
			created: f.r.now().Add(time.Duration(i/10-600) * time.Second), seconds: int64(10 + i)}
	}
	next()
	reconcileOnce(t, f.r, f.req)
	kept := f.r.observePods(ctx, f.req.String(), deploymentWorkload(f.deployment(t)), nil, f.r.now()).Starts
	if got := read().Status.Prediction.Startup.Starts; len(got) != startupMaxSamples || got[0].UID == "" || !equality.Semantic.DeepEqual(got, kept) {
		t.Fatalf("stored are\n%+v\nwant\n%+v", got, kept)
	}
	f.r.memories = nil // another process
	next()
	reconcileOnce(t, f.r, f.req)
	if got := read().Status.Prediction.Startup.Starts; !equality.Semantic.DeepEqual(got, kept) {
		t.Fatalf("after a restart\n%+v\nwant\n%+v", got, kept)
	}

	pa := read()
	pa.Status.Prediction.Startup.Starts = append(kept, autoscalerv1alpha1.PodStart{UID: "one-more", CreatedAt: kept[0].CreatedAt, Seconds: 1})
	if err := f.c.Status().Update(ctx, pa); err == nil {
		t.Error("the CRD lets in more starts than the operator keeps")
	}
	pa = read()
	for i := range pa.Status.Prediction.Startup.Starts {
		pa.Status.Prediction.Startup.Starts[i].UID = ""
	}
	if err := f.c.Status().Update(ctx, pa); err != nil {
		t.Fatalf("starts without a UID: %v", err)
	}
	if err := f.c.Patch(ctx, read(), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"maxReplicas":11}}`))); err != nil {
		t.Errorf("a patch of an autoscaler that has starts without a UID stored: %v", err)
	}
	whole := client.ApplyConfigurationFromUnstructured(&unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": autoscalerv1alpha1.GroupVersion.String(), "kind": "PredictiveAutoscaler",
		"metadata": map[string]interface{}{"name": f.req.Name, "namespace": f.req.Namespace},
		"spec": map[string]interface{}{"targetDeployment": map[string]interface{}{"name": "web", "namespace": f.req.Namespace},
			"minReplicas": int64(1), "maxReplicas": int64(10)}}})
	if err := f.c.Apply(ctx, whole, client.FieldOwner("ci"), client.ForceOwnership); err != nil {
		t.Errorf("a server-side apply of an autoscaler that has starts without a UID stored: %v", err)
	}
	if got := read(); got.Spec.MaxReplicas != 10 || len(got.Status.Prediction.Startup.Starts) != startupMaxSamples {
		t.Errorf("after both changes: maxReplicas %d, %+v", got.Spec.MaxReplicas, got.Status.Prediction.Startup)
	}
	f.r.memories = nil
	next()
	reconcileOnce(t, f.r, f.req)
	if got := read().Status.Prediction.Startup.Starts; len(got) != 0 {
		t.Errorf("another process goes on from starts without a UID: %+v", got)
	}
}

func TestEnvtestV2SchemaValidates(t *testing.T) {
	f := envHarness(t, autoscalerv1alpha1.ModeRecommend)
	ctx := context.Background()
	create := func(name string, spec map[string]interface{}) error {
		base := map[string]interface{}{"targetDeployment": map[string]interface{}{"name": "web", "namespace": f.req.Namespace},
			"minReplicas": int64(1), "maxReplicas": int64(3)}
		for k, v := range spec {
			base[k] = v
		}
		u := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": autoscalerv1alpha1.GroupVersion.String(), "kind": "PredictiveAutoscaler",
			"metadata": map[string]interface{}{"name": name, "namespace": f.req.Namespace}, "spec": base}}
		return f.c.Create(ctx, u)
	}
	pred := func(m map[string]interface{}) map[string]interface{} { return map[string]interface{}{"prediction": m} }
	for name, spec := range map[string]map[string]interface{}{
		"unknown-engine":   pred(map[string]interface{}{"engine": "prophet"}),
		"seven-minutes":    pred(map[string]interface{}{"sampleIntervalSeconds": int64(420)}),
		"weekly":           pred(map[string]interface{}{"seasonality": "dailyWeekly"}),
		"history-29":       pred(map[string]interface{}{"historyDays": int64(29)}),
		"risk-3000":        pred(map[string]interface{}{"risk": map[string]interface{}{"miscoverageBps": int64(3000)}}),
		"cost-ratio-low":   pred(map[string]interface{}{"trust": map[string]interface{}{"challengerCostRatioBps": int64(9000)}}),
		"extra-negative":   pred(map[string]interface{}{"predictiveExtra": map[string]interface{}{"maxReplicas": int64(-1)}}),
		"fallback-zero":    {"behavior": map[string]interface{}{"startup": map[string]interface{}{"fallbackDelaySeconds": int64(0)}}},
		"allowance-301":    {"behavior": map[string]interface{}{"startup": map[string]interface{}{"actuationAllowanceSeconds": int64(301)}}},
		"unknown-v2-field": pred(map[string]interface{}{"calibration": map[string]interface{}{"minWindow": int64(100)}}),
	} {
		err := create(name, spec)
		if name == "unknown-v2-field" {
			// Structural pruning drops an unknown field silently; it must not survive to be read as a setting.
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: must be rejected", name)
		}
	}
	var pruned unstructured.Unstructured
	pruned.SetGroupVersionKind(autoscalerv1alpha1.GroupVersion.WithKind("PredictiveAutoscaler"))
	if err := f.c.Get(ctx, types.NamespacedName{Namespace: f.req.Namespace, Name: "unknown-v2-field"}, &pruned); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(pruned.Object, "spec", "prediction", "calibration", "minWindow"); found {
		t.Fatal("an unknown v2 field was stored")
	}
	if err := create("full", pred(map[string]interface{}{"engine": "statistical", "sampleIntervalSeconds": int64(60),
		"seasonality": "daily", "historyDays": int64(14), "settlementSeconds": int64(120), "outcomeGraceSeconds": int64(600),
		"risk": map[string]interface{}{"miscoverageBps": int64(1000)}, "predictiveExtra": map[string]interface{}{"maxReplicas": int64(0)}})); err != nil {
		t.Fatalf("valid v2 settings must be accepted: %v", err)
	}
}

// The evidence and the report of a replay as the API server stores them: the CRD has every field and accepts the values. The longest recording has
// 28 days. It is replayed from its first midnight on, so the report never has more dates than that, and the CRD allows no more.
func TestEnvtestCentralHistoryIsStored(t *testing.T) {
	f, stub, _ := v2EnvFixture(t, autoscalerv1alpha1.ModeRecommend)
	ctx := context.Background()
	now := v2Origin.Add(10 * time.Second)
	f.r.Clock = func() time.Time { return now }
	var pa autoscalerv1alpha1.PredictiveAutoscaler
	if err := f.c.Get(ctx, f.req.NamespacedName, &pa); err != nil {
		t.Fatal(err)
	}
	sixty, most := int32(60), int32(28)
	pa.Spec.Prediction.SampleIntervalSeconds, pa.Spec.Prediction.UpdateIntervalSeconds, pa.Spec.Prediction.HistoryDays = &sixty, 60, &most
	pa.Spec.Prediction.Families = []string{"seasonalNaive"}
	pa.Spec.Behavior.CentralForecast = &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120}
	if err := f.c.Update(ctx, &pa); err != nil {
		t.Fatal(err)
	}
	rec := &recording{}
	stub.set("collecting", 100)
	stub.mu.Lock()
	stub.history = rec.serve(t, func() *autoscalerv1alpha1.PredictiveAutoscaler {
		var a autoscalerv1alpha1.PredictiveAutoscaler
		if err := f.c.Get(ctx, f.req.NamespacedName, &a); err != nil {
			t.Error(err)
		}
		return &a
	})
	stub.mu.Unlock()
	for i := 0; i < 2; i++ {
		reconcileOnce(t, f.r, f.req)
		now = now.Add(time.Minute)
	}
	e := f.r.of(f.req.NamespacedName.String()).central
	if e == nil || e.report == nil {
		t.Fatal("no replay")
	}
	if err := f.c.Get(ctx, f.req.NamespacedName, &pa); err != nil {
		t.Fatal(err)
	}
	st := pa.Status.CentralForecast
	got, _ := json.Marshal(st.History)
	want, _ := json.Marshal(e.report)
	if string(got) != string(want) || len(st.History.Days) != 28 {
		t.Fatalf("stored report (%d days)\n%s\nwant\n%s", len(st.History.Days), got, want)
	}
	if len(st.Days) != 7 || st.Days[0].MeasuredSeconds != 86340 || st.Days[0].ForecastSeconds != 86340 || st.Days[0].ReplicaSeconds < 86340 ||
		len(st.Live) != 1 || st.Live[0].MeasuredSeconds != 60 || st.Reason != "NotReleased" {
		t.Fatalf("stored evidence: %+v", st)
	}
}
