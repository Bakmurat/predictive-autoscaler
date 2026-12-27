package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// storedBefore are autoscalers of an installation from before the statistical engine was the default, as somebody wrote
// them: each is stored under the CRD of revision 10, read under this one, and created again as a new one.
var storedBefore = map[string]map[string]interface{}{
	"web-pa":   {"prediction": map[string]interface{}{"horizonMinutes": int64(60)}}, // its owner keeps the older engine
	"api-pa":   {"prediction": map[string]interface{}{"horizonMinutes": int64(60)}},
	"bare-pa":  {},
	"named-pa": {"prediction": map[string]interface{}{"engine": "legacyLstm"}},
	"guide-pa": {"mode": "Active", "prediction": map[string]interface{}{"enabled": true, "leadTimeMinutes": int64(15), "horizonMinutes": int64(60),
		"updateIntervalSeconds": int64(60)}}, // the example of the getting-started page of that time
	"zeros-pa": {"prediction": map[string]interface{}{"minLeadSeconds": int64(0),
		"predictiveExtra": map[string]interface{}{"maxReplicas": int64(0), "maxPercent": int64(0)}},
		"behavior": map[string]interface{}{"scaleDown": map[string]interface{}{"demandMemorySeconds": int64(0), "headroomPercent": int64(0)}}},
	"active-pa": {"mode": "Active", "prediction": map[string]interface{}{"engine": "statistical", "sampleIntervalSeconds": int64(60),
		"updateIntervalSeconds": int64(60), "minLeadSeconds": int64(600), "families": []interface{}{"seasonalNaive"}},
		"behavior": map[string]interface{}{"startup": map[string]interface{}{"fallbackDelaySeconds": int64(90)},
			"centralForecast": map[string]interface{}{"shortageCost": int64(120)}}},
	"one-day-pa": {"prediction": map[string]interface{}{"historyDays": int64(1)}}, // nothing to the older engine, too few for this one
}

// An autoscaler that was stored without an engine is a statistical one as soon as the new CRD is applied: the API server
// fills the default in when it reads, no write is needed. Nothing else of it changes. docs/upgrading.md says what to do
// before that; its commands run here.
func TestEnvtestAutoscalersStoredUnderTheOldCRD(t *testing.T) {
	needEnvtest(t)
	needTool(t, "jq")
	ctx := context.Background()
	server := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("testdata", "crd-revision-10.yaml")}, ErrorIfCRDPathMissing: true}
	cfg, err := server.Start()
	t.Cleanup(func() { _ = server.Stop() })
	if err != nil {
		t.Fatal(err)
	}
	user, section := newReader(t, server), upgradeSection(t, "The statistical engine is the default (CRD revision 11)")
	if want := fmt.Sprintf("`{\"engine\":\"legacyLstm\",\"updateIntervalSeconds\":%d,\"leadTimeMinutes\":%d}`", defaultReconcileSeconds,
		defaultLeadTimeMinutes); !strings.Contains(section, want) {
		t.Errorf("an autoscaler without prediction runs with other values than the page says, want %s", want)
	}
	run := func(marker string) string { t.Helper(); return user.run(t, command(t, section, marker)) }

	f := envHarnessOn(t, cfg, autoscalerv1alpha1.ModeActive)
	const ns = "shop"
	if err := f.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	manifest := func(name string, spec map[string]interface{}) *unstructured.Unstructured {
		full := map[string]interface{}{"targetDeployment": map[string]interface{}{"name": "web", "namespace": ns},
			"minReplicas": int64(1), "maxReplicas": int64(3)}
		for k, v := range runtime.DeepCopyJSON(spec) {
			full[k] = v
		}
		return &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": autoscalerv1alpha1.GroupVersion.String(),
			"kind": "PredictiveAutoscaler", "metadata": map[string]interface{}{"name": name, "namespace": ns}, "spec": full}}
	}
	apply := func(u *unstructured.Unstructured) error { // as a deployment tool does, now and at its next run
		return f.c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("ci"), client.ForceOwnership)
	}
	read := func(name string) (*unstructured.Unstructured, *autoscalerv1alpha1.PredictiveAutoscaler) {
		t.Helper()
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(autoscalerv1alpha1.GroupVersion.WithKind("PredictiveAutoscaler"))
		if err := f.c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, u); err != nil {
			t.Fatal(err)
		}
		pa := &autoscalerv1alpha1.PredictiveAutoscaler{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, pa); err != nil {
			t.Fatal(err)
		}
		return u, pa
	}
	for name, spec := range storedBefore {
		if err := apply(manifest(name, spec)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	before := map[string]*unstructured.Unstructured{}
	list, shown := run("custom-columns="), func(empty bool, value interface{}) string {
		if empty {
			return "<none>"
		}
		return fmt.Sprint(value)
	}
	for name := range storedBefore {
		u, pa := read(name)
		before[name] = u
		p := pa.Spec.Prediction
		want := []string{"shop", name, shown(p.Engine == "", p.Engine), shown(p.UpdateIntervalSeconds == 0, p.UpdateIntervalSeconds)}
		if line := regexp.MustCompile(`(?m)^shop +` + name + ` .*$`).FindString(list); !slices.Equal(strings.Fields(line), want) {
			t.Errorf("%s is listed as %q, want %q", name, line, want)
		}
	}
	if got, _, _ := unstructured.NestedFieldNoCopy(before["api-pa"].Object, "spec", "prediction", "updateIntervalSeconds"); got != int64(300) {
		t.Fatalf("precondition: the old CRD writes its own default into the object, got %v", got)
	}
	// What a forecast that may act needs comes after the upgrade: the old CRD refuses the guide's form.
	form := manifest("short-pa", map[string]interface{}{"behavior": storedBefore["active-pa"]["behavior"]})
	if err := apply(form); err == nil || !strings.Contains(err.Error(), "behavior.centralForecast needs prediction.engine statistical") {
		t.Errorf("the short form with centralForecast under the old CRD: %v", err)
	}
	run(`web-pa --type=merge -p '{"spec":{"prediction":{"engine":"legacyLstm"}}}'`)
	before["web-pa"], _ = read("web-pa")

	// The evidence of a central forecast that would pay, of an operator that may not use it.
	evidence := func(when string, r *PredictiveAutoscalerReconciler) {
		t.Helper()
		r.Clock = func() time.Time { return v2Origin.Add(70 * time.Second) }
		reconcileOnce(t, r, f.req)
		var pa autoscalerv1alpha1.PredictiveAutoscaler
		if err := f.c.Get(ctx, f.req.NamespacedName, &pa); err != nil {
			t.Fatal(err)
		}
		if d, st := lastDecision(t, f.path), pa.Status.CentralForecast; st == nil || st.Reason != "NotReleased" || st.InUse ||
			len(st.Days) != centralEvidenceDays || d.DesiredReplicas != 5 || d.DesiredSource != "reactive" {
			t.Fatalf("%s: %+v, decision %+v", when, st, d)
		}
	}
	var active autoscalerv1alpha1.PredictiveAutoscaler
	if err := f.c.Get(ctx, f.req.NamespacedName, &active); err != nil {
		t.Fatal(err)
	}
	capacity, fallback := resource.MustParse("10"), int32(90)
	active.Spec.Metrics.Requests = &autoscalerv1alpha1.RequestsMetric{Enabled: true, CapacityPerReplica: &capacity}
	active.Spec.Prediction = longForm()
	active.Spec.Behavior = &autoscalerv1alpha1.BehaviorConfig{CentralForecast: &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120},
		Startup: &autoscalerv1alpha1.StartupBehavior{FallbackDelaySeconds: &fallback}}
	if err := f.c.Update(ctx, &active); err != nil {
		t.Fatal(err)
	}
	stub := startV2Stub(t, f.c, func() time.Time { return v2Origin.Add(70 * time.Second) })
	stub.set("shadow", 100)
	stub.history = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) } // no replay
	f.r.Clock = func() time.Time { return v2Origin.Add(10 * time.Second) }
	reconcileOnce(t, f.r, f.req)
	f.r.central[f.req.NamespacedName.String()].know(f.r.now(), goodDays(f.r.now(), 600, 60000))
	evidence("under the old CRD", f.r)

	// An operator that is running, as its cache sees the objects.
	running, err := cache.New(cfg, cache.Options{Scheme: f.r.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	until, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	go func() { _ = running.Start(until) }()
	if !running.WaitForCacheSync(until) {
		t.Fatal("the cache does not start")
	}
	seen := func() string {
		var pa autoscalerv1alpha1.PredictiveAutoscaler
		if err := running.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-pa"}, &pa); err != nil {
			t.Fatal(err)
		}
		return pa.Spec.Prediction.Engine
	}
	if engine := seen(); engine != "" {
		t.Fatalf("precondition: a running operator sees no engine, got %q", engine)
	}

	apply10 := command(t, upgradeSection(t, "Every upgrade"), "apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/")
	user.run(t, apply10)
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) { // the API server takes it up in a moment
		if _, pa := read("api-pa"); pa.Spec.Prediction.Engine != "" && seen() != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the new CRD's default does not appear in a stored object, or not for an operator that is running")
		}
	}

	filledIn := map[string]bool{"api-pa": true, "guide-pa": true, "zeros-pa": true, "one-day-pa": true}
	for name := range storedBefore {
		u, pa := read(name)
		if prediction, ok := before[name].Object["spec"].(map[string]interface{})["prediction"].(map[string]interface{}); ok {
			for field, value := range map[string]interface{}{"engine": "statistical", "sampleIntervalSeconds": int64(60)} {
				if _, ok := prediction[field]; !ok {
					prediction[field] = value
				}
			}
		}
		if !reflect.DeepEqual(u.Object["spec"], before[name].Object["spec"]) || u.GetResourceVersion() != before[name].GetResourceVersion() ||
			u.GetGeneration() != before[name].GetGeneration() {
			t.Errorf("%s: read under the new CRD\n%v\nwant what was stored, and the engine and the grid only where they were missing\n%v", name, u.Object, before[name].Object)
		}
		older := name == "web-pa" || name == "named-pa"
		if v2Selected(pa) == older {
			t.Errorf("%s: statistical=%v", name, !older)
		}
	}
	// The operator that still runs took 300 s for a grid that is not there. It decides on that grid, the reactive part too.
	if _, pa := read("guide-pa"); pa.Spec.Prediction.SampleIntervalSeconds == nil ||
		v2DecisionInterval(time.Duration(pa.Spec.Prediction.UpdateIntervalSeconds)*time.Second, int64(*pa.Spec.Prediction.SampleIntervalSeconds)) != 60 {
		t.Errorf("an autoscaler with one decision a minute has another interval in an operator from before: %+v", pa.Spec.Prediction)
	}
	// Whoever comes to the page too late finds the ones in which nobody wrote an engine.
	var late []string
	for name := range filledIn {
		late = append(late, ns+"/"+name)
	}
	slices.Sort(late)
	if got := strings.Fields(run("--show-managed-fields")); !slices.Equal(slices.Sorted(slices.Values(got)), late) {
		t.Errorf("nobody wrote an engine into %q, listed are %q", late, got)
	}
	settings := func(name string) v2Settings {
		t.Helper()
		_, pa := read(name)
		return resolved(t, pa.Spec.Prediction)
	}
	short := resolved(t, autoscalerv1alpha1.PredictionConfig{})
	if s := settings("bare-pa"); s.fingerprint() != short.fingerprint() {
		t.Errorf("without spec.prediction: %+v", s)
	}
	if s := settings("api-pa"); s.UpdateIntervalSeconds != 300 || s.SampleIntervalSeconds != 60 || s.MinLeadSeconds != 600 {
		t.Errorf("an autoscaler keeps the 300 s that the old CRD wrote, and only them: %+v", s)
	}
	zeros := func(name string) {
		t.Helper()
		_, pa := read(name)
		if s := settings(name); s.MinLeadSeconds != 0 || s.ExtraMaxReplicas != 0 || s.ExtraMaxPercent != 0 ||
			pa.Spec.ScaleDownDemandMemorySeconds() != 0 || pa.Spec.ScaleDownHeadroomPercent() != 0 {
			t.Errorf("%s: a zero that was written out must stay: %+v", name, s)
		}
	}
	zeros("zeros-pa")
	_, active2 := read("active-pa")
	if s := settings("active-pa"); s.fingerprint() != short.fingerprint() || active2.Spec.EffectiveMode() != autoscalerv1alpha1.ModeActive ||
		active2.Spec.CentralForecast() == nil {
		t.Errorf("the long form keeps its settings, mode and centralForecast: %+v", active2.Spec)
	}
	// The spec that the new rules refuse is not stuck: the operator can still say what is wrong with it.
	_, oneDay := read("one-day-pa")
	if _, err := resolveV2Settings(oneDay.Spec); err == nil || !strings.Contains(err.Error(), "historyDays") {
		t.Errorf("one day of history: %v", err)
	}
	oneDay.Status.Mode = autoscalerv1alpha1.ModeRecommend
	if err := f.c.Status().Update(ctx, oneDay); err != nil {
		t.Errorf("the status of an autoscaler that the new rules refuse: %v", err)
	}
	// The operator that starts now goes on with the evidence, and still does not use the forecast.
	evidence("under the new CRD", &PredictiveAutoscalerReconciler{Client: f.c, Scheme: f.r.Scheme, Log: f.r.Log, APIReader: f.c,
		Discovery: f.r.Discovery, predictionCache: map[string]*cachedPrediction{}})

	// The deployment tool's next run does not take the 300 s away; a value does, and a central forecast needs it.
	update := func(name string) interface{} {
		u, _ := read(name)
		got, _, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "prediction", "updateIntervalSeconds")
		return got
	}
	if err := apply(manifest("api-pa", storedBefore["api-pa"])); err != nil || update("api-pa") != int64(300) {
		t.Errorf("applied again: %v s, %v", update("api-pa"), err)
	}
	if err := apply(manifest("api-pa", map[string]interface{}{"behavior": storedBefore["active-pa"]["behavior"],
		"prediction": storedBefore["api-pa"]["prediction"]})); err == nil || !strings.Contains(err.Error(), "write 60") {
		t.Errorf("a central forecast beside the 300 s: %v", err)
	}
	sixty := manifest("api-pa", map[string]interface{}{"behavior": storedBefore["active-pa"]["behavior"],
		"prediction": map[string]interface{}{"horizonMinutes": int64(60), "updateIntervalSeconds": int64(60)}})
	if err := apply(sixty); err != nil || update("api-pa") != int64(60) || settings("api-pa").fingerprint() != short.fingerprint() {
		t.Errorf("with 60 written out: %v s, %v", update("api-pa"), err)
	}

	// The same ones as new autoscalers.
	for name, spec := range storedBefore {
		err := apply(manifest("new-"+name, spec))
		if refused := name == "one-day-pa"; (err != nil) != refused || (refused && !strings.Contains(err.Error(), "historyDays")) {
			t.Errorf("new-%s: %v", name, err)
		}
	}
	for _, name := range []string{"new-api-pa", "new-web-pa", "new-bare-pa", "new-active-pa"} {
		if s := settings(name); s.fingerprint() != short.fingerprint() {
			t.Errorf("%s: %+v, want the defaults", name, s)
		}
	}
	zeros("new-zeros-pa")
	if _, pa := read("new-named-pa"); v2Selected(pa) || pa.Spec.Prediction.UpdateIntervalSeconds != 60 {
		t.Errorf("the older engine, written out: %+v", pa.Spec.Prediction)
	}
	// Later web-pa is to have the default engine. The page's patch owns the line as well as the file: left out there, it stays.
	for _, line := range []string{"legacyLstm", "", "statistical"} {
		prediction := map[string]interface{}{"horizonMinutes": int64(60)}
		if line != "" {
			prediction["engine"] = line
		}
		if err := apply(manifest("web-pa", map[string]interface{}{"prediction": prediction})); err != nil {
			t.Fatal(err)
		}
		if _, pa := read("web-pa"); v2Selected(pa) != (line == "statistical") {
			t.Errorf("web-pa with engine %q in its file has %q", line, pa.Spec.Prediction.Engine)
		}
	}
	// The first status update of an operator stores the engine for good: the old CRD does not bring the older one back.
	_, zerosNow := read("zeros-pa")
	zerosNow.Status.Mode = autoscalerv1alpha1.ModeRecommend
	if err := f.c.Status().Update(ctx, zerosNow); err != nil {
		t.Fatal(err)
	}
	// The guide's form: nothing of spec.prediction, and a central forecast.
	if err := apply(form); err != nil {
		t.Errorf("the short form with centralForecast: %v", err)
	} else if s := settings("short-pa"); s.fingerprint() != settings("active-pa").fingerprint() {
		t.Errorf("the short form resolves to %+v", s)
	}
	old, err := filepath.Abs(filepath.Join("testdata", "crd-revision-10.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	user.run(t, strings.Replace(apply10, "charts/predictive-autoscaler/crds/", old, 1))
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) {
		probe := manifest("probe-pa", storedBefore["api-pa"])
		if err := f.c.Create(ctx, probe, client.DryRunAll); err != nil {
			t.Fatal(err)
		}
		if _, found, _ := unstructured.NestedString(probe.Object, "spec", "prediction", "engine"); !found {
			break // the old CRD is in force again
		}
		if time.Now().After(deadline) {
			t.Fatal("the old CRD does not come back")
		}
	}
	if _, pa := read("zeros-pa"); pa.Spec.Prediction.Engine != "statistical" {
		t.Errorf("the page says that the old CRD does not undo it: %+v", pa.Spec.Prediction)
	}
}

// The published lead and the interval between decisions are in the status as the new CRD stores it.
func TestEnvtestTheDecisionIntervalIsStored(t *testing.T) {
	f, _, _ := v2EnvFixture(t, autoscalerv1alpha1.ModeRecommend)
	reconcileOnce(t, f.r, f.req)
	var u unstructured.Unstructured
	u.SetGroupVersionKind(autoscalerv1alpha1.GroupVersion.WithKind("PredictiveAutoscaler"))
	if err := f.c.Get(context.Background(), f.req.NamespacedName, &u); err != nil {
		t.Fatal(err)
	}
	prediction, _, _ := unstructured.NestedMap(u.Object, "status", "prediction")
	if raw, _ := json.Marshal(prediction["decisionIntervalSeconds"]); string(raw) != "300" { // the fixture's grid
		t.Fatalf("status.prediction: %v", prediction)
	}
}
