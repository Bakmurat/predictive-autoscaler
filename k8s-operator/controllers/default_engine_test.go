package controllers

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// What an autoscaler that says nothing about its forecasts gets: the statistical engine, one decision a minute, and the
// settings that its evidence gate was built with.

// longForm is what the guide's example wrote out before these values were the defaults.
func longForm() autoscalerv1alpha1.PredictionConfig {
	grid, lead := int32(60), int32(600)
	return autoscalerv1alpha1.PredictionConfig{UpdateIntervalSeconds: 60, ForecastV2Settings: autoscalerv1alpha1.ForecastV2Settings{
		Engine: autoscalerv1alpha1.EngineStatistical, SampleIntervalSeconds: &grid, MinLeadSeconds: &lead,
		Families: []string{"seasonalNaive"}}}
}

func resolved(t *testing.T, p autoscalerv1alpha1.PredictionConfig) v2Settings {
	t.Helper()
	s, err := resolveV2Settings(autoscalerv1alpha1.PredictiveAutoscalerSpec{Prediction: p})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The short form keeps the evidence of the long one: the same settings, the same fingerprint, which is part of what the
// evidence is about. A value that is written out wins, also when it is the default of earlier versions.
func TestTheShortFormHasTheSettingsOfTheLongOne(t *testing.T) {
	long := resolved(t, longForm())
	yes := true
	for name, short := range map[string]autoscalerv1alpha1.PredictionConfig{
		"no spec.prediction": {},
		"as the API server stores an empty one": {Enabled: &yes, HorizonMinutes: 60, LeadTimeMinutes: 15, UpdateIntervalSeconds: 60,
			ForecastV2Settings: autoscalerv1alpha1.ForecastV2Settings{Engine: autoscalerv1alpha1.DefaultEngine,
				SampleIntervalSeconds: longForm().SampleIntervalSeconds}},
	} {
		if got := resolved(t, short); !reflect.DeepEqual(got, long) || got.fingerprint() != long.fingerprint() {
			t.Errorf("%s: %+v\nwant %+v", name, got, long)
		}
	}
	five, zero := int32(300), int32(0)
	for name, c := range map[string]struct {
		edit func(*autoscalerv1alpha1.PredictionConfig)
		got  func(v2Settings) interface{}
		want interface{}
	}{
		"a grid of 300 s": {func(p *autoscalerv1alpha1.PredictionConfig) { p.SampleIntervalSeconds = &five },
			func(s v2Settings) interface{} { return s.SampleIntervalSeconds }, int64(300)},
		"an update interval of 300 s": {func(p *autoscalerv1alpha1.PredictionConfig) { p.UpdateIntervalSeconds = 300 },
			func(s v2Settings) interface{} { return s.UpdateIntervalSeconds }, int64(300)},
		"no minimum lead": {func(p *autoscalerv1alpha1.PredictionConfig) { p.MinLeadSeconds = &zero },
			func(s v2Settings) interface{} { return s.MinLeadSeconds }, int64(0)},
		"both families": {func(p *autoscalerv1alpha1.PredictionConfig) { p.Families = []string{"statistical", "seasonalNaive"} },
			func(s v2Settings) interface{} { return s.Families }, []string{"seasonalNaive", "statistical"}},
		"no replica added by a forecast": {func(p *autoscalerv1alpha1.PredictionConfig) {
			p.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: &zero, MaxPercent: &zero}
		}, func(s v2Settings) interface{} { return [2]int64{s.ExtraMaxReplicas, s.ExtraMaxPercent} }, [2]int64{0, 0}},
	} {
		var p autoscalerv1alpha1.PredictionConfig
		c.edit(&p)
		s := resolved(t, p)
		if got := c.got(s); !reflect.DeepEqual(got, c.want) || s.fingerprint() == long.fingerprint() {
			t.Errorf("%s: resolved %v, want %v (and another fingerprint)", name, got, c.want)
		}
	}
	unknown := autoscalerv1alpha1.PredictionConfig{ForecastV2Settings: autoscalerv1alpha1.ForecastV2Settings{Engine: "prophet"}}
	if _, err := resolveV2Settings(autoscalerv1alpha1.PredictiveAutoscalerSpec{Prediction: unknown}); err == nil || !strings.Contains(err.Error(), `"prophet" is unknown`) {
		t.Errorf("an engine that nobody knows: %v", err) // the CRD refuses it; it is not the default either
	}
}

// The CRD writes the defaults that both engines read, or that the older one ignores. The operator fills in the rest for engine
// statistical. The grid has to be the CRD's: an operator from before revision 11 that still runs when the CRD is applied, or
// that somebody goes back to, takes 300 s for an absent one, and would decide only every five minutes, the reactive part too.
func TestTheCRDsDefaultsAreTheOperators(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "k8s-manifests", "base", "01-crd.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	crd := map[string]interface{}{}
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
	versions, _, _ := unstructured.NestedSlice(crd, "spec", "versions")
	spec, _, _ := unstructured.NestedMap(versions[0].(map[string]interface{}), "schema", "openAPIV3Schema", "properties", "spec", "properties")
	prediction := spec["prediction"].(map[string]interface{})
	got := map[string]interface{}{}
	for name, field := range prediction["properties"].(map[string]interface{}) {
		if def, ok := field.(map[string]interface{})["default"]; ok {
			got[name] = def
		}
	}
	if want := map[string]interface{}{"enabled": true, "engine": autoscalerv1alpha1.DefaultEngine, "horizonMinutes": int64(60),
		"leadTimeMinutes": int64(15), "updateIntervalSeconds": int64(defaultReconcileSeconds),
		"sampleIntervalSeconds": v2Default().SampleIntervalSeconds}; !reflect.DeepEqual(got, want) {
		t.Errorf("defaults of spec.prediction: %v, want %v", got, want)
	}
	for _, c := range loadV2Fixtures(t).Settings {
		stored := map[string]interface{}{}
		if c.Name == "crd-defaults" && (yaml.Unmarshal(c.Prediction, &stored) != nil || !reflect.DeepEqual(stored, got)) {
			t.Errorf("CRD_DEFAULTS of hack/gen_v2_fixtures.py: %v, want %v", stored, got)
		}
	}
	// The switch that only the older engine reads is not written into an autoscaler that leaves it out: beside the one signal in
	// use it would read as if that were off.
	requests := spec["metrics"].(map[string]interface{})["properties"].(map[string]interface{})["requests"].(map[string]interface{})
	enabled := requests["properties"].(map[string]interface{})["enabled"].(map[string]interface{})
	if def, ok := enabled["default"]; ok || !strings.Contains(enabled["description"].(string), "legacyLstm") {
		t.Errorf("metrics.requests.enabled: default %v, described as %q", def, enabled["description"])
	}
}

// status.prediction says how often the operator decides: the grid makes a decision wait, also its reactive part.
func TestV2StatusSaysHowOftenTheOperatorDecides(t *testing.T) {
	grid := func(s int32) *int32 { return &s }
	for name, c := range map[string]struct {
		grid   *int32
		update int32
		want   int32
	}{
		"nothing written out":              {nil, 0, 60},
		"a longer update interval":         {nil, 90, 120},
		"a five-minute grid":               {grid(300), 60, 300},
		"both of five minutes, as written": {grid(300), 300, 300},
	} {
		t.Run(name, func(t *testing.T) {
			f := v2Harness(t, autoscalerv1alpha1.ModeRecommend, "3000")
			a := f.pa(t)
			a.Spec.Prediction.SampleIntervalSeconds, a.Spec.Prediction.UpdateIntervalSeconds = c.grid, c.update
			if err := f.r.Update(t.Context(), a); err != nil {
				t.Fatal(err)
			}
			f.at(0)
			res := reconcileOnce(t, f.r, f.req)
			p := f.pa(t).Status.Prediction
			if p == nil || p.DecisionIntervalSeconds != c.want || int32(res.RequeueAfter.Seconds()) != c.want+1 {
				t.Fatalf("status.prediction %+v, next decision after %s, want one every %d s", p, res.RequeueAfter, c.want)
			}
		})
	}
}

// Through Reconcile: an autoscaler without spec.prediction asks the statistical service, with the ten-minute lead of the
// defaults.
func TestAnAutoscalerWithoutPredictionAsksTheStatisticalService(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeRecommend, "3000")
	a := f.pa(t)
	a.Spec.Prediction = autoscalerv1alpha1.PredictionConfig{}
	if err := f.r.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	f.stub.set("shadow", 100)
	d := f.reconcile(t) // the stub fails the test for any request but /v2/predict
	p := f.pa(t).Status.Prediction
	if n := f.stub.requests.Load(); n != 1 || d.V2 == nil || d.V2.Request != "answered" || d.ForecastStatus != "not_eligible" {
		t.Fatalf("%d requests, decision %+v / %+v", n, d, d.V2)
	}
	if p == nil || p.Engine != autoscalerv1alpha1.EngineStatistical || p.Lead == nil || p.Lead.Seconds != 600 ||
		p.SettingsSHA256 != resolved(t, longForm()).fingerprint() || p.DecisionIntervalSeconds != 60 {
		t.Fatalf("status.prediction: %+v", p)
	}
}
