package controllers

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Every autoscaler a new user can copy, the same with mode Active, and the patches of the guides' commands, on a real API
// server: only there do the CRD's defaults and CEL rules run. Each gets the engine it is about, though only those of the
// older engine name one. ml-engine/tests/test_predictive_scaling_guide.py checks the rest of the pages.
func TestEnvtestTheDocumentedAutoscalersAndTheirPatchesAreAccepted(t *testing.T) {
	const statistical, legacy = autoscalerv1alpha1.EngineStatistical, autoscalerv1alpha1.EngineLegacyLSTM
	f, ctx, strict := envHarness(t, autoscalerv1alpha1.ModeRecommend), context.Background(), client.FieldValidation(metav1.FieldValidationStrict)
	hpas := 0
	for _, source := range []struct {
		file, engine         string
		autoscalers, patches int
	}{
		{"docs/getting-started.md", statistical, 1, 1},    // back to Recommend
		{"docs/predictive-scaling.md", statistical, 1, 2}, // the same, and forecasting off
		{"docs/hpa-on-cpu.md", statistical, 1, 0},
		{"docs/user-guide.md", statistical, 1, 1},
		{"docs/legacy-engine.md", legacy, 1, 0},
		{"quickstart/predictive/autoscalers.yaml", statistical, 2, 0},
		{"k8s-operator/config/samples/autoscaler_v1alpha1_predictiveautoscaler.yaml", statistical, 1, 0},
		{"examples/nginx-test/nginx-test-predictive-autoscaler.yaml", legacy, 1, 0},
	} {
		raw, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(source.file)))
		if err != nil {
			t.Fatal(err)
		}
		text, objects := string(raw), strings.Split(string(raw), "\n---\n")
		if strings.HasSuffix(source.file, ".md") {
			objects = nil
			for _, block := range regexp.MustCompile("(?ms)^( *)```yaml\n(.*?)^ *```$").FindAllStringSubmatch(text, -1) {
				objects = append(objects, strings.ReplaceAll("\n"+block[2], "\n"+block[1], "\n")) // one in a list is indented
			}
		}
		var created []*unstructured.Unstructured
		for _, object := range objects {
			var parsed interface{}
			if err := yaml.Unmarshal([]byte(object), &parsed); err != nil {
				t.Fatalf("%s: %v in\n%s", source.file, err, object)
			}
			m, ok := parsed.(map[string]interface{})
			if !ok { // a piece for an object that the reader has
				continue
			}
			u := &unstructured.Unstructured{Object: m}
			u.SetNamespace(f.req.Namespace)
			if m["kind"] == "HorizontalPodAutoscaler" { // the one that stays, and reads the calculated count
				if err := f.c.Create(ctx, u, strict); err != nil {
					t.Fatalf("%s: %v", source.file, err)
				}
				hpas++
			}
			if m["kind"] != "PredictiveAutoscaler" {
				continue
			}
			if err := unstructured.SetNestedField(u.Object, f.req.Namespace, "spec", "targetDeployment", "namespace"); err != nil {
				t.Fatal(err)
			}
			if err := f.c.Create(ctx, u, strict); err != nil {
				t.Fatalf("%s: %v", source.file, err)
			}
			created = append(created, u)
			var pa autoscalerv1alpha1.PredictiveAutoscaler
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &pa); err != nil {
				t.Fatal(err)
			}
			if _, err := compileMetricQuery(requestsSource(&pa), pa.Namespace, pa.Spec.TargetDeployment.Name); err != nil {
				t.Errorf("%s: %v", source.file, err)
			}
			if got := pa.Spec.Prediction.Engine; got != source.engine || v2Selected(&pa) != (source.engine == statistical) {
				t.Errorf("%s: engine %q, want %q", source.file, got, source.engine)
			}
			if _, err := resolveV2Settings(pa.Spec); source.engine == statistical && err != nil {
				t.Errorf("%s: %v", source.file, err)
			}
			active := u.DeepCopy() // the guides' step after a look at it: the other mode in the same file
			if err := unstructured.SetNestedField(active.Object, autoscalerv1alpha1.ModeActive, "spec", "mode"); err != nil {
				t.Fatal(err)
			}
			if err := f.c.Update(ctx, active, strict); err != nil {
				t.Errorf("%s: mode Active: %v", source.file, err)
			}
		}
		patches := regexp.MustCompile(`-p '(\{.*?\})'`).FindAllStringSubmatch(text, -1)
		if len(created) != source.autoscalers || len(patches) < source.patches {
			t.Fatalf("%s: %d autoscalers and %d patches found, want %d and at least %d", source.file, len(created), len(patches), source.autoscalers, source.patches)
		}
		for _, p := range patches {
			if err := f.c.Patch(ctx, created[0].DeepCopy(), client.RawPatch(types.MergePatchType, []byte(p[1])), strict); err != nil {
				t.Errorf("%s: %s: %v", source.file, p[1], err)
			}
		}
		for _, u := range created { // the next page's has the same name
			if err := f.c.Delete(ctx, u); err != nil {
				t.Fatal(err)
			}
		}
	}
	if hpas != 1 {
		t.Errorf("%d HPAs found, want 1", hpas)
	}
}
