package controllers

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The autoscaler a new user copies from docs/predictive-scaling.md, and the patches of its commands, on a real API
// server: only there do the CRD's CEL rules run. ml-engine/tests/test_predictive_scaling_guide.py checks the rest of
// the page.
func TestEnvtestTheDocumentedAutoscalerAndItsPatchesAreAccepted(t *testing.T) {
	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "predictive-scaling.md"))
	if err != nil {
		t.Fatal(err)
	}
	f, ctx, strict := envHarness(t, autoscalerv1alpha1.ModeRecommend), context.Background(), client.FieldValidation(metav1.FieldValidationStrict)
	var u *unstructured.Unstructured
	for _, block := range regexp.MustCompile("(?ms)^```yaml\n(.*?)^```$").FindAllSubmatch(page, -1) {
		m := map[string]interface{}{}
		if err := yaml.Unmarshal(block[1], &m); err != nil {
			t.Fatalf("%v in\n%s", err, block[1])
		}
		if m["kind"] == "PredictiveAutoscaler" {
			u = &unstructured.Unstructured{Object: m}
		}
	}
	if u == nil {
		t.Fatal("the page has no PredictiveAutoscaler")
	}
	u.SetNamespace(f.req.Namespace)
	if err := unstructured.SetNestedField(u.Object, f.req.Namespace, "spec", "targetDeployment", "namespace"); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Create(ctx, u, strict); err != nil {
		t.Fatal(err)
	}
	var pa autoscalerv1alpha1.PredictiveAutoscaler
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &pa); err != nil {
		t.Fatal(err)
	}
	if _, err := compileMetricQuery(requestsSource(&pa), pa.Namespace, pa.Spec.TargetDeployment.Name); err != nil {
		t.Fatal(err)
	}
	patches := regexp.MustCompile(`-p '(\{.*?\})'`).FindAllSubmatch(page, -1)
	if len(patches) < 3 { // Active, back to Recommend, forecasting off
		t.Fatalf("%d patches found on the page", len(patches))
	}
	for _, p := range patches {
		if err := f.c.Patch(ctx, u.DeepCopy(), client.RawPatch(types.MergePatchType, p[1]), strict); err != nil {
			t.Errorf("%s: %v", p[1], err)
		}
	}
}
