package controllers

import (
	"context"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The autoscalers of an installation from the first revisions of the CRD, as its guide wrote them.
const firstAutoscalers = `
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Active
  targetDeployment: {name: web, namespace: shop}
  minReplicas: 2
  maxReplicas: 20
  metrics: {requests: {enabled: true, targetRPS: 10}}
  prediction: {enabled: true, updateIntervalSeconds: 300, horizonMinutes: 60, leadTimeMinutes: 15}
---
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: api-pa, namespace: shop}
spec:
  mode: Active
  targetDeployment: {name: api, namespace: shop}
  minReplicas: 2
  maxReplicas: 20
  metrics: {requests: {enabled: true}}
  prediction: {enabled: true}
`

// From revision 2 to this one and back, by the commands of docs/upgrading.md in the order of its table: what each of them says is
// there is there, and nothing that they write is refused.
func TestEnvtestTheWholeWayFromTheFirstRevisionsAndBack(t *testing.T) {
	needEnvtest(t)
	needTool(t, "jq")
	needTool(t, "helm")
	ctx := context.Background()
	server := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("testdata", "crd-revision-2.yaml")}, ErrorIfCRDPathMissing: true}
	cfg, err := server.Start()
	t.Cleanup(func() { _ = server.Stop() })
	if err != nil {
		t.Fatal(err)
	}
	f, user := envHarnessOn(t, cfg, autoscalerv1alpha1.ModeActive), newReader(t, server)
	if err := f.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shop"}}); err != nil {
		t.Fatal(err)
	}
	user.write(t, "first.yaml", firstAutoscalers)
	user.run(t, "kubectl --kubeconfig <file> --context <context> apply -f first.yaml")
	read := func(name string) *autoscalerv1alpha1.PredictiveAutoscaler {
		t.Helper()
		pa := &autoscalerv1alpha1.PredictiveAutoscaler{}
		if err := f.c.Get(ctx, types.NamespacedName{Namespace: "shop", Name: name}, pa); err != nil {
			t.Fatal(err)
		}
		return pa
	}
	every, engine := upgradeSection(t, "Every upgrade"), upgradeSection(t, "The statistical engine is the default (CRD revision 11)")
	capacity, back := upgradeSection(t, "capacityPerReplica replaces the hidden defaults (CRD revision 3)"), upgradeSection(t, "Going back")
	run := func(section, marker string) string { t.Helper(); return user.run(t, command(t, section, marker)) }

	run(every, "> autoscalers-before.yaml")
	if got := strings.TrimSpace(run(every, "/crd-revision")); got != "2" {
		t.Fatalf("the page's command prints revision %q", got)
	}
	if list := run(engine, "custom-columns="); !regexp.MustCompile(`(?m)^shop +web-pa +<none> +300$`).MatchString(list) {
		t.Fatalf("the list to keep:\n%s", list)
	}
	run(every, "apply --server-side --force-conflicts")
	for deadline := time.Now().Add(time.Minute); read("web-pa").Spec.Prediction.Engine == ""; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the new CRD does not appear")
		}
	}

	// Between the CRD and the release: who has no capacity, and who keeps the older engine.
	list := command(t, capacity, "targetRPS // 0) == 0")
	if got := strings.Fields(user.run(t, list)); !slices.Equal(got, []string{"shop/api-pa", "mode=Active"}) {
		t.Errorf("without a capacity are %q", got)
	}
	run(engine, `web-pa --type=merge -p '{"spec":{"prediction":{"engine":"legacyLstm"}}}'`)
	if pa := read("web-pa"); v2Selected(pa) || capacityOf(t, pa) != 600 {
		t.Errorf("web-pa keeps the older engine and its capacity: %+v", pa.Spec)
	}
	user.run(t, strings.Replace(command(t, engine, `"engine":"legacyLstm"`), "legacyLstm", autoscalerv1alpha1.EngineStatistical, 1)) // it takes the new one after all

	// After the upgrade: the forecast is allowed, and the capacity has its new name.
	allow := command(t, engine, "centralForecast")
	user.run(t, allow)
	pa := read("web-pa")
	if s := resolved(t, pa.Spec.Prediction); pa.Spec.CentralForecast() == nil || s.UpdateIntervalSeconds != 60 || startupConfigOf(pa.Spec).Fallback == nil {
		t.Errorf("the forecast is allowed with one command: %+v", pa.Spec)
	}
	rename := regexp.MustCompile("(?s)`(kubectl [^`]*\"targetRPS\":null[^`]*)`").FindStringSubmatch(capacity)
	if rename == nil {
		t.Fatal("the page has no command that renames targetRPS")
	}
	user.run(t, strings.NewReplacer("<namespace>", "shop", "<name>", "web-pa").Replace(rename[1]))
	if pa = read("web-pa"); pa.Spec.Metrics.Requests.TargetRPS != 0 || capacityOf(t, pa) != 600 {
		t.Errorf("the capacity under its new name: %+v", pa.Spec.Metrics.Requests)
	}

	// The way back is one command for each autoscaler. What it leaves is what the first operator knows.
	user.run(t, command(t, back, "patch pa web-pa"))
	if pa = read("web-pa"); pa.Spec.Prediction.Engine != autoscalerv1alpha1.EngineLegacyLSTM || pa.Spec.CentralForecast() != nil ||
		pa.Spec.Metrics.Requests.TargetRPS != 10 || pa.Spec.Metrics.Requests.CapacityPerReplica != nil {
		t.Errorf("after the first step back: %+v", pa.Spec)
	}
	// Only one of the two is refused, as the page says.
	if out, err := user.try(strings.Replace(command(t, back, "patch pa web-pa"), `"behavior":{"centralForecast":null},`, "", 1)); err != nil {
		t.Errorf("a second time, without a word about the forecast that is gone: %v, %s", err, out)
	}
	user.run(t, strings.Replace(allow, `"prediction":{`, `"prediction":{"engine":"statistical",`, 1))
	if out, err := user.try(command(t, engine, `"engine":"legacyLstm"`)); err == nil || !strings.Contains(out, "behavior.centralForecast needs prediction.engine statistical") {
		t.Errorf("the older engine beside a central forecast: %v, %s", err, out)
	}
}

// capacityOf is what one pod serves, in requests a minute.
func capacityOf(t *testing.T, pa *autoscalerv1alpha1.PredictiveAutoscaler) float64 {
	t.Helper()
	rpm, _, ok := perReplicaCapacityRPM(pa.Spec)
	if !ok {
		t.Fatalf("%s has no capacity: %+v", pa.Name, pa.Spec.Metrics.Requests)
	}
	return rpm
}
