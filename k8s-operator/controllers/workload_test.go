package controllers

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Many tests hold a Deployment and ask one part of the operator about it. These four hand that part the workload that the operator would have read.

func (r *PredictiveAutoscalerReconciler) observeStartup(ctx context.Context, key string, dep *appsv1.Deployment,
	published *autoscalerv1alpha1.PredictionStatus, now time.Time) startupObservation {
	return r.observePods(ctx, key, deploymentWorkload(dep), published, now)
}

func checkReplicaWriters(ctx context.Context, rd client.Reader, d APIDiscovery, pa *autoscalerv1alpha1.PredictiveAutoscaler,
	dep *appsv1.Deployment) (writerCheck, error) {
	return otherReplicaWriters(ctx, rd, d, pa, deploymentWorkload(dep))
}

func (r *PredictiveAutoscalerReconciler) freshScale(ctx context.Context, dep *appsv1.Deployment, from int32) (*autoscalingv1.Scale, error) {
	target := deploymentWorkload(dep)
	target.Replicas = from
	return r.readScale(ctx, target)
}

func (r *PredictiveAutoscalerReconciler) writeScale(ctx context.Context, dep *appsv1.Deployment, scale *autoscalingv1.Scale, replicas int32) error {
	return r.writeReplicas(ctx, dep.Name, deploymentWorkload(dep), scale, replicas)
}

// A Deployment fills every field but those that only a kind with releases of its own needs.
func TestADeploymentAsAWorkload(t *testing.T) {
	failure := func(status corev1.ConditionStatus, reason, message string) []appsv1.DeploymentCondition {
		return []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue, Message: "exceeded quota"},
			{Type: appsv1.DeploymentReplicaFailure, Status: status, Reason: reason, Message: message}}
	}
	dep, seven, deleted := startupDeployment(), int32(7), metav1.NewTime(startupNow)
	dep.Generation, dep.DeletionTimestamp, dep.Spec.Replicas = 4, &deleted, &seven
	dep.Status = appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 9, UpdatedReplicas: 8, ReadyReplicas: 5, AvailableReplicas: 2,
		Conditions: failure(corev1.ConditionTrue, "FailedCreate", "no room")}
	w := deploymentWorkload(dep)
	for i, v := 0, reflect.ValueOf(*w); i < v.NumField(); i++ {
		if name := v.Type().Field(i).Name; v.Field(i).IsZero() != slices.Contains([]string{"SelectorErr", "Serves", "Serving", "Preview", "Releasing", "Hold"}, name) {
			t.Errorf("%s is %v", name, v.Field(i))
		}
	}
	if w.Group != "apps" || w.Kind != "Deployment" || w.Namespace != "shop" || w.Name != "web" || w.UID != "dep-uid" || w.Generation != 4 ||
		!w.DeletionTimestamp.Equal(&deleted) || w.Replicas != 7 || w.Ready != 5 || w.Selector.String() != "app=web" {
		t.Errorf("%+v", w)
	}
	w.objectCopy().SetUID("the client writes into what it is given")
	if w.objectCopy().GetUID() != "dep-uid" {
		t.Error("the client has the workload's own object")
	}

	for name, c := range map[string]struct {
		edit             func(*appsv1.Deployment)
		replicas         int32
		blocked, message string
		selectorErr      string
	}{
		"healthy":                 {func(*appsv1.Deployment) {}, 1, "", "", ""},
		"at 0":                    {func(d *appsv1.Deployment) { *d.Spec.Replicas = 0 }, 0, "", "", ""},
		"without a replica count": {func(d *appsv1.Deployment) { d.Spec.Replicas = nil }, 1, "", "", ""},
		"a failure that is over": {func(d *appsv1.Deployment) {
			d.Status.Conditions = failure(corev1.ConditionFalse, "FailedCreate", "exceeded quota")
		}, 1, "", "", ""},
		"a failure": {func(d *appsv1.Deployment) {
			d.Status.Conditions = failure(corev1.ConditionTrue, "FailedCreate", "no room")
		}, 1, "FailedCreate", "no room", ""},
		"a quota in the message": {func(d *appsv1.Deployment) {
			d.Status.Conditions = failure(corev1.ConditionTrue, "FailedCreate", "forbidden: exceeded quota: compute")
		}, 1, "QuotaExceeded", "forbidden: exceeded quota: compute", ""},
		"a quota in the reason": {func(d *appsv1.Deployment) {
			d.Status.Conditions = failure(corev1.ConditionTrue, "OverQuota", "no")
		}, 1, "QuotaExceeded", "no", ""},
		"an empty selector": {func(d *appsv1.Deployment) { d.Spec.Selector = &metav1.LabelSelector{} }, 1, "", "", "the Deployment has an empty selector"},
		"an invalid selector": {func(d *appsv1.Deployment) {
			d.Spec.Selector.MatchExpressions = []metav1.LabelSelectorRequirement{{Key: "app", Operator: "Like"}}
		}, 1, "", "", `"Like" is not a valid label selector operator`},
	} {
		dep := startupDeployment()
		c.edit(dep)
		w, selectorErr := deploymentWorkload(dep), ""
		if w.SelectorErr != nil {
			selectorErr = w.SelectorErr.Error()
		}
		if w.Replicas != c.replicas || w.Blocked != c.blocked || w.BlockedMsg != c.message || selectorErr != c.selectorErr {
			t.Errorf("%s: %d replicas, blocked %q %q, selector %q", name, w.Replicas, w.Blocked, w.BlockedMsg, selectorErr)
		}
	}
}

// The current ReplicaSet has the Deployment's template, whatever hash label its controller added, and its revision when the Deployment records one.
func TestTheCurrentReplicaSetOfADeployment(t *testing.T) {
	for name, c := range map[string]struct {
		edit func(*appsv1.Deployment, *appsv1.ReplicaSet)
		want bool
	}{
		"as its controller made it": {func(*appsv1.Deployment, *appsv1.ReplicaSet) {}, true},
		"without a hash label": {func(_ *appsv1.Deployment, rs *appsv1.ReplicaSet) {
			delete(rs.Spec.Template.Labels, podTemplateHashLabel)
		}, true},
		"another image":                       {func(d *appsv1.Deployment, _ *appsv1.ReplicaSet) { d.Spec.Template.Spec.Containers[0].Image = "nginx:2" }, false},
		"another label":                       {func(_ *appsv1.Deployment, rs *appsv1.ReplicaSet) { rs.Spec.Template.Labels["tier"] = "front" }, false},
		"another revision, the same template": {func(d *appsv1.Deployment, _ *appsv1.ReplicaSet) { d.Annotations[revisionAnnotation] = "3" }, false},
		"no revision recorded":                {func(d *appsv1.Deployment, _ *appsv1.ReplicaSet) { d.Annotations = nil }, true},
		"no labels at all": {func(d *appsv1.Deployment, rs *appsv1.ReplicaSet) {
			d.Spec.Template.Labels, rs.Spec.Template.Labels = map[string]string{}, map[string]string{podTemplateHashLabel: "h2"}
		}, true},
	} {
		dep := startupDeployment()
		rs := startupReplicaSet("h2", "2", dep.Spec.Template, dep.UID)
		c.edit(dep, rs)
		if got := deploymentWorkload(dep).IsCurrent(rs); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

// An HPA, a ScaledObject or a VerticalPodAutoscaler is about the target only when it names its kind and group too.
func TestWhatNamesAWorkload(t *testing.T) {
	dep := deploymentWorkload(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "web"}})
	other := &workload{Group: "argoproj.io", Kind: "Rollout", Name: "web"}
	for _, c := range []struct {
		kind, apiVersion, name string
		deployment, other      bool
	}{
		{"Deployment", "apps/v1", "web", true, false},
		{"Deployment", "apps/v1", "api", false, false},
		{"Deployment", "", "web", true, false},
		{"", "", "web", true, false}, // KEDA's default is a Deployment
		{"", "apps/v1", "web", true, false},
		{"Deployment", "extensions/v1beta1", "web", false, false},
		{"Deployment", "a/b/c", "web", false, false},
		{"StatefulSet", "apps/v1", "web", false, false},
		{"Rollout", "argoproj.io/v1alpha1", "web", false, true},
		{"Rollout", "", "web", false, true},
		{"Rollout", "argoproj.io/v1alpha1", "api", false, false},
		{"Rollout", "apps/v1", "web", false, false},
	} {
		if got := dep.isNamedBy(c.kind, c.apiVersion, c.name); got != c.deployment {
			t.Errorf("%+v names the Deployment: %v", c, got)
		}
		if got := other.isNamedBy(c.kind, c.apiVersion, c.name); got != c.other {
			t.Errorf("%+v names the other kind: %v", c, got)
		}
	}
}

// A target without a namespace is read as it is written, but in another autoscaler it means that one's own namespace.
func TestATargetWithoutANamespace(t *testing.T) {
	self, other := paObj("self", "shop", "web", autoscalerv1alpha1.ModeActive), paObj("other", "shop", "web", autoscalerv1alpha1.ModeActive)
	other.Spec.TargetDeployment.Namespace = ""
	if ref := targetRef(other); ref != (types.NamespacedName{Name: "web"}) {
		t.Errorf("read as %v", ref)
	}
	c := fake.NewClientBuilder().WithScheme(coexScheme(t)).WithObjects(self, other).Build()
	check, err := checkReplicaWriters(context.Background(), c, nil, self, startupDeployment())
	if err != nil || !slices.Equal(check.Conflicts, []string{"PredictiveAutoscaler/other"}) {
		t.Errorf("%v, %v", check.Conflicts, err)
	}
}

// The messages take the target's kind from the workload. For a Deployment they keep the words that users and their alerts may look for.
func TestTheMessagesNameTheTargetsKind(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "300") // needs the one replica that it has
	ctx := context.Background()
	says := func(typ, want string) {
		t.Helper()
		runRPMReconcile(t, r, req, path)
		if got := condition(t, r, req.NamespacedName, typ).Message; got != want {
			t.Errorf("%s: %q, want %q", typ, got, want)
		}
	}
	says("ConflictDetected", "no other replica writer targets the Deployment")
	says("VPAInterference", "no VerticalPodAutoscaler (other than Off) targets the Deployment")
	says("ScaleOutBlocked", "the Deployment's current ReplicaSet could not be identified (none or several at its revision and template)")
	if err := r.Create(ctx, hpaObj("h", req.Namespace, "Deployment", "apps/v1", req.Name)); err != nil {
		t.Fatal(err)
	}
	says("ScalingActive", "another replica writer targets the Deployment: HorizontalPodAutoscaler/h")

	var dep appsv1.Deployment
	if err := r.Get(ctx, req.NamespacedName, &dep); err != nil {
		t.Fatal(err)
	}
	before := deploymentWorkload(dep.DeepCopy())
	before.UID = "another"
	if got := r.identityGuard(ctx, getPA(t, r, req), before); got != "the target Deployment was replaced during the reconcile" {
		t.Errorf("the guard: %q", got)
	}
	if _, err := r.readScale(ctx, before); err == nil || !strings.HasSuffix(err.Error(), `the target Deployment was replaced (UID "`+string(dep.UID)+`", decided for "another")`) {
		t.Errorf("the Scale: %v", err)
	}
	*dep.Spec.Replicas = 0
	if err := r.Update(ctx, &dep); err != nil {
		t.Fatal(err)
	}
	says("ScalingActive", "the target Deployment has 0 desired replicas: scaling is paused and nothing is written in any mode until its replica count is set above 0")
}

// Whatever reads a Deployment or a Rollout, or the spec's field for one, past workload.go passes every other test, for it is right for that kind. For a
// target of another kind it would do nothing, or the wrong thing.
func TestOnlyOneFileKnowsWhatATargetIs(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) < 40 {
		t.Fatal(files, err)
	}
	knows := regexp.MustCompile(`appsv1\.(Deployment|GroupName)\w*|\.(TargetDeployment|ScaleTargetRef)\b|\b(podTemplateHashLabel|revisionAnnotation|rollout(HashLabel|GVK|Object|Workload))\b`)
	allowed := map[string]string{"predictiveautoscaler_controller.go": "appsv1.Deployment", // the watch (SetupWithManager)
		"coexistence.go": ".ScaleTargetRef"} // of a HorizontalPodAutoscaler
	found := map[string][]string{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		found[f] = knows.FindAllString(string(raw), -1)
	}
	if len(found["workload.go"]) < 20 {
		t.Fatalf("the scan no longer finds what workload.go knows: %v", found["workload.go"])
	}
	for f, words := range found {
		if f != "workload.go" && len(words) > 0 && !(len(words) == 1 && words[0] == allowed[f]) {
			t.Errorf("%s: %v", f, words)
		}
	}
}

// readWorkload hands the reader's error on: the reconciler tells a target that is not there from one that cannot be read.
func TestAWorkloadThatCannotBeRead(t *testing.T) {
	r := startupReconciler(t)
	w, err := readWorkload(context.Background(), r.Client, "Deployment", types.NamespacedName{Namespace: "shop", Name: "web"})
	if w != nil || client.IgnoreNotFound(err) != nil || err == nil {
		t.Errorf("%+v, %v", w, err)
	}
}

// The client library asks the API server for a kind that it does not know with its lock held. The question has a deadline, and for a Rollout there is none.
func TestTheLibrarysQuestionForAKindEnds(t *testing.T) {
	asked := 0
	m, err := NewRESTMapper(&rest.Config{Host: "https://api"}, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		asked++
		if until, has := r.Context().Deadline(); !has || time.Until(until) > mapperTimeout {
			t.Errorf("%s may take until %s (%v)", r.URL.Path, until, has)
		}
		return nil, errors.New("down")
	})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.RESTMapping(schema.GroupKind{Group: "keda.sh", Kind: "ScaledObject"}, "v1alpha1"); err == nil || asked == 0 {
		t.Errorf("setup: %d questions, %v", asked, err)
	}
	asked = 0
	got, err := m.RESTMapping(rolloutGVK.GroupKind(), rolloutGVK.Version)
	if err != nil || asked != 0 || got.Resource.String() != "argoproj.io/v1alpha1, Resource=rollouts" || got.Scope.Name() != "namespace" {
		t.Errorf("%+v, %v, %d questions", got, err, asked)
	}
}
