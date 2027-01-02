package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// A Rollout on a real API server, with Argo's CRD (testdata/rollouts-crd.yaml). No controller of Argo runs here: the tests write the status that it would.

func until(t *testing.T, what string, done func(context.Context) (bool, error)) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(context.Background(), 50*time.Millisecond, 30*time.Second, true, done); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// serveRollouts makes the test API server serve Rollouts, or no longer serve them, whatever the test before left.
func serveRollouts(t *testing.T, cfg *rest.Config, serve bool) {
	t.Helper()
	crd := envtest.CRDInstallOptions{Paths: []string{filepath.Join("testdata", "rollouts-crd.yaml")}, ErrorIfPathMissing: true}
	if serve {
		if _, err := envtest.InstallCRDs(cfg, crd); err != nil {
			t.Fatal(err)
		}
		return
	}
	if err := envtest.UninstallCRDs(cfg, crd); err != nil {
		t.Fatal(err)
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: envScheme()})
	if err != nil {
		t.Fatal(err)
	}
	until(t, "the CRD goes", func(ctx context.Context) (bool, error) {
		gone := &metav1.PartialObjectMetadata{}
		gone.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
		if err := c.Get(ctx, client.ObjectKey{Name: "rollouts.argoproj.io"}, gone); !apierrors.IsNotFound(err) {
			return false, err
		}
		_, err := dc.ServerResourcesForGroupVersion(rolloutGVK.GroupVersion().String())
		return apierrors.IsNotFound(err), nil
	})
}

// aim points the fixture's autoscaler at the Rollout with the name of its Deployment.
func (f *envFixture) aim(t *testing.T) {
	t.Helper()
	pa := getPA(t, f.r, f.req)
	pa.Spec.TargetDeployment = autoscalerv1alpha1.TargetDeployment{}
	pa.Spec.ScaleTargetRef = &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "argoproj.io/v1alpha1", Kind: "Rollout", Name: "web"}
	if err := f.c.Update(context.Background(), pa); err != nil {
		t.Fatal(err)
	}
}

// createRollout creates the recorded canary as the Rollout web, through with its release and at one replica, with the status that was recorded.
func (f *envFixture) createRollout(t *testing.T) {
	t.Helper()
	recorded, _ := recordedRollouts(t)
	ro := with(with(recorded["canary-demo"], int64(1), "spec", "replicas"), "65fb5ffc84", "status", "stableRS")
	status := ro.Object["status"]
	ro.Object["metadata"] = map[string]interface{}{"name": "web", "namespace": f.req.Namespace, "labels": map[string]interface{}{"owner": "gitops"}}
	if err := f.c.Create(context.Background(), ro); err != nil {
		t.Fatal(err)
	}
	ro.Object["status"] = status
	if err := f.c.Status().Update(context.Background(), ro); err != nil {
		t.Fatal(err)
	}
}

func (f *envFixture) rollout(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	ro := &unstructured.Unstructured{}
	ro.SetGroupVersionKind(rolloutGVK)
	if err := f.c.Get(context.Background(), f.req.NamespacedName, ro); err != nil {
		t.Fatal(err)
	}
	return ro
}

func replicasField(t *testing.T, ro *unstructured.Unstructured) int64 {
	t.Helper()
	n, found, err := unstructured.NestedInt64(ro.Object, "spec", "replicas")
	if err != nil || !found {
		t.Fatal(found, err)
	}
	return n
}

// rolloutEnv is envHarness with a Rollout as the target. The Deployment with its name stays and is not touched.
func rolloutEnv(t *testing.T, mode string) *envFixture {
	t.Helper()
	f := envHarness(t, mode)
	serveRollouts(t, envCfg, true)
	f.createRollout(t)
	f.aim(t)
	return f
}

// guideBlock is the one yaml block of a guide that has marker in it, without the indentation of a list.
func guideBlock(t *testing.T, page, marker string) string {
	t.Helper()
	var found []string
	for _, block := range regexp.MustCompile("(?ms)^( *)```yaml\n(.*?)^ *```$").FindAllStringSubmatch(guide(t, page), -1) {
		if strings.Contains(block[2], marker) {
			found = append(found, strings.ReplaceAll("\n"+block[2], "\n"+block[1], "\n"))
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d yaml blocks with %q in docs/%s, want 1", len(found), marker, page)
	}
	return found[0]
}

func TestEnvtestARolloutIsScaledThroughItsScaleSubresource(t *testing.T) {
	f := rolloutEnv(t, autoscalerv1alpha1.ModeActive)
	before := f.rollout(t)
	reconcileOnce(t, f.r, f.req)
	d, after := lastDecision(t, f.path), f.rollout(t)
	if d.Action != "scale_up" || replicasField(t, after) != 5 {
		t.Fatalf("decision %+v, %d replicas", d, replicasField(t, after))
	}
	if !slices.ContainsFunc(after.GetManagedFields(), func(m metav1.ManagedFieldsEntry) bool { return m.Subresource == "scale" }) || after.GetGeneration() != before.GetGeneration()+1 {
		t.Errorf("expected one write through /scale: %+v, generation %d after %d", after.GetManagedFields(), after.GetGeneration(), before.GetGeneration())
	}
	for _, ro := range []*unstructured.Unstructured{before, after} {
		for _, field := range []string{"generation", "resourceVersion", "managedFields"} {
			unstructured.RemoveNestedField(ro.Object, "metadata", field)
		}
	}
	if !reflect.DeepEqual(with(before, int64(5), "spec", "replicas"), after) {
		t.Errorf("the write touched more than the replica count:\n%v\n%v", before, after)
	}
	if n := *f.deployment(t).Spec.Replicas; n != 1 {
		t.Errorf("the Deployment of the same name has %d replicas now", n)
	}
	st := getPA(t, f.r, f.req).Status
	if st.TargetKind != "Rollout" || st.TargetName != "web" || st.TargetUID != string(after.GetUID()) || st.AppliedReplicas != 5 || st.LastScaleTime == nil {
		t.Errorf("the status as it is stored: %+v", st)
	}
}

// The API server refuses the write, or the operator does, when the Rollout is not what the decision was made from.
func TestEnvtestAWriteToARolloutThatChanged(t *testing.T) {
	replace := func(t *testing.T, f *envFixture) {
		if err := f.c.Delete(context.Background(), f.rollout(t)); err != nil {
			t.Fatal(err)
		}
		f.createRollout(t)
	}
	edit := func(value interface{}, path ...string) func(*testing.T, *envFixture) {
		return func(t *testing.T, f *envFixture) {
			if err := f.c.Update(context.Background(), with(f.rollout(t), value, path...)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, c := range map[string]struct {
		beforeTheRead, beforeTheWrite func(*testing.T, *envFixture)
		replicas                      int64
		says                          string
	}{
		"replaced before the read of its count":  {replace, nil, 1, "the target Rollout was replaced"},
		"replaced before the write":              {nil, replace, 1, "the target changed since the decision"},
		"edited before the write":                {nil, edit("yes", "metadata", "labels", "touched"), 1, "the target changed since the decision"},
		"scaled by another before the read":      {edit(int64(3), "spec", "replicas"), nil, 3, "replica count decided from 1, now 3"},
		"scaled by another right before a write": {nil, edit(int64(3), "spec", "replicas"), 3, "the target changed since the decision"},
		"halted before the read of its count":    {edit(true, "spec", "paused"), nil, 1, "the target Rollout changed during the reconcile: the canary is halted"},
	} {
		f := rolloutEnv(t, autoscalerv1alpha1.ModeActive)
		once := func(change func(*testing.T, *envFixture)) func() {
			return func() {
				if change != nil {
					change(t, f)
					change = nil
				}
			}
		}
		read, write := once(c.beforeTheRead), once(c.beforeTheWrite)
		f.r.Client = interceptor.NewClient(f.c, interceptor.Funcs{
			SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj, out client.Object, opts ...client.SubResourceGetOption) error {
				read()
				return c.SubResource(sub).Get(ctx, obj, out, opts...)
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if sub == "scale" {
					write()
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		})
		res := reconcileOnce(t, f.r, f.req)
		if d := lastDecision(t, f.path); d.Action != "guard_abort" || replicasField(t, f.rollout(t)) != c.replicas || res.RequeueAfter != staleDecisionRetry {
			t.Errorf("%s: %+v, %d replicas, again after %s", name, d, replicasField(t, f.rollout(t)), res.RequeueAfter)
		}
		if got := condition(t, f.r, f.req.NamespacedName, "ScalingActive"); got.Reason != "GuardAborted" || !strings.Contains(got.Message, c.says) {
			t.Errorf("%s: %+v", name, got)
		}
		if strings.HasPrefix(name, "halted") { // the next decision reads that at its beginning, so it holds and does not stop at the write again
			if reconcileOnce(t, f.r, f.req); replicasField(t, f.rollout(t)) != 1 {
				t.Errorf("%s: %d replicas after another decision", name, replicasField(t, f.rollout(t)))
			}
			edit(false, "spec", "paused")(t, f)
		}
		if reconcileOnce(t, f.r, f.req); replicasField(t, f.rollout(t)) != 5 { // the next decision is made from what is there now
			t.Errorf("%s: %d replicas after the next decision", name, replicasField(t, f.rollout(t)))
		}
	}
	// Between the read of its count and the write the operator looks once more whether it is the same Rollout.
	f, reads := rolloutEnv(t, autoscalerv1alpha1.ModeActive), 0
	f.r.APIReader = interceptor.NewClient(f.c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, raw := obj.(*unstructured.Unstructured); raw {
				if reads++; reads == 2 {
					replace(t, f)
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	reconcileOnce(t, f.r, f.req)
	if got := condition(t, f.r, f.req.NamespacedName, "ScalingActive"); reads != 2 || got.Message != "the target Rollout was replaced during the reconcile" ||
		replicasField(t, f.rollout(t)) != 1 {
		t.Errorf("%d reads, %+v, %d replicas", reads, got, replicasField(t, f.rollout(t)))
	}
}

// What a count is held for, as the API server stores a Rollout, and the count once that is over.
func TestEnvtestAReleaseHoldsTheCount(t *testing.T) {
	const stable, given = "65fb5ffc84", "5bb5b5b5c4"
	share := func(hash string, weight int64) map[string]interface{} {
		return map[string]interface{}{"podTemplateHash": hash, "weight": weight}
	}
	routed := map[string]interface{}{"trafficRouting": map[string]interface{}{"istio": map[string]interface{}{"virtualServices": []interface{}{}}}}
	for name, c := range map[string]struct {
		strategy           string
		of                 map[string]interface{}
		field              string
		during, after      map[string]interface{}
		abort, stableAgain bool
	}{
		"a routed canary, aborted": {"canary", routed, "canary", map[string]interface{}{"weights": map[string]interface{}{"canary": share(given, 60), "stable": share(stable, 40)}},
			map[string]interface{}{"weights": map[string]interface{}{"canary": share(given, 0), "stable": share(stable, 100)}}, true, false},
		"a blue-green release, aborted": {"blueGreen", map[string]interface{}{"activeService": "web"}, "blueGreen",
			map[string]interface{}{"activeSelector": given}, map[string]interface{}{"activeSelector": stable}, true, false},
		"a blue-green release, and the stable template again": {"blueGreen", map[string]interface{}{"activeService": "web"}, "blueGreen",
			map[string]interface{}{"activeSelector": given}, map[string]interface{}{"activeSelector": stable}, false, true},
	} {
		f := rolloutEnv(t, autoscalerv1alpha1.ModeActive)
		if err := f.c.Update(context.Background(), with(f.rollout(t), map[string]interface{}{c.strategy: c.of}, "spec", "strategy")); err != nil {
			t.Fatal(name, err)
		}
		report := func(status map[string]interface{}, abort bool) {
			t.Helper()
			ro := with(with(f.rollout(t), status, "status", c.field), abort, "status", "abort")
			if ro = with(ro, given, "status", "currentPodHash"); c.stableAgain {
				ro = with(ro, stable, "status", "currentPodHash")
			}
			if err := f.c.Status().Update(context.Background(), ro); err != nil {
				t.Fatal(name, err)
			}
		}
		report(c.during, c.abort)
		reconcileOnce(t, f.r, f.req)
		held := condition(t, f.r, f.req.NamespacedName, "ScalingActive")
		if d := lastDecision(t, f.path); d.Action != "hold_release" || replicasField(t, f.rollout(t)) != 1 || held.Reason != "ReleaseHold" ||
			!strings.Contains(held.Message, "version "+given+" was given up") {
			t.Errorf("%s: %+v, %+v, %d replicas", name, d, held, replicasField(t, f.rollout(t)))
		}
		report(c.after, c.abort)
		if reconcileOnce(t, f.r, f.req); lastDecision(t, f.path).Action != "scale_up" || replicasField(t, f.rollout(t)) != 5 {
			t.Errorf("%s, back on the stable version: %+v, %d replicas", name, lastDecision(t, f.path), replicasField(t, f.rollout(t)))
		}
	}
}

// Without the resourceVersion the UID is what tells the API server that the Rollout is another one.
func TestEnvtestTheScaleOfAReplacedRollout(t *testing.T) {
	f := rolloutEnv(t, autoscalerv1alpha1.ModeActive)
	ctx := context.Background()
	read := func() (*workload, *autoscalingv1.Scale) {
		t.Helper()
		w, err := f.r.readTarget(ctx, "Rollout", f.req.NamespacedName)
		if err != nil {
			t.Fatal(err)
		}
		scale, err := w.getScale(ctx, f.c.SubResource("scale"))
		if err != nil {
			t.Fatal(err)
		}
		return w, scale
	}
	_, former := read()
	if err := f.c.Delete(ctx, f.rollout(t)); err != nil {
		t.Fatal(err)
	}
	f.createRollout(t)
	w, scale := read()
	for _, version := range []string{"", scale.ResourceVersion} {
		wrong := scale.DeepCopy()
		wrong.UID, wrong.ResourceVersion, wrong.Spec.Replicas = former.UID, version, 5
		err := f.c.SubResource("scale").Update(ctx, w.objectCopy(), client.WithSubResourceBody(wrong))
		if !apierrors.IsConflict(err) || !strings.Contains(err.Error(), "UID in precondition: "+string(former.UID)) || replicasField(t, f.rollout(t)) != 1 {
			t.Errorf("resourceVersion %q: %v, %d replicas", version, err, replicasField(t, f.rollout(t)))
		}
	}
}

// A cluster without Argo Rollouts, one with it and without this Rollout, and one from which it was removed again: the operator needs no restart for any.
func TestEnvtestTheRolloutAPIComesAndGoes(t *testing.T) {
	f := envHarness(t, autoscalerv1alpha1.ModeActive)
	serveRollouts(t, envCfg, false)
	f.aim(t)
	want := func(when, reason, message string) {
		t.Helper()
		reconcileOnce(t, f.r, f.req)
		if c := condition(t, f.r, f.req.NamespacedName, "Ready"); c.Reason != reason || !strings.HasPrefix(c.Message, message) {
			t.Fatalf("%s: %s %q", when, c.Reason, c.Message)
		}
	}
	const notServed = "the cluster does not serve Rollouts (argoproj.io/v1alpha1), so Argo Rollouts is not installed: "
	want("without the CRD", "RolloutUnreadable", notServed)
	serveRollouts(t, envCfg, true)
	want("without the Rollout", "RolloutNotFound", `rollouts.argoproj.io "web" not found`)
	f.createRollout(t)
	want("with it", "ReconcileCompleted", "")
	if n := replicasField(t, f.rollout(t)); n != 5 {
		t.Errorf("%d replicas", n)
	}
	serveRollouts(t, envCfg, false)
	want("after Argo Rollouts was removed", "RolloutUnreadable", notServed)
}

// asTheOperator creates what the chart grants the operator with these values, in the fixture's namespace only, and returns the access of its service account.
func (f *envFixture) asTheOperator(t *testing.T, release, values string) (*rest.Config, client.Client) {
	t.Helper()
	ctx := context.Background()
	cmd := exec.Command("helm", "template", release, filepath.Join("..", "..", "charts", "predictive-autoscaler"), "-n", f.req.Namespace, "-f", "-",
		"--set-json", `operator.watchNamespaces=["`+f.req.Namespace+`"]`, "--show-only", "templates/operator-rbac.yaml")
	cmd.Stdin = strings.NewReader(installationValues + values)
	raw, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	for docs := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(string(raw)), 4096); ; {
		u := &unstructured.Unstructured{}
		if err := docs.Decode(&u.Object); err != nil {
			break
		}
		if u.Object == nil {
			continue
		}
		if err := f.c.Create(ctx, u); err != nil {
			t.Fatal(err)
		}
		if u.GetNamespace() == "" {
			t.Cleanup(func() { _ = f.c.Delete(ctx, u) })
		}
	}
	cfg := rest.CopyConfig(envCfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + f.req.Namespace + ":" + release + "-predictive-autoscaler-operator",
		Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + f.req.Namespace, "system:authenticated"}}
	operator, err := client.New(cfg, client.Options{Scheme: envScheme()})
	if err != nil {
		t.Fatal(err)
	}
	until(t, "the API server knows the roles", func(ctx context.Context) (bool, error) { // it learns of them a moment later
		var pas autoscalerv1alpha1.PredictiveAutoscalerList
		var pods corev1.PodList
		return operator.List(ctx, &pas) == nil && operator.List(ctx, &pods, client.InNamespace(f.req.Namespace)) == nil, nil
	})
	return cfg, operator
}

// The operator runs as its service account, with what the chart grants and nothing else.
func TestEnvtestTheChartGrantsWhatARolloutNeeds(t *testing.T) {
	startEnv(t)
	needTool(t, "helm")
	const active, recommend = autoscalerv1alpha1.ModeActive, autoscalerv1alpha1.ModeRecommend
	for i, c := range []struct{ values, mode, action, reason, message string }{
		{guideBlock(t, "user-guide.md", "argoRollouts"), active, "scale_up", "ReconcileCompleted", ""},
		{"operator: {rbac: {argoRollouts: true, scaleTargets: [web]}}", active, "scale_up", "ReconcileCompleted", ""},
		{"operator: {rbac: {argoRollouts: true, scaleWrite: false}}", recommend, "recommend", "ReconcileCompleted", ""}, // the HPA on the Rollout stays
		{"operator: {rbac: {argoRollouts: false}}", active, "", "RolloutUnreadable",
			"the operator is not allowed to read Rollouts here; the chart grants it with operator.rbac.argoRollouts: true: rollouts.argoproj.io \"web\" is forbidden: "},
		{"operator: {rbac: {argoRollouts: true, scaleTargets: [api]}}", active, "scale_error", "ScalingError", "read the scale subresource: rollouts.argoproj.io \"web\" is forbidden: "},
		{"operator: {rbac: {argoRollouts: true, scaleWrite: false}}", active, "scale_error", "ScalingError", "read the scale subresource: rollouts.argoproj.io \"web\" is forbidden: "},
	} {
		f := rolloutEnv(t, c.mode)
		cfg, operator := f.asTheOperator(t, fmt.Sprintf("ro%d", i), c.values)
		dc, err := discovery.NewDiscoveryClientForConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		f.r.Client, f.r.APIReader, f.r.Discovery = operator, operator, RESTDiscovery{Client: dc.RESTClient()}
		reconcileOnce(t, f.r, f.req)
		if got := condition(t, f.r, f.req.NamespacedName, "Ready"); got.Reason != c.reason || !strings.HasPrefix(got.Message, c.message) {
			t.Errorf("%s: %s %q", c.values, got.Reason, got.Message)
		}
		want := int64(1)
		if c.action == "scale_up" {
			want = 5
		}
		if c.reason == "ReconcileCompleted" { // all the operator's reads were allowed, those of the pods too
			if b := condition(t, f.r, f.req.NamespacedName, "ScaleOutBlocked"); b.Reason != "OwnershipUnresolved" { // there is no ReplicaSet here
				t.Errorf("%s: %+v", c.values, b)
			}
			if st := getPA(t, f.r, f.req).Status; st.CalculatedReplicas != 5 {
				t.Errorf("%s: %+v", c.values, st)
			}
		}
		if n := replicasField(t, f.rollout(t)); n != want {
			t.Errorf("%s: %d replicas, want %d", c.values, n, want)
		}
		if c.action != "" {
			if d := lastDecision(t, f.path); d.Action != c.action {
				t.Errorf("%s: %+v", c.values, d)
			}
		}
	}
}

type countedTransport struct {
	http.RoundTripper
	count func(*http.Request)
}

func (c countedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.count(r)
	return c.RoundTripper.RoundTrip(r)
}

// The operator as it runs, with its manager and cache: it starts in a cluster that does not serve Rollouts, and it never lists or watches them. A decision reads
// the one Rollout, once.
func TestEnvtestTheManagerWatchesNoRollout(t *testing.T) {
	f := envHarness(t, autoscalerv1alpha1.ModeRecommend)
	serveRollouts(t, envCfg, false)
	f.aim(t)
	var gets, others, questions atomic.Int32
	cfg := rest.CopyConfig(envCfg)
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return countedTransport{rt, func(r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/argoproj.io/v1alpha1") {
				questions.Add(1)
			}
			if strings.Contains(r.URL.Path, "/rollouts") {
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/rollouts/web") && r.URL.Query().Get("watch") == "" {
					gets.Add(1)
				} else {
					others.Add(1)
				}
			}
		}}
	})
	yes := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: envScheme(), Metrics: metricsserver.Options{BindAddress: "0"}, Logger: logr.Discard(), MapperProvider: NewRESTMapper,
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{f.req.Namespace: {}}}, Controller: config.Controller{SkipNameValidation: &yes}})
	if err != nil {
		t.Fatal(err)
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := &PredictiveAutoscalerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Scheme: mgr.GetScheme(), Log: logr.Discard(),
		Discovery: RESTDiscovery{Client: dc.RESTClient()}}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan error)
	go func() { stopped <- mgr.Start(ctx) }()
	defer func() {
		stop()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	}()
	ready := func(reason string) {
		t.Helper()
		until(t, reason, func(ctx context.Context) (bool, error) {
			pa := &autoscalerv1alpha1.PredictiveAutoscaler{}
			if err := f.c.Get(ctx, f.req.NamespacedName, pa); err != nil {
				return false, err
			}
			c := meta.FindStatusCondition(pa.Status.Conditions, "Ready")
			return c != nil && c.Reason == reason, nil
		})
	}
	ready("RolloutUnreadable")
	unserved := gets.Load()
	for quiet := time.Now(); time.Since(quiet) < 2*time.Second; time.Sleep(50 * time.Millisecond) { // the write of that status can bring one more look
		if n := gets.Load(); n != unserved {
			unserved, quiet = n, time.Now()
		}
	}
	serveRollouts(t, envCfg, true)
	f.createRollout(t)
	pa := getPA(t, f.r, f.req) // an event, as any change of the autoscaler is one: the operator looks again without waiting for its minute
	pa.Labels = map[string]string{"touched": "yes"}
	if err := f.c.Update(ctx, pa); err != nil {
		t.Fatal(err)
	}
	ready("ReconcileCompleted")
	if st := getPA(t, f.r, f.req).Status; st.TargetKind != "Rollout" || st.CalculatedReplicas != 5 {
		t.Errorf("%+v", st)
	}
	if n := gets.Load() - unserved; n != 1 || others.Load()+questions.Load() != 0 {
		t.Errorf("one decision took %d reads of the Rollout; %d other requests about Rollouts, %d questions for the kind", n, others.Load(), questions.Load())
	}
}

// The API server lets an autoscaler name its target once, in the one field or the other, and only a Deployment or a Rollout.
func TestEnvtestTheTargetIsNamedOnce(t *testing.T) {
	f := envHarness(t, autoscalerv1alpha1.ModeRecommend)
	ctx, n := context.Background(), 0
	create := func(spec map[string]interface{}) (*unstructured.Unstructured, error) {
		n++
		full := map[string]interface{}{"minReplicas": int64(1), "maxReplicas": int64(3)}
		for k, v := range spec {
			full[k] = v
		}
		u := &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": autoscalerv1alpha1.GroupVersion.String(), "kind": "PredictiveAutoscaler",
			"metadata": map[string]interface{}{"name": fmt.Sprint("named-", n), "namespace": f.req.Namespace}, "spec": full}}
		return u, f.c.Create(ctx, u, client.FieldValidation(metav1.FieldValidationStrict))
	}
	inTheGuide := func(page string) map[string]interface{} {
		var block struct{ Spec map[string]interface{} }
		if err := utilyaml.Unmarshal([]byte(guideBlock(t, page, "scaleTargetRef")), &block); err != nil {
			t.Fatal(err)
		}
		return block.Spec
	}
	ref := func(apiVersion, kind, name string) map[string]interface{} {
		return map[string]interface{}{"apiVersion": apiVersion, "kind": kind, "name": name}
	}
	deployment, rollout := map[string]interface{}{"name": "web", "namespace": f.req.Namespace}, ref("argoproj.io/v1alpha1", "Rollout", "web")
	const once, kinds = "in exactly one of them", "the target is a Deployment (apiVersion apps/v1) or an Argo Rollout (apiVersion argoproj.io/v1alpha1, kind Rollout)"
	for name, c := range map[string]struct {
		spec    map[string]interface{}
		refused string
	}{
		"as it always was":        {map[string]interface{}{"targetDeployment": deployment}, ""},
		"a Rollout":               {map[string]interface{}{"scaleTargetRef": rollout}, ""},
		"as configuration.md":     {inTheGuide("configuration.md"), ""},
		"as user-guide.md":        {inTheGuide("user-guide.md"), ""},
		"a Deployment by its ref": {map[string]interface{}{"scaleTargetRef": ref("apps/v1", "Deployment", "web")}, ""},
		"both":                    {map[string]interface{}{"scaleTargetRef": rollout, "targetDeployment": deployment}, once},
		"both, the same one":      {map[string]interface{}{"scaleTargetRef": ref("apps/v1", "Deployment", "web"), "targetDeployment": deployment}, once},
		"neither":                 {map[string]interface{}{}, once},
		"a StatefulSet":           {map[string]interface{}{"scaleTargetRef": ref("apps/v1", "StatefulSet", "web")}, kinds},
		"a Rollout of apps":       {map[string]interface{}{"scaleTargetRef": ref("apps/v1", "Rollout", "web")}, kinds},
		"a Deployment of Argo":    {map[string]interface{}{"scaleTargetRef": ref("argoproj.io/v1alpha1", "Deployment", "web")}, kinds},
		"another version":         {map[string]interface{}{"scaleTargetRef": ref("argoproj.io/v1beta1", "Rollout", "web")}, kinds},
		"no name":                 {map[string]interface{}{"scaleTargetRef": ref("argoproj.io/v1alpha1", "Rollout", "")}, "be at least 1 char"}, // "should be at least 1 chars long", and since Kubernetes 1.38 "must be at least 1 character"
		"no version":              {map[string]interface{}{"scaleTargetRef": map[string]interface{}{"kind": "Rollout", "name": "web"}}, "spec.scaleTargetRef.apiVersion: Required value"},
	} {
		u, err := create(c.spec)
		if c.refused != "" {
			if err == nil || !strings.Contains(err.Error(), c.refused) {
				t.Errorf("%s: %v, want it refused with %q", name, err, c.refused)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		// The operator writes its own copy back, with the status. It adds no other field to the spec: an empty targetDeployment would be a second target.
		pa := &autoscalerv1alpha1.PredictiveAutoscaler{}
		key := client.ObjectKeyFromObject(u)
		if err := f.c.Get(ctx, key, pa); err != nil {
			t.Fatal(err)
		}
		pa.Status.TargetKind = "Rollout"
		if err := f.c.Status().Update(ctx, pa); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		pa.Labels = map[string]string{"touched": "yes"}
		if err := f.c.Update(ctx, pa); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if err := f.c.Get(ctx, key, u); err != nil {
			t.Fatal(err)
		}
		spec := u.Object["spec"].(map[string]interface{})
		for _, field := range []string{"scaleTargetRef", "targetDeployment"} {
			if !reflect.DeepEqual(spec[field], c.spec[field]) {
				t.Errorf("%s: %s is stored as %v, want %v", name, field, spec[field], c.spec[field])
			}
		}
		if kind, _, _ := unstructured.NestedString(u.Object, "status", "targetKind"); kind != "Rollout" {
			t.Errorf("%s: status.targetKind is stored as %q", name, kind)
		}
	}
	// kubectl get pa shows the name, whichever field has it.
	dc, err := discovery.NewDiscoveryClientForConfig(envCfg)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := dc.RESTClient().Get().AbsPath("/apis/autoscaling.devkuban.com/v1alpha1/namespaces/"+f.req.Namespace+"/predictiveautoscalers").
		SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").Do(ctx).Raw()
	if err != nil {
		t.Fatal(err)
	}
	var table metav1.Table
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatal(err)
	}
	column := slices.IndexFunc(table.ColumnDefinitions, func(c metav1.TableColumnDefinition) bool { return c.Name == "Target" })
	if column < 0 || len(table.Rows) != 6 {
		t.Fatalf("column %d, %d rows", column, len(table.Rows))
	}
	for _, row := range table.Rows {
		if row.Cells[column] != "web" {
			t.Errorf("Target is %v in %v", row.Cells[column], row.Cells)
		}
	}
}
