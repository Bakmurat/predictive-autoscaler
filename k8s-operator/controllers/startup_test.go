package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

var startupNow = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)

type podSpec struct {
	name, hash    string // hash: the ReplicaSet ("h1" old, "h2" current, other values as given), "" = a foreign owner
	createdAgo    time.Duration
	readyAfter    time.Duration // 0: not Ready
	restarts      int32
	terminating   bool
	unschedulable bool
	// The kubelet's part of the status, as its status manager writes it: status.startTime and the first Ready=False
	// carry the time of its first report (startedAfter after creation; 0 = at creation), and Ready's lastTransitionTime
	// moves only when the status changes.
	startedAfter time.Duration
	lostReadyAgo time.Duration   // not 0: the pod was Ready and stopped being Ready this long before startupNow
	phase        corev1.PodPhase // "" = Running
	unreported   bool            // no kubelet has reported the pod: no startTime, no Ready condition
	bareNotReady bool            // Ready=False without a transition time or a startTime (not a kubelet's status)
}

func startupPod(p podSpec) *corev1.Pod {
	created := startupNow.Add(-p.createdAgo)
	owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-" + p.hash, UID: types.UID("rs-" + p.hash), Controller: &yes}
	if p.hash == "" {
		owner = metav1.OwnerReference{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "impostor", UID: "rs-foreign", Controller: &yes}
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: p.name, Namespace: "shop", UID: types.UID("uid-" + p.name),
		Labels: map[string]string{"app": "web", podTemplateHashLabel: p.hash}, CreationTimestamp: metav1.NewTime(created),
		OwnerReferences: []metav1.OwnerReference{owner}},
		Status: corev1.PodStatus{Phase: p.phase, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", RestartCount: p.restarts}}}}
	if p.terminating {
		now := metav1.NewTime(startupNow)
		pod.DeletionTimestamp = &now
		pod.Finalizers = []string{"test/keep"} // the fake client refuses a deletionTimestamp without a finalizer
	}
	started := metav1.NewTime(created.Add(p.startedAfter))
	cond := func(t corev1.PodConditionType, status corev1.ConditionStatus, at metav1.Time) {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: t, Status: status, LastTransitionTime: at})
	}
	switch {
	case p.unreported || p.unschedulable:
	case p.bareNotReady:
		cond(corev1.PodReady, corev1.ConditionFalse, metav1.Time{})
	case p.readyAfter > 0 && p.lostReadyAgo != 0:
		lost := metav1.NewTime(startupNow.Add(-p.lostReadyAgo))
		pod.Status.StartTime = &started
		cond(corev1.ContainersReady, corev1.ConditionFalse, lost)
		cond(corev1.PodReady, corev1.ConditionFalse, lost)
	case p.readyAfter > 0:
		ready := metav1.NewTime(created.Add(p.readyAfter))
		pod.Status.StartTime = &started
		cond(corev1.ContainersReady, corev1.ConditionTrue, ready)
		cond(corev1.PodReady, corev1.ConditionTrue, ready)
	default:
		pod.Status.StartTime = &started
		cond(corev1.ContainersReady, corev1.ConditionFalse, started)
		cond(corev1.PodReady, corev1.ConditionFalse, started)
	}
	if p.unschedulable {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled,
			Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "0/3 nodes are available: insufficient cpu"})
	}
	return pod
}

var yes = true

func startupDeployment() *appsv1.Deployment {
	one := int32(1)
	return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "shop", UID: "dep-uid",
		Annotations: map[string]string{revisionAnnotation: "2"}},
		Spec: appsv1.DeploymentSpec{Replicas: &one, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "nginx:1"}}}}}}
}

// startupReplicaSet is the Deployment's ReplicaSet "web-<hash>" at a revision, with the given template and owner.
func startupReplicaSet(hash, revision string, template corev1.PodTemplateSpec, owner types.UID) *appsv1.ReplicaSet {
	t := *template.DeepCopy()
	t.Labels = map[string]string{"app": "web", podTemplateHashLabel: hash}
	return &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "web-" + hash, Namespace: "shop", UID: types.UID("rs-" + hash),
		Labels: map[string]string{"app": "web", podTemplateHashLabel: hash}, Annotations: map[string]string{revisionAnnotation: revision},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "web", UID: owner, Controller: &yes}}},
		Spec: appsv1.ReplicaSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}, Template: t}}
}

// startupReconciler: the Deployment's current ReplicaSet web-h2 (revision 2) and an old one web-h1 (revision 1),
// plus the given pods and a pod of another app.
func startupReconciler(t *testing.T, pods ...*corev1.Pod) *PredictiveAutoscalerReconciler {
	t.Helper()
	dep := startupDeployment()
	old := dep.Spec.Template.DeepCopy()
	old.Spec.Containers[0].Image = "nginx:0"
	return startupReconcilerWith(t, []client.Object{startupReplicaSet("h2", "2", dep.Spec.Template, dep.UID),
		startupReplicaSet("h1", "1", *old, dep.UID)}, pods...)
}

func startupReconcilerWith(t *testing.T, sets []client.Object, pods ...*corev1.Pod) *PredictiveAutoscalerReconciler {
	t.Helper()
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = appsv1.AddToScheme(s)
	objs := append([]client.Object{}, sets...)
	for _, p := range pods {
		objs = append(objs, p)
	}
	other := startupPod(podSpec{name: "other-app", hash: "h1", createdAgo: time.Hour, readyAfter: 999 * time.Second})
	other.Labels["app"] = "other"
	objs = append(objs, other)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
	return &PredictiveAutoscalerReconciler{Client: c, Scheme: s}
}

// watchedStarts observes the pods twice with one tracker, the way the operator sees a start it may sample: first
// while each pod has not been Ready yet (its kubelet has reported it), then as given. It returns the second reconciler.
func watchedStarts(t *testing.T, key string, pods ...*corev1.Pod) *PredictiveAutoscalerReconciler {
	t.Helper()
	var starting []*corev1.Pod
	for _, p := range pods {
		q := p.DeepCopy()
		started := metav1.NewTime(q.CreationTimestamp.Time)
		q.Status.StartTime = &started
		q.Status.Conditions = []corev1.PodCondition{{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: started},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: started}}
		starting = append(starting, q)
	}
	first := startupReconciler(t, starting...)
	if obs := first.observeStartup(context.Background(), key, startupDeployment(), nil, startupNow.Add(-time.Minute)); !obs.Observable {
		t.Fatalf("precondition: %+v", obs)
	}
	second := startupReconciler(t, pods...)
	second.memories = first.memories
	return second
}

func TestStartupSamplesCountOnlyCompletedStartsOfTheCurrentTemplate(t *testing.T) {
	var pods []*corev1.Pod
	for i := 0; i < 20; i++ { // ready after 10..29 s
		pods = append(pods, startupPod(podSpec{name: fmt.Sprintf("p%02d", i), hash: "h2", createdAgo: time.Hour - time.Duration(i)*time.Second,
			readyAfter: time.Duration(10+i) * time.Second}))
	}
	pods = append(pods,
		startupPod(podSpec{name: "old-template", hash: "h1", createdAgo: 2 * time.Hour, readyAfter: 900 * time.Second}),
		startupPod(podSpec{name: "restarted", hash: "h2", createdAgo: time.Hour, readyAfter: 800 * time.Second, restarts: 1}),
		startupPod(podSpec{name: "terminating", hash: "h2", createdAgo: time.Hour, readyAfter: 700 * time.Second, terminating: true}),
		startupPod(podSpec{name: "eight-days-old", hash: "h2", createdAgo: 8 * 24 * time.Hour, readyAfter: 600 * time.Second}))
	r := watchedStarts(t, "shop/web-pa", pods...)
	obs := r.observeStartup(context.Background(), "shop/web-pa", startupDeployment(), nil, startupNow)
	if !obs.Observable || obs.SampleCount != 20 || obs.P90 == nil || *obs.P90 != 27 || obs.Pending != nil || obs.Blocked != "" {
		t.Fatalf("observation: %+v (p90 %v)", obs, obs.P90)
	}
	d, method, ok := startupBudget(obs, startupConfig{Allowance: 15})
	if !ok || method != "measured" || d != 34 { // ceil(27 x 1.25)
		t.Fatalf("budget %d %s %v", d, method, ok)
	}
	// The samples outlive their pods (until 7 days), and a pod is sampled once.
	r2 := startupReconciler(t)
	r2.memories = r.memories // the same ReplicaSet: its samples stay
	if obs := r2.observeStartup(context.Background(), "shop/web-pa", startupDeployment(), nil, startupNow.Add(time.Minute)); obs.SampleCount != 20 {
		t.Fatalf("samples after the pods left: %d", obs.SampleCount)
	}
	if obs := r2.observeStartup(context.Background(), "shop/web-pa", startupDeployment(), nil, startupNow.Add(7*24*time.Hour)); obs.SampleCount != 0 {
		t.Fatalf("samples older than 7 days: %d", obs.SampleCount)
	}
}

func TestStartupBudgetFallsBackAndNeverGuesses(t *testing.T) {
	r := watchedStarts(t, "k", startupPod(podSpec{name: "a", hash: "h2", createdAgo: time.Hour, readyAfter: 20 * time.Second}))
	obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
	if obs.SampleCount != 1 || obs.P90 != nil {
		t.Fatalf("one sample is not a measurement: %+v", obs)
	}
	if _, method, ok := startupBudget(obs, startupConfig{Allowance: 15}); ok || method != "none" {
		t.Fatal("without enough samples and without a fallback there is no budget")
	}
	fb := int64(90)
	if d, method, ok := startupBudget(obs, startupConfig{Fallback: &fb, Minimum: 120}); !ok || method != "configured" || d != 120 {
		t.Fatalf("configured fallback raised to the minimum: %d %s", d, method)
	}
}

// A start still pending is censored: older than the budget, it becomes the budget, so the lead never looks shorter.
func TestStartupPendingScaleOutRaisesTheBudget(t *testing.T) {
	pods := []*corev1.Pod{startupPod(podSpec{name: "slow", hash: "h2", createdAgo: 400 * time.Second})}
	r := startupReconciler(t, pods...)
	obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
	fb := int64(120)
	if obs.Pending == nil || *obs.Pending != 400 {
		t.Fatalf("pending: %+v", obs)
	}
	if d, _, _ := startupBudget(obs, startupConfig{Fallback: &fb}); d != 400 {
		t.Fatalf("a pending start older than the budget must raise it: %d", d)
	}
	young := startupReconciler(t, startupPod(podSpec{name: "young", hash: "h2", createdAgo: 30 * time.Second}))
	obs = young.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
	if d, _, _ := startupBudget(obs, startupConfig{Fallback: &fb}); d != 120 {
		t.Fatalf("a younger pending start leaves the budget: %d", d)
	}
}

// A pod that is not Ready is a pending start only when it has never been Ready (R3-03). Terminal and terminating pods
// are no starts at all; a pod that served and lost readiness is a readiness loss. Each case is checked twice: with the
// tracker that saw the pod earlier, and after an operator restart (an empty tracker), where only the pod object speaks.
func TestStartupPendingCountsOnlyPodsThatWereNeverReady(t *testing.T) {
	fb := int64(120)
	cfg := startupConfig{Fallback: &fb, Allowance: 15}
	lead := func(obs startupObservation) (int64, int64) {
		d, _, _ := startupBudget(obs, cfg)
		return d, v2AutomaticLead(d, v2LeadDecisionInterval(300*time.Second, 300), cfg.Allowance, 300, 0)
	}
	served := podSpec{name: "web-a", hash: "h2", createdAgo: 25 * time.Minute, startedAfter: 2 * time.Second, readyAfter: 20 * time.Second}
	with := func(base podSpec, change func(*podSpec)) podSpec { change(&base); return base }
	for _, tc := range []struct {
		name     string
		before   *podSpec // what the same tracker saw one reconcile earlier (nil: the pod is new to it)
		pod      podSpec
		pending  int64 // 0: not a pending start
		evidence string
	}{
		{name: "a long-Ready pod fails one readiness probe", before: &served,
			pod: with(served, func(p *podSpec) { p.lostReadyAgo = 10 * time.Second })},
		{name: "a pod that served and whose container then restarted", before: &served,
			pod: with(served, func(p *podSpec) { p.lostReadyAgo = 30 * time.Second; p.restarts = 3 })},
		{name: "an evicted pod still listed", before: &served,
			pod: with(served, func(p *podSpec) { p.lostReadyAgo = 5 * time.Minute; p.phase = corev1.PodFailed })},
		{name: "a pod that failed before it was ever Ready",
			pod: podSpec{name: "web-f", hash: "h2", createdAgo: 20 * time.Minute, phase: corev1.PodFailed}},
		{name: "a completed pod",
			pod: podSpec{name: "web-s", hash: "h2", createdAgo: 20 * time.Minute, phase: corev1.PodSucceeded}},
		{name: "a terminating pod that was never Ready",
			pod: podSpec{name: "web-t", hash: "h2", createdAgo: 20 * time.Minute, terminating: true}},
		{name: "a new pod that has never been Ready",
			pod: podSpec{name: "web-n", hash: "h2", createdAgo: 400 * time.Second, startedAfter: 3 * time.Second}, pending: 400, evidence: "neverReady"},
		{name: "a crash-looping pod that has never been Ready", // a restart does not prove that the pod served
			pod: podSpec{name: "web-c", hash: "h2", createdAgo: 400 * time.Second, restarts: 5}, pending: 400, evidence: "neverReady"},
		{name: "a pod that waited for a node and has not been Ready since", // judged from the first report, not from creation
			pod: podSpec{name: "web-l", hash: "h2", createdAgo: 20 * time.Minute, startedAfter: 19 * time.Minute}, pending: 1200, evidence: "neverReady"},
		{name: "a pod no kubelet has reported",
			pod: podSpec{name: "web-u", hash: "h2", createdAgo: 400 * time.Second, unreported: true}, pending: 400, evidence: "neverReady"},
		{name: "a not-Ready pod whose status does not say since when",
			pod: podSpec{name: "web-x", hash: "h2", createdAgo: 400 * time.Second, bareNotReady: true}, pending: 400, evidence: "uncertain"},
	} {
		for _, restart := range []bool{false, true} {
			name := tc.name
			if restart {
				name += " (after an operator restart)"
			}
			t.Run(name, func(t *testing.T) {
				known := map[string]*memory{}
				if tc.before != nil && !restart {
					r := startupReconciler(t, startupPod(*tc.before))
					r.memories = known
					if obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow.Add(-time.Minute)); obs.Pending != nil {
						t.Fatalf("precondition: %+v", obs)
					}
				}
				r := startupReconciler(t, startupPod(tc.pod))
				r.memories = known
				obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
				d, l := lead(obs)
				if tc.pending == 0 {
					if !obs.Observable || obs.Pending != nil || obs.PendingEvidence != "" || d != 120 || l != 900 {
						t.Fatalf("not a pending start, budget 120 s and lead 900 s: %+v (pending %v) budget %d lead %d", obs, obs.Pending, d, l)
					}
					return
				}
				if obs.Pending == nil || *obs.Pending != tc.pending || obs.PendingEvidence != tc.evidence || d != tc.pending {
					t.Fatalf("a pending start of %d s (%s) that raises the budget: %+v (pending %v) budget %d", tc.pending,
						tc.evidence, obs, obs.Pending, d)
				}
			})
		}
	}
}

// What the pod object cannot prove is decided by what the operator itself saw, and otherwise the safe way: a pending
// start, marked uncertain. A status that contradicts itself proves nothing.
func TestStartupUncertainHistoryIsAPendingStartUnlessTheOperatorSawThePodReady(t *testing.T) {
	served := startupPod(podSpec{name: "web-a", hash: "h2", createdAgo: 25 * time.Minute, readyAfter: 20 * time.Second})
	bare := startupPod(podSpec{name: "web-a", hash: "h2", createdAgo: 25 * time.Minute, bareNotReady: true})
	r := startupReconciler(t, served)
	if obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow.Add(-time.Minute)); obs.Pending != nil {
		t.Fatalf("precondition: %+v", obs)
	}
	seen := startupReconciler(t, bare)
	seen.memories = r.memories
	if obs := seen.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.Pending != nil {
		t.Fatalf("the operator saw this pod Ready: it is a readiness loss, not a start: pending %d", *obs.Pending)
	}
	// It stays known while the pod is listed, also over several reconciles.
	if obs := seen.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow.Add(time.Minute)); obs.Pending != nil {
		t.Fatalf("still the same pod: pending %d", *obs.Pending)
	}
	restarted := startupReconciler(t, bare)
	if obs := restarted.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.Pending == nil ||
		*obs.Pending != 1500 || obs.PendingEvidence != "uncertain" {
		t.Fatalf("without proof either way the pod is a pending start, marked uncertain: %+v", obs)
	}
	// Ready=False "since 10 s ago", while ContainersReady has been False since the first report: Ready cannot have
	// been True, so the transition time is not a kubelet's and proves nothing.
	odd := startupPod(podSpec{name: "web-o", hash: "h2", createdAgo: 25 * time.Minute, readyAfter: 20 * time.Second, lostReadyAgo: 10 * time.Second})
	for i := range odd.Status.Conditions {
		if odd.Status.Conditions[i].Type == corev1.ContainersReady {
			odd.Status.Conditions[i].LastTransitionTime = *odd.Status.StartTime
		}
	}
	if obs := startupReconciler(t, odd).observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.Pending == nil ||
		obs.PendingEvidence != "uncertain" {
		t.Fatalf("a contradictory status is uncertain: %+v", obs)
	}
	// The oldest pending start decides the budget, and its evidence is the one reported.
	both := startupReconciler(t, startupPod(podSpec{name: "web-x", hash: "h2", createdAgo: 300 * time.Second, bareNotReady: true}),
		startupPod(podSpec{name: "web-n", hash: "h2", createdAgo: 400 * time.Second}))
	if obs := both.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.Pending == nil ||
		*obs.Pending != 400 || obs.PendingEvidence != "neverReady" {
		t.Fatalf("the oldest pending start: %+v", obs)
	}
	st := startupObservation{Observable: true, Pending: func() *int64 { v := int64(1500); return &v }(), PendingEvidence: "uncertain"}.status(1500, "configured", true)
	if st.PendingSeconds == nil || *st.PendingSeconds != 1500 || st.PendingEvidence != "uncertain" {
		t.Fatalf("status: %+v", st)
	}
}

// A completed start is sampled only when this process watched it: it saw the pod while it had not been Ready, and
// then Ready. A pod's Ready condition keeps only its latest transition, so a pod that is already Ready when it is
// first seen (an operator restart, or a start between two reconciles) says nothing about its first readiness, and a
// pod known to have lost readiness comes back as a recovery, not as a start (the reviewer's two repros on PR #60).
func TestStartupSamplesOnlyStartsItWatchedNeverARecovery(t *testing.T) {
	cfg := func() startupConfig { fb := int64(120); return startupConfig{Fallback: &fb, Allowance: 15} }()
	// Repro 1: after an operator restart a 20-minute-old pod is not Ready (a proven readiness loss); it recovers.
	lost := podSpec{name: "web-a", hash: "h2", createdAgo: 20 * time.Minute, readyAfter: 20 * time.Second, lostReadyAgo: time.Minute}
	r := startupReconciler(t, startupPod(lost))
	if obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.Pending != nil || obs.SampleCount != 0 {
		t.Fatalf("a readiness loss: %+v", obs)
	}
	recovered := startupPod(podSpec{name: "web-a", hash: "h2", createdAgo: 20 * time.Minute, readyAfter: 20 * time.Minute}) // Ready again now
	r2 := startupReconciler(t, recovered)
	r2.memories = r.memories
	obs := r2.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
	if d, method, _ := startupBudget(obs, cfg); obs.SampleCount != 0 || obs.Pending != nil || d != 120 || method != "configured" {
		t.Fatalf("a recovery must not be sampled as a 1200 s start: %+v budget %d %s", obs, d, method)
	}
	// Repro 2: the operator starts after the recovery. 20 pods first became Ready after 20 s, lost readiness and
	// recovered a minute ago: their status holds only that last transition, and no container restarted.
	var pods []*corev1.Pod
	for i := 0; i < 20; i++ {
		p := startupPod(podSpec{name: fmt.Sprintf("web-%d", i), hash: "h2", createdAgo: 20 * time.Minute, readyAfter: 20 * time.Second})
		for j := range p.Status.Conditions {
			p.Status.Conditions[j].LastTransitionTime = metav1.NewTime(startupNow.Add(-time.Minute))
		}
		pods = append(pods, p)
	}
	fresh := startupReconciler(t, pods...)
	for i := 0; i < 2; i++ { // also on the following reconciles: still the same already-Ready pods
		obs = fresh.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow.Add(time.Duration(i)*time.Minute))
		if d, method, _ := startupBudget(obs, cfg); obs.SampleCount != 0 || obs.P90 != nil || d != 120 || method != "configured" {
			t.Fatalf("already-Ready pods give no sample (the reviewer measured P90 1140 s): %+v budget %d %s", obs, d, method)
		}
	}
	// The same holds for pods that really started 20 s after creation and were never seen starting: no evidence, no
	// sample, the configured budget.
	var unseen []*corev1.Pod
	for i := 0; i < 20; i++ {
		unseen = append(unseen, startupPod(podSpec{name: fmt.Sprintf("new-%d", i), hash: "h2", createdAgo: time.Minute, readyAfter: 20 * time.Second}))
	}
	if obs := startupReconciler(t, unseen...).observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.SampleCount != 0 {
		t.Fatalf("a pod first seen Ready is not a watched start: %+v", obs)
	}
	// A pod whose history was uncertain while it was not Ready is no watched start either when it turns Ready.
	bare := startupReconciler(t, startupPod(podSpec{name: "web-x", hash: "h2", createdAgo: 400 * time.Second, bareNotReady: true}))
	if obs := bare.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow.Add(-time.Minute)); obs.PendingEvidence != "uncertain" {
		t.Fatalf("precondition: %+v", obs)
	}
	later := startupReconciler(t, startupPod(podSpec{name: "web-x", hash: "h2", createdAgo: 400 * time.Second, readyAfter: 390 * time.Second}))
	later.memories = bare.memories
	if obs := later.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.SampleCount != 0 {
		t.Fatalf("an uncertain pod turning Ready is not sampled: %+v", obs)
	}
	// What it did watch is sampled once, at the pod's Ready transition, and stays when the pod flaps afterwards.
	slow := podSpec{name: "web-s", hash: "h2", createdAgo: 10 * time.Minute, readyAfter: 300 * time.Second}
	w := watchedStarts(t, "k", startupPod(slow))
	if obs := w.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.SampleCount != 1 ||
		w.of("k").startup.samples["uid-web-s"].seconds != 300 {
		t.Fatalf("a watched start: %+v %+v", obs, w.of("k").startup.samples)
	}
	slow.lostReadyAgo = 2 * time.Minute
	flap := startupReconciler(t, startupPod(slow))
	flap.memories = w.memories
	flap.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
	again := startupReconciler(t, startupPod(podSpec{name: "web-s", hash: "h2", createdAgo: 10 * time.Minute, readyAfter: 590 * time.Second}))
	again.memories = w.memories
	if obs := again.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.SampleCount != 1 ||
		again.of("k").startup.samples["uid-web-s"].seconds != 300 {
		t.Fatalf("the sample of a watched start must survive a later flap unchanged: %+v", again.of("k").startup.samples)
	}
}

// Pods that are Ready within seconds are never seen starting. One that was not there at the last look has started since, so its start
// counts too: at most as much too long as the time between the looks.
func TestStartupCountsAPodThatIsReadyBeforeItIsSeen(t *testing.T) {
	ctx, dep := context.Background(), startupDeployment()
	look := func(from *PredictiveAutoscalerReconciler, at time.Duration, pods ...*corev1.Pod) *PredictiveAutoscalerReconciler {
		r := startupReconciler(t, pods...)
		if from != nil {
			r.memories = from.memories
		}
		if obs := r.observeStartup(ctx, "k", dep, nil, startupNow.Add(at)); !obs.Observable {
			t.Fatalf("precondition: %+v", obs)
		}
		return r
	}
	seconds := func(r *PredictiveAutoscalerReconciler) (out []int64) {
		for _, s := range r.of("k").startup.samples {
			out = append(out, s.seconds)
		}
		slices.Sort(out)
		return out
	}
	there := startupPod(podSpec{name: "there", hash: "h2", createdAgo: time.Hour, readyAfter: 59 * time.Minute}) // it recovered a minute ago
	quick := startupPod(podSpec{name: "quick", hash: "h2", createdAgo: 40 * time.Second, readyAfter: 2 * time.Second})
	restarted := startupPod(podSpec{name: "restarted", hash: "h2", createdAgo: 40 * time.Second, readyAfter: 30 * time.Second, restarts: 1})
	old := startupPod(podSpec{name: "old", hash: "h1", createdAgo: 40 * time.Second, readyAfter: 5 * time.Second})

	if got := seconds(look(nil, 0, there, quick)); len(got) != 0 {
		t.Fatalf("at the first look nobody knows since when they are there: %v", got)
	}
	r := look(nil, -time.Minute, there)
	r = look(r, 0, there, quick, restarted, old)
	if got := seconds(r); !slices.Equal(got, []int64{2}) {
		t.Fatalf("a pod that came and was Ready between two looks: %v, want its 2 seconds", got)
	}
	r = look(r, time.Minute, there, quick, restarted, old)
	if got := seconds(r); !slices.Equal(got, []int64{2}) {
		t.Fatalf("it counts once: %v", got)
	}
	// A look that saw no pod at all is a look; one that failed is none.
	r = look(nil, -time.Minute)
	if got := seconds(look(r, 0, quick)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("the first pod of a target: %v", got)
	}
	failed := startupReconciler(t)
	failed.Client = fake.NewClientBuilder().WithScheme(runtime.NewScheme()).Build() // it knows no pods
	if obs := failed.observeStartup(ctx, "k", dep, nil, startupNow.Add(-time.Minute)); obs.Observable {
		t.Fatalf("precondition: %+v", obs)
	}
	if got := seconds(look(failed, 0, quick)); len(got) != 0 {
		t.Fatalf("nobody has looked before: %v", got)
	}
	// A pod that nobody saw at the last look is a new one only when it was created since. Somebody may have changed its labels for a while.
	ago := func(created, tookTo time.Duration) *corev1.Pod {
		return startupPod(podSpec{name: "back", hash: "h2", createdAgo: created, readyAfter: tookTo})
	}
	for _, tc := range []struct {
		what              string
		first, last, back *corev1.Pod // at three looks, a minute apart; nil: it is not listed
		want              []int64
	}{
		{"it was Ready for long, and recovered while nobody saw it", ago(time.Hour, 50*time.Minute), nil, ago(time.Hour, 59*time.Minute+30*time.Second), nil},
		{"it was not there at the first look either", nil, nil, ago(time.Hour, 59*time.Minute+30*time.Second), nil},
		{"its last transition was soon after its creation, long ago", nil, nil, ago(time.Hour, 5*time.Second), nil},
		{"it is young, and recovered since the last look", nil, nil, ago(100*time.Second, 95*time.Second), nil},
		{"it was there, and nobody can say whether it had been Ready", nil,
			startupPod(podSpec{name: "back", hash: "h2", createdAgo: 70 * time.Second, bareNotReady: true}), ago(70*time.Second, 50*time.Second), nil},
		{"a new one that needed almost all of the time", nil, nil, ago(59*time.Second, 59*time.Second), []int64{59}},
		{"a new one, and the reads of this look took some seconds", nil, nil, ago(60*time.Second, 64*time.Second), []int64{64}},
		{"a new one, and the API server's clock is behind", nil, nil, ago(110*time.Second, 3*time.Second), []int64{3}},
	} {
		var r *PredictiveAutoscalerReconciler
		for i, p := range []*corev1.Pod{tc.first, tc.last, tc.back} {
			at := time.Duration(i-2) * time.Minute
			if p == nil {
				r = look(r, at)
			} else {
				r = look(r, at, p)
			}
		}
		if got := seconds(r); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.what, got, tc.want)
		}
	}
	// While a release may go either way nobody watches: what was there at its end had perhaps started long before.
	r = look(nil, -2*time.Minute, there)
	rolling := deploymentWorkload(dep)
	rolling.Releasing = true
	if obs := r.observePods(ctx, "k", rolling, nil, startupNow.Add(-time.Minute)); !obs.Releasing {
		t.Fatalf("precondition: %+v", obs)
	}
	if got := seconds(look(r, 0, there, quick)); len(got) != 0 {
		t.Fatalf("at the first look after a release: %v", got)
	}
	// The pods of another ReplicaSet were not looked at: when the Deployment goes back to that template, they may have been there for long.
	before := startupDeployment()
	before.Spec.Template.Spec.Containers[0].Image, before.Annotations[revisionAnnotation] = "nginx:0", "3"
	undone := startupReconcilerWith(t, []client.Object{startupReplicaSet("h2", "2", dep.Spec.Template, dep.UID),
		startupReplicaSet("h1", "3", before.Spec.Template, dep.UID)}, startupPod(podSpec{name: "kept", hash: "h1", createdAgo: time.Hour, readyAfter: 59 * time.Minute}))
	undone.memories = look(nil, -time.Minute, there).memories
	if obs := undone.observeStartup(ctx, "k", before, nil, startupNow); !obs.Observable || obs.SampleCount != 0 {
		t.Fatalf("at the first look after going back to an earlier template: %+v", obs)
	}
}

func TestStartupSurfacesBlockedScaleOuts(t *testing.T) {
	r := startupReconciler(t, startupPod(podSpec{name: "stuck", hash: "h2", createdAgo: time.Minute, unschedulable: true}))
	if obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.Blocked != "Unschedulable" ||
		!strings.Contains(obs.BlockedMsg, "insufficient cpu") {
		t.Fatalf("unschedulable: %+v", obs)
	}
	dep := startupDeployment()
	dep.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue,
		Reason: "FailedCreate", Message: `pods "web-x" is forbidden: exceeded quota: compute, requested: cpu=1`}}
	if obs := startupReconciler(t).observeStartup(context.Background(), "k", dep, nil, startupNow); obs.Blocked != "QuotaExceeded" {
		t.Fatalf("quota: %+v", obs)
	}
	dep.Status.Conditions[0].Message = "some other failure"
	if obs := startupReconciler(t).observeStartup(context.Background(), "k", dep, nil, startupNow); obs.Blocked != "FailedCreate" {
		t.Fatalf("failed create: %+v", obs)
	}
}

// Another operator process goes on from the published starts, and the measure is the newest forty of them: the budget is the one that it would
// have been without the restart, now and after the next start, however many were watched before. What belongs to another ReplicaSet or
// is older than seven days is not taken over.
func TestStartupARestartChangesNoBudget(t *testing.T) {
	ctx, dep := context.Background(), startupDeployment()
	next := startupPod(podSpec{name: "next", hash: "h2", createdAgo: time.Minute, readyAfter: 58 * time.Second})
	for _, n := range []int{0, 1, 19, 20, 39, 40, 41, 55} {
		var pods []*corev1.Pod
		for i := range n { // the later they were created, the longer they took
			pods = append(pods, startupPod(podSpec{name: fmt.Sprintf("p%02d", i), hash: "h2", createdAgo: 2*time.Hour - time.Duration(i)*time.Minute, readyAfter: time.Duration(i+1) * time.Second}))
		}
		one := watchedStarts(t, "k", pods...)
		before := one.observeStartup(ctx, "k", dep, nil, startupNow)
		if count := min(n, 40); before.SampleCount != count || (before.P90 != nil) != (n >= 20) || n == 55 && *before.P90 != 51 {
			t.Fatalf("%d watched starts: %+v", n, before)
		}
		published := asStored(t, before)
		other := startupReconciler(t, pods...) // it sees every pod Ready, and no start of it
		after := other.observeStartup(ctx, "k", dep, published, startupNow)
		if !apiequality.Semantic.DeepEqual(after, before) {
			t.Errorf("%d watched starts, after a restart: %+v, before it %+v", n, after, before)
		}
		for _, r := range []*PredictiveAutoscalerReconciler{one, other} { // both see the next start
			r.of("k").startup.starting[next.UID] = struct{}{}
			if err := r.Client.Create(ctx, next.DeepCopy()); err != nil {
				t.Fatal(err)
			}
		}
		a, b := one.observeStartup(ctx, "k", dep, published, startupNow), other.observeStartup(ctx, "k", dep, published, startupNow)
		if a.SampleCount != min(n+1, 40) || !apiequality.Semantic.DeepEqual(a, b) {
			t.Errorf("%d watched starts and one more: %+v, after a restart %+v", n, a, b)
		}
		if !slices.IsSortedFunc(a.Starts, func(x, y autoscalerv1alpha1.PodStart) int { return x.CreatedAt.Compare(y.CreatedAt.Time) }) {
			t.Errorf("%d watched starts and one more are not listed oldest first: %+v", n, a.Starts)
		}
		// While nobody can say which ReplicaSet is the current one, they do not count, and a process that begins then does not lose them.
		unsure, again := dep.DeepCopy(), startupReconciler(t)
		unsure.Annotations[revisionAnnotation] = "9"
		status := &autoscalerv1alpha1.PredictionStatus{Startup: a.status(0, "", false)}
		if of := again.observeStartup(ctx, "k", unsure, status, startupNow); of.Observable || of.SampleCount != 0 || of.ReplicaSet != a.ReplicaSet ||
			!apiequality.Semantic.DeepEqual(of.Starts, a.Starts) {
			t.Errorf("%d watched starts and one more, no certain ReplicaSet: %+v", n, of)
		}
		if of := again.observeStartup(ctx, "k", dep, status, startupNow); of.SampleCount != a.SampleCount || !apiequality.Semantic.DeepEqual(of.P90, a.P90) {
			t.Errorf("%d watched starts and one more, the ReplicaSet is certain again: %+v", n, of)
		}
		if late := startupReconciler(t).observeStartup(ctx, "k", dep, published, startupNow.Add(7*24*time.Hour)); late.SampleCount != 0 || late.P90 != nil {
			t.Errorf("%d watched starts, a week later: %+v", n, late)
		}
		published.Startup.ReplicaSetUID = "another"
		if of := startupReconciler(t).observeStartup(ctx, "k", dep, published, startupNow); of.SampleCount != 0 || len(of.Starts) != 0 || of.ReplicaSet != "rs-h2" {
			t.Errorf("%d watched starts of another ReplicaSet: %+v", n, of)
		}
	}
}

// asStored is what another operator process reads in the status after this observation.
func asStored(t *testing.T, obs startupObservation) *autoscalerv1alpha1.PredictionStatus {
	t.Helper()
	raw, err := json.Marshal(autoscalerv1alpha1.PredictionStatus{Startup: obs.status(0, "", false)})
	if err != nil {
		t.Fatal(err)
	}
	published := &autoscalerv1alpha1.PredictionStatus{}
	if err := json.Unmarshal(raw, published); err != nil {
		t.Fatal(err)
	}
	return published
}

// What the operator has seen of a pod counts for the lost pods and for the starts alike, also when another ReplicaSet was current in between, or a release in
// which nothing is measured. Without that one look found this pod lost and starting, and its recovery after half an hour was a start of 1800 seconds.
func TestStartupAPodThatWasReadyIsNoStartAfterARollbackOrARelease(t *testing.T) {
	ctx := context.Background()
	old, next, back := startupDeployment(), startupDeployment(), startupDeployment()
	next.Spec.Template.Spec.Containers[0].Image, next.Annotations[revisionAnnotation], back.Annotations[revisionAnnotation] = "nginx:3", "3", "4"
	ready := podSpec{name: "x", hash: "h2", readyAfter: time.Second}
	lost, again := ready, ready
	lost.lostReadyAgo, again.readyAfter = -2*time.Second, 30*time.Minute
	for name, between := range map[string]func(look func(*appsv1.Deployment, string, bool, time.Duration, ...podSpec) startupObservation) *appsv1.Deployment{
		"another ReplicaSet, and back": func(look func(*appsv1.Deployment, string, bool, time.Duration, ...podSpec) startupObservation) *appsv1.Deployment {
			look(old, "2", false, time.Second, ready)
			look(old, "2", false, time.Minute, lost)
			look(next, "2", false, 2*time.Minute, lost)
			return back
		},
		"a release that is given up": func(look func(*appsv1.Deployment, string, bool, time.Duration, ...podSpec) startupObservation) *appsv1.Deployment {
			look(old, "2", true, time.Second, ready)
			look(old, "2", true, time.Minute, lost)
			return old
		},
	} {
		t.Run(name, func(t *testing.T) {
			known := map[string]*memory{}
			look := func(dep *appsv1.Deployment, revision string, releasing bool, after time.Duration, pods ...podSpec) startupObservation {
				r := startupReconcilerWith(t, []client.Object{startupReplicaSet("h2", revision, old.Spec.Template, old.UID),
					startupReplicaSet("h3", "3", next.Spec.Template, old.UID)})
				for _, p := range pods {
					if err := r.Create(ctx, startupPod(p)); err != nil {
						t.Fatal(err)
					}
				}
				r.memories = known
				w := deploymentWorkload(dep)
				w.Releasing = releasing
				return r.observePods(ctx, "k", w, nil, startupNow.Add(after))
			}
			look(old, "2", false, -time.Minute) // before the pod is there
			now := between(look)
			if obs := look(now, now.Annotations[revisionAnnotation], false, 3*time.Minute, lost); obs.Lost != 1 || obs.Pending != nil || len(obs.Starts) != 0 {
				t.Errorf("the pod is lost, and nothing waits for its start: %+v", obs)
			}
			if obs := look(now, now.Annotations[revisionAnnotation], false, 31*time.Minute, again); obs.Lost != 0 || obs.Pending != nil || len(obs.Starts) != 0 {
				t.Errorf("its recovery is no start: %+v", obs)
			}
		})
	}
}

// One pod has one start, whichever process saw it. This pod was Ready after a second and lost that in the next one. From then on its status looks like that
// of a pod that was never Ready (readyFirstReportSlack). The process that saw it Ready knows better, and so does the one after it, because only a pod
// that was Ready has a published start. So the pod is lost, and nothing waits for its start. When it is Ready again, that is no second start: taken for one,
// it made twenty starts of nineteen, and a measure of them took the place of the configured budget.
func TestStartupAPodHasOneStartAlsoAfterARestart(t *testing.T) {
	ctx, dep := context.Background(), startupDeployment()
	with := func(p podSpec) []*corev1.Pod {
		pods := []*corev1.Pod{startupPod(p)}
		for i := range startupMinSamples - 2 {
			pods = append(pods, startupPod(podSpec{name: fmt.Sprintf("p%02d", i), hash: "h2", createdAgo: time.Hour, readyAfter: 30 * time.Second}))
		}
		return pods
	}
	flap := podSpec{name: "flap", hash: "h2", createdAgo: 80 * time.Second, readyAfter: time.Second}
	one := watchedStarts(t, "k", with(flap)...)
	before := one.observeStartup(ctx, "k", dep, nil, startupNow)
	if before.SampleCount != startupMinSamples-1 || before.P90 != nil {
		t.Fatalf("precondition: %+v", before)
	}
	lost, again := flap, flap
	lost.lostReadyAgo, again.readyAfter = 78*time.Second, 80*time.Second
	released := startupDeployment()
	released.Spec.Template.Spec.Containers[0].Image, released.Annotations[revisionAnnotation] = "nginx:3", "3"
	for process, known := range map[string]map[string]*memory{"the same process": one.memories, "another process": {}} {
		look := func(dep *appsv1.Deployment, p podSpec) startupObservation {
			r := startupReconcilerWith(t, []client.Object{startupReplicaSet("h2", "2", startupDeployment().Spec.Template, dep.UID),
				startupReplicaSet("h3", "3", released.Spec.Template, dep.UID)}, with(p)...)
			r.memories = known
			return r.observeStartup(ctx, "k", dep, asStored(t, before), startupNow)
		}
		if obs := look(dep, lost); obs.Pending != nil || obs.Lost != 1 || !apiequality.Semantic.DeepEqual(obs.Starts, before.Starts) {
			t.Errorf("%s, the pod is not Ready: a pending start %v, %d lost, %d starts", process, obs.Pending != nil, obs.Lost, len(obs.Starts))
		}
		if obs := look(dep, again); obs.P90 != nil || !apiequality.Semantic.DeepEqual(obs.Starts, before.Starts) {
			last := obs.Starts[len(obs.Starts)-2:]
			t.Errorf("%s, the pod is Ready again: %d starts of %d pods, measured=%v, the last two took %d and %d s", process, len(obs.Starts),
				startupMinSamples-1, obs.P90 != nil, last[0].Seconds, last[1].Seconds)
		}
		// A rollout forgets the starts. The pods that it has not replaced yet are lost as before.
		if obs := look(released, lost); !obs.Observable || obs.ReplicaSet != "rs-h3" || len(obs.Starts) != 0 || obs.Lost != 1 {
			t.Errorf("%s, after a rollout: %+v", process, obs)
		}
	}
	// A process that begins in the rollout knows that, too.
	r := startupReconcilerWith(t, []client.Object{startupReplicaSet("h2", "2", dep.Spec.Template, dep.UID),
		startupReplicaSet("h3", "3", released.Spec.Template, dep.UID)}, with(lost)...)
	if obs := r.observeStartup(ctx, "k", released, asStored(t, before), startupNow); obs.ReplicaSet != "rs-h3" || len(obs.Starts) != 0 || obs.Lost != 1 {
		t.Errorf("a process that begins in the rollout: %+v", obs)
	}
}

// The pods of one scale-out are often created in the same second. Which of them still belong to the newest forty must not be a matter of chance, or the
// budget would be another one after a restart. Nor may the order of the list, or the status would be written at every look.
func TestStartupWhatIsDroppedIsNoMatterOfChance(t *testing.T) {
	ctx, dep := context.Background(), startupDeployment()
	pod := func(i int, took time.Duration) *corev1.Pod {
		return startupPod(podSpec{name: fmt.Sprintf("p%02d", i), hash: "h2", createdAgo: 100 * time.Second, readyAfter: took})
	}
	starting, ready := pod(20, 0), pod(20, 2*time.Minute)
	pods, want := []*corev1.Pod{starting}, []string(nil)
	for i := range startupMaxSamples + 1 { // four of the others took 90 seconds, and the rest 30
		if i%10 == 5 {
			pods = append(pods, pod(i, 90*time.Second))
		} else if i != 20 {
			pods = append(pods, pod(i, 30*time.Second))
		}
		if i > 0 { // the first one goes: it has the smallest UID
			want = append(want, fmt.Sprintf("uid-p%02d", i))
		}
	}
	one := watchedStarts(t, "k", pods...)
	before := one.observeStartup(ctx, "k", dep, nil, startupNow)
	if before.SampleCount != startupMaxSamples || *before.P90 != 30 {
		t.Fatalf("precondition: %+v", before)
	}
	next := func(known map[string]*memory) startupObservation { // the last pod is Ready, and nothing happens in the minute after that
		var looks [2]startupObservation
		for i := range looks {
			r := startupReconciler(t, ready)
			r.memories = known
			looks[i] = r.observeStartup(ctx, "k", dep, nil, startupNow.Add(time.Duration(i+1)*time.Minute))
		}
		if !apiequality.Semantic.DeepEqual(looks[0].Starts, looks[1].Starts) {
			t.Fatalf("nothing has happened, and the list is another one:\n%+v\n%+v", looks[0].Starts, looks[1].Starts)
		}
		return looks[1]
	}
	never, listed := next(one.memories), []string(nil)
	for _, s := range never.Starts {
		listed = append(listed, string(s.UID))
	}
	if !slices.Equal(listed, want) {
		t.Errorf("without a restart the list is\n%q\nwant\n%q", listed, want)
	}
	differ, measured := 0, map[int64]int{}
	for range 100 {
		other := startupReconciler(t, starting)
		other.observeStartup(ctx, "k", dep, asStored(t, before), startupNow)
		obs := next(other.memories)
		if measured[*obs.P90]++; !apiequality.Semantic.DeepEqual(obs.Starts, never.Starts) {
			differ++
		}
	}
	if differ > 0 || measured[90] != 100 {
		t.Errorf("the same forty starts and the same one more, each time after a restart: %d of 100 lists are not the one without a restart, and the "+
			"90th percentile is %v (seconds:times), want 90 s", differ, measured)
	}
}

// Nobody can say of which pod a start without a UID is, as a version from before the UIDs wrote it. It might count twice, so it is left out, and the
// configured budget applies until enough starts are known.
func TestStartupAStartWithoutAUIDIsLeftOut(t *testing.T) {
	published, want := &autoscalerv1alpha1.StartupStatus{ReplicaSetUID: "rs-h2"}, []autoscalerv1alpha1.PodStart(nil)
	for i := range startupMaxSamples {
		start := autoscalerv1alpha1.PodStart{CreatedAt: metav1.NewTime(startupNow.Add(time.Duration(i-60) * time.Minute)), Seconds: int32(i)}
		if i%4 == 0 {
			start.UID = types.UID(fmt.Sprintf("uid-%02d", i))
			want = append(want, start)
		}
		published.Starts = append(published.Starts, start)
	}
	obs := startupReconciler(t).observeStartup(context.Background(), "k", startupDeployment(), &autoscalerv1alpha1.PredictionStatus{Startup: published}, startupNow)
	if obs.SampleCount != startupMaxSamples/4 || obs.P90 != nil || !apiequality.Semantic.DeepEqual(obs.Starts, want) {
		t.Fatalf("%+v, want the starts %+v", obs, want)
	}
}

// While nothing happens the status is not written, however many starts of the same second it lists, and another process does not write it again either.
func TestTheSameStartsAreWrittenOnce(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeRecommend, "3000")
	serveCurrentReplicaSet(t, f)
	f.stub.set("status:503", 0) // with a forecast there would be another time in the status at each decision
	f.reconcile(t)
	for i := range startupMaxSamples + 5 {
		f.r.of(f.req.String()).startup.samples[types.UID(fmt.Sprintf("pod-%02d", i))] = startupSample{created: f.now, seconds: int64(20 + i%3)}
	}
	f.at(310)
	f.reconcile(t)
	first, writes := f.pa(t).Status.Prediction.Startup, 0
	if first.SampleCount != startupMaxSamples || len(first.Starts) != startupMaxSamples {
		t.Fatalf("precondition: %+v", first)
	}
	wrapClient(f.r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
		writes++
		return c.SubResource(sub).Update(ctx, obj, opts...)
	}})
	for i := range 20 {
		if f.at(610 + 300*i); i == 10 {
			f.restart()
		}
		f.reconcile(t)
	}
	if now := f.pa(t).Status.Prediction.Startup; writes != 0 || !apiequality.Semantic.DeepEqual(now, first) {
		t.Errorf("nothing has happened for 20 decisions, and the status was written %d times:\n%+v\nwas\n%+v", writes, now, first)
	}
}

func TestStartupTemplateChangeDiscardsTheSamples(t *testing.T) {
	var pods []*corev1.Pod
	for i := 0; i < 20; i++ {
		pods = append(pods, startupPod(podSpec{name: fmt.Sprintf("p%02d", i), hash: "h2", createdAgo: time.Hour, readyAfter: 30 * time.Second}))
	}
	r := watchedStarts(t, "k", pods...)
	dep := startupDeployment()
	if obs := r.observeStartup(context.Background(), "k", dep, nil, startupNow); obs.P90 == nil {
		t.Fatal("precondition: measured")
	}
	// A rollout: the Deployment's new template, revision and ReplicaSet (per-replica startup may have changed).
	dep.Spec.Template.Spec.Containers[0].Image = "nginx:3"
	dep.Annotations[revisionAnnotation] = "3"
	if err := r.Client.Create(context.Background(), startupReplicaSet("h3", "3", dep.Spec.Template, dep.UID)); err != nil {
		t.Fatal(err)
	}
	obs := r.observeStartup(context.Background(), "k", dep, nil, startupNow.Add(time.Minute))
	if !obs.Observable || obs.SampleCount != 0 || obs.P90 != nil {
		t.Fatalf("a new ReplicaSet must discard the samples: %+v", obs)
	}
}

// Lost counts the target's pods that were Ready and are not now, whatever their age and the ReplicaSet they belong to: an
// outage in the middle of a rollout takes the old pods too. Pods that never served, and those on their way out, do not count.
func TestStartupCountsThePodsThatLostReadiness(t *testing.T) {
	lost := podSpec{hash: "h2", createdAgo: time.Hour, readyAfter: 20 * time.Second, lostReadyAgo: 10 * time.Minute}
	for name, tc := range map[string]struct {
		edit func(*podSpec)
		want int32
	}{
		"an hour old":                     {func(*podSpec) {}, 1},
		"eight days old":                  {func(p *podSpec) { p.createdAgo = 8 * 24 * time.Hour }, 1},
		"a month old":                     {func(p *podSpec) { p.createdAgo = 30 * 24 * time.Hour }, 1},
		"crash-looping after it served":   {func(p *podSpec) { p.restarts = 7 }, 1},
		"of the ReplicaSet before":        {func(p *podSpec) { p.hash = "h1" }, 1},
		"Ready":                           {func(p *podSpec) { p.lostReadyAgo = 0 }, 0},
		"never Ready":                     {func(p *podSpec) { p.readyAfter, p.lostReadyAgo = 0, 0 }, 0},
		"never Ready in a month":          {func(p *podSpec) { p.createdAgo, p.readyAfter, p.lostReadyAgo = 30*24*time.Hour, 0, 0 }, 0},
		"without proof that it served":    {func(p *podSpec) { p.readyAfter, p.lostReadyAgo, p.bareNotReady = 0, 0, true }, 0},
		"terminating":                     {func(p *podSpec) { p.terminating = true }, 0},
		"evicted":                         {func(p *podSpec) { p.phase = corev1.PodFailed }, 0},
		"of another owner":                {func(p *podSpec) { p.hash = "" }, 0},
		"of a ReplicaSet it does not own": {func(p *podSpec) { p.hash = "h7" }, 0},
	} {
		pod := lost
		pod.name = "web-a"
		tc.edit(&pod)
		obs := startupReconciler(t, startupPod(pod)).observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
		if !obs.Observable || obs.Lost != tc.want {
			t.Errorf("%s: %+v, want %d", name, obs, tc.want)
		}
	}
	// A pod this process saw Ready needs no proof from its status.
	served := startupReconciler(t, startupPod(podSpec{name: "web-a", hash: "h2", createdAgo: time.Hour, readyAfter: 20 * time.Second}))
	served.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow.Add(-time.Minute))
	now := startupReconciler(t, startupPod(podSpec{name: "web-a", hash: "h2", createdAgo: time.Hour, bareNotReady: true}))
	now.memories = served.memories
	if obs := now.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow); obs.Lost != 1 {
		t.Errorf("seen Ready a minute ago: %+v, want 1", obs)
	}
}

func TestStartupUnreadablePodsAreReportedNotGuessed(t *testing.T) {
	r := startupReconciler(t)
	r.APIReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return fmt.Errorf("pods is forbidden")
		},
	})
	obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
	if obs.Observable || !strings.Contains(obs.ReadError, "forbidden") || obs.SampleCount != 0 || obs.Lost != 0 {
		t.Fatalf("observation: %+v", obs)
	}
}

// Pods that share the selector but are not the current ReplicaSet's (another owner, the old ReplicaSet) are neither
// samples nor blockers, and they cannot hide the target's own unschedulable pod (Codex #26 repro: 20 newer foreign pods
// gave p90 = 1 s).
func TestStartupCountsOnlyTheCurrentReplicaSetsPods(t *testing.T) {
	var pods []*corev1.Pod
	for i := 0; i < 20; i++ {
		pods = append(pods, startupPod(podSpec{name: fmt.Sprintf("foreign%02d", i), hash: "", createdAgo: time.Minute, readyAfter: time.Second}))
		pods = append(pods, startupPod(podSpec{name: fmt.Sprintf("old%02d", i), hash: "h1", createdAgo: time.Minute, readyAfter: time.Second}))
	}
	pods = append(pods, startupPod(podSpec{name: "foreign-stuck", hash: "", createdAgo: time.Hour, unschedulable: true}),
		startupPod(podSpec{name: "target-stuck", hash: "h2", createdAgo: 2 * time.Hour, unschedulable: true}))
	r := startupReconciler(t, pods...)
	obs := r.observeStartup(context.Background(), "k", startupDeployment(), nil, startupNow)
	if !obs.Observable || obs.SampleCount != 0 || obs.P90 != nil || obs.Blocked != "Unschedulable" ||
		!strings.Contains(obs.BlockedMsg, "target-stuck") || obs.Pending == nil || *obs.Pending != 7200 {
		t.Fatalf("observation: %+v", obs)
	}
}

// The current ReplicaSet must be certain: owned by the Deployment, at its revision, with its template, exactly one.
func TestStartupWithoutACertainReplicaSetAttributesNothing(t *testing.T) {
	dep := startupDeployment()
	other := dep.Spec.Template.DeepCopy()
	other.Spec.Containers[0].Image = "nginx:9"
	pods := []*corev1.Pod{startupPod(podSpec{name: "stuck", hash: "h2", createdAgo: time.Hour, unschedulable: true})}
	for i := 0; i < 20; i++ {
		pods = append(pods, startupPod(podSpec{name: fmt.Sprintf("p%02d", i), hash: "h2", createdAgo: time.Hour, readyAfter: time.Second}))
	}
	for name, sets := range map[string][]client.Object{
		"none":           nil,
		"foreign owner":  {startupReplicaSet("h2", "2", dep.Spec.Template, "someone-else")},
		"other revision": {startupReplicaSet("h2", "1", dep.Spec.Template, dep.UID)},
		"other template": {startupReplicaSet("h2", "2", *other, dep.UID)},
		"two at the revision": {startupReplicaSet("h2", "2", dep.Spec.Template, dep.UID),
			startupReplicaSet("h9", "2", dep.Spec.Template, dep.UID)},
	} {
		r := startupReconcilerWith(t, sets, pods...)
		obs := r.observeStartup(context.Background(), "k", dep, nil, startupNow)
		if obs.Observable || !obs.Unresolved || obs.SampleCount != 0 || obs.P90 != nil || obs.Pending != nil || obs.Blocked != "" {
			t.Errorf("%s: %+v", name, obs)
		}
		fb := int64(300)
		if d, method, ok := startupBudget(obs, startupConfig{Fallback: &fb}); !ok || method != "configured" || d != 300 {
			t.Errorf("%s: the configured budget must apply: %d %s", name, d, method)
		}
	}
}

// Between a change of the template and its ReplicaSet no start can be attributed, but the pods that lost readiness are as
// lost as before: they count by their owner, and what this process saw of them is not forgotten with a rollout.
func TestLostReadinessNeedsNoCurrentReplicaSet(t *testing.T) {
	dep := startupDeployment()
	h1, h2 := startupReplicaSet("h1", "1", dep.Spec.Template, dep.UID), startupReplicaSet("h2", "2", dep.Spec.Template, dep.UID)
	changed := startupDeployment()
	changed.Spec.Template.Spec.Containers[0].Image = "nginx:2"
	h3 := startupReplicaSet("h3", "3", changed.Spec.Template, dep.UID)
	served := podSpec{name: "web-a", hash: "h2", createdAgo: time.Hour, readyAfter: 20 * time.Second}
	lost, silent := served, served
	lost.lostReadyAgo = 5 * time.Minute
	silent.readyAfter, silent.bareNotReady = 0, true // its status does not prove that it served
	stranger := lost
	stranger.name, stranger.hash = "impostor", ""
	for name, tc := range map[string]struct {
		dep  *appsv1.Deployment
		sets []client.Object
		pod  podSpec
		want int32
	}{
		"no ReplicaSet for the new template yet": {changed, []client.Object{h1, h2}, lost, 1},
		"two that fit":                           {dep, []client.Object{h2, startupReplicaSet("h9", "2", dep.Spec.Template, dep.UID)}, lost, 1},
		"somebody else's pod":                    {changed, []client.Object{h1, h2}, stranger, 0},
		"no ReplicaSet at all":                   {dep, nil, lost, 0},
		"without proof":                          {changed, []client.Object{h1, h2}, silent, 0},
	} {
		obs := startupReconcilerWith(t, tc.sets, startupPod(tc.pod)).observeStartup(context.Background(), "k", tc.dep, nil, startupNow)
		if !obs.Unresolved || obs.Observable || obs.Lost != tc.want {
			t.Errorf("%s: %+v, want %d lost", name, obs, tc.want)
		}
	}
	// Seen Ready, then lost, while the Deployment rolls to a new ReplicaSet.
	r := startupReconcilerWith(t, []client.Object{h2}, startupPod(served))
	r.observeStartup(context.Background(), "k", dep, nil, startupNow.Add(-2*time.Minute))
	for i, sets := range [][]client.Object{{h2}, {h2, h3}, {h2, h3}} {
		next := startupReconcilerWith(t, sets, startupPod(silent))
		next.memories = r.memories
		dep := changed.DeepCopy()
		if i > 0 {
			dep.Annotations[revisionAnnotation] = "3"
		}
		if obs := next.observeStartup(context.Background(), "k", dep, nil, startupNow.Add(time.Duration(i)*time.Minute)); obs.Lost != 1 {
			t.Errorf("step %d of the rollout: %+v, want 1 lost", i, obs)
		}
	}
	// The pods cannot be read for a moment: the outage that was seen goes on, but not for ever.
	r.APIReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return fmt.Errorf("timed out")
		}})
	seen := startupNow.Add(2 * time.Minute) // the last look above
	for after, want := range map[time.Duration]int32{time.Minute: 1, lostReadinessMemory: 1, lostReadinessMemory + time.Second: 0} {
		if obs := r.observeStartup(context.Background(), "k", dep, nil, seen.Add(after)); obs.Lost != want || obs.ReadError == "" {
			t.Errorf("%s after the last look: %+v, want %d lost", after, obs, want)
		}
	}
}

// ScaleOutBlocked through Reconcile: a Warning when a scale-out cannot complete, a Normal event when it clears.
func TestScaleOutBlockedConditionAndEvents(t *testing.T) {
	r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	// The pods below are created relative to the fixed startupNow; the reconcile must judge them at that time too.
	// On the wall clock they would leave the 7-day startup window a week after startupNow and the test would fail
	// from then on (it did on 2026-11-13).
	r.Clock = func() time.Time { return startupNow }
	var dep appsv1.Deployment
	if err := r.Get(context.Background(), req.NamespacedName, &dep); err != nil {
		t.Fatal(err)
	}
	dep.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}
	if err := r.Update(context.Background(), &dep); err != nil {
		t.Fatal(err)
	}
	rs := startupReplicaSet("h2", "", dep.Spec.Template, dep.UID) // the harness Deployment records no revision
	rs.Namespace, rs.Spec.Template = req.Namespace, *dep.Spec.Template.DeepCopy()
	rs.Spec.Template.Labels = map[string]string{podTemplateHashLabel: "h2"}
	stuck := []corev1.Pod{*startupPod(podSpec{name: "stuck", hash: "h2", createdAgo: time.Minute, unschedulable: true})}
	stuck[0].Namespace = req.Namespace
	var serve []corev1.Pod
	wrapClient(r, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		switch l := list.(type) {
		case *corev1.PodList:
			l.Items = serve
			return nil
		case *appsv1.ReplicaSetList:
			l.Items = []appsv1.ReplicaSet{*rs}
			return nil
		}
		return c.List(ctx, list, opts...)
	}})
	serve = stuck
	runRPMReconcile(t, r, req, path)
	if c := condition(t, r, req.NamespacedName, "ScaleOutBlocked"); c.Status != "True" || c.Reason != "Unschedulable" {
		t.Fatalf("ScaleOutBlocked: %+v", c)
	}
	if ev := strings.Join(drain(rec), "\n"); !strings.Contains(ev, "Warning ScaleOutBlocked Unschedulable") {
		t.Fatalf("no warning: %s", ev)
	}
	serve = nil
	runRPMReconcile(t, r, req, path)
	if c := condition(t, r, req.NamespacedName, "ScaleOutBlocked"); c.Status != "False" || c.Reason != "None" {
		t.Fatalf("ScaleOutBlocked after: %+v", c)
	}
	if ev := strings.Join(drain(rec), "\n"); !strings.Contains(ev, "Normal ScaleOutUnblocked") {
		t.Fatalf("no recovery event: %s", ev)
	}
}

// The query is invalid while a pod starts, and the reconcile ends before a decision. The start is measured all the same, as long as it
// was. When the pod is not Ready for a moment later, it is no start of half an hour.
func TestAStartIsMeasuredWithAnInvalidQuery(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	serve := serveReplicaSetPods(t, f)
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Metrics.Requests.Source = ownQuery("{{ .Nme }}")
	})
	serve(podSpec{name: "new", hash: "h"})
	f.minute(t, 0)
	serve(podSpec{name: "new", hash: "h", readyAfter: 20 * time.Second})
	f.minute(t, 1)
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Metrics.Requests.Source = nil })
	serve(podSpec{name: "new", hash: "h", readyAfter: 30 * time.Minute})
	f.minute(t, 31)
	samples := f.r.of(f.req.NamespacedName.String()).startup.samples
	if s, ok := samples["uid-new"]; len(samples) != 1 || !ok || s.seconds != 20 || f.cond(t, "Ready").Status != "True" {
		t.Fatalf("%+v", samples)
	}
}
