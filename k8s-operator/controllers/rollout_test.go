package controllers

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// An Argo Rollout as the target. testdata/rollouts.yaml has recorded ones, which early versions of the controller wrote; rolloutObj makes one as v1.9.1
// does. What needs the API server is in rollout_envtest_test.go.

func recordedRollouts(t *testing.T) (map[string]*unstructured.Unstructured, map[string]*appsv1.ReplicaSet) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "rollouts.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	rollouts, sets := map[string]*unstructured.Unstructured{}, map[string]*appsv1.ReplicaSet{}
	for docs := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw))); ; {
		doc, err := docs.Read()
		if errors.Is(err, io.EOF) {
			return rollouts, sets
		}
		u, rs := &unstructured.Unstructured{}, &appsv1.ReplicaSet{}
		if err == nil {
			doc, err = utilyaml.ToJSON(doc)
		}
		if err == nil {
			err = u.UnmarshalJSON(doc)
		}
		if err == nil && u.GetKind() == "ReplicaSet" {
			err = runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, rs)
			sets[rs.Name] = rs
		} else if err == nil {
			rollouts[u.GetName()] = u
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// with is the Rollout with another value in one field (nil: without the field).
func with(ro *unstructured.Unstructured, value interface{}, path ...string) *unstructured.Unstructured {
	out := ro.DeepCopy()
	if value == nil {
		unstructured.RemoveNestedField(out.Object, path...)
	} else if err := unstructured.SetNestedField(out.Object, value, path...); err != nil {
		panic(err)
	}
	return out
}

// withCondition is the Rollout with one more condition, before the others.
func withCondition(ro *unstructured.Unstructured, typ, status, reason, message string) *unstructured.Unstructured {
	old, _, _ := unstructured.NestedSlice(ro.Object, "status", "conditions")
	return with(ro, append([]interface{}{map[string]interface{}{"type": typ, "status": status, "reason": reason, "message": message,
		"lastTransitionTime": "2026-12-27T00:00:00Z", "lastUpdateTime": "2026-12-27T00:00:00Z"}}, old...), "status", "conditions")
}

func pausedFor(reason string) []interface{} {
	return []interface{}{map[string]interface{}{"reason": reason, "startTime": "2026-12-27T00:00:00Z"}}
}

func TestRecordedRolloutsAsWorkloads(t *testing.T) {
	recorded, _ := recordedRollouts(t)
	blueGreen, canary, ref := recorded["bluegreen-demo"], recorded["canary-demo"], recorded["canary-demo-workloadRef-deploy"]
	aborted, inconclusive, invalid := recorded["rollout-background-analysis"], recorded["rollout-experiment-analysis"], recorded["rollout-invalid"]
	if len(recorded) != 6 || blueGreen == nil || canary == nil || ref == nil || aborted == nil || inconclusive == nil || invalid == nil {
		t.Fatalf("%d Rollouts are recorded", len(recorded))
	}
	const byHand, halted = "spec.paused is true", "its controller follows no new replica count of a canary before it is resumed, and acts on no abort or rollback before that either"
	const ignored = "its controller ignores the Rollout until this is put right: "
	invalidSpec := ignored + "The Rollout \"rollout-invalid\" is invalid: spec.template.metadata.labels: Invalid value: " +
		"map[string]string{\"app\":\"doesnt-match\"}: `selector` does not match template `labels`"
	const activeOnly, noStatus = "app=bluegreen-demo,rollouts-pod-template-hash=6cbccd9f99", "the Rollout has no status.selector yet: its controller has not reported on it"
	quota := `pods "canary-demo-x" is forbidden: exceeded quota: compute, requested: cpu=1`
	stopped := with(canary, true, "spec", "paused") // five pods of the stable version and one of the new one
	routed := with(stopped, map[string]interface{}{"istio": map[string]interface{}{}}, "spec", "strategy", "canary", "trafficRouting")
	dynamic := with(routed, true, "spec", "strategy", "canary", "dynamicStableScale")
	third := with(with(blueGreen, "5d8b6f9c77", "status", "currentPodHash"), "74b948fccb", "status", "blueGreen", "activeSelector")
	const away = "its controller has not taken note of the present replica count: the controller of Argo Rollouts is probably not running"
	const left = "the active version 74b948fccb is neither the stable one nor the present one, so its controller leaves it at 3 pods of 8 until another version is active"
	for name, c := range map[string]struct {
		ro                            *unstructured.Unstructured
		replicas, ready               int32
		selector                      string
		releasing                     bool
		blocked, message, selectorErr string
	}{
		"blue-green, paused before the promotion": {blueGreen, 3, 6, activeOnly, true, "", "", ""},
		"blue-green, promoted":                    {with(blueGreen, "6cbccd9f99", "status", "currentPodHash"), 3, 6, activeOnly, false, "", "", ""},
		"a canary whose new pod does not start":   {canary, 5, 5, "app=canary-demo", true, "", "", ""},
		"a canary that is through":                {with(canary, "65fb5ffc84", "status", "stableRS"), 5, 5, "app=canary-demo", false, "", "", ""},
		"a workloadRef":                           {ref, 5, 5, "app=canary-demo", true, "", "", ""},
		"a workloadRef and no selector in the spec": {with(with(ref, nil, "spec", "selector"), "877894d5b", "status", "currentPodHash"), 5, 5,
			"app=canary-demo", false, "", "", ""},
		"an aborted release": {aborted, 1, 1, "app=rollout-background-analysis", true, "", "", ""},
		"no replica count":   {with(canary, nil, "spec", "replicas"), 1, 5, "app=canary-demo", true, "", "", ""},
		"at 0":               {with(canary, int64(0), "spec", "replicas"), 0, 5, "app=canary-demo", true, "", "", ""},

		// Its controller follows a new count at a pause step and in every pause of a blue-green release, but not in a canary that is paused by hand or
		// by an analysis without a result.
		"halted by an analysis, nothing more asked for": {inconclusive, 4, 4, "app=rollout-experiment-analysis", true, "", "", ""},
		"halted by an analysis": {with(inconclusive, int64(7), "spec", "replicas"), 7, 4, "app=rollout-experiment-analysis", true, "CanaryHalted",
			"an analysis was inconclusive: " + halted, ""},
		"paused by hand":                         {with(stopped, int64(7), "spec", "replicas"), 7, 5, "app=canary-demo", true, "CanaryHalted", byHand + ": " + halted, ""},
		"paused by hand, nothing more asked for": {with(stopped, int64(6), "spec", "replicas"), 6, 5, "app=canary-demo", true, "", "", ""},
		// With a router the stable version alone has the whole count, unless its pods go with its share.
		"routed, paused by hand":                         {with(routed, int64(6), "spec", "replicas"), 6, 5, "app=canary-demo", true, "CanaryHalted", byHand + ": " + halted, ""},
		"routed, paused by hand, nothing more asked for": {routed, 5, 5, "app=canary-demo", true, "", "", ""},
		"routed, through and paused by hand": {with(with(routed, "65fb5ffc84", "status", "stableRS"), int64(6), "status", "updatedReplicas"), 5, 5,
			"app=canary-demo", false, "", "", ""},
		"routed with its share of the pods, paused by hand": {with(dynamic, int64(7), "spec", "replicas"), 7, 5, "app=canary-demo", true, "CanaryHalted",
			byHand + ": " + halted, ""},
		"routed with its share of the pods, nothing more asked for": {with(dynamic, int64(6), "spec", "replicas"), 6, 5, "app=canary-demo", true, "", "", ""},
		"at a pause step": {with(with(canary, pausedFor("CanaryPauseStep"), "status", "pauseConditions"), int64(8), "spec", "replicas"), 8, 5,
			"app=canary-demo", true, "", "", ""},
		"blue-green, paused by hand": {with(with(blueGreen, true, "spec", "paused"), int64(8), "spec", "replicas"), 8, 6, activeOnly, true, "", "", ""},
		// A blue-green release scales the stable version and the present one. While the analysis after a promotion runs, neither of them is active when a third comes.
		"blue-green, a third version, nothing more asked for": {third, 3, 6, activeOnly, true, "", "", ""},
		"blue-green, a third version":                         {with(third, int64(8), "spec", "replicas"), 8, 6, activeOnly, true, "ActiveVersionNotScaled", left, ""},
		"blue-green, a second one, active": {with(with(third, "74b948fccb", "status", "currentPodHash"), int64(8), "spec", "replicas"), 8, 6, activeOnly, true,
			"", "", ""},
		"blue-green, no active version yet": {with(with(blueGreen, nil, "status", "blueGreen"), int64(8), "spec", "replicas"), 8, 6, activeOnly, true, "", "", ""},

		"an invalid spec": {invalid, 1, 0, "", false, "InvalidSpec", invalidSpec, noStatus},
		"an invalid spec over what was reported before it": {withCondition(withCondition(canary, "InvalidSpec", "True", "InvalidSpec", "no strategy"),
			"ReplicaFailure", "True", "FailedCreate", quota), 5, 5, "app=canary-demo", true, "InvalidSpec", ignored + "no strategy", ""},
		"a spec that is valid again": {withCondition(canary, "InvalidSpec", "False", "InvalidSpec", "no strategy"), 5, 5, "app=canary-demo", true, "", "", ""},
		"a quota":                    {withCondition(canary, "ReplicaFailure", "True", "FailedCreate", quota), 5, 5, "app=canary-demo", true, "QuotaExceeded", quota, ""},
		"another failure": {withCondition(canary, "ReplicaFailure", "True", "FailedCreate", "no room"), 5, 5, "app=canary-demo", true, "FailedCreate",
			"no room", ""},
		"a failure that is over": {withCondition(canary, "ReplicaFailure", "False", "FailedCreate", quota), 5, 5, "app=canary-demo", true, "", "", ""},

		"its controller is away, and a count was asked for": {with(with(canary, int64(8), "spec", "replicas"), int64(26), "metadata", "generation"), 8, 5,
			"app=canary-demo", true, "ControllerBehind", away, ""},
		"its controller is away, nothing more asked for": {with(canary, int64(26), "metadata", "generation"), 5, 5, "app=canary-demo", true, "", "", ""},

		"no status yet":         {with(blueGreen, nil, "status"), 3, 0, "", false, "ControllerBehind", away, noStatus},
		"a selector of nothing": {with(blueGreen, "<none>", "status", "selector"), 3, 6, "", true, "", "", `the Rollout's status.selector "<none>" cannot be read: `},
	} {
		w, err := rolloutWorkload(c.ro)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		selector, selectorErr := "", ""
		if w.SelectorErr != nil {
			selectorErr = w.SelectorErr.Error()
		} else {
			selector = w.Selector.String()
		}
		if w.Group != "argoproj.io" || w.Kind != "Rollout" || w.Namespace != "shop" || w.Name != c.ro.GetName() || w.UID != c.ro.GetUID() ||
			w.Generation != c.ro.GetGeneration() || w.Replicas != c.replicas || w.Ready != c.ready || w.Releasing != c.releasing {
			t.Errorf("%s: %+v", name, w)
		}
		if w.Blocked != c.blocked || w.BlockedMsg != c.message {
			t.Errorf("%s: blocked %q %q, want %q %q", name, w.Blocked, w.BlockedMsg, c.blocked, c.message)
		}
		if selector != c.selector || !strings.HasPrefix(selectorErr, c.selectorErr) || (selectorErr == "") != (c.selectorErr == "") {
			t.Errorf("%s: selector %q, %q", name, selector, selectorErr)
		}
	}

	// Which version alone has the traffic is known of a blue-green Rollout, and not of a canary.
	for name, c := range map[string]struct {
		ro      *unstructured.Unstructured
		serving string
		preview bool // it waits
	}{
		"blue-green, paused before the promotion": {blueGreen, "6cbccd9f99", true}, "blue-green, without a release": {with(blueGreen, "6cbccd9f99", "status", "currentPodHash"), "6cbccd9f99", false},
		"blue-green, right after the promotion": {with(blueGreen, "74b948fccb", "status", "blueGreen", "activeSelector"), "74b948fccb", false},
		"blue-green, no active version yet":     {with(blueGreen, nil, "status", "blueGreen"), "", true}, "a canary": {canary, "", false},
	} {
		if w, err := rolloutWorkload(c.ro); err != nil || w.Serving != c.serving || w.Preview != c.preview {
			t.Errorf("%s: %q serves alone (a preview waits: %v), and not %q (%v), %v", name, w.Serving, w.Preview, c.serving, c.preview, err)
		}
	}

	// A Rollout fills every field too: here one with a router that is halted at a third of the requests.
	full := weights(withCondition(routed, "ReplicaFailure", "True", "FailedCreate", quota), "877894d5b", 33, "65fb5ffc84", 67)
	deleted := metav1.NewTime(startupNow)
	full.SetDeletionTimestamp(&deleted)
	full.SetGeneration(full.GetGeneration() + 1) // which its controller has not seen yet
	w, err := rolloutWorkload(full)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := 0, reflect.ValueOf(*w); i < v.NumField(); i++ {
		if name := v.Type().Field(i).Name; v.Field(i).IsZero() != (name == "SelectorErr" || name == "Serving" || name == "Preview") { // the last two only a blue-green release has
			t.Errorf("%s is %v", name, v.Field(i))
		}
	}
	w.objectCopy().SetUID("the client writes into what it is given")
	if w.objectCopy().GetUID() != canary.GetUID() {
		t.Error("the client has the workload's own object")
	}
	if w, err := rolloutWorkload(with(canary, "five", "spec", "replicas")); err == nil {
		t.Errorf("a count that is no number was read as %d", w.Replicas)
	}
}

// The current ReplicaSet carries the hash that the status names. Its pod template is another one than the Rollout's: the API server fills the defaults into
// a ReplicaSet's, and with a workloadRef the Rollout has none.
func TestTheCurrentReplicaSetOfARollout(t *testing.T) {
	recorded, sets := recordedRollouts(t)
	ro, preview, active := recorded["bluegreen-demo"], sets["bluegreen-demo-74b948fccb"], sets["bluegreen-demo-6cbccd9f99"]
	var template corev1.PodTemplateSpec
	raw, _, _ := unstructured.NestedMap(ro.Object, "spec", "template")
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &template); err != nil {
		t.Fatal(err)
	}
	own := preview.Spec.Template.DeepCopy()
	delete(own.Labels, "rollouts-pod-template-hash")
	if apiequality.Semantic.DeepEqual(*own, template) {
		t.Fatal("precondition: the templates are equal, and this says nothing about comparing them")
	}
	bare := preview.DeepCopy()
	bare.Labels = nil
	for name, c := range map[string]struct {
		ro   *unstructured.Unstructured
		rs   *appsv1.ReplicaSet
		want bool
	}{
		"of the new template":        {ro, preview, true},
		"of the stable one":          {ro, active, false},
		"without a hash label":       {ro, bare, false},
		"with a workloadRef":         {with(ro, nil, "spec", "template"), preview, true},
		"no hash reported yet":       {with(ro, nil, "status"), preview, false},
		"neither has a hash":         {with(ro, nil, "status"), bare, false},
		"the stable one, once again": {with(ro, "6cbccd9f99", "status", "currentPodHash"), active, true},
	} {
		w, err := rolloutWorkload(c.ro)
		if err != nil {
			t.Fatal(err)
		}
		if got := w.IsCurrent(c.rs); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

// The controller of a halted canary acts on no abort and no rollback once the count is another one, and a version that was given up keeps its requests until all
// pods of the present count are Ready: those of the stable version, or its own after the abort of a blue-green release. So no count is written in the one state
// or the other. In every other state of a release it is.
func TestAReleaseThatTakesNoCount(t *testing.T) {
	const byHand, analysis, givenUp = "the canary is halted (spec.paused is true).", "the canary is halted (an analysis was inconclusive).",
		"version h2 was given up and still gets requests. They go back to the stable version when all pods of the present replica count are Ready, and"
	const itsOwn = "version h2 was given up and still gets requests. They go back to the stable version when all pods of version h2 for the present replica count are Ready, and"
	const stuck = "version h2 was given up and still gets requests, but it has no pods any more. Its controller leaves it so: put the stable pod template back"
	paused := func(ro *unstructured.Unstructured) *unstructured.Unstructured {
		return with(ro, true, "spec", "paused")
	}
	aborted := func(ro *unstructured.Unstructured) *unstructured.Unstructured {
		return with(ro, true, "status", "abort")
	}
	pausedBy := func(ro *unstructured.Unstructured, reason string) *unstructured.Unstructured {
		return with(ro, pausedFor(reason), "status", "pauseConditions")
	}
	at := func(share int64, stable, current string) *unstructured.Unstructured { // of the requests, for h2
		return weights(rolloutObj(routedStrategy, stable, current, 6, 6), "h2", share, "h1", 100-share)
	}
	active := func(hash, stable, current string) *unstructured.Unstructured {
		return with(rolloutObj(blueGreenStrategy, stable, current, 6, 6), hash, "status", "blueGreen", "activeSelector")
	}
	canary, through := rolloutObj(canaryStrategy, "h1", "h2", 6, 6), weights(rolloutObj(routedStrategy, "h2", "h2", 6, 6), "h2", 0, "h2", 100)
	for name, c := range map[string]struct {
		ro   *unstructured.Unstructured
		hold string
	}{
		"a canary":                             {canary, ""},
		"a canary, at a pause step":            {pausedBy(canary, "CanaryPauseStep"), ""},
		"a canary, paused by hand":             {paused(canary), byHand},
		"a canary, halted by an analysis":      {pausedBy(canary, "InconclusiveAnalysisRun"), analysis},
		"a canary, aborted":                    {aborted(canary), ""}, // its pods are its share, and they go first
		"a canary, aborted while it is halted": {aborted(pausedBy(canary, "InconclusiveAnalysisRun")), analysis},
		"no release, paused by hand":           {paused(rolloutObj(canaryStrategy, "h1", "h1", 6, 6)), byHand},

		"behind a router":                              {at(50, "h1", "h2"), ""},
		"behind a router, at a pause step":             {pausedBy(at(50, "h1", "h2"), "CanaryPauseStep"), ""},
		"behind a router, paused by hand":              {paused(at(50, "h1", "h2")), byHand},
		"behind a router, halted by an analysis":       {pausedBy(at(50, "h1", "h2"), "InconclusiveAnalysisRun"), analysis},
		"behind a router, aborted":                     {aborted(at(50, "h1", "h2")), givenUp},
		"behind a router, aborted, and halted too":     {aborted(paused(at(50, "h1", "h2"))), byHand},
		"behind a router, aborted, without requests":   {aborted(at(0, "h1", "h2")), ""},
		"behind a router, the stable template again":   {at(50, "h1", "h1"), givenUp},
		"behind a router, that one has all requests":   {at(0, "h1", "h1"), ""},
		"behind a router, all steps done":              {at(100, "h2", "h2"), ""},
		"behind a router, through":                     {through, ""},
		"behind a router, aborted before a stable one": {aborted(at(50, "", "h2")), ""},
		"no router any more, aborted":                  {aborted(weights(canary, "h2", 50, "h1", 50)), ""},

		"blue-green, a preview":                      {active("h1", "h1", "h2"), ""},
		"blue-green, a preview, paused by hand":      {paused(active("h1", "h1", "h2")), ""},
		"blue-green, a preview, aborted":             {aborted(active("h1", "h1", "h2")), ""},
		"blue-green, promoted":                       {active("h2", "h1", "h2"), ""},
		"blue-green, promoted, halted":               {pausedBy(active("h2", "h1", "h2"), "InconclusiveAnalysisRun"), ""},
		"blue-green, promoted, aborted":              {aborted(active("h2", "h1", "h2")), itsOwn},
		"blue-green, aborted, and its pods are gone": {with(aborted(active("h2", "h1", "h2")), int64(0), "status", "HPAReplicas"), stuck},
		"blue-green, promoted, the stable template":  {active("h2", "h1", "h1"), givenUp},
		"blue-green, promoted, a third version":      {active("h2", "h1", "h3"), ""},
		"blue-green, promoted, a third one, aborted": {aborted(active("h2", "h1", "h3")), itsOwn},
		"blue-green, aborted, back on the stable":    {aborted(active("h1", "h1", "h2")), ""},
		"blue-green, through":                        {active("h2", "h2", "h2"), ""},
		"blue-green, nothing active":                 {aborted(active("", "h1", "h2")), ""},
		"blue-green, aborted before a stable one":    {aborted(active("h1", "", "h1")), ""},
		"blue-green, no status yet":                  {with(paused(rolloutObj(blueGreenStrategy, "", "", 6, 6)), nil, "status"), ""},

		"a canary that was blue-green before":        {with(rolloutObj(canaryStrategy, "h2", "h2", 6, 6), "h1", "status", "blueGreen", "activeSelector"), ""},
		"blue-green, and was behind a router before": {weights(active("h2", "h2", "h2"), "h1", 50, "h0", 50), ""},
	} {
		if got := workloadOf(t, c.ro).Hold; !strings.HasPrefix(got, c.hold) || (got == "") != (c.hold == "") {
			t.Errorf("%s: %q, want %q", name, got, c.hold)
		}
	}
}

var canaryStrategy, blueGreenStrategy = map[string]interface{}{"canary": map[string]interface{}{}},
	map[string]interface{}{"blueGreen": map[string]interface{}{"activeService": "web"}}

// routedStrategy is a canary whose share of the requests a router sets, not the number of its pods.
var routedStrategy = map[string]interface{}{"canary": map[string]interface{}{"trafficRouting": map[string]interface{}{"istio": map[string]interface{}{}}}}

// rolloutObj is the Rollout web with the status that its controller writes: stable and current are the hashes of its pod templates, and ready pods serve.
// A blue-green one selects the pods of its active ReplicaSet only, here the stable one's.
func rolloutObj(strategy map[string]interface{}, stable, current string, replicas, ready int64) *unstructured.Unstructured {
	selector, blueGreen := "app=web", map[string]interface{}{}
	if strategy["blueGreen"] != nil {
		selector += ",rollouts-pod-template-hash=" + stable
		blueGreen["activeSelector"] = stable
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "argoproj.io/v1alpha1", "kind": "Rollout",
		"metadata": map[string]interface{}{"name": "web", "namespace": "shop", "uid": "ro-uid", "generation": int64(4)},
		"spec":     map[string]interface{}{"replicas": replicas, "strategy": runtime.DeepCopyJSON(strategy)},
		"status": map[string]interface{}{"observedGeneration": "4", "replicas": replicas, "HPAReplicas": replicas, "readyReplicas": ready, "selector": selector,
			"currentPodHash": current, "stableRS": stable, "blueGreen": blueGreen}}}
}

// weights is the Rollout with the shares of the requests that its controller reports, of the current template and of the stable one.
func weights(ro *unstructured.Unstructured, current string, share int64, stable string, rest int64) *unstructured.Unstructured {
	to := func(hash string, share int64) map[string]interface{} {
		return map[string]interface{}{"podTemplateHash": hash, "weight": share}
	}
	return with(ro, map[string]interface{}{"canary": to(current, share), "stable": to(stable, rest)}, "status", "canary", "weights")
}

func rolloutSet(hash string, ready int32) *appsv1.ReplicaSet {
	rs := startupReplicaSet(hash, "", startupDeployment().Spec.Template, "ro-uid")
	rs.Labels = map[string]string{"app": "web", "rollouts-pod-template-hash": hash}
	rs.Status.ReadyReplicas = ready
	return rs
}

func rolloutPod(p podSpec) *corev1.Pod {
	pod := startupPod(p)
	pod.Labels = map[string]string{"app": "web", "rollouts-pod-template-hash": p.hash}
	return pod
}

func workloadOf(t *testing.T, ro *unstructured.Unstructured) *workload {
	t.Helper()
	w, err := rolloutWorkload(ro)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// look observes the Rollout's pods as one reconcile does, at a time after startupNow; known carries what the operator knows from one look to the next.
func look(t *testing.T, known map[string]*memory, ro *unstructured.Unstructured, published *autoscalerv1alpha1.PredictionStatus, after time.Duration,
	sets []*appsv1.ReplicaSet, pods ...*corev1.Pod) startupObservation {
	t.Helper()
	var objs []client.Object
	for _, rs := range sets {
		objs = append(objs, rs)
	}
	r := startupReconcilerWith(t, objs, pods...)
	r.memories = known
	return r.observePods(context.Background(), "k", workloadOf(t, ro), published, startupNow.Add(after))
}

// The operator measures starts only while the present pod template is the stable one. In a release, and after one that was aborted, it does not know of
// which template the next pod will be: the configured budget applies. What was measured of the stable template counts again when it is the present one.
func TestNoStartOfARolloutIsMeasuredInARelease(t *testing.T) {
	published := &autoscalerv1alpha1.PredictionStatus{Startup: &autoscalerv1alpha1.StartupStatus{ReplicaSetUID: "rs-h1"}}
	for i := range startupMinSamples {
		published.Startup.Starts = append(published.Startup.Starts, autoscalerv1alpha1.PodStart{UID: types.UID(fmt.Sprintf("uid-%02d", i)),
			CreatedAt: metav1.NewTime(startupNow.Add(-time.Duration(i+1) * time.Hour)), Seconds: 40})
	}
	fallback := int64(300)
	budget := func(obs startupObservation) string {
		d, method, _ := startupBudget(obs, startupConfig{Fallback: &fallback})
		return fmt.Sprintf("%s %d, %d starts", method, d, len(obs.Starts))
	}
	for name, strategy := range map[string]map[string]interface{}{"canary": canaryStrategy, "blue-green": blueGreenStrategy} {
		known := map[string]*memory{}
		stable, release := rolloutObj(strategy, "h1", "h1", 2, 2), rolloutObj(strategy, "h1", "h2", 2, 2)
		h1, h2 := []*appsv1.ReplicaSet{rolloutSet("h1", 2)}, []*appsv1.ReplicaSet{rolloutSet("h1", 2), rolloutSet("h2", 1)}
		starting := podSpec{name: "started-before", hash: "h1", createdAgo: 10 * time.Second}
		if obs := look(t, known, stable, published, 0, h1, rolloutPod(starting)); !obs.Observable || obs.Releasing || budget(obs) != "measured 50, 20 starts" {
			t.Fatalf("%s: the stable template: %+v", name, obs)
		}
		// The release: the new pods start, and the one that was starting before it is Ready, loses that, and is Ready again after half an hour.
		starting.readyAfter = 30 * time.Minute
		inRelease := []*corev1.Pod{rolloutPod(starting), rolloutPod(podSpec{name: "new", hash: "h2", createdAgo: time.Second})}
		for i, ro := range []*unstructured.Unstructured{release, with(release, true, "status", "abort")} {
			obs := look(t, known, ro, nil, time.Duration(i+1)*20*time.Minute, h2, inRelease...)
			if obs.Observable || !obs.Releasing || obs.Unresolved || obs.ReadError != "" || obs.Pending != nil || budget(obs) != "configured 300, 20 starts" {
				t.Errorf("%s, in the release: %+v", name, obs)
			}
		}
		// Back to the stable template: what was measured before counts, and the pod that nobody watched in the release gives no start.
		if obs := look(t, known, stable, nil, 45*time.Minute, h1, inRelease[0]); !obs.Observable || obs.Releasing || budget(obs) != "measured 50, 20 starts" {
			t.Errorf("%s: after an abort: %+v", name, obs)
		}
		// The release is through: another template, and its starts are measured from now on.
		done := rolloutObj(strategy, "h2", "h2", 2, 2)
		next := podSpec{name: "next", hash: "h2", createdAgo: -time.Hour}
		if obs := look(t, known, done, nil, time.Hour, h2, rolloutPod(next)); !obs.Observable || budget(obs) != "configured 300, 0 starts" || obs.Pending == nil {
			t.Errorf("%s: after the release: %+v", name, obs)
		}
		next.readyAfter = 25 * time.Second
		if obs := look(t, known, done, nil, 61*time.Minute, h2, rolloutPod(next)); len(obs.Starts) != 1 || obs.Starts[0].Seconds != 25 || obs.ReplicaSet != "rs-h2" {
			t.Errorf("%s: a start after the release: %+v", name, obs)
		}
		// An operator that begins in the release goes on from the published starts, too. It knows that this pod was Ready, although its status does not say so.
		begun := map[string]*memory{}
		out := rolloutPod(podSpec{name: "00", hash: "h1", createdAgo: time.Hour, readyAfter: time.Second, lostReadyAgo: time.Hour - 2*time.Second})
		if obs := look(t, begun, release, published, 20*time.Minute, h2, out); !obs.Releasing || budget(obs) != "configured 300, 20 starts" || obs.Lost != 1 {
			t.Errorf("%s: another process in the release: %+v", name, obs)
		}
		if obs := look(t, begun, stable, nil, 45*time.Minute, h1, out); budget(obs) != "measured 50, 20 starts" || obs.Lost != 1 || obs.Pending != nil {
			t.Errorf("%s: another process after an abort: %+v", name, obs)
		}
	}
}

// A pod that has to serve the demand and finds no node is a blocked scale-out in a release too. A preview's pod is not: it serves nobody.
func TestAScaleOutThatIsBlockedInARelease(t *testing.T) {
	stuck := func(hash string) *corev1.Pod {
		return rolloutPod(podSpec{name: "stuck-" + hash, hash: hash, createdAgo: time.Minute, unschedulable: true})
	}
	sets := []*appsv1.ReplicaSet{rolloutSet("h1", 2), rolloutSet("h2", 0)}
	canary, blueGreen, routed := rolloutObj(canaryStrategy, "h1", "h2", 3, 2), rolloutObj(blueGreenStrategy, "h1", "h2", 3, 2), rolloutObj(routedStrategy, "h1", "h2", 3, 2)
	quota := withCondition(blueGreen, "ReplicaFailure", "True", "FailedCreate", "exceeded quota")
	for name, c := range map[string]struct {
		ro   *unstructured.Unstructured
		pod  *corev1.Pod
		want string
	}{
		"a stable pod":                    {canary, stuck("h1"), "Unschedulable pod stuck-h1: 0/3 nodes are available: insufficient cpu"},
		"a canary pod":                    {canary, stuck("h2"), "Unschedulable pod stuck-h2: 0/3 nodes are available: insufficient cpu"},
		"an active pod":                   {blueGreen, stuck("h1"), "Unschedulable pod stuck-h1: 0/3 nodes are available: insufficient cpu"},
		"a preview pod":                   {blueGreen, stuck("h2"), " "},
		"a canary pod without requests":   {weights(routed, "h2", 0, "h1", 100), stuck("h2"), " "},
		"a stable pod beside such a one":  {weights(routed, "h2", 0, "h1", 100), stuck("h1"), "Unschedulable pod stuck-h1: 0/3 nodes are available: insufficient cpu"},
		"a preview pod, and a full quota": {quota, stuck("h2"), "QuotaExceeded exceeded quota"},
		"a pod of the first version": {weights(rolloutObj(routedStrategy, "", "h1", 3, 2), "h1", 0, "", 100), stuck("h1"),
			"Unschedulable pod stuck-h1: 0/3 nodes are available: insufficient cpu"},
	} {
		if obs := look(t, map[string]*memory{}, c.ro, nil, 0, sets, c.pod); obs.Blocked+" "+obs.BlockedMsg != c.want {
			t.Errorf("%s: %q %q, want %q", name, obs.Blocked, obs.BlockedMsg, c.want)
		}
	}
}

// The Ready pods and the lost ones are those of the ReplicaSets that users reach, whatever else runs for a release and whatever the Rollout's own status
// still says: its controller may be down, or ignore it.
func TestThePodsOfARolloutThatServe(t *testing.T) {
	recorded, sets := recordedRollouts(t)
	// Its controller counted the preview's pods as Ready ones too: six of three.
	active, preview := sets["bluegreen-demo-6cbccd9f99"], sets["bluegreen-demo-74b948fccb"]
	hurt := active.DeepCopy()
	hurt.Status.ReadyReplicas = 1
	canary, routed := rolloutObj(canaryStrategy, "h1", "h2", 4, 4), rolloutObj(routedStrategy, "h1", "h2", 4, 4)
	lost := func(hash string) *corev1.Pod {
		return rolloutPod(podSpec{name: "lost-" + hash, hash: hash, createdAgo: time.Hour, readyAfter: time.Second, lostReadyAgo: time.Minute})
	}
	h1, h2, both := rolloutSet("h1", 3), rolloutSet("h2", 4), []*corev1.Pod{lost("h1"), lost("h2")}
	three, h1Out := weights(rolloutObj(routedStrategy, "h1", "h2", 3, 3), "h2", 70, "h1", 30), rolloutSet("h1", 0)
	odd := weights(rolloutObj(routedStrategy, "h1", "h2", 3, 2), "h2", 50, "h1", 50)
	for name, c := range map[string]struct {
		ro          *unstructured.Unstructured
		sets        []*appsv1.ReplicaSet
		ready, lost int32
	}{
		"recorded blue-green":               {recorded["bluegreen-demo"], []*appsv1.ReplicaSet{active, preview}, 3, 0},
		"recorded blue-green, two pods out": {recorded["bluegreen-demo"], []*appsv1.ReplicaSet{hurt, preview}, 1, 0},
		"recorded canary": {recorded["canary-demo"], []*appsv1.ReplicaSet{sets["canary-demo-877894d5b"], sets["canary-demo-65fb5ffc84"]},
			5, 0},
		"blue-green":                             {rolloutObj(blueGreenStrategy, "h1", "h2", 4, 4), []*appsv1.ReplicaSet{h1, h2}, 3, 1},
		"a canary":                               {canary, []*appsv1.ReplicaSet{h1, h2}, 7, 2},
		"a routed canary before its first share": {routed, []*appsv1.ReplicaSet{h1, h2}, 7, 2},
		"a routed canary without requests":       {weights(routed, "h2", 0, "h1", 100), []*appsv1.ReplicaSet{h1, h2}, 3, 1},
		// What one of them lacks is missing, and no idle pod of the other one stands in for it.
		"a routed canary with a fifth":                  {weights(routed, "h2", 20, "h1", 80), []*appsv1.ReplicaSet{h1, h2}, 3, 2},
		"a routed canary with a thousandth":             {weights(routed, "h2", 1, "h1", 999), []*appsv1.ReplicaSet{h1, h2}, 3, 2},
		"a small routed canary":                         {three, []*appsv1.ReplicaSet{h1, h2}, 3, 2},
		"a small routed canary, the stable one is out":  {three, []*appsv1.ReplicaSet{h1Out, h2}, 2, 2},
		"a small routed canary, the stable one is gone": {three, []*appsv1.ReplicaSet{h2}, 2, 1},
		"one pod of each version, the stable one is out": {weights(rolloutObj(routedStrategy, "h1", "h2", 1, 1), "h2", 50, "h1", 50),
			[]*appsv1.ReplicaSet{h1Out, h2}, 0, 2},
		"a routed canary with a half": {weights(routed, "h2", 50, "h1", 50), []*appsv1.ReplicaSet{h1, h2}, 4, 2},
		// Three pods in halves: 1.5 for each version, so one Ready pod of each are two that serve (seen with Argo's controller and dynamicStableScale).
		"half of an odd count, one pod of each":         {odd, []*appsv1.ReplicaSet{rolloutSet("h1", 1), rolloutSet("h2", 1)}, 2, 2},
		"half of an odd count, two pods of each":        {odd, []*appsv1.ReplicaSet{rolloutSet("h1", 2), rolloutSet("h2", 2)}, 3, 2},
		"half of an odd count, one of them lacks a pod": {odd, []*appsv1.ReplicaSet{rolloutSet("h1", 3), rolloutSet("h2", 1)}, 2, 2},
		"a routed canary with all of them":              {weights(routed, "h2", 100, "h1", 0), []*appsv1.ReplicaSet{h1, h2}, 4, 1},
		"a routed canary that is through": {weights(rolloutObj(routedStrategy, "h2", "h2", 4, 4), "h2", 0, "h2", 100),
			[]*appsv1.ReplicaSet{h1, h2}, 4, 1},
		"the first version of a routed Rollout": {weights(rolloutObj(routedStrategy, "", "h1", 4, 3), "h1", 0, "", 100), []*appsv1.ReplicaSet{h1}, 3, 1},
		"shares from before another strategy":   {weights(canary, "h2", 0, "h1", 100), []*appsv1.ReplicaSet{h1, h2}, 7, 2},
		"shares that make no sense":             {weights(routed, "h2", 50, "h1", -50), []*appsv1.ReplicaSet{h1, h2}, 4, 1},
	} {
		w := workloadOf(t, c.ro)
		pods := both
		if w.Name != "web" {
			pods = nil
		}
		if obs := look(t, map[string]*memory{}, c.ro, nil, 0, c.sets, pods...); obs.Ready != c.ready || obs.Lost != c.lost {
			t.Errorf("%s: %d Ready and %d lost, want %d and %d (its status says %d)", name, obs.Ready, obs.Lost, c.ready, c.lost, w.Ready)
		}
	}
	// Nobody else's ReplicaSet counts, and without an answer about them the status has to do.
	stranger := rolloutSet("h3", 9)
	stranger.OwnerReferences[0].UID = "another-rollout"
	if obs := look(t, map[string]*memory{}, canary, nil, 0, []*appsv1.ReplicaSet{h1, stranger}); obs.Ready != 3 {
		t.Errorf("with another Rollout's ReplicaSet: %d Ready", obs.Ready)
	}
	r := startupReconcilerWith(t, nil)
	r.APIReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("timed out")
		}})
	if obs := r.observePods(context.Background(), "k", workloadOf(t, canary), nil, startupNow); obs.Ready != 4 || obs.ReadError != "timed out" {
		t.Errorf("without an answer: %+v", obs)
	}
	if obs := look(t, map[string]*memory{}, with(canary, nil, "status"), nil, 0, []*appsv1.ReplicaSet{h1}); obs.Ready != 0 || obs.Releasing || obs.ReadError == "" {
		t.Errorf("without a status: %+v", obs)
	}
	// A Deployment's own count stays: its controller sums the ReplicaSets itself.
	dep := startupDeployment()
	dep.Status.ReadyReplicas = 6
	if obs := startupReconciler(t).observeStartup(context.Background(), "k", dep, nil, startupNow); obs.Ready != 6 {
		t.Errorf("a Deployment: %d Ready", obs.Ready)
	}
}

// Only an object that names the Rollout by its kind and group is another writer of its count. One of the same name for a Deployment is not, and the other
// way round; an autoscaler of the legacy group knows Deployments only.
func TestOtherWritersOfARollout(t *testing.T) {
	const ns = "shop"
	ref := func(pa *autoscalerv1alpha1.PredictiveAutoscaler, apiVersion, kind string) *autoscalerv1alpha1.PredictiveAutoscaler {
		pa.Spec.ScaleTargetRef = &autoscalerv1alpha1.ScaleTargetRef{APIVersion: apiVersion, Kind: kind, Name: pa.Spec.TargetDeployment.Name}
		pa.Spec.TargetDeployment = autoscalerv1alpha1.TargetDeployment{}
		return pa
	}
	named := func(u *unstructured.Unstructured, field, apiVersion, kind string) *unstructured.Unstructured {
		return with(with(u, apiVersion, "spec", field, "apiVersion"), kind, "spec", field, "kind")
	}
	const argo, active = "argoproj.io/v1alpha1", autoscalerv1alpha1.ModeActive
	objs := []client.Object{
		hpaObj("hpa-of-the-rollout", ns, "Rollout", argo, "web"), hpaObj("hpa-of-the-deployment", ns, "Deployment", "apps/v1", "web"),
		hpaObj("hpa-of-another", ns, "Rollout", argo, "api"), hpaObj("hpa-of-another-group", ns, "Rollout", "example.com/v1alpha1", "web"),
		named(scaledObj("so-of-the-rollout", ns, "web", nil), "scaleTargetRef", argo, "Rollout"), scaledObj("so-of-the-deployment", ns, "web", nil),
		named(vpaObj("vpa-of-the-rollout", ns, "web", "Auto"), "targetRef", argo, "Rollout"), vpaObj("vpa-of-the-deployment", ns, "web", "Auto"),
		ref(paObj("pa-of-the-rollout", ns, "web", active), argo, "Rollout"), paObj("pa-of-the-deployment", ns, "web", active),
		ref(paObj("pa-by-reference", ns, "web", active), "apps/v1", "Deployment"),
		ref(paObj("pa-of-another", ns, "api", active), argo, "Rollout"), ref(paObj("pa-that-recommends", ns, "web", ""), argo, "Rollout"),
		ref(paObj("pa-elsewhere", "another", "web", active), argo, "Rollout"),
		legacyPA("legacy", ns, ns, "web", ""),
	}
	c := fake.NewClientBuilder().WithScheme(coexScheme(t)).WithObjects(objs...).Build()
	for name, tc := range map[string]struct {
		self                *autoscalerv1alpha1.PredictiveAutoscaler
		target              *workload
		conflicts, warnings []string
	}{
		"the Rollout": {ref(paObj("self", ns, "web", active), argo, "Rollout"), workloadOf(t, rolloutObj(canaryStrategy, "h1", "h1", 1, 1)),
			[]string{"HorizontalPodAutoscaler/hpa-of-the-rollout", "PredictiveAutoscaler/pa-of-the-rollout", "ScaledObject/so-of-the-rollout"},
			[]string{"VerticalPodAutoscaler/vpa-of-the-rollout (Auto)"}},
		"the Deployment": {paObj("self", ns, "web", active), deploymentWorkload(startupDeployment()),
			[]string{"HorizontalPodAutoscaler/hpa-of-the-deployment", "PredictiveAutoscaler.autoscaler.example.com/shop/legacy",
				"PredictiveAutoscaler/pa-by-reference", "PredictiveAutoscaler/pa-of-the-deployment", "ScaledObject/so-of-the-deployment"},
			[]string{"VerticalPodAutoscaler/vpa-of-the-deployment (Auto)"}},
	} {
		check, err := otherReplicaWriters(context.Background(), c, nil, tc.self, tc.target)
		if err != nil || !slices.Equal(check.Conflicts, tc.conflicts) || !slices.Equal(check.Warnings, tc.warnings) {
			t.Errorf("%s: %v, %v, %v", name, check.Conflicts, check.Warnings, err)
		}
	}
}

// An entry of the write allowlist says no kind: the UID does. The refusal names the kind that the autoscaler has.
func TestTheWriteAllowlistAndARollout(t *testing.T) {
	const other = "was replaced after it was reviewed, or another object of that name is listed"
	for _, c := range []struct{ list, kind, name, uid, want string }{
		{"shop/web=ro-uid", "Rollout", "web", "ro-uid", ""},
		{"shop/web=ro-uid", "Rollout", "api", "ro-uid", "Rollout shop/api is not in the operator's write allowlist"},
		{"shop/web=ro-uid", "Rollout", "web", "ro-2", `Rollout shop/web has UID "ro-2", the operator's write allowlist names UID "ro-uid": the Rollout ` + other},
		{"shop/web=ro-uid", "Deployment", "web", "dep-uid", `Deployment shop/web has UID "dep-uid", the operator's write allowlist names UID "ro-uid": the Deployment ` + other},
		// Both, for the time in which a Rollout takes the place of the Deployment with its name.
		{"shop/web=dep-uid,shop/web=ro-uid", "Rollout", "web", "ro-uid", ""},
		{"shop/web=dep-uid,shop/web=ro-uid", "Deployment", "web", "dep-uid", ""},
		{"shop/web=dep-uid,shop/web=ro-uid", "Rollout", "web", "ro-2", `Rollout shop/web has UID "ro-2", the operator's write allowlist names UID "dep-uid" "ro-uid": the Rollout ` + other},
	} {
		list, err := ParseWriteAllowlist(c.list)
		if err != nil || list.Len() != strings.Count(c.list, "=") {
			t.Fatalf("%s: %d entries, %v", c.list, list.Len(), err)
		}
		if got := list.refusal(c.kind, "shop", c.name, types.UID(c.uid)); got != c.want {
			t.Errorf("%s: %s %s %s: %q", c.list, c.kind, c.name, c.uid, got)
		}
	}
}

// rolloutAPI is the API server for one Rollout, its count, its ReplicaSets and their pods. It passes every other read on.
type rolloutAPI struct {
	client.Reader
	rollout *unstructured.Unstructured // nil: there is none
	next    *unstructured.Unstructured // what it is after the first read of a decision (nil: the same)
	sets    []*appsv1.ReplicaSet
	pods    []*corev1.Pod
	answer  error // to a read of the Rollout
	gets    int
	bounded bool    // each of them had a deadline
	written []int64 // the counts that were written through its scale subresource
}

func (a *rolloutAPI) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	u, raw := obj.(*unstructured.Unstructured)
	if !raw {
		return a.Reader.Get(ctx, key, obj, opts...)
	}
	_, deadline := ctx.Deadline()
	a.gets, a.bounded = a.gets+1, deadline && (a.bounded || a.gets == 0)
	switch {
	case a.answer != nil:
		return a.answer
	case a.rollout == nil || key != client.ObjectKeyFromObject(a.rollout) || u.GroupVersionKind() != a.rollout.GroupVersionKind():
		return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "rollouts"}, key.Name)
	}
	a.rollout.DeepCopyInto(u)
	if a.next != nil {
		a.rollout, a.next = a.next, nil
	}
	return nil
}

func (a *rolloutAPI) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var o client.ListOptions
	o.ApplyOptions(opts)
	fits := func(l map[string]string) bool {
		return o.LabelSelector == nil || o.LabelSelector.Matches(labels.Set(l))
	}
	switch l := list.(type) {
	case *appsv1.ReplicaSetList:
		for _, rs := range a.sets {
			if fits(rs.Labels) {
				l.Items = append(l.Items, *rs)
			}
		}
		return nil
	case *corev1.PodList:
		for _, p := range a.pods {
			if fits(p.Labels) {
				l.Items = append(l.Items, *p)
			}
		}
		return nil
	}
	return a.Reader.List(ctx, list, opts...)
}

func named(req ctrl.Request, ro *unstructured.Unstructured) *unstructured.Unstructured {
	out := ro.DeepCopy()
	out.SetNamespace(req.Namespace)
	out.SetName(req.Name)
	return out
}

// is gives the target this Rollout, under the harness's name, and these ReplicaSets.
func (a *rolloutAPI) is(req ctrl.Request, ro *unstructured.Unstructured, sets ...*appsv1.ReplicaSet) {
	a.rollout, a.sets = named(req, ro), sets
}

// onRollout points the harness's autoscaler at a Rollout with the name of its Deployment, as after a migration. The Deployment stays, at one replica, and
// has no part in anything. A read of the Rollout through the cached client would start an informer for a kind that may not be installed: it fails the test.
func onRollout(t *testing.T, r *PredictiveAutoscalerReconciler, req ctrl.Request) *rolloutAPI {
	t.Helper()
	a := getPA(t, r, req)
	a.Spec.TargetDeployment = autoscalerv1alpha1.TargetDeployment{}
	a.Spec.ScaleTargetRef = &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "argoproj.io/v1alpha1", Kind: "Rollout", Name: req.Name}
	if err := r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	api := &rolloutAPI{Reader: r.Client}
	r.APIReader = api
	wrapClient(r, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, raw := obj.(*unstructured.Unstructured); raw {
				t.Errorf("%s %s was read through the cached client", obj.GetObjectKind().GroupVersionKind().Kind, key)
			}
			return c.Get(ctx, key, obj, opts...)
		},
		SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj, out client.Object, opts ...client.SubResourceGetOption) error {
			scale, raw := out.(*unstructured.Unstructured)
			if !raw {
				return c.SubResource(sub).Get(ctx, obj, out, opts...)
			}
			n, _, err := unstructured.NestedInt64(api.rollout.Object, "spec", "replicas")
			scale.SetUID(api.rollout.GetUID())
			scale.SetResourceVersion("1")
			return errors.Join(err, unstructured.SetNestedField(scale.Object, n, "spec", "replicas"))
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, raw := obj.(*unstructured.Unstructured); !raw {
				return c.SubResource(sub).Update(ctx, obj, opts...)
			}
			var o client.SubResourceUpdateOptions
			o.ApplyOptions(opts)
			n := int64(o.SubResourceBody.(*autoscalingv1.Scale).Spec.Replicas)
			api.written, api.rollout = append(api.written, n), with(api.rollout, n, "spec", "replicas")
			return nil
		},
	})
	return api
}

// One read of the Rollout for a decision, with a deadline. All that the status and the ledger say is about the Rollout, though a Deployment has its name.
func TestARolloutIsTheTarget(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeRecommend, "3000") // needs 5
	r.Clock = func() time.Time { return startupNow }
	api := onRollout(t, r, req)
	api.is(req, rolloutObj(canaryStrategy, "h1", "h1", 4, 4), rolloutSet("h1", 4))
	reconcileOnce(t, r, req)
	if api.gets != 1 || !api.bounded {
		t.Errorf("%d reads of the Rollout for a decision, each with a deadline: %v", api.gets, api.bounded)
	}
	d, st := lastDecision(t, path), getPA(t, r, req).Status
	if d.Action != "recommend" || d.Application != req.Name || d.Namespace != req.Namespace || d.CurrentReplicas != 4 || d.DesiredReplicas != 5 {
		t.Errorf("the decision: %+v", d)
	}
	if st.TargetKind != "Rollout" || st.TargetName != req.Name || st.TargetUID != "ro-uid" || st.MetricSource.TargetUID != "ro-uid" || st.CurrentReplicas != 4 || st.ReadyReplicas != 4 ||
		st.CalculatedReplicas != 5 {
		t.Errorf("the status: %+v", st)
	}
	says := func(typ, status, reason, message string) {
		t.Helper()
		c := condition(t, r, req.NamespacedName, typ)
		if string(c.Status) != status || c.Reason != reason || c.Message != message {
			t.Errorf("%s: %s %s %q", typ, c.Status, c.Reason, c.Message)
		}
	}
	says("ConflictDetected", "False", "NoConflict", "no other replica writer targets the Rollout")
	says("VPAInterference", "False", "None", "no VerticalPodAutoscaler (other than Off) targets the Rollout")
	says("ScaleOutBlocked", "False", "None", "no unschedulable pod and no failed pod creation")

	api.is(req, rolloutObj(canaryStrategy, "h1", "h2", 4, 4), rolloutSet("h1", 3), rolloutSet("h2", 1))
	reconcileOnce(t, r, req)
	says("ScaleOutBlocked", "False", "ReleaseUnfinished", "no unschedulable pod and no failed pod creation. The Rollout's present pod template is not the stable one "+
		"(a release is under way, paused or aborted): no pod start is measured, and the configured startup budget applies")
	api.is(req, with(rolloutObj(canaryStrategy, "h1", "h2", 4, 4), int64(0), "spec", "replicas"), rolloutSet("h1", 3), rolloutSet("h2", 1))
	reconcileOnce(t, r, req)
	says("ScalingActive", "False", "TargetPaused", "the target Rollout has 0 desired replicas: scaling is paused and nothing is written in any mode until "+
		"its replica count is set above 0")
	api.is(req, withCondition(rolloutObj(canaryStrategy, "h1", "h1", 4, 4), "InvalidSpec", "True", "InvalidSpec", "no strategy"), rolloutSet("h1", 4))
	reconcileOnce(t, r, req)
	says("ScaleOutBlocked", "True", "InvalidSpec", "its controller ignores the Rollout until this is put right: no strategy")
	api.is(req, with(rolloutObj(canaryStrategy, "", "", 4, 0), nil, "status"))
	reconcileOnce(t, r, req)
	says("ScaleOutBlocked", "True", "ControllerBehind", "its controller has not taken note of the present replica count: the controller of Argo Rollouts is probably not running")
	if api.gets != 5 {
		t.Errorf("%d reads for five decisions", api.gets)
	}

	// The same name, now for the Deployment: another object, and nothing of the Rollout stays.
	a := getPA(t, r, req)
	a.Spec.ScaleTargetRef = &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: req.Name}
	if err := r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, req)
	if st := getPA(t, r, req).Status; st.TargetKind != "Deployment" || st.TargetUID != "uid-"+req.Name || st.CurrentReplicas != 1 || api.gets != 5 {
		t.Errorf("the Deployment: %+v, %d reads of the Rollout", st, api.gets)
	}
}

// A Deployment means the same in either field: the decision, the write and all that is said about it.
func TestADeploymentInEitherField(t *testing.T) {
	var statuses []autoscalerv1alpha1.PredictiveAutoscalerStatus
	for _, byRef := range []bool{false, true} {
		r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
		if byRef {
			a := getPA(t, r, req)
			a.Spec.ScaleTargetRef = &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "apps/v1", Kind: "Deployment", Name: a.Spec.TargetDeployment.Name}
			a.Spec.TargetDeployment = autoscalerv1alpha1.TargetDeployment{}
			if err := r.Update(context.Background(), a); err != nil {
				t.Fatal(err)
			}
		}
		if d := runRPMReconcile(t, r, req, path); d.Action != "scale_up" || d.AppliedReplicas != 5 || d.Application != req.Name || d.Namespace != req.Namespace {
			t.Fatalf("by scaleTargetRef %v: %+v", byRef, d)
		}
		st := getPA(t, r, req).Status
		if st.TargetKind != "Deployment" || st.LastScaleTime == nil {
			t.Errorf("by scaleTargetRef %v: %+v", byRef, st)
		}
		st.LastScaleTime, st.LastPrediction = nil, nil
		for i := range st.Conditions {
			st.Conditions[i].LastTransitionTime = metav1.Time{}
		}
		statuses = append(statuses, st)
	}
	if !reflect.DeepEqual(statuses[0], statuses[1]) {
		t.Errorf("targetDeployment: %+v\nscaleTargetRef:   %+v", statuses[0], statuses[1])
	}
}

// The preview of a blue-green release has as many pods as the version that has the traffic, and its controller gives it more with every new count. By the CPU they would count as demand: an idle one
// needs some, and somebody may test it with a load. An HPA looks at the active version alone, and so does a decision, before a release, while it waits and after it. For five minutes after a
// promotion the version before counts, too, each for itself: the new one has no number at first, or one from before it had the traffic.
func TestTheCPUOfAPreviewIsNoDemand(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "")
	now := startupNow
	r.Clock = func() time.Time { return now }
	a := getPA(t, r, req)
	a.Spec.Metrics, a.Spec.Prediction = byCPUAlone(70), autoscalerv1alpha1.PredictionConfig{}
	if err := r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	of := map[string]string{} // the query for each version, and for all of them
	for _, version := range []string{"", "h1", "h2"} {
		q, err := cpuQuery(req.Namespace, req.Name, version)
		if err != nil {
			t.Fatal(err)
		}
		of[version] = q
	}
	cores, asked := map[string]string{}, 0
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		asked++
		result := ""
		if v := cores[q.URL.Query().Get("query")]; v == "away" {
			w.WriteHeader(http.StatusBadGateway)
			return
		} else if v != "" {
			result = fmt.Sprintf(`{"metric":{},"value":[1,%q]}`, v)
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, result)
	}))
	t.Cleanup(store.Close)
	t.Setenv("VICTORIAMETRICS_URL", store.URL)
	api := onRollout(t, r, req)
	for _, hash := range []string{"h1", "h2"} {
		for i := range 4 {
			p := rolloutPod(podSpec{name: fmt.Sprintf("web-%s-%d", hash, i), hash: hash, createdAgo: time.Hour, readyAfter: time.Second})
			p.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking("250m", "64Mi")}}
			api.pods = append(api.pods, p)
		}
	}
	waits, none := rolloutObj(blueGreenStrategy, "h1", "h2", 4, 4), rolloutObj(blueGreenStrategy, "h1", "h1", 4, 4)
	promoted := with(waits, "h2", "status", "blueGreen", "activeSelector")
	for _, c := range []struct {
		what        string
		after       time.Duration // the look before
		ro          *unstructured.Unstructured
		h1, h2, all string // what the store says of each version, and of both
		pods        int32  // -1: nobody knows it
		questions   int
	}{
		{"no release", 0, none, "0.70", "", "0.70", 4, 1},
		{"a release waits, and its preview is tested with a load", time.Minute, waits, "0.70", "0.70", "1.40", 4, 1},
		{"the new version is given up", time.Minute, none, "0.70", "0.70", "1.40", 4, 1},
		{"another release waits", time.Minute, waits, "0.70", "0.24", "0.94", 4, 1},
		{"it is promoted: the new version had nothing to do until now", time.Minute, promoted, "0.70", "0.24", "0.94", 4, 2},
		{"... and the store does not answer for the one before", 30 * time.Second, promoted, "away", "0.70", "", -1, 2},
		{"... which it need not when the new one alone needs more pods than there are", 30 * time.Second, promoted, "away", "1.05", "", 6, 2},
		{"... but it has to when the new one has no number", 30 * time.Second, promoted, "away", "", "", -1, 2},
		{"... and the new pods have no number yet", 30 * time.Second, promoted, "0.70", "", "0.70", 4, 2},
		{"... and nobody asks for anything", 30 * time.Second, promoted, "0", "", "0", 0, 2},
		{"... and the old ones are gone", 30 * time.Second, promoted, "", "0.70", "0.70", 4, 2},
		{"... and are there, and have little to do", 30 * time.Second, promoted, "0.24", "1.05", "1.29", 6, 2},
		{"four minutes after the promotion", 30 * time.Second, promoted, "1.05", "0.70", "0.70", 6, 2},
		{"more than five minutes after it", 90 * time.Second, promoted, "1.05", "0.70", "0.70", 4, 1},
		{"a canary: both have a part of the traffic", time.Minute, rolloutObj(canaryStrategy, "h1", "h2", 4, 4), "0.70", "0.24", "0.94", 6, 1},
		{"blue-green again", time.Minute, waits, "0.70", "0.24", "0.94", 4, 1},
		{"the store is away right after a promotion", time.Minute, promoted, "0.70", "away", "", -1, 1},
		{"neither version has a number", time.Minute, promoted, "", "", "", -1, 2},
	} {
		now = now.Add(c.after)
		cores, asked = map[string]string{of["h1"]: c.h1, of["h2"]: c.h2, of[""]: c.all}, 0
		api.is(req, c.ro, rolloutSet("h1", 4), rolloutSet("h2", 4))
		reconcileOnce(t, r, req)
		d := lastDecision(t, path)
		pods := d.ReactiveReplicas
		if d.TelemetryStatus == "unavailable" {
			pods = -1
		}
		away := pods < 0 && (c.h1 == "away" || c.h2 == "away") // it is said, and asked again soon
		if pods != c.pods || asked != c.questions || away && !strings.Contains(*d.TelemetryError, "502") {
			t.Errorf("%s: %d pods after %d questions: %+v", c.what, pods, asked, d)
		}
		if st := getPA(t, r, req).Status; st.MetricSource == nil || st.MetricSource.Query != of[""] { // the past days are asked for all versions, for each was the active one once
			t.Errorf("%s: %+v", c.what, st.MetricSource)
		}
	}
	// Whoever writes a query says with it what counts.
	a = getPA(t, r, req)
	a.Spec.Metrics = autoscalerv1alpha1.MetricsConfig{Requests: &autoscalerv1alpha1.RequestsMetric{CapacityPerReplica: quantity("5"),
		Source: &autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: "sum(own)"}}}
	if err := r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	cores = map[string]string{"sum(own)": "35"}
	api.is(req, waits, rolloutSet("h1", 4), rolloutSet("h2", 4))
	reconcileOnce(t, r, req)
	if d := lastDecision(t, path); d.ReactiveReplicas != 7 {
		t.Errorf("a query of somebody's own, while a release waits: %+v", d)
	}
}

// The name of this one has 48 characters, and of the hash behind it Kubernetes can cut the end: nobody could tell the preview's pods from the others. As a canary it needs no such difference.
func TestABlueGreenRolloutWhoseNameIsTooLongForIt(t *testing.T) {
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "42") // 0.70 cores
	now := startupNow
	r.Clock = func() time.Time { return now }
	a := getPA(t, r, req)
	a.Spec.Metrics, a.Spec.Prediction = byCPUAlone(70), autoscalerv1alpha1.PredictionConfig{}
	if err := r.Update(context.Background(), a); err != nil || len(req.Name) != 48 {
		t.Fatal(err, req.Name)
	}
	api := onRollout(t, r, req)
	for i := range 2 {
		p := rolloutPod(podSpec{name: fmt.Sprintf("web-h1-%d", i), hash: "h1", createdAgo: time.Hour, readyAfter: time.Second})
		p.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking("250m", "64Mi")}}
		api.pods = append(api.pods, p)
	}
	for _, c := range []struct {
		strategy map[string]interface{}
		reason   string
		written  int
	}{{blueGreenStrategy, "InvalidMetricQuery", 0}, {canaryStrategy, "ReconcileCompleted", 1}} {
		now = now.Add(time.Minute)
		api.is(req, rolloutObj(c.strategy, "h1", "h1", 2, 2), rolloutSet("h1", 2))
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		if got := condition(t, r, req.NamespacedName, "Ready"); got.Reason != c.reason || c.written == 0 && !strings.Contains(got.Message, "too long to tell the versions of a blue-green Rollout by the names of their pods") {
			t.Errorf("%v: %s %s", c.strategy, got.Reason, got.Message)
		}
		if len(api.written) != c.written {
			t.Errorf("%v: written %v", c.strategy, api.written)
		}
	}
}

// What stops a decision at the read of the Rollout is one of three things, and each has its own words. Two of them mean that there is no Rollout, so nobody
// serves: an outage in the evidence for the central forecast. When the operator may not or cannot look, nothing is known, and nothing is written down.
func TestARolloutThatCannotBeRead(t *testing.T) {
	kind := schema.GroupKind{Group: "argoproj.io", Kind: "Rollout"}
	resource := schema.GroupResource{Group: "argoproj.io", Resource: "rollouts"}
	const notServed = "the cluster does not serve Rollouts (argoproj.io/v1alpha1), so Argo Rollouts is not installed: "
	for name, c := range map[string]struct {
		answer          error
		reason, message string
		absent          bool
	}{
		"no CRD": {&meta.NoKindMatchError{GroupKind: kind, SearchedVersions: []string{"v1alpha1"}}, "RolloutUnreadable",
			notServed + `no matches for kind "Rollout" in version "argoproj.io/v1alpha1"`, true},
		"no CRD any more": {apierrors.NewGenericServerResponse(404, "get", resource, "web", "404 page not found", 0, true), "RolloutUnreadable",
			notServed + "the server could not find the requested resource (get rollouts.argoproj.io web)", true},
		"no permission": {apierrors.NewForbidden(resource, "web", errors.New("no")), "RolloutUnreadable",
			`the operator is not allowed to read Rollouts here; the chart grants it with operator.rbac.argoRollouts: true: rollouts.argoproj.io "web" is forbidden: no`, false},
		"no object": {nil, "RolloutNotFound", "", true},
		"no answer": {context.DeadlineExceeded, "RolloutUnreadable", "the Rollout could not be read: context deadline exceeded", false},
	} {
		f := centralHarness(t, autoscalerv1alpha1.ModeRecommend, "3000", 120)
		api := onRollout(t, f.r, f.req)
		if c.message == "" {
			c.message = `rollouts.argoproj.io "` + f.req.Name + `" not found`
		}
		serving := func() { api.is(f.req, rolloutObj(canaryStrategy, "h1", "h1", 4, 4), rolloutSet("h1", 4)) }
		serving()
		f.minute(t, 0)
		if api.answer = c.answer; c.answer == nil {
			api.rollout = nil
		}
		st := f.minute(t, 1)
		for _, typ := range []string{"Ready", "ScalingActive"} {
			if got := f.cond(t, typ); got.Status != "False" || got.Reason != c.reason || got.Message != c.message {
				t.Errorf("%s, %s: %+v", name, typ, got)
			}
		}
		if st.InOutage != c.absent {
			t.Errorf("%s: in an outage: %v", name, st.InOutage)
		}
		if c.absent && !strings.HasPrefix(st.Message, "the target Rollout is not there;") {
			t.Errorf("%s: %q", name, st.Message)
		}
		// It is there: no restart is needed, and nothing is left of the failure.
		serving()
		api.answer = nil
		if st := f.minute(t, 2); f.cond(t, "Ready").Status != "True" || st.InOutage {
			t.Errorf("%s: afterwards %+v, %+v", name, f.cond(t, "Ready"), st)
		}
	}
}

// No forecast is in use while the Rollout cannot be read, for nothing is decided. The evidence does not hear of such a look: nobody knows whether pods serve.
func TestNoForecastIsInUseWhileTheRolloutCannotBeRead(t *testing.T) {
	for name, answer := range map[string]error{"no permission": apierrors.NewForbidden(schema.GroupResource{Group: "argoproj.io", Resource: "rollouts"}, "web", errors.New("no")),
		"no answer": context.DeadlineExceeded} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
		api := onRollout(t, f.r, f.req)
		api.is(f.req, rolloutObj(canaryStrategy, "h1", "h1", 5, 5), rolloutSet("h1", 5))
		f.r.CentralForecastUse = true
		f.stub.set("shadow", 100)
		f.minute(t, 0)
		f.evidence(t).know(f.now, goodDays(f.now, 600, 60000))
		says := func(when, status, prediction, forecast string, inUse bool) *autoscalerv1alpha1.CentralForecastStatus {
			t.Helper()
			st, ready, available := f.pa(t).Status, f.cond(t, "PredictionReady"), f.cond(t, "ForecastAvailable")
			if ready.Status != status || ready.Reason != prediction || available.Status != status || available.Reason != forecast || st.Prediction.Eligible != inUse ||
				st.CentralForecast.InUse != inUse || st.CentralForecast.Reason != prediction {
				t.Errorf("%s, %s: %+v, %+v, eligible %v, %+v", name, when, ready, available, st.Prediction.Eligible, st.CentralForecast)
			}
			return st.CentralForecast
		}
		f.minute(t, 1)
		before := says("readable", "True", "NetBenefit", "Used", true)
		api.answer = answer
		for m := 2; m < 5; m++ {
			f.minute(t, m)
			after := says("not readable", "False", "NotEvaluated", "NotEvaluated", false)
			if after.Message != "the target Rollout could not be read; the evidence so far is kept" || after.InOutage || len(after.Outages) > 0 ||
				!after.LastLook.Equal(before.LastLook) || !reflect.DeepEqual(after.Days, before.Days) {
				t.Errorf("%s: %+v, after %+v", name, after, before)
			}
		}
		api.answer = nil
		f.minute(t, 5)
		says("readable again", "True", "NetBenefit", "Used", true)
	}
}

// An older CRD drops the scaleTargetRef of a stored autoscaler, which then names nothing.
func TestAnAutoscalerThatNamesNoTarget(t *testing.T) {
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	a := getPA(t, r, req)
	a.Spec.TargetDeployment = autoscalerv1alpha1.TargetDeployment{}
	if err := r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, req)
	if got := condition(t, r, req.NamespacedName, "Ready"); got.Reason != "DeploymentNotFound" || !strings.HasPrefix(got.Message, "the autoscaler names no target: ") {
		t.Errorf("%+v", got)
	}
}

// A release of a Rollout is no outage while enough pods serve: blue-green switches from one complete ReplicaSet to another, and a canary replaces the pods
// one after the other. An outage during one is an outage, however many pods of a preview are Ready.
func TestAReleaseOfARolloutIsNoOutage(t *testing.T) {
	const day = 24 * time.Hour
	lost := func(n int, hash string) (pods []*corev1.Pod) {
		for i := range n {
			pods = append(pods, rolloutPod(podSpec{name: fmt.Sprint("lost-", i), hash: hash, createdAgo: day, readyAfter: time.Second, lostReadyAgo: time.Second}))
		}
		return pods
	}
	set := rolloutSet
	routed, small := rolloutObj(routedStrategy, "h1", "h2", 8, 8), rolloutObj(routedStrategy, "h1", "h2", 3, 3)
	type step struct {
		ro     *unstructured.Unstructured
		sets   []*appsv1.ReplicaSet
		pods   []*corev1.Pod
		outage bool
	}
	for name, steps := range map[string][]step{
		"blue-green": {
			{rolloutObj(blueGreenStrategy, "h1", "h1", 8, 8), []*appsv1.ReplicaSet{set("h1", 8)}, nil, false},
			{rolloutObj(blueGreenStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 0)}, nil, false},  // the preview starts
			{rolloutObj(blueGreenStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 8)}, nil, false},  // and is Ready
			{rolloutObj(blueGreenStrategy, "h2", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 8)}, nil, false},  // the switch
			{rolloutObj(blueGreenStrategy, "h2", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 0), set("h2", 8)}, nil, false}}, // the old pods go
		"a broken preview": {
			{rolloutObj(blueGreenStrategy, "h1", "h1", 8, 8), []*appsv1.ReplicaSet{set("h1", 8)}, nil, false},
			{rolloutObj(blueGreenStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 0)}, lost(8, "h2"), false}},
		"an outage beside a preview": {
			{rolloutObj(blueGreenStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 8)}, nil, false},
			{rolloutObj(blueGreenStrategy, "h1", "h2", 8, 14), []*appsv1.ReplicaSet{set("h1", 6), set("h2", 8)}, lost(2, "h1"), true}, // as an older controller counts
			{rolloutObj(blueGreenStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 8)}, nil, false}},
		"an outage that the status does not show": {
			{withCondition(rolloutObj(canaryStrategy, "h1", "h1", 8, 8), "InvalidSpec", "True", "InvalidSpec", "no"), []*appsv1.ReplicaSet{set("h1", 8)}, nil, false},
			{withCondition(rolloutObj(canaryStrategy, "h1", "h1", 8, 8), "InvalidSpec", "True", "InvalidSpec", "no"), []*appsv1.ReplicaSet{set("h1", 5)}, lost(3, "h1"), true}},
		"a canary": {
			{rolloutObj(canaryStrategy, "h1", "h1", 8, 8), []*appsv1.ReplicaSet{set("h1", 8)}, nil, false},
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 0)}, nil, false},
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 7), []*appsv1.ReplicaSet{set("h1", 7), set("h2", 0)}, nil, false}, // one is replaced
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 7), set("h2", 1)}, nil, false},
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 1), set("h2", 7)}, nil, false},
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 0), set("h2", 8)}, nil, false},
			{rolloutObj(canaryStrategy, "h2", "h2", 8, 8), []*appsv1.ReplicaSet{set("h2", 8)}, nil, false}},
		// By default Argo takes a quarter of the pods away at once (maxUnavailable: 25%), as a rolling update of a Deployment does. That is the limit of an outage.
		"a canary that replaces a quarter of its pods at once": {
			{rolloutObj(canaryStrategy, "h1", "h1", 8, 8), []*appsv1.ReplicaSet{set("h1", 8)}, nil, false},
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 6), []*appsv1.ReplicaSet{set("h1", 6), set("h2", 0)}, nil, true},
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 6), set("h2", 2)}, nil, false}},
		"an outage in a canary": {
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 8), []*appsv1.ReplicaSet{set("h1", 7), set("h2", 1)}, nil, false},
			{rolloutObj(canaryStrategy, "h1", "h2", 8, 6), []*appsv1.ReplicaSet{set("h1", 5), set("h2", 1)}, lost(2, "h1"), true}},
		"a routed canary": { // its stable version keeps all its pods until the release is through
			{weights(rolloutObj(routedStrategy, "h1", "h1", 8, 8), "h1", 0, "h1", 100), []*appsv1.ReplicaSet{set("h1", 8)}, nil, false},
			{weights(routed, "h2", 0, "h1", 100), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 0)}, nil, false},
			{weights(routed, "h2", 30, "h1", 70), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 3)}, nil, false},
			{weights(routed, "h2", 0, "h1", 100), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 3)}, nil, false}, // aborted, and tried again
			{weights(routed, "h2", 60, "h1", 40), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 5)}, nil, false},
			{weights(routed, "h2", 60, "h1", 40), []*appsv1.ReplicaSet{set("h1", 4), set("h2", 5)}, nil, false}, // with dynamicStableScale
			{weights(routed, "h2", 100, "h1", 0), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 8)}, nil, false},
			{weights(rolloutObj(routedStrategy, "h2", "h2", 8, 8), "h2", 0, "h2", 100), []*appsv1.ReplicaSet{set("h1", 0), set("h2", 8)}, nil, false}},
		"an outage of the new version beside idle pods of the stable one": {
			{weights(routed, "h2", 50, "h1", 50), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 4)}, nil, false},
			{weights(routed, "h2", 50, "h1", 50), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 1)}, lost(3, "h2"), true},
			{weights(routed, "h2", 0, "h1", 100), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 1)}, lost(3, "h2"), false}}, // the release was aborted
		"an outage of the stable version that a small routed canary could hide": {
			{weights(small, "h2", 70, "h1", 30), []*appsv1.ReplicaSet{set("h1", 3), set("h2", 3)}, nil, false},
			{weights(small, "h2", 70, "h1", 30), []*appsv1.ReplicaSet{set("h1", 0), set("h2", 3)}, lost(3, "h1"), true}},
		"a scale-out of a routed canary whose stable version has only the pods of its share": { // dynamicStableScale
			{weights(rolloutObj(routedStrategy, "h1", "h2", 2, 2), "h2", 50, "h1", 50), []*appsv1.ReplicaSet{set("h1", 1), set("h2", 1)}, nil, false},
			{weights(rolloutObj(routedStrategy, "h1", "h2", 3, 2), "h2", 50, "h1", 50), []*appsv1.ReplicaSet{set("h1", 1), set("h2", 1)}, nil, false}, // new pods start
			{weights(rolloutObj(routedStrategy, "h1", "h2", 3, 4), "h2", 50, "h1", 50), []*appsv1.ReplicaSet{set("h1", 2), set("h2", 2)}, nil, false},
			{weights(rolloutObj(routedStrategy, "h1", "h2", 3, 3), "h2", 50, "h1", 50), []*appsv1.ReplicaSet{set("h1", 2), set("h2", 1)}, lost(1, "h2"), true}},
		"an outage beside a canary without requests": {
			{weights(routed, "h2", 0, "h1", 100), []*appsv1.ReplicaSet{set("h1", 8), set("h2", 8)}, nil, false},
			{weights(routed, "h2", 0, "h1", 100), []*appsv1.ReplicaSet{set("h1", 6), set("h2", 8)}, lost(2, "h1"), true}},
	} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "600", 120) // needs one
		api := onRollout(t, f.r, f.req)
		for m, s := range steps {
			api.is(f.req, s.ro, s.sets...)
			api.pods = s.pods
			if st := f.minute(t, m); st == nil || st.InOutage != s.outage {
				t.Errorf("%s, step %d: %+v, want an outage: %v", name, m, st, s.outage)
			}
			// Pods that a release takes away are missing, but they have lost nothing: no scale-down is held for them.
			d, held, hold := lastDecision(t, f.path), f.cond(t, "ScaleDownReadiness"), s.outage && s.pods != nil
			if (d.Action == "hold_not_ready") != hold || (held.Status == "True") != hold {
				t.Errorf("%s, step %d: %s, %+v", name, m, d.Action, held)
			}
		}
	}
}

// While a release takes no count, every decision is made and published as always, and nothing is written, whatever the demand wants and however long it takes.
// The first decision afterwards writes what is wanted then: more at once, and less when it has been wanted for the usual time from that decision on.
func TestAReleaseHoldsTheCount(t *testing.T) {
	const byHand = "nothing is written for now: the canary is halted (spec.paused is true). It follows no new replica count, and with one its controller " +
		"would not act on an abort or a rollback either"
	const givenUp = "nothing is written for now: version h2 was given up and still gets requests. They go back to the stable version when all pods of the present " +
		"replica count are Ready, and a new count would begin that wait again"
	halted := with(rolloutObj(canaryStrategy, "h1", "h2", 4, 4), true, "spec", "paused")
	aborted := with(weights(rolloutObj(routedStrategy, "h1", "h2", 4, 4), "h2", 50, "h1", 50), true, "status", "abort")
	for name, c := range map[string]struct {
		ro            *unstructured.Unstructured
		message, rate string
		wants         int32
		before        int // minutes of decisions before the hold
		later         int // minutes until the count is written after it
		written       int64
	}{
		"halted, more is wanted":                     {halted, byHand, "3000", 5, 0, 0, 5},
		"halted, less is wanted":                     {halted, byHand, "600", 1, 9, 5, 2}, // the first step down, after a whole window: one was almost over
		"halted, as many are wanted":                 {halted, byHand, "2400", 4, 0, 0, 0},
		"given up, more is wanted":                   {aborted, givenUp, "3000", 5, 0, 0, 5},
		"given up, less is wanted":                   {aborted, givenUp, "600", 1, 9, 5, 2},
		"halted, no rate, and more than the maximum": {with(halted, int64(14), "spec", "replicas"), byHand, "", 12, 0, 5, 12},
	} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, c.rate, 0)
		api := onRollout(t, f.r, f.req)
		n, _, _ := unstructured.NestedInt64(c.ro.Object, "spec", "replicas")
		sets := []*appsv1.ReplicaSet{rolloutSet("h1", int32(n)), rolloutSet("h2", 2)}
		free := with(with(c.ro, nil, "spec", "paused"), nil, "status", "abort")
		api.is(f.req, free, sets...)
		for m := range c.before {
			f.minute(t, m)
		}
		api.is(f.req, c.ro, sets...)
		minutes := c.before + 12 // longer than a scale-down waits at the most
		for m := c.before; m < minutes; m++ {
			f.minute(t, m)
			d, st, active := lastDecision(t, f.path), f.pa(t).Status, f.cond(t, "ScalingActive")
			if len(api.written) > 0 || d.Action != "hold_release" || d.DesiredReplicas != c.wants || int64(d.AppliedReplicas) != n || st.CalculatedReplicas != c.wants ||
				int64(st.StabilizedReplicas) != n || active.Status != "False" || active.Reason != "ReleaseHold" || active.Message != c.message {
				t.Fatalf("%s, minute %d: wrote %v, %+v, %+v, %+v", name, m, api.written, d, st, active)
			}
		}
		action, requested := seriesOf(t, decisionActionGauge, f.req.Namespace, f.req.Name), seriesOf(t, requestedReplicasGauge, f.req.Namespace, f.req.Name)
		if action["action=hold_release"] != 1 || requested[""] != float64(n) {
			t.Errorf("%s: %v, requested %v", name, action, requested)
		}
		for m := range c.later + 1 {
			api.is(f.req, free, sets...)
			f.minute(t, minutes+m)
			if active := f.cond(t, "ScalingActive"); active.Reason == "ReleaseHold" || (len(api.written) > 0) != (m == c.later && c.written > 0) {
				t.Errorf("%s, %d minutes after the hold: wrote %v, %+v", name, m, api.written, active)
			}
		}
		if c.written > 0 && !slices.Equal(api.written, []int64{c.written}) {
			t.Errorf("%s: wrote %v, want %d", name, api.written, c.written)
		}
	}
}

// Between the decision and its write the canary is halted, or its release given up: the last look before the write sees it.
func TestAReleaseThatIsHaltedBeforeTheWrite(t *testing.T) {
	canary, routed := rolloutObj(canaryStrategy, "h1", "h2", 4, 4), weights(rolloutObj(routedStrategy, "h1", "h2", 4, 4), "h2", 50, "h1", 50)
	for name, c := range map[string]struct {
		before, then *unstructured.Unstructured
		says         string
	}{
		"halted":   {canary, with(canary, pausedFor("InconclusiveAnalysisRun"), "status", "pauseConditions"), "the canary is halted (an analysis was inconclusive)."},
		"given up": {routed, with(routed, true, "status", "abort"), "version h2 was given up and still gets requests."},
	} {
		r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000") // needs 5
		api := onRollout(t, r, req)
		api.is(req, c.before, rolloutSet("h1", 4))
		api.next = named(req, c.then)
		reconcileOnce(t, r, req)
		if d, got := lastDecision(t, path), condition(t, r, req.NamespacedName, "ScalingActive"); len(api.written) > 0 || d.Action != "guard_abort" ||
			got.Reason != "GuardAborted" || !strings.HasPrefix(got.Message, "the target Rollout changed during the reconcile: "+c.says) {
			t.Errorf("%s: wrote %v, %+v, %+v", name, api.written, d, got)
		}
	}
}

// The series carry the target's name without its kind and namespace. They go when their autoscaler has another target, if only of the other kind or elsewhere, and
// nobody else's do.
func TestTheSeriesOfADeploymentAndARolloutWithOneName(t *testing.T) {
	const ns = "one-name"
	t.Cleanup(func() { recordTarget(ns, "a", "", ""); recordTarget(ns, "b", "", "") })
	recordTarget(ns, "a", "Deployment", "web")
	recordTarget(ns, "b", "Rollout", "web")
	for _, name := range []string{"a", "b"} {
		desiredReplicasGauge.WithLabelValues("web", ns, name).Set(3)
	}
	for _, step := range []struct{ autoscaler, kind, target, left string }{{"b", "Rollout", "web", "ab"}, {"a", "Rollout", "web", "b"}, {"b", "", "", ""}} {
		recordTarget(ns, step.autoscaler, step.kind, step.target)
		left := ""
		for _, name := range []string{"a", "b"} {
			if len(seriesOf(t, desiredReplicasGauge, ns, name)) > 0 {
				left += name
			}
		}
		if left != step.left {
			t.Errorf("%+v: exported of %q", step, left)
		}
	}
}

// The way from a Deployment to a Rollout that the user guide describes: with the Rollout's pods Ready the decisions go on, and the evidence sees no outage. It
// does when the autoscaler names the Rollout too early.
func TestADeploymentThatBecomesARollout(t *testing.T) {
	for ready, outage := range map[int64]bool{5: false, 2: true} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120) // needs 5
		setReplicas(t, f.r, f.req, 5)
		setReadyPods(t, f.r, f.req, 5)
		f.minute(t, 0)
		if st := f.minute(t, 1); st.InOutage {
			t.Fatalf("the Deployment: %+v", st)
		}
		api := onRollout(t, f.r, f.req) // beside the Deployment, with its name and its count
		api.is(f.req, rolloutObj(canaryStrategy, "h1", "h1", 5, ready), rolloutSet("h1", int32(ready)))
		if st := f.minute(t, 2); st.InOutage != outage || len(api.written) > 0 || f.pa(t).Status.ReadyReplicas != int32(ready) {
			t.Errorf("%d of 5 pods Ready: outage %v, wrote %v, %d Ready", ready, st.InOutage, api.written, f.pa(t).Status.ReadyReplicas)
		}
		api.is(f.req, rolloutObj(canaryStrategy, "h1", "h1", 5, 5), rolloutSet("h1", 5))
		f.minute(t, 3)
		if st := f.minute(t, 4); st.InOutage || len(st.Outages) > 0 != outage {
			t.Errorf("%d of 5 pods Ready, and later all: %+v", ready, st)
		}
	}
}

// What the status says of the former target goes when the autoscaler names another one, also when that one cannot be read or not be written: kubectl get pa would
// show healthy numbers under its name. After a failed look at its own target the status keeps what was seen last.
func TestAnotherTargetHasNothingOfTheFormerOne(t *testing.T) {
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "argoproj.io", Resource: "rollouts"}, "web", errors.New("no"))
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000") // needs 5
	ctx := context.Background()
	point := func(ref *autoscalerv1alpha1.ScaleTargetRef, deployment autoscalerv1alpha1.TargetDeployment) {
		t.Helper()
		a := getPA(t, r, req)
		a.Spec.ScaleTargetRef, a.Spec.TargetDeployment = ref, deployment
		if err := r.Update(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	const nothing = "  : 0 of 0, 0 0 0, applied 0 false"
	numbers := func(when, reason, want string) {
		t.Helper()
		reconcileOnce(t, r, req)
		st := getPA(t, r, req).Status
		got := fmt.Sprintf("%s %s %s: %d of %d, %d %d %d, applied %d %v", st.TargetKind, strings.ReplaceAll(st.TargetName, req.Name, "web"), strings.TrimSuffix(st.TargetUID, req.Name),
			st.ReadyReplicas, st.CurrentReplicas, st.CalculatedReplicas, st.PredictedReplicas, st.StabilizedReplicas, st.AppliedReplicas, st.LastScaleTime != nil)
		if c := condition(t, r, req.NamespacedName, "Ready"); got != want || c.Reason != reason || len(st.Conflicts) > 0 {
			t.Errorf("%s: %q, want %q; %s, %+v", when, got, want, c.Reason, st.Conflicts)
		}
		for _, g := range []*prometheus.GaugeVec{currentRpmGauge, desiredReplicasGauge} {
			if _, exported := gaugeValue(t, g, req.Name, req.Namespace); exported != (want != nothing) {
				t.Errorf("%s: a series of the target is exported: %v", when, exported)
			}
		}
	}
	numbers("a write", "ReconcileCompleted", "Deployment web uid-: 1 of 1, 5 5 5, applied 5 true")
	numbers("the next look", "ReconcileCompleted", "Deployment web uid-: 5 of 5, 5 5 5, applied 5 true")

	api := onRollout(t, r, req) // the same name
	api.answer = forbidden
	numbers("the Rollout may not be read", "RolloutUnreadable", nothing)
	numbers("and not at the next look either", "RolloutUnreadable", nothing)
	api.answer = nil
	api.is(req, rolloutObj(canaryStrategy, "h1", "h1", 4, 4), rolloutSet("h1", 4))
	numbers("the Rollout", "ReconcileCompleted", "Rollout web ro-uid: 4 of 4, 5 5 5, applied 5 true")
	api.answer = context.DeadlineExceeded
	numbers("the Rollout cannot be read for a moment", "RolloutUnreadable", "Rollout web ro-uid: 4 of 4, 5 5 5, applied 5 true")
	api.answer = nil
	point(&autoscalerv1alpha1.ScaleTargetRef{APIVersion: "argoproj.io/v1alpha1", Kind: "Rollout", Name: "wbe"}, autoscalerv1alpha1.TargetDeployment{})
	numbers("a wrong name", "RolloutNotFound", nothing)
	point(nil, autoscalerv1alpha1.TargetDeployment{Name: req.Name, Namespace: req.Namespace})
	numbers("the Deployment again", "ReconcileCompleted", "Deployment web uid-: 5 of 5, 5 5 5, applied 0 false")

	// A status from before there was a kind in it is about a Deployment, nobody knows which one.
	older := func() {
		t.Helper()
		a := getPA(t, r, req)
		a.Status.TargetKind, a.Status.TargetName = "", ""
		if err := r.Status().Update(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	older()
	wrapClient(r, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, deployment := obj.(*appsv1.Deployment); deployment {
			return context.DeadlineExceeded
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	numbers("an older status, and its Deployment cannot be read for a moment", "DeploymentNotFound", "  uid-: 5 of 5, 5 5 5, applied 0 false")
	api = onRollout(t, r, req)
	api.answer = forbidden
	numbers("an older status, and now a Rollout that may not be read", "RolloutUnreadable", nothing)
}
