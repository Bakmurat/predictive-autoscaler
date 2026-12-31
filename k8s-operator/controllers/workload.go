package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

const (
	podTemplateHashLabel = "pod-template-hash"
	revisionAnnotation   = "deployment.kubernetes.io/revision"
	deploymentKind       = "Deployment"
	rolloutHashLabel     = "rollouts-pod-template-hash"
)

// rolloutGVK is the kind of an Argo Rollout. The operator has no Go type for it, and a cluster may not serve it.
var rolloutGVK = schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "Rollout"}

// workload is the target of an autoscaler as one read found it. What kind of object that is, and in which field a spec names it, is known in this
// file only (TestOnlyOneFileKnowsWhatATargetIs): another kind needs another function like deploymentWorkload, and nothing else in the operator
// looks at its object.
type workload struct {
	Group, Kind, Namespace, Name string
	UID                          types.UID
	Replicas                     int32 // the desired count; 0 is a pause
	Ready                        int32 // the pods that serve, as the object's status counts them
	// For the check alone: the status is of an earlier generation, so nothing of it need hold; and pods run that do not have the present pod template, because a release is
	// under way, stuck, paused or given up.
	Behind, Mixed bool
	// Neither of these is part of a decision: a target that is being deleted is scaled like any other.
	Generation        int64
	DeletionTimestamp *metav1.Time
	// Selector finds its ReplicaSets and their pods. SelectorErr says why nothing can be looked for.
	Selector    labels.Selector
	SelectorErr error
	// IsCurrent says of a ReplicaSet that the workload controls whether it is the one of the present pod template. The hash label is no part of a
	// template: the controller adds it to the ReplicaSet's copy, to tell the templates apart.
	IsCurrent func(*appsv1.ReplicaSet) bool
	// Serves says how many pods of such a ReplicaSet the requests need that it gets, for a kind that runs several versions in a release: 0 when users do
	// not reach it. More pods than that are idle, and must not hide that another version is out. It is not rounded: half the requests of 3 pods need 1.5,
	// and one Ready pod of each of two such versions are two that serve. nil: users reach all pods alike.
	Serves func(*appsv1.ReplicaSet) float64
	// Releasing: a release has not made the present pod template the stable one, or not yet. The next pod may be of either.
	Releasing bool
	// Blocked says why the controller creates no pods: QuotaExceeded, FailedCreate, InvalidSpec, CanaryHalted, ActiveVersionNotScaled, ControllerBehind
	// or "" (it does).
	Blocked, BlockedMsg string
	// Serving is the active version of a blue-green Rollout: it alone has the traffic ("": every pod may have some). The pods of a preview are not its, and use CPU, too.
	Serving string
	// Preview, for the check alone: the present pod template is not that of the active version, so a blue-green release waits for its promotion.
	Preview bool
	// Hold says why no count may be written now ("": one may). It would keep the workload's controller from ending a release that somebody gives up.
	Hold string

	object client.Object // what was read, for the client alone (objectCopy)
}

// objectCopy is what the client addresses the scale subresource by. A client may refresh the object that it is given.
func (w *workload) objectCopy() client.Object { return w.object.DeepCopyObject().(client.Object) }

// targetRef is what the autoscaler's spec names as its target. The namespace is as written there, also when it is empty; a scaleTargetRef has none, it
// means the autoscaler's own.
func targetRef(a *autoscalerv1alpha1.PredictiveAutoscaler) types.NamespacedName {
	if ref := a.Spec.ScaleTargetRef; ref != nil {
		return types.NamespacedName{Namespace: a.Namespace, Name: ref.Name}
	}
	return types.NamespacedName{Namespace: a.Spec.TargetDeployment.Namespace, Name: a.Spec.TargetDeployment.Name}
}

// foreignTarget says why the target is not read ("": it is). It must be in the autoscaler's own namespace: a namespace-scoped cache could otherwise hide
// another autoscaler of the same target from the coexistence check.
func foreignTarget(a *autoscalerv1alpha1.PredictiveAutoscaler) string {
	if ref := targetRef(a); ref.Namespace != "" && ref.Namespace != a.Namespace {
		return fmt.Sprintf("targetDeployment.namespace %q differs from the autoscaler's namespace %q", ref.Namespace, a.Namespace)
	}
	return ""
}

// targetKind is the kind of that target.
func targetKind(a *autoscalerv1alpha1.PredictiveAutoscaler) string {
	if ref := a.Spec.ScaleTargetRef; ref != nil {
		return ref.Kind
	}
	return deploymentKind
}

// readyPodsSeries is where kube-state-metrics has the number of the target's Ready pods. It is empty for a Rollout: kube-state-metrics knows none, and a
// Deployment of the same name is another workload.
func readyPodsSeries(a *autoscalerv1alpha1.PredictiveAutoscaler) string {
	if targetKind(a) == rolloutGVK.Kind {
		return ""
	}
	ref := targetRef(a)
	return fmt.Sprintf("kube_deployment_status_replicas_ready{namespace=%q,deployment=%q}", ref.Namespace, ref.Name)
}

// describesTarget says whether the status is about the target that the spec names now. A status without a kind is from an operator that knew Deployments only,
// and does not say which one it was.
func describesTarget(a *autoscalerv1alpha1.PredictiveAutoscaler) bool {
	if a.Status.TargetKind == "" {
		return a.Status.TargetUID == "" || targetKind(a) == deploymentKind
	}
	return a.Status.TargetKind == targetKind(a) && a.Status.TargetName == targetRef(a).Name
}

// readTarget reads the target for a decision. The cache has the Deployments. A Rollout is asked of the API server each time: reading it through the cache
// would start an informer, which never gets ready in a cluster that does not serve the kind or does not let the operator list it.
func (r *PredictiveAutoscalerReconciler) readTarget(ctx context.Context, kind string, ref types.NamespacedName) (*workload, error) {
	if kind != rolloutGVK.Kind {
		return readWorkload(ctx, r.Client, kind, ref)
	}
	ctx, cancel := context.WithTimeout(ctx, startupListTimeout)
	defer cancel()
	return readWorkload(ctx, r.reader(), kind, ref)
}

// mapperTimeout is the longest that the client library waits when it asks the API server for a kind that it does not know yet.
const mapperTimeout = 5 * time.Second

// NewRESTMapper is the manager's (ctrl.Options.MapperProvider). The library asks for a kind when it first meets it, without a deadline and with its lock held:
// while such a question hangs, no autoscaler is decided. Here it ends after mapperTimeout, and for a Rollout there is none.
func NewRESTMapper(cfg *rest.Config, c *http.Client) (meta.RESTMapper, error) {
	bounded := *c
	bounded.Timeout = mapperTimeout
	m, err := apiutil.NewDynamicRESTMapper(cfg, &bounded)
	return knowsRollouts{m}, err
}

// knowsRollouts has the answer for a Rollout, which a cluster need not serve: the library would ask again at every decision about one.
type knowsRollouts struct{ meta.RESTMapper }

func (m knowsRollouts) RESTMapping(kind schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	if kind == rolloutGVK.GroupKind() {
		return &meta.RESTMapping{Resource: rolloutGVK.GroupVersion().WithResource("rollouts"), GroupVersionKind: rolloutGVK, Scope: meta.RESTScopeNamespace}, nil
	}
	return m.RESTMapper.RESTMapping(kind, versions...)
}

// readWorkload reads the target through rd. The error is the reader's own: targetFailure says what it means.
func readWorkload(ctx context.Context, rd client.Reader, kind string, ref types.NamespacedName) (*workload, error) {
	if kind == rolloutGVK.Kind {
		ro := &unstructured.Unstructured{}
		ro.SetGroupVersionKind(rolloutGVK)
		if err := rd.Get(ctx, ref, ro); err != nil {
			return nil, err
		}
		return rolloutWorkload(ro)
	}
	dep := &appsv1.Deployment{}
	if err := rd.Get(ctx, ref, dep); err != nil {
		return nil, err
	}
	return deploymentWorkload(dep), nil
}

// said is an error in the words of this program alone, and asked one that says what was asked before it gives the answer. The check shows only these words, for it does
// not know who has written the others.
type (
	said  string
	asked struct {
		what string
		error
	}
)

func (s said) Error() string  { return string(s) }
func (a asked) Error() string { return a.what + ": " + a.error.Error() }
func (a asked) Unwrap() error { return a.error }

// targetFailure is what a failed read of the target says: the reason and the message of the conditions, and whether it proves that there is no target.
func targetFailure(kind, name string, err error) (reason, message string, absent bool) {
	switch {
	case name == "": // the API server lets no such autoscaler in, but an older CRD drops the scaleTargetRef of one that is stored
		return "DeploymentNotFound", "the autoscaler names no target: write scaleTargetRef or targetDeployment into it (a CRD from before revision 12 drops scaleTargetRef)", true
	case kind != rolloutGVK.Kind:
		return "DeploymentNotFound", err.Error(), errors.IsNotFound(err)
	case meta.IsNoMatchError(err), errors.IsNotFound(err) && errors.HasStatusCause(err, metav1.CauseTypeUnexpectedServerResponse): // the path, not the object
		return "RolloutUnreadable", "the cluster does not serve Rollouts (" + rolloutGVK.GroupVersion().String() + "), so Argo Rollouts is not installed: " + err.Error(), true
	case errors.IsNotFound(err):
		return "RolloutNotFound", err.Error(), true
	case errors.IsForbidden(err):
		return "RolloutUnreadable", "the operator is not allowed to read Rollouts here; the chart grants it with operator.rbac.argoRollouts: true: " + err.Error(), false
	}
	return "RolloutUnreadable", "the Rollout could not be read: " + err.Error(), false
}

func deploymentWorkload(dep *appsv1.Deployment) *workload {
	w := &workload{Group: appsv1.GroupName, Kind: deploymentKind, Namespace: dep.Namespace, Name: dep.Name, UID: dep.UID, Replicas: 1,
		Ready: dep.Status.ReadyReplicas, Behind: dep.Status.ObservedGeneration != dep.Generation, Mixed: dep.Status.UpdatedReplicas < dep.Status.Replicas, Generation: dep.Generation, DeletionTimestamp: dep.DeletionTimestamp, object: dep}
	if dep.Spec.Replicas != nil { // absent means 1, and the API server writes that into every Deployment
		w.Replicas = *dep.Spec.Replicas
	}
	if w.Selector, w.SelectorErr = metav1.LabelSelectorAsSelector(dep.Spec.Selector); w.SelectorErr == nil && w.Selector.Empty() {
		w.SelectorErr = fmt.Errorf("the Deployment has an empty selector")
	}
	// Its ReplicaSet for the present template has the Deployment's template, and its revision when it records one.
	revision := dep.Annotations[revisionAnnotation]
	w.IsCurrent = func(rs *appsv1.ReplicaSet) bool {
		return sameTemplate(rs, dep) && (revision == "" || rs.Annotations[revisionAnnotation] == revision)
	}
	for _, c := range dep.Status.Conditions {
		if c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue {
			w.Blocked, w.BlockedMsg = createFailure(c.Reason, c.Message)
		}
	}
	return w
}

// createFailure is why a ReplicaSet cannot create its pods, in the words of its controller.
func createFailure(reason, message string) (blocked, msg string) {
	if strings.Contains(message, "exceeded quota") || strings.Contains(strings.ToLower(reason), "quota") {
		return "QuotaExceeded", message
	}
	return "FailedCreate", message
}

// sameTemplate compares a ReplicaSet's pod template with the Deployment's, ignoring the pod-template-hash label the
// Deployment controller adds to the ReplicaSet's copy.
func sameTemplate(rs *appsv1.ReplicaSet, dep *appsv1.Deployment) bool {
	t := rs.Spec.Template.DeepCopy()
	delete(t.Labels, podTemplateHashLabel)
	if len(t.Labels) == 0 {
		t.Labels = nil
	}
	d := dep.Spec.Template.DeepCopy()
	if len(d.Labels) == 0 {
		d.Labels = nil
	}
	return apiequality.Semantic.DeepEqual(*t, *d)
}

// rolloutObject is what the operator reads of an Argo Rollout (checked against the source of v1.9.1).
type rolloutObject struct {
	Spec struct {
		Replicas *int32 `json:"replicas"`
		Paused   bool   `json:"paused"`
		Strategy struct {
			Canary *struct {
				TrafficRouting     *struct{} `json:"trafficRouting"`
				DynamicStableScale bool      `json:"dynamicStableScale"`
			} `json:"canary"`
			BlueGreen *struct{} `json:"blueGreen"`
		} `json:"strategy"`
	} `json:"spec"`
	Status struct {
		ObservedGeneration interface{} `json:"observedGeneration"` // the last one that its controller has seen: a string, a number in older records

		ReadyReplicas   int32              `json:"readyReplicas"`
		HPAReplicas     int32              `json:"HPAReplicas"`     // the pods that exist
		UpdatedReplicas int32              `json:"updatedReplicas"` // those of the present pod template
		Selector        string             `json:"selector"`
		CurrentPodHash  string             `json:"currentPodHash"`
		StableRS        string             `json:"stableRS"`
		Abort           bool               `json:"abort"`
		Conditions      []metav1.Condition `json:"conditions"`
		PauseConditions []struct {
			Reason string `json:"reason"`
		} `json:"pauseConditions"`
		Canary struct {
			Weights *struct {
				Canary rolloutShare `json:"canary"`
				Stable rolloutShare `json:"stable"`
			} `json:"weights"`
		} `json:"canary"`
		BlueGreen struct {
			ActiveSelector string `json:"activeSelector"` // the version that the active service selects
		} `json:"blueGreen"`
	} `json:"status"`
}

// rolloutShare is the part of the requests that a router sends to the pods of one template.
type rolloutShare struct {
	PodTemplateHash string `json:"podTemplateHash"`
	Weight          int32  `json:"weight"`
}

func rolloutWorkload(u *unstructured.Unstructured) (*workload, error) {
	var ro rolloutObject
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &ro); err != nil {
		return nil, asked{"the Rollout has another form than this operator knows", err}
	}
	st, canary := ro.Status, ro.Spec.Strategy.Canary
	w := &workload{Group: rolloutGVK.Group, Kind: rolloutGVK.Kind, Namespace: u.GetNamespace(), Name: u.GetName(), UID: u.GetUID(), Replicas: 1,
		Ready: st.ReadyReplicas, Behind: fmt.Sprint(st.ObservedGeneration) != strconv.FormatInt(u.GetGeneration(), 10), Mixed: st.StableRS != "" && st.CurrentPodHash != st.StableRS, Generation: u.GetGeneration(), DeletionTimestamp: u.GetDeletionTimestamp(), Releasing: st.CurrentPodHash != st.StableRS, object: u}
	if ro.Spec.Replicas != nil {
		w.Replicas = *ro.Spec.Replicas
	}
	// The spec has no selector with a workloadRef. The status has one for both strategies; a blue-green one selects the active ReplicaSet alone.
	if w.Selector, w.SelectorErr = labels.Parse(st.Selector); st.Selector == "" {
		w.SelectorErr = fmt.Errorf("the Rollout has no status.selector yet: its controller has not reported on it")
	} else if w.SelectorErr != nil {
		w.SelectorErr = fmt.Errorf("the Rollout's status.selector %q cannot be read: %w", st.Selector, w.SelectorErr)
	}
	w.IsCurrent = func(rs *appsv1.ReplicaSet) bool {
		return st.CurrentPodHash != "" && rs.Labels[rolloutHashLabel] == st.CurrentPodHash
	}
	// With a router the stable version keeps all its pods while the requests move to the new one. The shares say nothing before the first version is stable,
	// and they stay in the status when the strategy changes to one without a router.
	routed := canary != nil && canary.TrafficRouting != nil && st.Canary.Weights != nil && st.StableRS != ""
	share, all := map[string]int64{}, int64(0) // of the requests, by version
	if routed {
		for _, to := range []rolloutShare{st.Canary.Weights.Canary, st.Canary.Weights.Stable} {
			weight := int64(max(to.Weight, 0))
			share[to.PodTemplateHash] += weight
			all += weight
		}
	}
	w.Serves = func(rs *appsv1.ReplicaSet) float64 {
		part := share[rs.Labels[rolloutHashLabel]]
		switch {
		case !routed:
			return math.Inf(1)
		case part == 0:
			return 0
		}
		return float64(part*int64(w.Replicas)) / float64(all)
	}
	// At a pause step the controller follows a new count. In a canary that is halted it does not (rollout/canary.go, reconcileCanaryReplicaSets), though
	// Argo's documentation says of spec.paused that scaling goes on.
	halted, pods := "", st.HPAReplicas
	if w.Releasing && canary != nil && canary.TrafficRouting != nil && !canary.DynamicStableScale {
		pods -= st.UpdatedReplicas // the stable version alone has to have the whole count
	}
	if ro.Spec.Paused {
		halted = "spec.paused is true"
	}
	for _, p := range st.PauseConditions {
		if p.Reason == "InconclusiveAnalysisRun" {
			halted = "an analysis was inconclusive"
		}
	}
	active := ""
	if ro.Spec.Strategy.BlueGreen != nil {
		active = st.BlueGreen.ActiveSelector
		w.Serving, w.Preview = active, active != st.CurrentPodHash
	}
	// What a release brought and still gets requests, although it was given up: aborted, or the stable pod template is the present one again.
	givenUp := active
	if routed && st.Canary.Weights.Canary.Weight > 0 {
		givenUp = st.Canary.Weights.Canary.PodTemplateHash
	}
	if st.StableRS == "" || givenUp == st.StableRS || w.Releasing && !st.Abort {
		givenUp = ""
	}
	// The controller compares the count with the one that it noted on its ReplicaSets before it does anything else (rollout/sync.go, isScalingEvent). In a halted
	// canary it notes none: after a write it comes to nothing else any more, neither to an abort nor to the old pod template. And a version that was given up
	// gets requests until all pods of the present count are Ready: those of the stable version (rollout/trafficrouting.go, checkReplicasAvailable), but after
	// the abort of a blue-green release its own (rollout/service.go, reconcileActiveService). Each write begins that wait again. An aborted blue-green version
	// gets no more pods for it while abortScaleDownDelaySeconds runs, and loses all of them then (rollout/replicaset.go, reconcileNewReplicaSet).
	switch {
	case halted != "" && canary != nil:
		w.Hold = "the canary is halted (" + halted + "). It follows no new replica count, and with one its controller would not act on an abort or a rollback either"
	case givenUp != "" && givenUp == active && st.HPAReplicas == 0: // it was raised right before the abort, and its new pods started too slowly (argo-rollouts issue 5123)
		w.Hold = "version " + givenUp + " was given up and still gets requests, but it has no pods any more. Its controller leaves it so: put the stable pod template back"
	case givenUp != "" && givenUp == active && w.Releasing:
		w.Hold = "version " + givenUp + " was given up and still gets requests. They go back to the stable version when all pods of version " + givenUp +
			" for the present replica count are Ready, and a new count could keep that from ever happening. If one of them does not get Ready, put the stable pod template back"
	case givenUp != "":
		w.Hold = "version " + givenUp + " was given up and still gets requests. They go back to the stable version when all pods of the present replica count are " +
			"Ready, and a new count would begin that wait again"
	}
	invalid, failure := meta.FindStatusCondition(st.Conditions, "InvalidSpec"), meta.FindStatusCondition(st.Conditions, "ReplicaFailure")
	switch {
	case invalid != nil && invalid.Status == metav1.ConditionTrue: // the rest of the status is from before
		w.Blocked, w.BlockedMsg = "InvalidSpec", "its controller ignores the Rollout until this is put right: "+invalid.Message
	case failure != nil && failure.Status == metav1.ConditionTrue:
		w.Blocked, w.BlockedMsg = createFailure(failure.Reason, failure.Message)
	case halted != "" && canary != nil && pods < w.Replicas:
		w.Blocked, w.BlockedMsg = "CanaryHalted", halted+": its controller follows no new replica count of a canary before it is resumed, and acts on no abort or "+
			"rollback before that either"
	case active != "" && active != st.StableRS && active != st.CurrentPodHash && pods < w.Replicas:
		w.Blocked, w.BlockedMsg = "ActiveVersionNotScaled", fmt.Sprintf("the active version %s is neither the stable one nor the present one, so its controller leaves "+
			"it at %d pods of %d until another version is active", active, pods, w.Replicas)
	case fmt.Sprint(st.ObservedGeneration) != strconv.FormatInt(w.Generation, 10) && pods < w.Replicas: // it notes a new count within a second
		w.Blocked, w.BlockedMsg = "ControllerBehind", "its controller has not taken note of the present replica count: the controller of Argo Rollouts is probably not running"
	}
	return w, nil
}

// getScale reads the workload's scale subresource. For an unstructured object the client reads only into an unstructured Scale; it writes a typed one, too,
// which has its kind and version from the read.
func (w *workload) getScale(ctx context.Context, c client.SubResourceClient) (*autoscalingv1.Scale, error) {
	scale := &autoscalingv1.Scale{}
	if _, raw := w.object.(runtime.Unstructured); !raw {
		return scale, c.Get(ctx, w.objectCopy(), scale)
	}
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(autoscalingv1.SchemeGroupVersion.WithKind("Scale"))
	if err := c.Get(ctx, w.objectCopy(), u); err != nil {
		return nil, err
	}
	return scale, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, scale)
}

// podTemplate is what the workload's pods are made from. A Rollout may leave its own out and name the workload that has one (workloadRef); of these the operator
// may read the Deployments only.
func (w *workload) podTemplate(ctx context.Context, rd client.Reader) (*corev1.PodTemplateSpec, error) {
	if dep, ok := w.object.(*appsv1.Deployment); ok {
		return &dep.Spec.Template, nil
	}
	var ro struct {
		Spec struct {
			Template    corev1.PodTemplateSpec `json:"template"`
			WorkloadRef *struct {
				Kind string `json:"kind"`
				Name string `json:"name"`
			} `json:"workloadRef"`
		} `json:"spec"`
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(w.object.(runtime.Unstructured).UnstructuredContent(), &ro); err != nil {
		return nil, asked{"the pod template has another form than this operator knows", err}
	}
	ref := ro.Spec.WorkloadRef
	switch {
	case ref == nil && len(ro.Spec.Template.Spec.Containers) == 0:
		return nil, said("the " + w.Kind + " has no pod template")
	case ref == nil:
		return &ro.Spec.Template, nil
	case ref.Kind != deploymentKind:
		return nil, said("the " + w.Kind + " takes its pod template from another kind of object than a Deployment (workloadRef), which the operator may not read")
	}
	dep := &appsv1.Deployment{}
	if err := rd.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: ref.Name}, dep); err != nil {
		return nil, asked{"the " + w.Kind + " takes its pod template from a Deployment (workloadRef)", err}
	}
	return &dep.Spec.Template, nil
}

// countRecord is what the object shows of who sets its replica count, beside those who scale it.
//
// The API server notes who set which field (metadata.managedFields). For a server-side apply these are the fields of its manifest. For any other request they are
// only what it changed (and for the one that created a Deployment without a count also the default, 1; a Rollout has no such default, Argo's controller writes the 1).
// So a chart whose number was the present one when it was applied has left no trace. Whoever scales the workload to another number takes the field over from who had it
// (when nobody had it, that is not noted), and from then on nothing shows whether a manifest has it, unless it was applied on the client's side: kubectl, and Argo CD by
// default, keep that manifest in an annotation. (TestEnvtestTheCheckOnARealAPIServer asks a real API server for all of this.)
type countRecord struct {
	applied, written []string // who has it in a manifest applied on the server's side, and who wrote it in another way
	unseen           []string // who has written to the object, and may have it in a chart or a manifest that does not show
	scaled           bool     // somebody has taken the field over by scaling
	manifest         bool     // there is a manifest that was applied on the client's side,
	manifestCount    *int32   // and with this count (nil: it has none),
	noNumber         bool     // or with the field and nothing in it: kubectl then takes the count away, and the default 1 comes back
	unknown          bool     // the object has no such notes at all
}

// byHand is a change of single fields with kubectl, for which there is no manifest that somebody applies again.
var byHand = regexp.MustCompile(`^kubectl-(annotate|autoscale|edit|label|patch|rollout|scale|set)$`)

func (w *workload) countRecord() (r countRecord, err error) {
	const annotation = "kubectl.kubernetes.io/last-applied-configuration"
	if raw, ok := w.object.GetAnnotations()[annotation]; ok {
		var m struct {
			Spec struct {
				Replicas json.RawMessage `json:"replicas"` // nil: the field is not there, which an int32 would not tell from an empty one
			} `json:"spec"`
		}
		err := json.Unmarshal([]byte(raw), &m)
		if err == nil && m.Spec.Replicas != nil {
			err = json.Unmarshal(m.Spec.Replicas, &r.manifestCount)
		}
		if err != nil {
			return r, said("the annotation " + annotation + " cannot be read")
		}
		// For another kind than those of Kubernetes an empty field that was there before is no difference, and kubectl sends nothing.
		r.manifest, r.noNumber = true, m.Spec.Replicas != nil && r.manifestCount == nil && w.Kind == deploymentKind
	}
	type entry struct{ manager, who string }
	var applied, updated, wrote []entry // on the server's side without the count, otherwise without it, and otherwise with it
	keeper, helm := "", false
	for _, m := range w.object.GetManagedFields() {
		var owns struct {
			Metadata struct {
				Annotations map[string]json.RawMessage `json:"f:annotations"`
			} `json:"f:metadata"`
			Spec struct {
				Replicas json.RawMessage `json:"f:replicas"`
			} `json:"f:spec"`
		}
		if m.FieldsV1 == nil || m.Subresource == "status" || m.Manager == "kube-controller-manager" && m.Subresource == "" || w.Kind == rolloutGVK.Kind && m.Manager == "rollouts-controller" {
			continue
		}
		if err := json.Unmarshal(m.FieldsV1.Raw, &owns); err != nil {
			return r, said("metadata.managedFields cannot be read")
		}
		who := fmt.Sprintf("%q (%s", m.Manager, m.Operation)
		if m.Time != nil { // of its last change to the object, whatever that was of
			who += ", its last change " + m.Time.UTC().Format("2006-01-02 15:04 UTC")
		}
		by := entry{m.Manager, who + ")"}
		if _, keeps := owns.Metadata.Annotations["f:"+annotation]; keeps {
			keeper = m.Manager
		}
		helm = helm || m.Manager == "helm"
		switch has := owns.Spec.Replicas != nil; {
		case m.Subresource == "scale":
			r.scaled = true
		case m.Operation == metav1.ManagedFieldsOperationApply && has:
			r.applied = append(r.applied, by.who)
		case m.Operation == metav1.ManagedFieldsOperationApply:
			applied = append(applied, by)
		case has:
			wrote = append(wrote, by)
		case !byHand.MatchString(m.Manager):
			updated = append(updated, by)
		}
	}
	if r.scaled { // it may have been theirs before that
		updated = append(applied, updated...)
	}
	for _, by := range wrote {
		if by.manager != keeper || !r.manifest { // the manifest says of its keeper whether the count is in it or a default
			r.written = append(r.written, by.who)
		}
	}
	for _, by := range updated { // `kubectl apply set-last-applied` takes the annotation over from `kubectl apply`, whose next run goes by it
		if by.manager != keeper && by.manager != "kubectl-client-side-apply" || !r.manifest {
			r.unseen = append(r.unseen, by.who)
		}
	}
	if name := w.object.GetAnnotations()["meta.helm.sh/release-name"]; name != "" && !helm {
		r.unseen = append(r.unseen, "a Helm release")
	}
	r.unknown = len(w.object.GetManagedFields()) == 0
	return r, nil
}
