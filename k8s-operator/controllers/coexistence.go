package controllers

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Coexistence (plan item #3, user decision 2026-10-09: another scaler on the same target → REFUSE).
//
// Exactly one controller may own the replica count of a target. Before every write the operator re-reads, through an
// uncached reader, every other replica writer that can have the same target, of its kind and group, and refuses to write while one exists:
//   - a HorizontalPodAutoscaler whose scaleTargetRef is the target (KEDA's generated HPA included, whatever its name);
//   - a KEDA ScaledObject on the target, unless it is paused with autoscaling.keda.sh/paused: "true" (a
//     paused-replicas annotation makes KEDA set that count: a writer). The generated HPA of a paused ScaledObject is
//     removed by KEDA; while it still exists the HPA check above reports it;
//   - another PredictiveAutoscaler in Active mode on the same target (both refuse; no ownership policy is implied);
//   - any PredictiveAutoscaler of the legacy API group (autoscaler.example.com, before v0.1.0) on the Deployment, in any
//     namespace: no released legacy operator has a Recommend mode (it writes on every reconcile and may target another
//     namespace), so whatever its spec says it is a writer (Codex task-08 r23/r24; see docs/upgrading.md).
// A VerticalPodAutoscaler in any mode except Off is reported as a warning: it changes the pods' resource requests but
// does not own the replica count.
//
// KEDA, the VPA and the legacy group are optional APIs. One counts as absent only when a fresh discovery succeeds and shows it is not
// served (the group is not served, or its version is served without the resource). A served group without the expected
// version, a failed discovery, or any error reading a served API makes the check fail, which blocks writes like a
// conflict (Codex task-08 r05: a 404 alone is no proof of absence). The checks are not atomic across resources; they
// run again before every write, within coexistenceTimeout.

// coexistenceTimeout bounds the whole check (and identityGuardTimeout the guard): a stalled API request becomes a hold. The
// latter also bounds the read of an autoscaler past the cache (stored), without which there is no decision.
var (
	coexistenceTimeout   = 10 * time.Second
	identityGuardTimeout = 5 * time.Second
)

type optionalAPI struct {
	gv       schema.GroupVersion
	resource string
	listKind string
}

var (
	kedaScaledObjects = optionalAPI{schema.GroupVersion{Group: "keda.sh", Version: "v1alpha1"}, "scaledobjects", "ScaledObjectList"}
	vpaObjects        = optionalAPI{schema.GroupVersion{Group: "autoscaling.k8s.io", Version: "v1"}, "verticalpodautoscalers", "VerticalPodAutoscalerList"}
	legacyAutoscalers = optionalAPI{schema.GroupVersion{Group: autoscalerv1alpha1.LegacyGroup, Version: "v1alpha1"}, "predictiveautoscalers", "PredictiveAutoscalerList"}
)

// APIDiscovery is the part of API discovery the check needs, bounded by the check's context (client-go's
// DiscoveryClient methods of this version use context.TODO() internally, so the check's deadline would not apply).
type APIDiscovery interface {
	ServerGroups(ctx context.Context) (*metav1.APIGroupList, error)
	ServerResourcesForGroupVersion(ctx context.Context, groupVersion string) (*metav1.APIResourceList, error)
}

// RESTDiscovery reads /apis and /apis/<group>/<version> uncached through a REST client configured for discovery
// (discovery.DiscoveryClient.RESTClient()).
type RESTDiscovery struct{ Client rest.Interface }

func (d RESTDiscovery) ServerGroups(ctx context.Context) (*metav1.APIGroupList, error) {
	var l metav1.APIGroupList
	if err := d.Client.Get().AbsPath("/apis").Do(ctx).Into(&l); err != nil {
		return nil, err
	}
	return &l, nil
}

func (d RESTDiscovery) ServerResourcesForGroupVersion(ctx context.Context, groupVersion string) (*metav1.APIResourceList, error) {
	var l metav1.APIResourceList
	if err := d.Client.Get().AbsPath("/apis", groupVersion).Do(ctx).Into(&l); err != nil {
		return nil, err
	}
	return &l, nil
}

// finish sorts the writers and derives their String() forms.
func (w *writerCheck) finish() {
	sort.Slice(w.Writers, func(i, j int) bool { return w.Writers[i].String() < w.Writers[j].String() })
	w.Conflicts = nil
	for _, x := range w.Writers {
		w.Conflicts = append(w.Conflicts, x.String())
	}
}

type writerCheck struct {
	Writers    []autoscalerv1alpha1.ReplicaWriter // every other replica writer on the target, sorted by String()
	Conflicts  []string                           // their String() forms (conditions, events, the decision ledger)
	Warnings   []string                           // "Kind/name (mode)" of VerticalPodAutoscalers that change the target's pods
	VPAChecked bool                               // the VPA part completed (Warnings is meaningful)
}

// servedAPIs returns, from one fresh discovery, whether each optional API is served. d == nil (unit tests with a fake
// client) treats every optional API as served, so it is listed and any error fails the check.
func servedAPIs(ctx context.Context, d APIDiscovery, apis ...optionalAPI) (map[optionalAPI]bool, error) {
	out := map[optionalAPI]bool{}
	if d == nil {
		for _, a := range apis {
			out[a] = true
		}
		return out, nil
	}
	groups, err := d.ServerGroups(ctx)
	if err != nil {
		return nil, asked{"API discovery", err}
	}
	for _, a := range apis {
		served, err := apiServed(ctx, d, groups, a)
		if err != nil {
			return nil, err
		}
		out[a] = served
	}
	return out, nil
}

func apiServed(ctx context.Context, d APIDiscovery, groups *metav1.APIGroupList, a optionalAPI) (bool, error) {
	var group *metav1.APIGroup
	for i := range groups.Groups {
		if groups.Groups[i].Name == a.gv.Group {
			group = &groups.Groups[i]
		}
	}
	if group == nil {
		return false, nil // a successful discovery without the group: not installed
	}
	hasVersion := false
	for _, v := range group.Versions {
		hasVersion = hasVersion || v.Version == a.gv.Version
	}
	if !hasVersion {
		return false, said(fmt.Sprintf("API group %s is served without version %s, which this operator reads", a.gv.Group, a.gv.Version))
	}
	resources, err := d.ServerResourcesForGroupVersion(ctx, a.gv.String())
	if err != nil {
		return false, asked{"API discovery of " + a.gv.String(), err}
	}
	for _, r := range resources.APIResources {
		if r.Name == a.resource {
			return true, nil
		}
	}
	return false, nil // the group/version is served without this resource
}

// isNamedBy says whether another object's reference is to this workload: the same name, kind and group. A ScaledObject may leave
// the kind out, which means a Deployment, and a reference without a version is taken for one to the workload's group.
func (w *workload) isNamedBy(kind, apiVersion, name string) bool {
	if kind == "" {
		kind = deploymentKind
	}
	if name != w.Name || kind != w.Kind {
		return false
	}
	if apiVersion == "" {
		return true
	}
	gv, err := schema.ParseGroupVersion(apiVersion)
	return err == nil && gv.Group == w.Group
}

func listOptional(ctx context.Context, rd client.Reader, a optionalAPI, ns string) (*unstructured.UnstructuredList, error) {
	l := &unstructured.UnstructuredList{}
	l.SetGroupVersionKind(a.gv.WithKind(a.listKind))
	if err := rd.List(ctx, l, client.InNamespace(ns)); err != nil {
		return nil, asked{"list " + a.resource + "." + a.gv.Group, err}
	}
	return l, nil
}

// otherReplicaWriters lists the replica writers on the target through rd (an uncached reader in production) after a fresh
// discovery of the optional APIs through d.
func otherReplicaWriters(ctx context.Context, rd client.Reader, d APIDiscovery, pa *autoscalerv1alpha1.PredictiveAutoscaler, target *workload) (out writerCheck, err error) {
	defer out.finish() // also on a failed check: the writers found before the failure are reported
	ns := client.InNamespace(target.Namespace)

	served, err := servedAPIs(ctx, d, kedaScaledObjects, vpaObjects, legacyAutoscalers)
	if err != nil {
		return out, err
	}

	var hpas autoscalingv2.HorizontalPodAutoscalerList
	if err := rd.List(ctx, &hpas, ns); err != nil {
		return out, asked{"list HorizontalPodAutoscalers", err}
	}
	for _, h := range hpas.Items {
		ref := h.Spec.ScaleTargetRef
		if target.isNamedBy(ref.Kind, ref.APIVersion, ref.Name) {
			out.Writers = append(out.Writers, autoscalerv1alpha1.ReplicaWriter{Group: "autoscaling", Kind: "HorizontalPodAutoscaler", Namespace: h.Namespace, Name: h.Name})
		}
	}

	if served[kedaScaledObjects] {
		sos, err := listOptional(ctx, rd, kedaScaledObjects, target.Namespace)
		if err != nil {
			return out, err
		}
		for _, so := range sos.Items {
			kind, _, _ := unstructured.NestedString(so.Object, "spec", "scaleTargetRef", "kind")
			apiVersion, _, _ := unstructured.NestedString(so.Object, "spec", "scaleTargetRef", "apiVersion")
			name, _, _ := unstructured.NestedString(so.Object, "spec", "scaleTargetRef", "name")
			if !target.isNamedBy(kind, apiVersion, name) {
				continue
			}
			ann := so.GetAnnotations()
			if _, fixed := ann["autoscaling.keda.sh/paused-replicas"]; fixed {
				out.Writers = append(out.Writers, autoscalerv1alpha1.ReplicaWriter{Group: "keda.sh", Kind: "ScaledObject", Namespace: so.GetNamespace(), Name: so.GetName(),
					Reason: autoscalerv1alpha1.WriterReasonPausedReplicas})
			} else if ann["autoscaling.keda.sh/paused"] != "true" {
				out.Writers = append(out.Writers, autoscalerv1alpha1.ReplicaWriter{Group: "keda.sh", Kind: "ScaledObject", Namespace: so.GetNamespace(), Name: so.GetName()})
			}
		}
	}

	var pas autoscalerv1alpha1.PredictiveAutoscalerList
	if err := rd.List(ctx, &pas, client.InNamespace(pa.Namespace)); err != nil {
		return out, asked{"list PredictiveAutoscalers", err}
	}
	for _, o := range pas.Items {
		if o.UID == pa.UID && o.Name == pa.Name {
			continue
		}
		ref := targetRef(&o)
		if ref.Namespace == "" {
			ref.Namespace = o.Namespace
		}
		if target.isNamedBy(targetKind(&o), "", ref.Name) && ref.Namespace == target.Namespace && o.Spec.EffectiveMode() == autoscalerv1alpha1.ModeActive {
			out.Writers = append(out.Writers, autoscalerv1alpha1.ReplicaWriter{Group: autoscalerv1alpha1.GroupVersion.Group, Kind: "PredictiveAutoscaler", Namespace: o.Namespace, Name: o.Name})
		}
	}

	if served[legacyAutoscalers] {
		olds, err := listOptional(ctx, rd, legacyAutoscalers, metav1.NamespaceAll)
		if err != nil {
			return out, err
		}
		for _, o := range olds.Items {
			name, _, _ := unstructured.NestedString(o.Object, "spec", "targetDeployment", "name")
			tns, _, _ := unstructured.NestedString(o.Object, "spec", "targetDeployment", "namespace")
			if tns == "" {
				tns = o.GetNamespace()
			}
			if target.isNamedBy(deploymentKind, "", name) && tns == target.Namespace { // that group knows no other kind
				out.Writers = append(out.Writers, autoscalerv1alpha1.ReplicaWriter{Group: autoscalerv1alpha1.LegacyGroup, Kind: "PredictiveAutoscaler", Namespace: o.GetNamespace(), Name: o.GetName(),
					Reason: autoscalerv1alpha1.WriterReasonLegacyAPIGroup})
			}
		}
	}

	if served[vpaObjects] {
		vpas, err := listOptional(ctx, rd, vpaObjects, target.Namespace)
		if err != nil {
			return out, err
		}
		for _, v := range vpas.Items {
			kind, _, _ := unstructured.NestedString(v.Object, "spec", "targetRef", "kind")
			apiVersion, _, _ := unstructured.NestedString(v.Object, "spec", "targetRef", "apiVersion")
			name, _, _ := unstructured.NestedString(v.Object, "spec", "targetRef", "name")
			mode, _, _ := unstructured.NestedString(v.Object, "spec", "updatePolicy", "updateMode")
			if mode == "" {
				mode = "Auto"
			}
			if target.isNamedBy(kind, apiVersion, name) && mode != "Off" && !(pa != nil && hasCPU(requestsSource(pa)) && leavesTheCPU(&v)) {
				out.Warnings = append(out.Warnings, "VerticalPodAutoscaler/"+v.GetName()+" ("+mode+")")
			}
		}
	}
	out.VPAChecked = true

	sort.Strings(out.Warnings)
	return out, nil
}

// leavesTheCPU: this VerticalPodAutoscaler changes the CPU of no container. It has a policy for all containers ("*"), and each of its policies is switched off or names other resources alone.
func leavesTheCPU(vpa *unstructured.Unstructured) (all bool) {
	policies, _, _ := unstructured.NestedSlice(vpa.Object, "spec", "resourcePolicy", "containerPolicies")
	for _, x := range policies {
		p, _ := x.(map[string]interface{})
		what, says, _ := unstructured.NestedStringSlice(p, "controlledResources")
		if p["mode"] != "Off" && (!says || slices.Contains(what, "cpu")) { // without the field it is both
			return false
		}
		all = all || p["containerName"] == "*"
	}
	return all
}
