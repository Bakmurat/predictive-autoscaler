package controllers

import (
	"cmp"
	"context"
	stderrors "errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// spec.metrics.cpu: the autoscaler goes by the CPU that the pods of its target use, as an HPA does. The demand is that CPU in cores, and one pod can take targetPercent of the CPU that it asks for.
// So nobody has to write a query or to measure a capacity, and a release that asks for another amount of CPU is followed at once. Everything behind that is as with a query of the user's
// own: the operator writes what the field stands for into spec.metrics.requests of the object in its memory (byCPU), and nowhere else. docs/cpu.md says for which applications it is a good measure.

const (
	// presetCPU is what stands there. No stored autoscaler has it: the API server refuses it.
	presetCPU = "cpu"
	// capacitySourceCPU: targetPercent of the CPU that a pod asks for.
	capacitySourceCPU = "cpuTargetPercent"
	asksForNone       = "asks for none (resources.requests.cpu)"
)

// goesByCPU: an autoscaler that says in spec.metrics.requests what to go by keeps to that, as the field for the CPU was ignored before. The older engine has a model for each query, trained by hand.
func goesByCPU(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) bool {
	cpu, req := s.Metrics.CPU, s.Metrics.Requests
	return cpu != nil && cpu.Enabled && s.ForecastEngine() == autoscalerv1alpha1.EngineStatistical &&
		(req == nil || req.Source == nil && req.CapacityPerReplica == nil && req.TargetRPS == 0)
}

// hasCPU says of an object that byCPU has seen whether it goes by the CPU.
func hasCPU(src *autoscalerv1alpha1.MetricSource) bool { return src != nil && src.Preset == presetCPU }

// byCPU writes into the object what spec.metrics.cpu stands for. It says why nobody knows what one pod can take ("": it is known).
func byCPU(a *autoscalerv1alpha1.PredictiveAutoscaler, asked podCPU) (lacks string) {
	req := &autoscalerv1alpha1.RequestsMetric{Source: &autoscalerv1alpha1.MetricSource{Preset: presetCPU}}
	a.Spec.Metrics.Requests = req
	if part := asked.Mean * int64(a.Spec.Metrics.CPU.TargetPercent) / 100; part > 0 {
		req.CapacityPerReplica = resource.NewScaledQuantity(part, resource.Micro)
	}
	return asked.Lacks
}

// podCPU is the CPU that a pod of a workload asks for, in millionths of a core.
type podCPU struct {
	Mean  int64  // of the pods that serve. An HPA reckons with it, so a decision does
	Usual int64  // what most of them ask for. The mean is another one with every pod that a release replaces, and this changes once (podsAsk): the evidence for the forecast goes by it
	Lacks string // why neither is known
}

// atWork is the pods of a workload whose CPU is the demand: those that are Ready, and those that were, for one with too much to do loses its readiness and works on, and the query counts it, too.
// While there is none of these, all that there are, and while there are none, those that end. template is the present pod template (nil: it is not known).
func atWork(pods []corev1.Pod, serving map[types.UID]bool, template *corev1.PodTemplateSpec) []*corev1.Pod {
	var ready, all, ending []*corev1.Pod
	for i := range pods {
		p := &pods[i]
		if owner := metav1.GetControllerOf(p); owner == nil || !serving[owner.UID] || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if p.DeletionTimestamp != nil {
			ending = append(ending, p)
			continue
		}
		if c := podCondition(p, corev1.PodReady); c != nil && c.Status == corev1.ConditionTrue || classifyNotReady(p, false) == notReadyWasReady && runs(p, template) {
			ready = append(ready, p)
		}
		all = append(all, p)
	}
	switch {
	case ready != nil:
		return ready
	case all != nil:
		return all
	}
	return ending
}

// runs: the application in the pod has not ended and does not wait for its next start. One that crashes again and again was Ready once, too, and uses nothing. When a helper beside it does so, the
// pod goes on with its work, and the query and an HPA count its CPU.
func runs(p *corev1.Pod, template *corev1.PodTemplateSpec) bool {
	app := application(&p.Spec, template)
	return !slices.ContainsFunc(p.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool {
		return app != nil && c.Name == app.Name && (c.State.Waiting != nil || c.State.Terminated != nil)
	})
}

// application is the one of a pod's containers that asks for the most CPU, among those of the pod template (nil: among all): the proxy that a mesh puts into the pod asks for more than a small
// application. A native sidecar is none.
func application(s *corev1.PodSpec, template *corev1.PodTemplateSpec) (app *corev1.Container) {
	for _, c := range s.Containers {
		if template != nil && !slices.ContainsFunc(template.Spec.Containers, func(o corev1.Container) bool { return o.Name == c.Name }) {
			continue
		}
		if app == nil || c.Resources.Requests.Cpu().Cmp(*app.Resources.Requests.Cpu()) > 0 {
			app = &c
		}
	}
	return app
}

// podsAsk is what these pods ask for. The template says something else while a release changes it, does not get on or is a canary, and it does not have what is put into a pod when that is
// created: a container of a service mesh, a request that a LimitRange fills in. nil: one of them lacks a request, as lacks says, and the others cannot stand for it, or there are no pods ("").
// An HPA calculates nothing then either (but it does with a request of 0, which is none here).
// former is what they asked for at the last look. What most of them ask for stays the same for as long as two in five of them still do: a canary that waits with half of the pods has the
// majority now and then, and each time the evidence for the forecast would begin anew.
func podsAsk(pods []*corev1.Pod, former *podCPU) (asked *podCPU, lacks string) {
	if len(pods) == 0 {
		return nil, ""
	}
	times, sum := map[int64]int{}, int64(0)
	for _, p := range pods {
		micro, why := askedCPU(&p.Spec)
		if why != "" {
			return nil, "in the pods that run, " + why
		}
		sum += micro
		times[micro]++
	}
	asked = &podCPU{Mean: sum / int64(len(pods))}
	for micro, n := range times { // of two that are as frequent the smaller one, which asks for more pods
		if most := times[asked.Usual]; n > most || n == most && micro < asked.Usual {
			asked.Usual = micro
		}
	}
	if former != nil && 5*times[former.Usual] >= 2*len(pods) {
		asked.Usual = former.Usual
	}
	return asked, ""
}

// templateAsks is what the next pod will ask for, by the pod template: for a workload that has no pods.
func templateAsks(t *corev1.PodTemplateSpec, err error) podCPU {
	switch {
	case err != nil:
		return podCPU{Lacks: apiWords(err)}
	case t == nil:
		return podCPU{Lacks: "the pod template is not known"}
	}
	micro, lacks := askedCPU(&t.Spec)
	return podCPU{Mean: micro, Usual: micro, Lacks: lacks}
}

// askedCPU is the CPU that a pod asks for, in millionths of a core, as an HPA reckons (calculateRequests in its replica_calculator.go): the request of the whole pod, or those of all containers
// that run for as long as the pod does. Each of them needs one, and 0 is one. Only in a pod that asks for something as a whole, such as memory, may one have none.
func askedCPU(s *corev1.PodSpec) (micro int64, lacks string) {
	whole := cmp.Or(s.Resources, &corev1.ResourceRequirements{})
	if q := whole.Requests[corev1.ResourceCPU]; !q.IsZero() {
		return q.ScaledValue(resource.Micro), ""
	}
	first := ""
	for _, c := range thatRun(s) {
		q, ok := c.Resources.Requests[corev1.ResourceCPU]
		if !ok {
			q, ok = c.Resources.Limits[corev1.ResourceCPU] // Kubernetes copies it when it creates the pod
		}
		if !ok && lacks == "" && len(whole.Requests) == 0 {
			lacks = fmt.Sprintf("container %s "+asksForNone, c.Name)
		}
		micro += max(0, q.ScaledValue(resource.Micro))
		first = cmp.Or(first, c.Name)
	}
	switch limit := whole.Limits.Cpu().ScaledValue(resource.Micro); { // with a limit for the whole pod Kubernetes writes a request for it, too: what its containers ask for, or else that limit
	case limit > 0 && micro == 0:
		return limit, ""
	case limit > 0:
		return micro, ""
	case lacks != "":
		return 0, lacks
	case micro == 0: // 0 for all of them
		return 0, fmt.Sprintf("container %s "+asksForNone, first)
	}
	return micro, ""
}

// cpuRoom is how much CPU the application in a pod may use, in times of what the autoscaler counts with (percent of what the whole pod asks for), and whose limit that is (0: there is none).
func cpuRoom(s *corev1.PodSpec, percent int32, template *corev1.PodTemplateSpec) (times float64, whose string) {
	asked, _ := askedCPU(s)
	if asked <= 0 || percent <= 0 {
		return 0, ""
	}
	of := func(l corev1.ResourceList) int64 { return l.Cpu().ScaledValue(resource.Micro) }
	least := func(limit int64, of string) {
		if room := float64(limit) * 100 / float64(asked*int64(percent)); limit > 0 && (times == 0 || room < times) {
			times, whose = room, of
		}
	}
	if app := application(s, template); app != nil {
		least(of(app.Resources.Limits), "container "+app.Name)
	}
	if s.Resources != nil {
		least(of(s.Resources.Limits), "the pod")
	}
	return times, whose
}

// beforeKey: the question about the version before the last promotion has an account of its own for its wait (waitAllowance). On the same one, a store that needs three seconds for an answer would
// have two of them for the second, and nobody would know a number for five minutes.
const beforeKey = " before"

// measureCPU is the highest CPU that one of these versions uses (startupTracker.versions). Right after a promotion the new version has no number, or one from before it had the traffic. When only
// the question about the one before fails, the number of the new one is known to be the least: enough to add pods (more says of a number whether it does), and not to take some away.
func (r *PredictiveAutoscalerReconciler) measureCPU(ctx context.Context, key string, w *workload, versions []string, again bool, more func(rpm float64) bool) (float64, error) {
	if again { // both together wait no longer than one would (waitAllowance.room)
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, secondQuestion)
		defer cancel()
	}
	ask := func(key, version string) (float64, error) {
		query, _ := cpuQuery(w.Namespace, w.Name, version) // Reconcile has refused the names for which there is none
		return r.measureRPM(ctx, key, query, again)
	}
	now, err := ask(key, versions[0])
	if len(versions) == 1 || err != nil && !stderrors.Is(err, errNoSeries) {
		return now, err
	}
	switch before, unknown := ask(key+beforeKey, versions[1]); {
	case unknown == nil && (err != nil || before > now):
		return before, nil
	case unknown == nil || stderrors.Is(unknown, errNoSeries) || more(now): // while the new one has no number, now is 0, and that is never more
		return now, err
	default:
		return 0, unknown
	}
}

// cpuQuery is the CPU that the pods of a workload use, in cores: what a pod that counts (cpuSeries.settled) uses in the mean, times the number of these pods, and of that the highest value of the
// last five minutes. At least as many pods count as were Ready at every look of two minutes, but for those that are told to end: a release puts new ones in the places of others. (These looks may
// not begin later than two minutes ago: a new pod would count before it is in the mean, and until it has its part of the load that is too much.) And a look is none
// when the store lacks one of the two series for more than three in ten of the pods. (The label condition is only there so that `or` keeps both numbers.) Each part is there because without it the
// number was wrong in a trial, and docs/cpu.md says how. It is made to be right whether the store reads the kubelets every ten seconds or every thirty, whether it keeps their times or takes its
// own, and when it has their counter from two addresses, as with the chart of VictoriaMetrics, or reads kube-state-metrics twice.
// version is the hash of the only version whose pods count (startupTracker.versions), and "" stands for all of them.
func cpuQuery(namespace, name, version string) (string, error) {
	of, err := cpuSeriesOf(namespace, name, version)
	return of.in("max_over_time((" +
		"avg(sum by (pod) (avg by (pod, container) (rate(USED[1m]) and count_over_time(USED[1m]) > 2 or rate(USED[90s]))) and on (pod) SETTLED)" +
		" * max(count(SETTLED) or min_over_time(sum by (condition) (max by (pod, condition) (READY unless on (pod) ENDING))[150s:30s]))" +
		" unless count(count by (pod) (READY == 1) unless on (pod) last_over_time(USED[90s])) > 0.3 * count(count by (pod) (READY == 1))" +
		" unless count(count by (pod) (last_over_time(USED[90s])) unless on (pod) READY) > 0.3 * count(count by (pod) (last_over_time(USED[90s])))" +
		")[5m:30s]) and count(last_over_time(USED[2m]))"), err
}

// cpuThere has a value while the store has both series of the operator's query. For a week that costs a small part of what the query itself does.
func cpuThere(namespace, name string) string {
	of, _ := cpuSeriesOf(namespace, name, "")
	return of.in("count(last_over_time(USED[2m])) and count(READY == 1)")
}

// cpuSeries is what a workload's pods have in the store.
type cpuSeries struct {
	used, ready, ending string // the CPU that their containers have used, whether they are Ready, and when they were told to end (only those that were)
	// settled is the pods that count, one series for each: they were Ready at some time in the last hour, but not only in the last two minutes, and are Ready now or measured now. A pod with
	// too much to do loses its readiness again and again: its CPU has to count, as it does for an HPA, or nobody sees the overload.
	settled string
}

// in puts them into a query.
func (c cpuSeries) in(query string) string {
	return strings.NewReplacer("USED", c.used, "READY", c.ready, "ENDING", c.ending, "SETTLED", c.settled).Replace(query)
}

func cpuSeriesOf(namespace, name, version string) (of cpuSeries, err error) {
	hash := "[4-9b-df]{6,10}-"       // the digits of a ReplicaSet's hash are written with these ten characters
	switch left := 57 - len(name); { // of "<name>-<hash>-" 58 characters are left, and five come behind them
	case left < 4: // the three first digits of a hash can be those of another workload's name: web-cdc
		return of, fmt.Errorf("%w: the name %s is too long to tell its pods from those of another workload whose name begins with it, because Kubernetes cuts the names of pods at 63 characters. "+
			"Write a query: docs/cpu.md", errInvalidMetricQuery, name)
	case version != "" && left < 10: // so many digits a hash has at most. Without the last ones that of another version can look the same
		return of, fmt.Errorf("%w: the name %s is too long to tell the versions of a blue-green Rollout by the names of their pods, because Kubernetes cuts these at 63 characters. "+
			"Write a query: docs/cpu.md", errInvalidMetricQuery, name)
	case version != "":
		hash = regexp.QuoteMeta((version + "-")[:min(left, len(version)+1)])
	case left <= 6: // no hash is so short that its hyphen is left
		hash = fmt.Sprintf("[4-9b-df]{%d}", left)
	case left <= 10:
		hash = fmt.Sprintf("(%s|[4-9b-df]{%d})", hash, left)
	}
	pods := fmt.Sprintf(`namespace=%q,pod=~%q`, namespace, regexp.QuoteMeta(name)+"-"+hash+".{5}")
	of.used, of.ready = `container_cpu_usage_seconds_total{`+pods+`,container!=""}`, `kube_pod_status_ready{`+pods+`,condition="true"}`
	of.ending = `kube_pod_deletion_timestamp{` + pods + `}`
	of.settled = of.in("(max by (pod) (max_over_time(READY[1h] offset 2m)) == 1 and on (pod) (READY == 1 or READY and on (pod) last_over_time(USED[75s])))")
	return of, nil
}
