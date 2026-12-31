package controllers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

func byCPUAlone(percent int32) autoscalerv1alpha1.MetricsConfig {
	return autoscalerv1alpha1.MetricsConfig{CPU: &autoscalerv1alpha1.CPUMetric{Enabled: true, TargetPercent: percent}}
}

// Only an autoscaler that says nothing else goes by the CPU: until now the field was ignored, and one that names a query or a capacity keeps to these.
func TestWhoGoesByTheCPU(t *testing.T) {
	requests := func(r autoscalerv1alpha1.RequestsMetric) func(*autoscalerv1alpha1.PredictiveAutoscalerSpec) {
		return func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Metrics.Requests = &r }
	}
	for name, c := range map[string]struct {
		edit func(*autoscalerv1alpha1.PredictiveAutoscalerSpec)
		want bool
	}{
		"the CPU alone":                {func(*autoscalerv1alpha1.PredictiveAutoscalerSpec) {}, true},
		"and an empty field beside it": {requests(autoscalerv1alpha1.RequestsMetric{Enabled: true}), true},
		"with forecasts switched off":  {func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Prediction.Enabled = ptrTo(false) }, true},
		"nothing of the CPU":           {func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Metrics.CPU = nil }, false},
		"switched off":                 {func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Metrics.CPU.Enabled = false }, false},
		"and a capacity, for Istio":    {requests(autoscalerv1alpha1.RequestsMetric{CapacityPerReplica: quantity("40")}), false},
		"and the capacity's old name":  {requests(autoscalerv1alpha1.RequestsMetric{TargetRPS: 40}), false},
		"and a query without capacity": {requests(autoscalerv1alpha1.RequestsMetric{Source: &autoscalerv1alpha1.MetricSource{Preset: "prometheus", Query: "sum(rate(a[1m]))"}}), false},
		"with the engine that is taught": {func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
			s.Prediction.Engine = autoscalerv1alpha1.EngineLegacyLSTM
		}, false},
	} {
		s := autoscalerv1alpha1.PredictiveAutoscalerSpec{Metrics: byCPUAlone(70)}
		if c.edit(&s); goesByCPU(&s) != c.want {
			t.Errorf("%s: %v", name, !c.want)
		}
	}
}

// What one pod can take, as an HPA reckons it: a part of what all containers of a pod ask for that run as long as it does.
func TestWhatAPodCanTakeOfTheCPU(t *testing.T) {
	c := func(name, cpu string) corev1.Container {
		return corev1.Container{Name: name, Resources: asking(cpu, "64Mi")}
	}
	limited, sidecar, setup := c("web", ""), c("proxy", "100m"), c("setup", "2")
	limited.Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}
	sidecar.RestartPolicy = ptrTo(corev1.ContainerRestartPolicyAlways)
	whole, ceiling := asking("1", ""), corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}
	for name, x := range map[string]struct {
		pod     corev1.PodSpec
		percent int32
		err     error
		want    string // the condition's message, without the end that all have
	}{
		"one container":                {corev1.PodSpec{Containers: []corev1.Container{c("web", "250m")}}, 70, nil, "0.175 CPU cores per replica: 70 % of the CPU"},
		"two, and a native sidecar":    {corev1.PodSpec{Containers: []corev1.Container{c("web", "250m"), c("log", "50m")}, InitContainers: []corev1.Container{setup, sidecar}}, 50, nil, "0.2 CPU cores per replica: 50 %"},
		"a small part of a small one":  {corev1.PodSpec{Containers: []corev1.Container{c("web", "10m")}}, 33, nil, "0.0033 CPU cores per replica: 33 %"},
		"a limit stands for a request": {corev1.PodSpec{Containers: []corev1.Container{limited}}, 80, nil, "0.4 CPU cores per replica: 80 %"},
		"the pod asks as a whole":      {corev1.PodSpec{Resources: &whole, Containers: []corev1.Container{c("web", "")}}, 70, nil, "0.7 CPU cores per replica: 70 %"},
		// Kubernetes 1.35 writes the request of such a pod like this, and an HPA goes by it.
		"a limit of the whole pod, and what its containers ask for": {corev1.PodSpec{Resources: &ceiling, Containers: []corev1.Container{c("web", "250m"), c("log", "")}}, 70, nil,
			"0.175 CPU cores per replica: 70 %"},
		"a limit of the whole pod alone": {corev1.PodSpec{Resources: &ceiling, Containers: []corev1.Container{c("web", "")}}, 70, nil, "1.4 CPU cores per replica: 70 %"},
		"a container that asks for 0":    {corev1.PodSpec{Containers: []corev1.Container{c("web", "250m"), c("agent", "0")}}, 70, nil, "0.175 CPU cores per replica: 70 %"},
		"the pod asks for memory as a whole, and one container for no CPU": {corev1.PodSpec{Resources: ptrTo(asking("", "1Gi")), Containers: []corev1.Container{c("web", "250m"),
			{Name: "log"}}}, 70, nil, "0.175 CPU cores per replica: 70 %"},
		"all of them ask for 0": {corev1.PodSpec{Containers: []corev1.Container{c("web", "0"), c("log", "0")}}, 70, nil,
			"asks for, and that is not known: container web asks for none (resources.requests.cpu). No"},
		"... or for nothing, and the pod for memory": {corev1.PodSpec{Resources: ptrTo(asking("", "1Gi")), Containers: []corev1.Container{{Name: "web"}}}, 70, nil,
			"asks for, and that is not known: container web asks for none (resources.requests.cpu). No"},
		"one container asks for none": {corev1.PodSpec{Containers: []corev1.Container{c("web", "250m"), c("log", "")}}, 70, nil, "asks for, and that is not known: container log asks for none (resources.requests.cpu). No"},
		"the template is not there":   {corev1.PodSpec{}, 70, said("the Rollout has no pod template"), "asks for, and that is not known: the Rollout has no pod template. No"},
		"what a server has said":      {corev1.PodSpec{}, 70, errors.New("token=abc"), "asks for, and that is not known: the answer of the API server cannot be read. No"},
	} {
		a := &autoscalerv1alpha1.PredictiveAutoscaler{Spec: autoscalerv1alpha1.PredictiveAutoscalerSpec{Metrics: byCPUAlone(x.percent)}}
		lacks := byCPU(a, templateAsks(&corev1.PodTemplateSpec{Spec: x.pod}, x.err))
		ok, reason, says := capacityCondition(a.Spec, lacks)
		rpm, source, known := perReplicaCapacityRPM(a.Spec)
		if !strings.Contains(says, x.want) || ok != (lacks == "") || known != ok || (reason == "CPUTarget") != ok || (reason == "CPURequestUnknown") == ok || ok && source != capacitySourceCPU {
			t.Errorf("%s: %v %s %s (%v from %s)", name, ok, reason, says, rpm, source)
		}
	}
	a := &autoscalerv1alpha1.PredictiveAutoscaler{Spec: autoscalerv1alpha1.PredictiveAutoscalerSpec{Metrics: byCPUAlone(70)}}
	if lacks := byCPU(a, templateAsks(nil, nil)); lacks != "the pod template is not known" || a.Spec.Metrics.Requests.CapacityPerReplica != nil {
		t.Errorf("without a template: %q, %+v", lacks, a.Spec.Metrics.Requests)
	}
}

// Whoever sets the field for the CPU where nothing goes by it is not told to set it once more.
func TestWhatIsMissingForACapacity(t *testing.T) {
	query, cpu := &autoscalerv1alpha1.RequestsMetric{Source: &autoscalerv1alpha1.MetricSource{Preset: "prometheus", Query: "x"}}, byCPUAlone(70).CPU
	cpu.Enabled = true
	const end = " (docs/cpu.md). No replica count is calculated: the current count is held"
	for name, c := range map[string]struct {
		metrics autoscalerv1alpha1.MetricsConfig
		engine  string
		says    string
	}{
		"nothing is set": {autoscalerv1alpha1.MetricsConfig{}, "", "or set spec.metrics.cpu in place of spec.metrics.requests, to go by the CPU as an HPA does"},
		"a query alone":  {autoscalerv1alpha1.MetricsConfig{Requests: query}, "", "or set spec.metrics.cpu in place of spec.metrics.requests, to go by the CPU as an HPA does"},
		"a query, and the field beside it": {autoscalerv1alpha1.MetricsConfig{Requests: query, CPU: cpu}, "",
			"or take spec.metrics.requests out, because beside it spec.metrics.cpu changes nothing"},
		"the field, and the older engine": {autoscalerv1alpha1.MetricsConfig{CPU: cpu}, autoscalerv1alpha1.EngineLegacyLSTM,
			"or take the engine statistical, because with legacyLstm spec.metrics.cpu changes nothing"},
	} {
		spec := autoscalerv1alpha1.PredictiveAutoscalerSpec{Metrics: c.metrics}
		spec.Prediction.Engine = c.engine
		if ok, reason, says := capacityCondition(spec, ""); ok || reason != "CapacityMissing" || !strings.HasSuffix(says, "measured with a load test), "+c.says+end) {
			t.Errorf("%s: %s %s", name, reason, says)
		}
	}
}

// What counts is what the pods ask for that run, as for an HPA. The template says something else during a release, and it lacks what is put into a pod when that is created.
func TestWhatTheRunningPodsAskFor(t *testing.T) {
	serving := map[types.UID]bool{"rs-h1": true, "rs-h2": true}
	pods := func(n int, p podSpec, containers ...string) (all []*corev1.Pod) { // "web=250m"
		for i := range n {
			p.name = fmt.Sprintf("web-%s-%d-%v", p.hash, i, containers)
			pod := startupPod(p)
			for _, c := range containers {
				name, cpu, _ := strings.Cut(c, "=")
				pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: name, Resources: asking(cpu, "64Mi")})
			}
			all = append(all, pod)
		}
		return all
	}
	crashing := func(which string, pods []*corev1.Pod, waits bool) []*corev1.Pod {
		now := corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}
		if waits {
			now = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
		}
		for _, p := range pods { // the others in it run
			for _, c := range p.Spec.Containers {
				is := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
				if c.Name == which {
					is = now
				}
				p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: c.Name, State: is})
			}
		}
		return pods
	}
	old, late := podSpec{hash: "h1", createdAgo: time.Hour, readyAfter: time.Second}, podSpec{hash: "h2", createdAgo: time.Minute, readyAfter: time.Second}
	down := podSpec{hash: "h2", createdAgo: time.Minute}
	gone, over, foreign, busy := old, old, old, old
	gone.terminating, over.phase, foreign.hash, busy.lostReadyAgo = true, corev1.PodFailed, "", 20*time.Second
	for name, c := range map[string]struct {
		pods        []*corev1.Pod
		mean, usual string // "": nobody knows it
		lacks       string
	}{
		"before a release":                             {pods(4, old, "web=250m"), "250m", "250m", ""},
		"a release that does not start":                {slices.Concat(pods(3, old, "web=250m"), pods(5, down, "web=500m")), "250m", "250m", ""},
		"a canary that waits":                          {slices.Concat(pods(9, old, "web=250m"), pods(1, late, "web=500m")), "275m", "250m", ""},
		"half of the release":                          {slices.Concat(pods(2, late, "web=500m"), pods(2, old, "web=250m")), "375m", "250m", ""},
		"most of the release":                          {slices.Concat(pods(1, old, "web=250m"), pods(3, late, "web=500m")), "437500u", "500m", ""},
		"a proxy that is put into the pod":             {pods(2, old, "web=100m", "istio-proxy=100m"), "200m", "200m", ""},
		"none is Ready":                                {pods(3, down, "web=500m"), "500m", "500m", ""},
		"a pod that ends, one that is over, a foreign": {slices.Concat(pods(2, old, "web=250m"), pods(5, gone, "web=1"), pods(5, over, "web=1"), pods(5, foreign, "web=1")), "250m", "250m", ""},
		// Its CPU counts, too, and an HPA divides by the requests of all.
		"some that have too much to do lose their readiness": {slices.Concat(pods(3, old, "web=250m"), pods(6, busy, "web=250m"), pods(1, late, "web=1")), "325m", "250m", ""},
		"... and all old ones":                               {slices.Concat(pods(9, busy, "web=250m"), pods(1, late, "web=1")), "325m", "250m", ""},
		// It uses nothing, and an HPA has no CPU of it either: with its request a crashing canary would take pods away.
		"one that was Ready crashes again and again": {slices.Concat(pods(3, old, "web=250m"), crashing("web", pods(1, busy, "web=1", "log=10m"), true)), "250m", "250m", ""},
		"... and has just ended":                     {slices.Concat(pods(3, old, "web=250m"), crashing("web", pods(1, busy, "web=1", "log=10m"), false)), "250m", "250m", ""},
		"... beside a proxy that asks for more than the application": {slices.Concat(pods(3, old, "web=50m", "istio-proxy=100m"), crashing("web", pods(1, busy, "web=90m", "istio-proxy=100m"), true)),
			"150m", "150m", ""},
		// The application goes on with its work, and its CPU is in the number, as an HPA has it.
		"a helper beside the application crashes": {slices.Concat(pods(3, old, "web=250m", "log=10m"), crashing("log", pods(1, busy, "web=1", "log=20m"), true)), "450m", "260m", ""},
		"all are told to end":                     {pods(4, gone, "web=100m", "istio-proxy=100m"), "200m", "200m", ""},
		"... and one has begun":                   {slices.Concat(pods(4, gone, "web=100m"), pods(1, down, "web=500m")), "500m", "500m", ""},
		// An HPA calculates nothing either when one of the pods lacks a request: the others cannot stand for it.
		"a release that takes the request away": {slices.Concat(pods(1, old, "web=250m"), pods(1, late, "web=")), "", "", "in the pods that run, container web asks for none (resources.requests.cpu)"},
		"something puts a container without a request into most of the pods": {slices.Concat(pods(1, old, "web=250m", "proxy=250m"), pods(7, old, "web=250m", "proxy=")), "", "",
			"in the pods that run, container proxy asks for none (resources.requests.cpu)"},
		"... and into one that does not count": {slices.Concat(pods(2, old, "web=250m"), pods(1, down, "web=250m", "proxy=")), "250m", "250m", ""},
		"no request at all":                    {pods(2, old, "web=250m", "log="), "", "", "in the pods that run, container log asks for none (resources.requests.cpu)"},
		"no pods":                              {nil, "", "", ""},
	} {
		var all []corev1.Pod
		for _, p := range c.pods {
			all = append(all, *p)
		}
		asked, lacks := podsAsk(atWork(all, serving, &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web"}, {Name: "log"}}}}), nil)
		micro := func(q string) int64 { m := resource.MustParse(q); return m.ScaledValue(resource.Micro) }
		switch {
		case lacks != c.lacks || (asked == nil) != (c.mean == ""):
			t.Errorf("%s: %+v, %q", name, asked, lacks)
		case asked != nil && (asked.Mean != micro(c.mean) || asked.Usual != micro(c.usual) || asked.Lacks != ""):
			t.Errorf("%s: %+v", name, asked)
		}
	}
}

// The template tells the application from what a mesh puts beside it. While it is not known, and when the version before calls its container by another name, the one that asks for the most is taken
// for it, or none.
func TestTheApplicationInAPod(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	s := &corev1.PodSpec{Containers: []corev1.Container{{Name: "log"}, {Name: "web", Resources: asking("50m", "")}, {Name: "proxy", Resources: asking("100m", "")}, {Name: "proxy-2", Resources: asking("100m", "")}},
		InitContainers: []corev1.Container{{Name: "cache", RestartPolicy: &always, Resources: asking("1", "")}}}
	template := func(names ...string) *corev1.PodTemplateSpec {
		t := &corev1.PodTemplateSpec{}
		for _, n := range names {
			t.Spec.Containers = append(t.Spec.Containers, corev1.Container{Name: n})
		}
		return t
	}
	for _, c := range []struct {
		template *corev1.PodTemplateSpec
		name     string
	}{{template("log", "web", "cache"), "web"}, {template("web"), "web"}, {nil, "proxy"}, {template("api"), ""}, {template("log"), "log"}} {
		app := application(s, c.template)
		if (app == nil) != (c.name == "") || app != nil && app.Name != c.name {
			t.Errorf("%+v: %+v", c, app)
		}
	}
}

// A canary that waits with half of the pods has the majority now and then, when a pod comes or loses its readiness. The evidence for the forecast goes by what most pods ask for, and it begins anew
// each time that this changes: so it stays until three in five ask for something else.
func TestWhatMostPodsAskForDoesNotGoBackAndForth(t *testing.T) {
	fleet := func(old, late int) (all []*corev1.Pod) {
		for i := range old + late {
			cpu := "250m"
			if i >= old {
				cpu = "500m"
			}
			all = append(all, &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Resources: asking(cpu, "")}}}})
		}
		return all
	}
	var asked *podCPU
	for i, c := range []struct {
		old, late int
		usual     int64 // millionths
	}{{6, 0, 250000}, {3, 3, 250000}, {3, 4, 250000}, {3, 3, 250000}, {2, 3, 250000}, {2, 4, 500000}, {3, 4, 500000}, {3, 3, 500000}, {0, 6, 500000}} {
		if asked, _ = podsAsk(fleet(c.old, c.late), asked); asked.Usual != c.usual {
			t.Errorf("look %d, %d old and %d new pods: %d", i, c.old, c.late, asked.Usual)
		}
	}
	if asked, _ = podsAsk(fleet(0, 6), &podCPU{Usual: 1000000}); asked.Usual != 500000 {
		t.Errorf("nobody asks for the former amount any more: %d", asked.Usual)
	}
}

// The query is the one that the guide explains, and the pods that it takes are those of this workload: Kubernetes makes their names from its own and cuts them.
func TestTheQueryForTheCPUOfAWorkload(t *testing.T) {
	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "cpu.md"))
	if err != nil {
		t.Fatal(err)
	}
	query := func(name string) string {
		q, err := compileMetricQuery(&autoscalerv1alpha1.MetricSource{Preset: presetCPU}, "shop", name)
		if err != nil {
			t.Fatal(err)
		}
		if word := notReplayable(q.Query); word != "" {
			t.Errorf("%s: not replayable for %q", name, word)
		}
		return q.Query
	}
	// The page has it with abbreviations, one of them within another.
	said := regexp.MustCompile("(?s)```\n(max_over_time.*?)```\n+```\n(.*?)```").FindStringSubmatch(string(page))
	whole := said[1]
	for _, line := range strings.Split(strings.TrimSpace(said[2]), "\n") {
		word, means, _ := strings.Cut(line, " = ")
		whole = strings.ReplaceAll(whole, word, means)
	}
	unspaced := func(q string) string { return regexp.MustCompile(`\s+`).ReplaceAllString(q, "") }
	if q := query("web"); unspaced(whole) != unspaced(q) {
		t.Errorf("docs/cpu.md has\n%s\nand not\n%s", whole, q)
	}
	pods := func(name string) *regexp.Regexp {
		quoted := regexp.MustCompile(`pod=~"((?:[^"\\]|\\.)*)"`).FindStringSubmatch(query(name))[1]
		return regexp.MustCompile("^(?:" + strings.ReplaceAll(quoted, `\\`, `\`) + ")$")
	}
	named := func(name, hash string) string { // as Kubernetes names a pod of its ReplicaSet
		base := name + "-" + hash + "-"
		return base[:min(len(base), 58)] + "x7k2p"
	}
	for n := 1; n <= 53; n++ {
		name := strings.Repeat("w", n)
		for _, hash := range []string{"64f587d556", "7bdf4c99d", "5c8d6f77"} {
			if pod := named(name, hash); !pods(name).MatchString(pod) {
				t.Errorf("%d characters: %s is not counted", n, pod)
			}
			for _, other := range []string{"-api", "-backend", "-bff", "-canary", "-cdc", "-consumer", "-cron", "-db", "-dispatcher", "-frontend", "-v2", "-worker"} {
				if pod := named(name+other, hash); pods(name).MatchString(pod) {
					t.Errorf("%d characters: %s is counted, a pod of %s", n, pod, other)
				}
			}
		}
	}
	for _, other := range []string{"web-api-6cfd6fcdc7-99cqp", "web-agent-wgv9n", "web-db-tvmpr", "web-migrate-m95rr", "web-29783520-x7k2p", "web-0", "my-web-64f587d556-gjnlq"} {
		if pods("web").MatchString(other) {
			t.Errorf("%s is counted", other)
		}
	}
	// While a blue-green release waits, only the pods of the version count that has the traffic. Of a name with more than 47 characters Kubernetes can cut the hash, and two versions then look alike.
	for n := 1; n <= 53; n++ {
		name := strings.Repeat("w", n)
		for _, hash := range []string{"64f587d556", "7bdf4c99d", "5c8d6f77"} {
			q, err := cpuQuery("shop", name, hash)
			if n > 47 {
				if !errors.Is(err, errInvalidMetricQuery) || !strings.Contains(err.Error(), "to tell the versions of a blue-green Rollout by the names of their pods") {
					t.Errorf("%d characters, version %s: %v", n, hash, err)
				}
				continue
			} else if err != nil {
				t.Fatal(err)
			}
			one := regexp.MustCompile("^(?:" + strings.ReplaceAll(regexp.MustCompile(`pod=~"((?:[^"\\]|\\.)*)"`).FindStringSubmatch(q)[1], `\\`, `\`) + ")$")
			if preview := named(name, hash[:len(hash)-1]+"4"); !one.MatchString(named(name, hash)) || one.MatchString(preview) || one.MatchString(named(name, "55c9b8d6f4")) {
				t.Errorf("%d characters, version %s: %s", n, hash, one)
			}
			if word := notReplayable(q); word != "" {
				t.Errorf("not replayable for %q", word)
			}
		}
	}
	if p := pods("a.b"); !p.MatchString("a.b-64f587d556-gjnlq") || p.MatchString("a-b-64f587d556-gjnlq") {
		t.Error("a point in the name stands for any character")
	}
	// It can be copied into an autoscaler and changed there, as the guide says, with the longest names, too.
	longest, err := cpuQuery(strings.Repeat("n", 63), strings.Repeat("w", 53), "")
	if err != nil || len(longest) <= 4096 {
		t.Errorf("%d characters, %v", len(longest), err)
	}
	if _, err := compileMetricQuery(&autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: longest}, "shop", "web"); err != nil {
		t.Errorf("the operator's own query is refused as one of the user's: %v", err)
	}
	for _, n := range []int{54, 57, 58, 63} { // of the hash of a longer name so little is left that it could be the rest of another name
		if _, err := compileMetricQuery(&autoscalerv1alpha1.MetricSource{Preset: presetCPU}, "shop", strings.Repeat("w", n)); !errors.Is(err, errInvalidMetricQuery) ||
			!strings.Contains(err.Error(), "from those of another workload whose name begins with it") || !strings.Contains(err.Error(), "docs/cpu.md") {
			t.Errorf("a name of %d characters: %v", n, err)
		}
	}
}

// Ten lines are enough: the operator asks for the CPU of the pods, divides it by their part of the request, and follows a new pod template. What the user wrote stays as it is.
func TestAnAutoscalerThatGoesByTheCPUAlone(t *testing.T) {
	ctx := context.Background()
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "")
	want, err := cpuQuery(req.Namespace, req.Name, "")
	if err != nil {
		t.Fatal(err)
	}
	cores := "0.86"
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		result := ""
		if q.URL.Query().Get("query") == want {
			result = fmt.Sprintf(`{"metric":{},"value":[1,%q]}`, cores)
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, result)
	}))
	t.Cleanup(store.Close)
	t.Setenv("VICTORIAMETRICS_URL", store.URL)
	a := getPA(t, r, req)
	a.Spec.Metrics, a.Spec.Prediction = byCPUAlone(70), autoscalerv1alpha1.PredictionConfig{}
	if err := r.Update(ctx, a); err != nil {
		t.Fatal(err)
	}
	asks := func(cpu string) {
		var d appsv1.Deployment
		if err := r.Get(ctx, req.NamespacedName, &d); err != nil {
			t.Fatal(err)
		}
		d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking(cpu, "64Mi")}}
		if err := r.Update(ctx, &d); err != nil {
			t.Fatal(err)
		}
	}
	says := func(typ string, status metav1.ConditionStatus, reason, message string) {
		t.Helper()
		if c := condition(t, r, req.NamespacedName, typ); c.Status != status || c.Reason != reason || !strings.Contains(c.Message, message) {
			t.Errorf("%s: %+v", typ, c)
		}
	}
	asks("250m")
	reconcileOnce(t, r, req)
	says("CapacityConfigured", metav1.ConditionTrue, "CPUTarget", "0.175 CPU cores per replica: 70 % of the CPU that a pod asks for (spec.metrics.cpu.targetPercent)")
	says("TelemetryAvailable", metav1.ConditionTrue, "Measured", "")
	if d, n := lastDecision(t, path), replicasOf(t, r, req.NamespacedName); n != 5 || d.CapacitySource != capacitySourceCPU { // 0.86 / 0.175 = 4.9
		t.Errorf("%d replicas, %+v", n, d)
	}
	stored := getPA(t, r, req)
	if stored.Spec.Metrics.Requests != nil || stored.Status.MetricSource == nil || stored.Status.MetricSource.Query != want {
		t.Errorf("stored: %+v, %+v", stored.Spec.Metrics.Requests, stored.Status.MetricSource)
	}
	asks("100m") // a release: a pod can take less now
	reconcileOnce(t, r, req)
	if a := getPA(t, r, req); a.Status.CalculatedReplicas != 12 || a.Spec.Metrics.Requests != nil { // 0.86 / 0.07 = 12.3, and maxReplicas is 12
		t.Errorf("after the release: %+v", a.Status)
	}
	asks("")
	reconcileOnce(t, r, req)
	says("CapacityConfigured", metav1.ConditionFalse, "CPURequestUnknown", "container web asks for none (resources.requests.cpu)")
	if a, before := getPA(t, r, req), replicasOf(t, r, req.NamespacedName); a.Status.CalculatedReplicas != 0 || before != 12 {
		t.Errorf("without a request: %d replicas, %+v", before, a.Status)
	}
	asks("250m")
	want = "another query" // the store has nothing for the operator's now
	reconcileOnce(t, r, req)
	says("TelemetryAvailable", metav1.ConditionFalse, "MetricsUnavailable", "Otherwise it lacks one of these two series for more than three in ten of them, or has it without their names in the label pod: "+
		"container_cpu_usage_seconds_total of the kubelet (cAdvisor), read every 30 seconds or more often, and kube_pod_status_ready of kube-state-metrics, read with honorLabels: docs/cpu.md")
	if n := replicasOf(t, r, req.NamespacedName); n != 12 {
		t.Errorf("without a rate: %d replicas", n)
	}
}

// A release that asks for another amount of CPU and does not get on takes no pod away: what counts is what the pods ask for that serve. And while a release goes on, the evidence for the
// forecast does not begin anew with every pod: it goes by what most of them ask for.
func TestAReleaseThatAsksForMoreCPU(t *testing.T) {
	ctx := context.Background()
	f := centralHarness(t, autoscalerv1alpha1.ModeActive, "75", 120) // 1.25 cores: 8 pods that ask for 250m
	f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Metrics, a.Spec.MaxReplicas = byCPUAlone(70), 20
	})
	d := targetOf(t, f)
	asks := func(cpu string) {
		d = targetOf(t, f)
		d.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}
		d.Spec.Template.Labels = map[string]string{"app": "web"}
		d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking(cpu, "64Mi")}}
		if err := f.r.Update(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	var pods []corev1.Pod
	var away error
	f.r.APIReader = interceptor.NewClient(f.r.Client.(client.WithWatch), interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		switch l := list.(type) {
		case *appsv1.ReplicaSetList:
			former := d.Spec.Template.DeepCopy()
			former.Spec.Containers = []corev1.Container{{Name: "web", Image: "former"}}
			l.Items = append(l.Items, *startupReplicaSet("h1", "1", *former, d.UID), *startupReplicaSet("h2", "1", d.Spec.Template, d.UID))
			return away
		case *corev1.PodList:
			l.Items = pods
			return away
		}
		return c.List(ctx, list, opts...)
	}})
	run := func(old, late int, lateReady time.Duration) {
		pods = nil
		for i := range old + late {
			p := podSpec{name: fmt.Sprintf("web-%d", i), hash: "h1", createdAgo: time.Hour, readyAfter: time.Second}
			cpu := "250m"
			if i >= old {
				p.hash, p.createdAgo, p.readyAfter, cpu = "h2", time.Minute, lateReady, "500m"
			}
			pod := startupPod(p)
			pod.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking(cpu, "64Mi")}}
			pods = append(pods, *pod)
		}
	}
	minute, basis := 0, ""
	says := func(what, cores string, calculated int32, anew bool) {
		t.Helper()
		minute++
		f.at(10 + 60*minute)
		r := f.reconcile(t)
		c, before := f.cond(t, "CapacityConfigured"), basis
		if basis = f.pa(t).Status.CentralForecast.Basis; basis == "" || (basis != before) != anew {
			t.Errorf("%s: the evidence begins anew: %v", what, basis != before)
		}
		if !strings.HasPrefix(c.Message, cores+" CPU cores per replica: 70 % of the CPU that a pod asks for") || r.ReactiveReplicas != calculated {
			t.Errorf("%s: %d pods, %s", what, r.ReactiveReplicas, c.Message)
		}
	}
	asks("250m")
	says("no pod runs yet, and the template says it", "0.175", 8, true)
	run(8, 0, 0)
	says("before the release", "0.175", 8, false)
	asks("500m")
	run(6, 2, 0)
	says("a release that does not start", "0.175", 8, false)
	run(7, 1, time.Second)
	says("the first new pod", "0.196875", 7, false)
	run(2, 3, time.Second)
	says("three in five of them are new", "0.28", 5, false)
	run(3, 5, time.Second)
	says("most of them are new", "0.284375", 5, true)
	run(0, 8, time.Second)
	says("the end of the release", "0.35", 4, false)
	// A mesh has put a proxy into each pod, which asks for more than the application. One pod of the release was Ready, and now its application crashes again and again: it uses nothing.
	run(3, 0, 0)
	pods = append(pods, *startupPod(podSpec{name: "web-3", hash: "h2", createdAgo: time.Hour, readyAfter: time.Second, lostReadyAgo: time.Minute}))
	for i := range pods {
		pods[i].Spec.Containers = []corev1.Container{{Name: "proxy", Resources: asking("300m", "")}, {Name: "web", Resources: asking([]string{"50m", "50m", "50m", "250m"}[i], "64Mi")}}
	}
	pods[3].Status.ContainerStatuses[0].State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}
	says("a crashing application beside a proxy", "0.245", 6, true)
	run(0, 8, time.Second)
	says("without them", "0.35", 4, true)
	asks("1") // the template says something else again, and this is not what counts:
	// Nobody can read the pods. What they asked for before counts for two looks, and then no longer: a release may have changed it since, and the count would be wrong for as long as this lasts. It is
	// held then, and the evidence is kept.
	away = errors.New("the API server is away")
	says("the pods cannot be read", "0.35", 4, false)
	says("... at the next look either", "0.35", 4, false)
	for range 3 {
		minute++
		f.at(10 + 60*minute)
		f.reconcile(t)
		if c := f.cond(t, "CapacityConfigured"); c.Reason != "CPURequestUnknown" || !strings.Contains(c.Message, "that is not known: the pods could not be read. No replica count") {
			t.Errorf("the pods cannot be read: %s %s", c.Reason, c.Message)
		}
		if c := f.cond(t, "ScalingActive"); c.Status != "False" || c.Message != "holding the current replica count: it is not known what one replica can take (see CapacityConfigured)" { // no setting is missing
			t.Errorf("the pods cannot be read: %s %s", c.Reason, c.Message)
		}
		if c := f.cond(t, "ScaleOutBlocked"); c.Reason != "PodsUnreadable" || !strings.Contains(c.Message, "the API server is away") { // here docs/user-guide.md sends the reader
			t.Errorf("the pods cannot be read: %s %s", c.Reason, c.Message)
		}
	}
	away, pods = nil, nil
	says("the old pods are gone, and the new ones not yet there", "0.35", 4, false)
	run(4, 0, 0)
	for i := range pods {
		pods[i].Spec.Containers[0].Resources = asking("", "64Mi")
	}
	minute++
	f.at(10 + 60*minute)
	f.reconcile(t)
	if c := f.cond(t, "CapacityConfigured"); c.Reason != "CPURequestUnknown" || !strings.Contains(c.Message, "in the pods that run, container web asks for none (resources.requests.cpu)") {
		t.Errorf("the pods that run ask for nothing: %s %s", c.Reason, c.Message)
	}
	run(3, 2, time.Second)
	says("they do again, and two in five of them ask for what all did before", "0.245", 6, false)
}

// The pods can be read at most looks, and not at some. The count goes up and down as if they could be read each time, but in a minute in which they cannot none is removed: a release may have halved what they
// ask for. When they cannot be read for longer, it stays. (A list that failed in every fifth minute kept 14 pods for hours where five were enough: each time the wait before a removal began anew. A list that failed
// from a release on, for which what was read before it counted on, took away pods that were needed. Both were found by reviews.)
func TestAListOfThePodsThatFails(t *testing.T) {
	ctx := context.Background()
	metrics, memory := byCPUAlone(70), ptrTo(int32(0))                                      // and what a removal remembers of the demand, in seconds (nil: ten minutes)
	run := func(fails func(minute int) bool, release, minutes int) (counts, left []int32) { // from minute `release` on each pod asks for half as much. left: the count that is the policy's own (tell)
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "75", 120)
		minute, cpu := 0, "250m"
		store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cores := 0.69 // four pods' worth. From minute 5 on 0.175 more in each minute up to 14, and from minute 30 on four again
			if minute >= 5 && minute < 30 {
				cores = min(2.44, 0.69+0.175*float64(minute-4))
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%g"]}]}}`, cores)
		}))
		defer store.Close()
		t.Setenv("VICTORIAMETRICS_URL", store.URL)
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Metrics, a.Spec.MaxReplicas, a.Spec.Behavior.ScaleDown = metrics, 20, &autoscalerv1alpha1.ScaleDownBehavior{DemandMemorySeconds: memory}
		})
		d := targetOf(t, f)
		d.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}
		d.Spec.Template.Labels = map[string]string{"app": "web"}
		if err := f.r.Update(ctx, d); err != nil {
			t.Fatal(err)
		}
		f.r.APIReader = interceptor.NewClient(f.r.Client.(client.WithWatch), interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			var away error
			if fails(minute) {
				away = errors.New("the API server is away")
			}
			switch l := list.(type) {
			case *appsv1.ReplicaSetList:
				l.Items = append(l.Items, *startupReplicaSet("h1", "1", d.Spec.Template, d.UID))
				return away
			case *corev1.PodList:
				for i := range *targetOf(t, f).Spec.Replicas {
					p := startupPod(podSpec{name: fmt.Sprintf("web-%d", i), hash: "h1", createdAgo: time.Hour, readyAfter: time.Second})
					p.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking(cpu, "64Mi")}}
					l.Items = append(l.Items, *p)
				}
				return away
			}
			return c.List(ctx, list, opts...)
		}})
		for ; minute < minutes; minute++ {
			if minute == release {
				cpu = "125m"
			}
			f.at(10 + 60*minute)
			f.reconcile(t)
			f.events()
			counts, left = append(counts, *targetOf(t, f).Spec.Replicas), append(left, f.r.of(f.req.String()).scale.left)
		}
		return counts, left
	}
	never := func(int) bool { return false }
	want, _ := run(never, -1, 70)
	if most, last := slices.Max(want), want[69]; most < 14 || last > 5 {
		t.Fatalf("without a failure: %v", want)
	}
	for what, fails := range map[string]func(int) bool{"in every fifth minute": func(m int) bool { return m%5 == 4 }, "in every second one": func(m int) bool { return m%2 == 1 },
		"in two of three": func(m int) bool { return m%3 != 0 }, "for two minutes in the rise": func(m int) bool { return m == 8 || m == 9 }} {
		got, left := run(fails, -1, 70)
		if !slices.Equal(got[:30], want[:30]) || got[69] != want[69] {
			t.Errorf("%s: %v\nand without a failure %v", what, got, want)
		}
		for m := 1; m < len(got); m++ {
			if fails(m) && got[m] < got[m-1] {
				t.Errorf("%s: %d pods in minute %d, and %d after a look that could not read them", what, got[m-1], m-1, got[m])
			}
		}
		if !slices.Equal(left, got) { // also when a removal has waited: nothing else has had a say in the count (tell)
			t.Errorf("%s: %v\nof which the policy is said to have left %v", what, got, left)
		}
		if slices.Equal(got, want) != (what == "for two minutes in the rise") {
			t.Errorf("%s: no removal has waited: %v", what, got)
		}
	}
	// Four looks in a row: two of them hold the count, and the wait before a removal begins anew after them. But the rate was measured all the time, so the highest one of the last ten minutes is known. (When it was
	// not, no pod went for ten more minutes, and with four such looks in every fifteen none ever did.)
	first := func(counts []int32) int { return slices.IndexFunc(counts[30:], func(n int32) bool { return n < 14 }) }
	memory = nil
	remembers, _ := run(never, -1, 90)
	for what, fails := range map[string]func(int) bool{"once": func(m int) bool { return m >= 41 && m < 45 }, "in four of fifteen": func(m int) bool { return m%15 >= 11 },
		"in five of twenty": func(m int) bool { return m%20 >= 15 }} {
		if got, _ := run(fails, -1, 200); got[199] != remembers[89] || what == "once" && (first(got) <= first(remembers) || first(got) > first(remembers)+6) {
			t.Errorf("four or five looks in a row, %s: %v\nand without a failure %v", what, got, remembers)
		}
	}
	memory = ptrTo(int32(0))
	down := 0
	for release := 28; release < 60; release += 3 { // at any moment of the way down
		got, _ := run(func(m int) bool { return m >= release }, release, 75)
		if release > 28 && got[release-1] < got[29] {
			down++
		}
		if stays := got[release-1:]; slices.Min(stays) != stays[0] || release > 30 && slices.Max(stays) != stays[0] {
			t.Errorf("a release in minute %d, and nobody can read the pods from then on: %v", release, stays)
		}
	}
	if down < 3 {
		t.Errorf("%d releases on the way down", down)
	}
	// For an autoscaler with a query and a capacity of its own it makes no difference what the pods ask for.
	metrics = autoscalerv1alpha1.MetricsConfig{Requests: &autoscalerv1alpha1.RequestsMetric{CapacityPerReplica: quantity("175m"), Source: &autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: "sum(own)"}}}
	if got, _ := run(func(m int) bool { return m%5 == 4 }, -1, 70); !slices.Equal(got, want) {
		t.Errorf("with a query of its own %v, want %v", got, want)
	}
}

// forecastDay is an autoscaler that goes by the CPU alone and has a forecast: in each minute so many pods are needed, the forecast asks for so many, the evidence is good or against it, and the pods can be read or not.
// Pods are Ready at once. It returns the count after each minute, and the decision.
func forecastDay(t *testing.T, minutes int, memory *int32, need, asked func(minute int) float64, good, fails func(minute int) bool) (counts []int32, decisions []decisionRecord) {
	t.Helper()
	m := newMovingDemand(t, 120, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
		a.Spec.Metrics, a.Spec.MaxReplicas, a.Spec.Behavior.ScaleDown = byCPUAlone(70), 40, &autoscalerv1alpha1.ScaleDownBehavior{DemandMemorySeconds: memory}
		a.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: ptrTo(int32(10)), MaxPercent: ptrTo(int32(200))}
	})
	m.r.CentralForecastUse = true
	d := targetOf(t, m.v2Fixture)
	d.Spec.Selector, d.Spec.Template.Labels = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}, map[string]string{"app": "web"}
	if err := m.r.Update(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	minute := 0
	m.r.APIReader = interceptor.NewClient(m.r.Client.(client.WithWatch), interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		switch l := list.(type) {
		case *appsv1.ReplicaSetList:
			l.Items = append(l.Items, *startupReplicaSet("h1", "1", d.Spec.Template, d.UID))
		case *corev1.PodList:
			if fails(minute) {
				return errors.New("the API server is away")
			}
			for i := range *targetOf(t, m.v2Fixture).Spec.Replicas {
				p := startupPod(podSpec{name: fmt.Sprintf("web-%d", i), hash: "h1", createdAgo: time.Hour, readyAfter: time.Second})
				p.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking("250m", "64Mi")}}
				l.Items = append(l.Items, *p)
			}
		default:
			return c.List(ctx, list, opts...)
		}
		return nil
	}})
	for ; minute < minutes; minute++ {
		if m.stub.set("shadow", asked(minute)*0.175/0.8); minute >= 1 {
			m.evidence(t).know(m.now, goodDays(m.now, map[bool]float64{true: 600}[good(minute)], 60000))
			m.evidence(t).live = nil // what it has cost today is little, as in a larger fleet
		}
		m.rpm.Store(60 * need(minute) * 0.175)
		setReadyPods(t, m.r, m.req, int(m.count(t)))
		m.at(10 + 60*minute)
		decisions = append(decisions, m.next(t))
		counts = append(counts, m.count(t))
	}
	return counts, decisions
}

// On a day on which the evidence is against the forecast its pods leave, down to those that the target would have without it. When the pods cannot be read in a minute in which some are to go, they go a minute
// later, and that is all. (The count without forecasts was thrown away then, and the headroom kept two pods too many until the demand fell.)
func TestThePodsOfAForecastLeaveAfterAListThatFailed(t *testing.T) {
	run := func(fails int) []int32 { // 17.8 pods are needed, and until minute 10 a forecast asks for 26
		counts, _ := forecastDay(t, 45, ptrTo(int32(0)), func(int) float64 { return 17.8 }, func(int) float64 { return 26 }, func(m int) bool { return m < 10 }, func(m int) bool { return m == fails })
		return counts
	}
	want, removals := run(-1), 0
	for minute := 11; minute < 30; minute++ {
		if want[minute] == want[minute-1] {
			continue
		}
		removals++
		if got := run(minute); got[minute] != got[minute-1] || got[minute+1] != want[minute] || got[44] != want[44] {
			t.Errorf("the pods cannot be read in minute %d: %v\nand without that %v", minute, got, want)
		}
	}
	if want[10] != 26 || want[44] != 18 || removals < 3 {
		t.Fatalf("%d removals: %v", removals, want)
	}
}

// Four looks of every fifteen cannot read the pods. The rate was measured all the same, and the target remembers it. So do the count that there would be without forecasts, and the two fleets of the evidence. (They had
// a gap, and stood still for ten minutes after each such time while the target went down. The headroom then kept the pods of a forecast that was out, and the forecast was charged for pods that nobody had.)
func TestTheOtherCountsRememberTheSameRates(t *testing.T) {
	run := func(fails func(minute int) bool) (last int32, before *centralDetail) {
		need := func(m int) float64 {
			return map[bool]float64{true: 17.8, false: map[bool]float64{true: 10, false: 14.5}[m < 75]}[m < 15]
		}
		counts, decisions := forecastDay(t, 135, nil, need, func(m int) float64 { return need(m) + 6 }, func(m int) bool { return m < 95 }, fails)
		return counts[134], decisions[74].V2.Central
	}
	want, fleets := run(func(int) bool { return false })
	got, others := run(func(m int) bool { return m >= 5 && m < 90 && m%15 >= 11 })
	if want != 15 || got != want {
		t.Errorf("40 minutes after the forecast is out there are %d pods, and %d when the pods could always be read", got, want)
	}
	if a, b := *others, *fleets; a.VirtualReplicas != b.VirtualReplicas || a.VirtualReplicasWith != b.VirtualReplicasWith {
		t.Errorf("the fleets of the evidence have %d and %d pods, want %d and %d", a.VirtualReplicas, a.VirtualReplicasWith, b.VirtualReplicas, b.VirtualReplicasWith)
	}
}

// What is put into a pod when it is created, such as the proxy of a mesh, is not in the template. So an operator that has never seen the pods and cannot read them does not go by that: it would
// ask for twice as many pods, or more.
func TestPodsThatCannotBeReadAtTheFirstLook(t *testing.T) {
	ctx := context.Background()
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "0.86")
	a := getPA(t, r, req)
	a.Spec.Metrics, a.Spec.Prediction = byCPUAlone(70), autoscalerv1alpha1.PredictionConfig{}
	if err := r.Update(ctx, a); err != nil {
		t.Fatal(err)
	}
	var d appsv1.Deployment
	if err := r.Get(ctx, req.NamespacedName, &d); err != nil {
		t.Fatal(err)
	}
	d.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}
	d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking("100m", "64Mi")}}
	if err := r.Update(ctx, &d); err != nil {
		t.Fatal(err)
	}
	before, away := replicasOf(t, r, req.NamespacedName), errors.New("the API server is away")
	r.APIReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, is := list.(*appsv1.ReplicaSetList); is && away != nil {
			return away
		}
		return c.List(ctx, list, opts...)
	}})
	reconcileOnce(t, r, req)
	if c := condition(t, r, req.NamespacedName, "CapacityConfigured"); c.Reason != "CPURequestUnknown" || !strings.Contains(c.Message, "that is not known: the pods could not be read. No replica count") {
		t.Errorf("%s: %s", c.Reason, c.Message)
	}
	if n := replicasOf(t, r, req.NamespacedName); n != before {
		t.Errorf("%d replicas, and %d before", n, before)
	}
	a = getPA(t, r, req)
	if a.Spec.MinReplicas = before + 1; r.Update(ctx, a) != nil {
		t.Fatal("the autoscaler has not been changed")
	}
	reconcileOnce(t, r, req) // the bounds count all the same, and no setting is said to be missing
	if c := condition(t, r, req.NamespacedName, "ScalingActive"); c.Reason != "BoundsEnforced" || !strings.HasPrefix(c.Message, "it is not known what one replica can take (see CapacityConfigured), so demand is not followed and only the bounds [") ||
		replicasOf(t, r, req.NamespacedName) != before+1 {
		t.Errorf("%s: %s", c.Reason, c.Message)
	}
	away = nil // they can be read, and there are none: then the template is all that is known
	reconcileOnce(t, r, req)
	if c := condition(t, r, req.NamespacedName, "CapacityConfigured"); c.Reason != "CPUTarget" || !strings.HasPrefix(c.Message, "0.07 CPU cores per replica") {
		t.Errorf("%s: %s", c.Reason, c.Message)
	}
}

// The page's short autoscaler is one that goes by the CPU.
func TestTheAutoscalerOfThePageForTheCPU(t *testing.T) {
	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "cpu.md"))
	if err != nil {
		t.Fatal(err)
	}
	first := regexp.MustCompile("(?ms)^```yaml\n(.*?)^```$").FindStringSubmatch(string(page))
	var a autoscalerv1alpha1.PredictiveAutoscaler
	if err := yaml.UnmarshalStrict([]byte(first[1]), &a); err != nil {
		t.Fatal(err)
	}
	if a.Spec.Metrics.CPU == nil {
		t.Fatalf("%+v", a.Spec.Metrics)
	}
	a.Spec.Metrics.CPU.Enabled = true // the API server's default
	if !goesByCPU(&a.Spec) {
		t.Errorf("%+v", a.Spec)
	}
}
