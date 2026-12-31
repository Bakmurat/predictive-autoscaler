package controllers

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	stderrors "errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/go-logr/logr"
	authorizationv1 "k8s.io/api/authorization/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The check: /manager check <namespace>/<autoscaler>, what could go wrong with this autoscaler in mode Active. The operator can be right and a request is still
// lost, because whether it does good depends on things around it that it can read and never mentions. So somebody asks once, before the switch, and gets the
// answers to nine questions, always all of them and in the same order. It is a command and no condition: nothing runs all the time, and nothing holds a
// decision back.
//
// It is a second, short process in the operator's pod, with the operator's service account, its access to the metrics store and its own code for the other
// scalers, for the query and for the pods that a rate needs. It changes nothing. The list is worth something only if every sentence in it is true for
// whatever has led to it: ok stands for something that was read, and what could not be read is "?".
const (
	checkOK      = "ok"
	checkLook    = "LOOK"
	checkUnknown = "?"

	checkMemory      = 64 << 20 // where its garbage collector begins to work hard: the limit of the container holds for the operator and for this process together
	checkAnswerBytes = 1 << 20  // of the metrics store: one number, or a proxy's page
	checkListBytes   = 8 << 20  // of the API server: some hundred autoscalers with their status, for example. To decode an answer takes three to four times as much
	checkMapBytes    = 2 << 20  // the same for the kinds that the operator has no Go type for, such as KEDA's: up to nineteen times as much

	keepsCount = "the operator keeps the count, within minReplicas and maxReplicas" // without a request rate

	lastDecisionOf = `predictive_autoscaler_last_decision_timestamp_seconds{autoscaler=%q,namespace=%q} `
)

// Variables so that tests can change them: where the operator in the same pod serves its metrics (--metrics-bind-address), and how long the check waits, so that it
// ends within a minute whatever does not answer.
var (
	ownMetrics = "http://localhost:8080/metrics"
	lockedFile = os.Executable

	checkTimeout        = 55 * time.Second // all of it
	checkAPITimeout     = 5 * time.Second  // one question to the API server; the one for the other scalers has the operator's own limit (coexistenceTimeout)
	checkMetricsTimeout = 3 * time.Second  // the operator's metrics
	checkStoreTimeout   = 30 * time.Second // the last seven days in the metrics store, which take Prometheus about a second for each 100 series
	checkPatience       = 500 * time.Millisecond
)

// finding is the answer to one question.
type finding struct {
	word string // checkOK, checkLook or checkUnknown
	says string
	do   string // what to do about it, and where more is written ("" when it is ok)
}

func fine(says string, a ...any) finding { return finding{checkOK, fmt.Sprintf(says, a...), ""} }
func lookAt(do, says string, a ...any) finding {
	return finding{checkLook, fmt.Sprintf(says, a...), do}
}
func notChecked(do, says string, a ...any) finding {
	return finding{checkUnknown, fmt.Sprintf(says, a...), do}
}

// and is what two answers to one question say together: the worse word, and what to do for each. An empty one adds nothing.
func (f finding) and(g finding) finding {
	if f.word == "" || g.word == "" {
		return cmp.Or(f, g)
	}
	words := []string{checkOK, checkUnknown, checkLook}
	f.word = words[max(slices.Index(words, f.word), slices.Index(words, g.word))]
	if f.says += " " + strings.ToUpper(g.says[:1]) + g.says[1:]; f.do == "" {
		f.do = g.do
	} else if strings.HasPrefix(g.do, f.do) {
		f.do = g.do
	} else if !strings.Contains(f.do, g.do) {
		f.do = strings.TrimSuffix(f.do, ".") + ". " + g.do
	}
	return f
}

// forAll gives several items what is not known for one reason: the first of them, title, says it, and the others point there.
func forAll(what, title string, f finding) func() finding {
	said := false
	return func() finding {
		if said {
			return notChecked(f.do, "this needs %s too: see %s.", what, title)
		}
		said = true
		return f
	}
}

// inDocs says where more is written. TestTheSectionsThatTheCheckNames looks for each of these sections.
func inDocs(page, section string) string { return `docs/` + page + `.md, "` + section + `"` }

// checker asks the questions. Of api it uses the reads, and the creation of a SelfSubjectAccessReview, which is a question too and stores nothing.
type checker struct {
	api       client.Client
	discovery APIDiscovery
	store     *metricsStoreClient
	metrics   string // the address of the operator's
	now       func() time.Time
	lease     types.NamespacedName // that the pods of the operator elect the one on that decides
	pod       string               // this one
	peak      float64              // the highest rate of the last seven days, per minute, that Bounds has found (0: none, or not known)
	lacksCPU  string               // why spec.metrics.cpu gives no capacity (byCPU)
	askedNow  bool                 // ... but the pods of the present template ask for all of it, or will (then the others only have to go)
	room      float64              // how much CPU the application may use, in times of what the autoscaler counts with, and by whose limit (cpuRoom)
	whose     string
	taken     bool // every other scaler has the number of this autoscaler among its metrics
}

func newChecker(cfg *rest.Config, scheme *runtime.Scheme, lease string) (*checker, error) {
	cfg = rest.CopyConfig(cfg)
	cfg.Timeout = checkAPITimeout
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return limited{rt} })
	hc, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	mapper, err := NewRESTMapper(cfg, hc)
	if err != nil {
		return nil, err
	}
	api, err := client.New(cfg, client.Options{Scheme: scheme, HTTPClient: hc, Mapper: mapper})
	if err != nil {
		return nil, err
	}
	dc, err := discovery.NewDiscoveryClientForConfigAndClient(cfg, hc)
	if err != nil {
		return nil, err
	}
	store := newMetricsStoreClientFromEnv(checkStoreTimeout)
	store.most = checkAnswerBytes
	namespace, _ := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace") // where the Lease is, too. Outside of a pod nobody leads
	pod, _ := os.Hostname()
	return &checker{api: api, discovery: RESTDiscovery{Client: dc.RESTClient()}, store: store, metrics: ownMetrics, now: time.Now,
		lease: types.NamespacedName{Namespace: strings.TrimSpace(string(namespace)), Name: lease}, pod: pod}, nil
}

// limited reads no more of an answer of the API server than there is memory for.
type limited struct{ http.RoundTripper }

func (t limited) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(r)
	if err == nil {
		most := int64(checkListBytes)
		for _, api := range []optionalAPI{kedaScaledObjects, vpaObjects, legacyAutoscalers} {
			if strings.HasPrefix(r.URL.Path, "/apis/"+api.gv.Group+"/") {
				most = checkMapBytes
			}
		}
		resp.Body = http.MaxBytesReader(nil, resp.Body, most)
	}
	return resp, err
}

// Check runs the command with what follows its name on the command line, and returns its exit code: 0 there is nothing to look at, 1 there is something, or something
// that could not be checked, 2 the check could not be made. Then one line on problems says why, and what to type.
func Check(args []string, scheme *runtime.Scheme, lease string, out, problems io.Writer) int {
	ctrl.SetLogger(logr.Discard()) // what the libraries log is no part of the answer
	klog.SetLogger(logr.Discard())
	log.SetOutput(io.Discard) // net/http quotes there what a server sends unasked
	debug.SetMemoryLimit(checkMemory)
	key, err := autoscalerIn(args)
	if err == nil {
		var done func()
		if done, err = alone(); err == nil {
			defer done()
		}
	}
	var cfg *rest.Config
	if err == nil {
		if cfg, err = ctrl.GetConfig(); err != nil {
			err = fmt.Errorf("there is no access to a Kubernetes API here (%w). Type it for the operator's pod: kubectl --kubeconfig <file> --context <context> "+
				"-n predictive-autoscaler exec deploy/pa-predictive-autoscaler-operator -- /manager check %s", err, key)
		}
	}
	var c *checker
	if err == nil {
		c, err = newChecker(cfg, scheme, lease)
	}
	code := 2
	if err == nil {
		code, err = c.run(context.Background(), key, out)
	}
	if err != nil {
		fmt.Fprintln(problems, "check: "+shown(err.Error()))
	}
	return code
}

// alone holds the one place that there is for a check, until done. Checks share the memory of the container with the operator, and thirty at a time ended it. Those that
// come meanwhile do not wait, because they would need memory for that. The lock is on the program's own file: it is there without a file system to write to, each
// container has its own, and it ends with the process.
func alone() (done func(), err error) {
	const one = "there is memory for one at a time"
	path, err := lockedFile()
	if err != nil {
		return nil, fmt.Errorf("whether another check is running here cannot be seen (%w), and "+one, err)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("whether another check is running here cannot be seen (%w), and "+one, err)
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
		return func() { f.Close() }, nil
	}
	f.Close()
	if stderrors.Is(err, syscall.EWOULDBLOCK) {
		return nil, stderrors.New("another check is running here, and " + one + ". Type the command again when it has ended, in a minute at the latest")
	}
	return nil, fmt.Errorf("whether another check is running here cannot be seen (%w), and "+one, err)
}

func autoscalerIn(args []string) (key types.NamespacedName, err error) {
	const usage = "Type: /manager check <namespace>/<name>, for example /manager check shop/web-pa"
	if len(args) != 1 {
		return key, fmt.Errorf("it takes the namespace and the name of one autoscaler. %s", usage)
	}
	namespace, name, _ := strings.Cut(args[0], "/")
	if !allowlistNamespace.MatchString(namespace) || !allowlistName.MatchString(name) {
		return key, fmt.Errorf("%q is not the namespace and the name of an autoscaler. %s", args[0], usage)
	}
	return types.NamespacedName{Namespace: namespace, Name: name}, nil
}

// inTime is what f returns, or a timeout. It does not rely on f to end: the client library asks the API server for a kind that it meets for the first time
// without a deadline, and a broken connection can outlast one.
func inTime[T any](ctx context.Context, limit time.Duration, f func(context.Context) (T, error)) (T, error) {
	type answer struct {
		v   T
		err error
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	got := make(chan answer, 1)
	go func() {
		v, err := f(ctx)
		got <- answer{v, err}
	}()
	select {
	case a := <-got:
		return a.v, a.err
	case <-ctx.Done():
	}
	select { // f knows better what it waited for, and may have a part of the answer
	case a := <-got:
		return a.v, a.err
	case <-time.After(checkPatience):
		return *new(T), context.DeadlineExceeded
	}
}

// run prints the list. An error means that there is none.
func (c *checker) run(ctx context.Context, key types.NamespacedName, out io.Writer) (code int, err error) {
	// Another release may decide for it. This one knows neither its last decision nor its permission, and to have both look at the namespace would do harm.
	if watched := WatchNamespacesFromEnv(); watched != nil && !slices.Contains(watched, key.Namespace) {
		more := ""
		if n := len(watched) - 5; n > 0 {
			watched, more = watched[:5], fmt.Sprintf(" and %d more", n)
		}
		return 2, fmt.Errorf("the operator in this pod does not look at the namespace %s, only at %s%s. If another release of the operator does, type the command in a pod of "+
			"that one. Only if none does, add the namespace to operator.watchNamespaces: two that look at one namespace would both scale its workloads: %s",
			key.Namespace, allOf(watched), more, inDocs("helm", "How many autoscalers"))
	}
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	a, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (*autoscalerv1alpha1.PredictiveAutoscaler, error) {
		a := &autoscalerv1alpha1.PredictiveAutoscaler{}
		return a, c.api.Get(ctx, key, a)
	})
	if err != nil {
		return 2, noAutoscaler(key, err)
	}
	target := strings.TrimPrefix(allowedName(targetRef(a).Namespace)+"/"+allowedName(targetRef(a).Name), "/") // as the autoscaler names it: its namespace may be another one, or empty
	fmt.Fprintf(out, "%s\n\n", shown(fmt.Sprintf("%s is for %s %s, mode %s, %s", key, targetKind(a), target, a.Spec.EffectiveMode(), c.now().UTC().Format("2006-01-02 15:04:05 UTC"))))

	w, why := c.target(ctx, a)
	noTarget := forAll("the target", "Other scalers", why)
	ofTarget := func(ask func() finding) func() finding {
		if w == nil {
			return noTarget
		}
		return ask
	}
	var template *corev1.PodTemplateSpec
	noTemplate := noTarget
	if w != nil {
		if template, err = inTime(ctx, checkAPITimeout, func(ctx context.Context) (*corev1.PodTemplateSpec, error) { return w.podTemplate(ctx, c.api) }); err != nil {
			noTemplate = forAll("the pod template", "Pods that come",
				notChecked("Look at the pod template yourself: "+inDocs("user-guide", "Switch to Active, and how to stop"), "%s.", apiWords(err)))
		}
	}
	if goesByCPU(&a.Spec) {
		c.lacksCPU = byCPU(a, c.asked(ctx, a, w, template, err))
		c.askedNow = c.askedNow || template != nil && templateAsks(template, nil).Lacks == "" && slices.ContainsFunc(thatRun(&template.Spec), func(o corev1.Container) bool {
			return strings.Contains(c.lacksCPU, "container "+o.Name+" "+asksForNone)
		})
	}
	ofPods := func(ask func(*corev1.PodTemplateSpec) finding) func() finding {
		if template == nil {
			return noTemplate
		}
		return func() finding { return ask(template) }
	}
	questions := []struct {
		title string
		ask   func() finding
	}{
		{"Decisions", func() finding { return c.decisions(ctx, a, w) }},
		{"Other scalers", ofTarget(func() finding { return c.otherScalers(ctx, a, w) })},
		{"spec.replicas", ofTarget(func() finding { return manifestCount(w) })},
		{"Pods that come", ofTarget(func() finding { return missingPods(a, w).and(ofPods(podsThatCome)()) })},
		{"Pods that go", ofPods(podsThatGo)},
		{"Requests", ofPods(podRequests)},
		{"Permission", ofTarget(func() finding { return c.permission(ctx, w) })},
		{"Bounds", func() finding { return c.bounds(ctx, a, w) }}, // these two ask the metrics store about seven days, which can take long
		{"One pod", func() finding { return c.onePod(ctx, a, w) }},
	}
	number := map[string]int{}
	for _, q := range questions {
		f := q.ask()
		number[f.word]++
		fmt.Fprintf(out, "%-6s%s: %s\n", f.word, q.title, shown(f.says))
		if f.do != "" {
			fmt.Fprintf(out, "      %s\n", shown(f.do))
		}
	}
	failed := "" // for the reader: kubectl prints an exit code other than 0 like a failure
	if number[checkOK] < len(questions) {
		code, failed = 1, " That is what the exit code 1 means, not a failure of the command."
	}
	fmt.Fprintf(out, "\n%d to look at, %d not checked, %d ok.%s Nothing was changed: this command only reads.\n",
		number[checkLook], number[checkUnknown], number[checkOK], failed)
	one := "whether one pod can serve what capacityPerReplica says, "
	if hasCPU(requestsSource(a)) {
		one = "whether the application does its work with CPU and not with waiting (docs/cpu.md), "
	}
	fmt.Fprintf(out, "Not looked at: %swhether the cluster has room for %s (maxReplicas), whether what they depend on "+
		"can take them, and whether the application finishes its requests when it is told to end.\n", one, pods(a.Spec.MaxReplicas))
	return code, nil
}

// noAutoscaler is why there is nothing to check, and what to type. The usual mistake is the name of the Deployment.
func noAutoscaler(key types.NamespacedName, err error) error {
	if notThere(err) {
		return fmt.Errorf("there is no autoscaler %s. Type the name of an autoscaler, not of a Deployment. This shows those of the cluster: "+
			"kubectl --kubeconfig <file> --context <context> get pa -A", key)
	}
	return fmt.Errorf("the autoscaler %s could not be read: %s. Type the command again; if the address of the API server has changed, compare "+
		"networkPolicy.kubeAPI.cidrs with it: %s", key, apiWords(err), inDocs("user-guide", "Troubleshooting"))
}

// target reads the workload, or says why nothing can be said of it.
func (c *checker) target(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler) (*workload, finding) {
	kind, ref := targetKind(a), targetRef(a)
	correct := "Correct the name in the autoscaler, or create the target, and run the check again: " + inDocs("user-guide", "Troubleshooting")
	switch {
	case foreignTarget(a) != "":
		return nil, notChecked("Create the autoscaler in the namespace of its target: "+inDocs("user-guide", "Troubleshooting"),
			"the target is not read, because the autoscaler names another namespace for it than its own (targetDeployment.namespace).")
	case ref.Name == "": // no question to the API server, and the operator's own words
		_, message, _ := targetFailure(kind, "", nil)
		return nil, notChecked(correct, "there is no target to look at: %s.", message)
	case ref.Name != allowedName(ref.Name):
		return nil, notChecked(correct, "there is no target to look at: Kubernetes allows no such name as the autoscaler has for it.")
	}
	w, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (*workload, error) { return readWorkload(ctx, c.api, kind, ref) })
	if err == nil {
		return w, finding{}
	}
	_, message, absent := targetFailure(kind, ref.Name, err)
	if message = strings.ReplaceAll(message, err.Error(), apiWords(err)); notThere(err) {
		message = fmt.Sprintf("the API server has no %s %s", kind, ref)
	}
	if absent && (notThere(err) || meta.IsNoMatchError(err)) { // a 404 of something else says nothing about the target
		return nil, notChecked(correct, "there is no target to look at: %s.", message)
	}
	return nil, notChecked("Run the check again. If it says the same then: "+inDocs("user-guide", "Troubleshooting"), "the target could not be read: %s.",
		strings.TrimPrefix(message, "the Rollout could not be read: "))
}

// asked is what the pods of the target ask for, as the operator reckons with it. It also finds out how far their CPU limit goes.
func (c *checker) asked(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload, template *corev1.PodTemplateSpec, err error) podCPU {
	var pods []*corev1.Pod
	var present types.UID
	if w != nil && w.SelectorErr == nil {
		if pods, err = inTime(ctx, checkAPITimeout, func(ctx context.Context) ([]*corev1.Pod, error) {
			set, serving, _, err := currentReplicaSet(ctx, c.api, w)
			if set != nil {
				present = set.UID
			}
			var all corev1.PodList
			if err == nil {
				err = c.api.List(ctx, &all, client.InNamespace(w.Namespace), client.MatchingLabelsSelector{Selector: w.Selector})
			}
			return atWork(all.Items, serving, template), err
		}); err != nil {
			return podCPU{Lacks: apiWords(err)}
		}
	}
	for _, p := range pods {
		if room, whose := cpuRoom(&p.Spec, a.Spec.Metrics.CPU.TargetPercent, template); c.room == 0 || room > 0 && room < c.room {
			c.room, c.whose = room, whose
		}
	}
	if asked, lacks := podsAsk(pods, nil); asked != nil {
		return *asked
	} else if lacks != "" {
		of, _ := podsAsk(slices.DeleteFunc(pods, func(p *corev1.Pod) bool { return !controlledBy(p, present) }), nil)
		c.askedNow = of != nil
		return podCPU{Lacks: lacks}
	}
	if template != nil {
		c.room, c.whose = cpuRoom(&template.Spec, a.Spec.Metrics.CPU.TargetPercent, template)
	}
	return templateAsks(template, err)
}

// allowedName is a name that stands in a spec or a Lease, where it can be any text. Only one that Kubernetes allows is shown.
func allowedName(name string) string {
	if name != "" && len(validation.IsDNS1123Subdomain(name)) > 0 {
		return "(no name that Kubernetes allows)"
	}
	return name
}

// former says that the status is about another target of the same name, which was deleted since.
func former(a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload) bool {
	return w != nil && a.Status.TargetUID != "" && a.Status.TargetUID != string(w.UID)
}

// foundTrue is a condition of this type that was True when the operator last looked (nil: it was not). It is no answer when the status is about the autoscaler before
// its last change or about a former target, and while Ready is not True: the others are then from an earlier look.
func foundTrue(a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload, typ string) *metav1.Condition {
	if is := meta.FindStatusCondition(a.Status.Conditions, typ); is != nil && is.Status == metav1.ConditionTrue && a.Status.ObservedGeneration == a.Generation &&
		!former(a, w) && meta.IsStatusConditionTrue(a.Status.Conditions, "Ready") {
		return is
	}
	return nil
}

// --- 1: does the operator decide for this autoscaler now? -------------------------------------------------------------

// WatchNamespacesFromEnv is the namespaces that the operator looks at (WATCH_NAMESPACES, separated by commas), nil for all.
func WatchNamespacesFromEnv() (namespaces []string) {
	for _, ns := range strings.Split(os.Getenv("WATCH_NAMESPACES"), ",") {
		if ns = strings.TrimSpace(ns); ns != "" {
			namespaces = append(namespaces, ns)
		}
	}
	return namespaces
}

func (c *checker) decisions(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload) finding {
	now := c.now()
	interval := time.Duration(v2EffectiveUpdateInterval(a.Spec.Prediction.UpdateIntervalSeconds)) * time.Second
	if _, grid, ok := v2ScheduleOf(a, interval, now); ok {
		interval = time.Duration(grid) * time.Second
	}
	late := interval + 2*time.Minute // three minutes for one decision a minute: the next one may be under way, and the status of one may have failed
	again := "Run the check again in " + lasting(late) + ". If it says the same then, look at the operator's pod and its log: " + inDocs("user-guide", "Troubleshooting")
	ready := meta.FindStatusCondition(a.Status.Conditions, "Ready")
	switch {
	case ready == nil:
		return lookAt(again, "the autoscaler's status shows no decision yet. It was created %s ago, and a decision is due every %s.",
			lasting(now.Sub(a.CreationTimestamp.Time)), lasting(interval))
	case a.Status.ObservedGeneration != a.Generation:
		return lookAt(again, "the autoscaler's status shows no decision since its last change: its generation is %d, and the last decision there was for %d.",
			a.Generation, a.Status.ObservedGeneration)
	case former(a, w):
		return lookAt(again, "the autoscaler's status shows no decision for this %s yet: the last one there was for another one of the same name.", w.Kind)
	}

	what := "What to do: " + inDocs("user-guide", "Troubleshooting")
	var atZero, found finding // what the target is now, and what the operator has written into the status
	paused := w != nil && w.Replicas == 0
	if paused {
		atZero = lookAt("Set another count when it is to scale: "+inDocs("user-guide", "Pausing a target"),
			"this %s is at 0 replicas. The operator takes that for a pause and writes nothing, in any mode, until somebody sets another count.", w.Kind)
	}
	types := []string{"Ready"} // when it is not True, the operator got no further, and the others are from an earlier decision
	if ready.Status == metav1.ConditionTrue {
		types = append(types, "CapacityConfigured", "TelemetryAvailable")
	}
	for _, typ := range types {
		is := meta.FindStatusCondition(a.Status.Conditions, typ)
		switch {
		case is == nil:
			found = found.and(lookAt(what, "there is no condition %s.", typ))
		case is.Status == metav1.ConditionTrue:
		case paused && typ == "TelemetryAvailable": // the operator's own words send the reader to a query that may be right
			atZero.says += " The operator found no request rate when it last looked, and that may be only because no pod runs that counts requests."
		default:
			do := what
			if typ == "TelemetryAvailable" {
				do = "Until the rate is measured, " + keepsCount + ". What the metrics store answers now: see Bounds. " + what
			}
			// Its message can quote what the store or the API server has answered, so it stays where it is (kubectl describe).
			found = found.and(lookAt(do, "%s is %s (%s).", typ, is.Status, is.Reason))
		}
	}
	// Only an autoscaler with behavior.centralForecast has the time of the last decision in its status. Any other status is written when something in it has
	// changed, so one that is right for days looks like one that nobody writes any more. The operator's own metric has the time for each of them, but not the time of
	// a look that found Ready not True.
	var last time.Time
	unread := "the operator in this pod has noted no decision for this autoscaler"
	if e := a.Status.CentralForecast; e != nil && e.LastLook != nil {
		last = e.LastLook.Time
	} else if ready.Status == metav1.ConditionTrue {
		var err error
		if last, err = inTime(ctx, checkMetricsTimeout, func(ctx context.Context) (time.Time, error) {
			return c.lastDecision(ctx, a.Namespace, a.Name)
		}); err != nil {
			unread = "the operator's metrics in this pod could not be read"
		}
	}
	if old := !last.IsZero() && now.Sub(last).Abs() > late; old && ready.Status == metav1.ConditionTrue { // in the future, too: a clock is wrong then
		found = lookAt("Look at the operator's pod and its log, and at the clocks of the nodes: "+inDocs("user-guide", "Troubleshooting"),
			"the last decision that shows here is of %s, it is %s now, and one is due every %s.", last.UTC().Format("2006-01-02 15:04:05 UTC"),
			now.UTC().Format("2006-01-02 15:04:05"), lasting(interval)).and(found)
	} else if old { // while the target cannot be read, the time stands still although the operator looks
		found = found.and(lookAt("Look at the operator's pod and its log: "+inDocs("user-guide", "Troubleshooting"),
			"the last decision that shows here is of %s. Since then the operator has not looked, or it could decide nothing.", last.UTC().Format("2006-01-02 15:04:05 UTC")))
	} else if found.word != "" { // it may be over since then, and while nothing shows when that was, it may be long ago
		if found.says += " So says the autoscaler's status."; !last.IsZero() {
			found.says += " The operator last looked at " + last.UTC().Format("15:04:05 UTC") + ", and its usual interval is " + lasting(interval) + "."
		}
	}
	// The status and the metric are written one after the other, so they can be of two decisions, and no sentence has something of both.
	const works = "by the autoscaler's status the rate is measured and one pod's capacity is set"
	switch {
	case atZero.word != "" || found.word != "":
		return atZero.and(found).and(unusedFields(a))
	case last.IsZero():
		do := "Has the operator just started? Run the check again in " + lasting(late) + ". Has it more than one pod? Run the check in the one that leads " +
			"(kubectl --kubeconfig <file> --context <context> -n <its namespace> get lease shows which): docs/coexistence.md"
		if leads := c.leader(ctx); leads == c.pod {
			do = "Has the operator just started? " + again
		} else if leads != "" {
			return notChecked(fmt.Sprintf("Ask that one: kubectl --kubeconfig <file> --context <context> -n %s exec %s -- /manager check %s/%s: docs/coexistence.md",
				c.lease.Namespace, leads, a.Namespace, a.Name), "%s, but this pod of the operator does not know when that was: %s leads, and only that one decides.", works, leads)
		}
		return notChecked(do, "%s, but nothing shows when that was: the status has the time only with behavior.centralForecast, and %s.", works, unread)
	case a.Status.CalculatedReplicas == 0:
		return lookAt(again, "%s, but the last decision found the target at 0 replicas, a pause, and calculated nothing.", works)
	case w != nil && w.Hold != "":
		return lookAt("How to end that (ReleaseHold): "+inDocs("user-guide", "Troubleshooting"),
			"%s, but in mode Active no count would be written now: %s.", works, bare(w.Hold))
	}
	present := fmt.Sprintf("%d %s asked for then", a.Status.CurrentReplicas, verb(int(a.Status.CurrentReplicas), "was", "were"))
	if w != nil {
		present = fmt.Sprintf("%d %s asked for now", w.Replicas, verb(int(w.Replicas), "is", "are"))
	}
	cut := ""
	if foundTrue(a, w, "ScalingLimited") != nil {
		cut = " (maxReplicas: see Bounds)"
	}
	f := fine("%s, and %s %s calculated%s. %s. The operator last decided at %s.", works, pods(a.Status.CalculatedReplicas), verb(int(a.Status.CalculatedReplicas), "is", "are"),
		cut, present, last.UTC().Format("15:04:05 UTC"))
	return f.and(unusedFields(a))
}

// unusedFields: what stands in spec.metrics and changes nothing. Somebody has written it for a purpose, and perhaps wonders why the count is held.
func unusedFields(a *autoscalerv1alpha1.PredictiveAutoscaler) (f finding) {
	if cpu := a.Spec.Metrics.CPU; cpu != nil && cpu.Enabled && !hasCPU(requestsSource(a)) {
		if a.Spec.ForecastEngine() == autoscalerv1alpha1.EngineStatistical {
			f = lookAt("Take out one of the two: docs/cpu.md", "the field spec.metrics.cpu changes nothing beside spec.metrics.requests, which says what to go by.")
		} else {
			f = lookAt("Take it out, or take the engine statistical: docs/cpu.md", "the field spec.metrics.cpu changes nothing with the engine %s, which goes by spec.metrics.requests alone.",
				a.Spec.ForecastEngine())
		}
	}
	if a.Spec.Metrics.Memory != nil {
		f = f.and(lookAt("Take it out: docs/limitations.md", "the field spec.metrics.memory changes nothing: nobody goes by the memory."))
	}
	return f
}

// leader is the pod of the operator that leads, "" when that is not known. A Lease has the host name of its holder, and it ends when that no longer renews it.
func (c *checker) leader(ctx context.Context) string {
	l, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (coordinationv1.LeaseSpec, error) {
		l := &coordinationv1.Lease{}
		err := c.api.Get(ctx, c.lease, l)
		return l.Spec, err
	})
	if err != nil || l.HolderIdentity == nil || l.RenewTime == nil || l.LeaseDurationSeconds == nil ||
		c.now().After(l.RenewTime.Add(time.Duration(*l.LeaseDurationSeconds)*time.Second)) {
		return ""
	}
	pod, _, _ := strings.Cut(*l.HolderIdentity, "_") // behind it stands a random part
	if pod != allowedName(pod) {
		return ""
	}
	return pod
}

// lastDecision is when the operator in this pod last decided for an autoscaler, from its metrics (stage_metrics.go), and zero when it has not.
func (c *checker) lastDecision(ctx context.Context, namespace, name string) (time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.metrics, nil)
	if err != nil {
		return time.Time{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return time.Time{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	series := fmt.Sprintf(lastDecisionOf, name, namespace)
	lines := bufio.NewScanner(resp.Body) // line by line: with many autoscalers the page is long
	for lines.Scan() {
		if value, ok := strings.CutPrefix(lines.Text(), series); ok {
			seconds, err := strconv.ParseFloat(value, 64)
			return time.UnixMilli(int64(seconds * 1000)), err
		}
	}
	return time.Time{}, lines.Err()
}

// --- 2: does anything else set the count? -----------------------------------------------------------------------------

// otherScalers is the operator's own check before a write, made now: the status may have the one of a minute ago.
func (c *checker) otherScalers(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload) finding {
	const more = ": docs/coexistence.md"
	found, err := inTime(ctx, coexistenceTimeout, func(ctx context.Context) (writerCheck, error) {
		return otherReplicaWriters(ctx, c.api, c.discovery, a, w)
	})
	var says, do []string
	if n := len(found.Warnings); n > 0 {
		change := allOf(found.Warnings) + " can change what the pods ask for, and with that what one pod can serve"
		off := "Set " + verb(n, "its", "their") + " updateMode to Off, or "
		if hasCPU(requestsSource(a)) { // the operator follows that, as an HPA does
			says, do = append(says, change+": with twice the CPU request half the pods are calculated"), append(do, off+"let "+verb(n, "it", "them")+` change the memory alone (controlledResources: [memory] for containerName "*")`)
		} else {
			says, do = append(says, change+" (capacityPerReplica)"), append(do, off+"measure the capacity with "+verb(n, "it", "them"))
		}
	}
	if a.Spec.EffectiveMode() != autoscalerv1alpha1.ModeActive && err == nil {
		if f := c.takesTheCount(ctx, found, a); f.word != "" {
			if says != nil {
				f = f.and(lookAt(strings.Join(do, ". ")+more, "%s", sentences(says)))
			}
			return f
		}
	}
	if n := len(found.Conflicts); n > 0 {
		says = slices.Insert(says, 0, fmt.Sprintf("%s %s for this %s, too. In mode Active the operator writes nothing while that is so",
			allOf(found.Conflicts), verb(n, "is", "are"), w.Kind))
		do = slices.Insert(do, 0, release(found.Writers, a.Spec.EffectiveMode()))
	}
	if err != nil {
		says = append(says, "Not everything could be read: "+apiWords(err))
		again := "Run the check again. While the operator cannot read this either, it writes nothing in mode Active"
		if stderrors.As(err, new(*http.MaxBytesError)) {
			again = "This is a limit of the check, not of the operator. Look yourself what else scales it, with the commands of the checklist there"
		}
		do = append(do, again)
	}
	switch {
	case found.Conflicts != nil || found.Warnings != nil:
		return lookAt(strings.Join(do, ". ")+more, "%s", sentences(says))
	case err != nil:
		return notChecked(strings.Join(do, ". ")+more, "%s.", apiWords(err))
	}
	return fine("no HorizontalPodAutoscaler, no unpaused ScaledObject and no other Active autoscaler has this %s, and no VerticalPodAutoscaler changes its pods.", w.Kind)
}

// calculatedCount is the metric with the number of pods that an autoscaler calculates.
const calculatedCount = "predictive_autoscaler_calculated_replicas"

var (
	countOf   = regexp.MustCompile(`predictive_autoscaler_calculated_replicas(?:\s*\{([^{}]*)\})?`)
	countWith = regexp.MustCompile(`([a-zA-Z_]\w*)\s*(=~|!~|!=|=)\s*(?:"([^"\\]*)"|'([^'\\]*)')`)
	// countAsIs is the whole query of the guide: the number as it is, and no old one.
	countAsIs = regexp.MustCompile(`^\s*max\s*\(\s*predictive_autoscaler_calculated_replicas\s*\{[^{}]*\}\s*and\s+predictive_autoscaler_last_decision_timestamp_seconds\s*(?:\{[^{}]*\}\s*)?>\s*time\(\)\s*-\s*\d{1,3}\s*\)\s*$`)
)

// asksForTheCount says of a query whether it asks for the number of this autoscaler. Only the query of the guide is known, with the labels namespace and autoscaler and one value for each. Of another
// one nobody knows it (!sure).
func asksForTheCount(query string, a *autoscalerv1alpha1.PredictiveAutoscaler) (ours, sure bool) {
	for _, m := range countOf.FindAllStringSubmatch(query, -1) {
		of := map[string]string{}
		for _, l := range countWith.FindAllStringSubmatch(m[1], -1) {
			if l[2] == "=" {
				of[l[1]] = l[3] + l[4]
			}
		}
		namespace, one := of["namespace"]
		autoscaler, two := of["autoscaler"]
		switch {
		case strings.Contains(m[1], "exported_"): // a store that calls the operator's own labels so, and has other values under these two names
			ours = true
		case one && namespace != a.Namespace || two && autoscaler != a.Name: // another one's
		case one && two:
			return true, countAsIs.MatchString(query)
		default:
			ours = true
		}
	}
	return ours, false
}

// takesTheCount: an HPA, or KEDA, that has this autoscaler's number among its metrics is no rival. It scales by the forecast, too, and the autoscaler stays in mode Recommend. It is empty when
// one of the others scales without the number.
func (c *checker) takesTheCount(ctx context.Context, found writerCheck, a *autoscalerv1alpha1.PredictiveAutoscaler) finding {
	guide := inDocs("predictive-scaling", "When you have an HPA or KEDA")
	known := true
	taken, keda, trigger, made := 0, "", "", false // the HPA that a ScaledObject with the number has to have, how that calls the metric ("": not known), and whether it is there
	var wrong, unseen finding                      // the first thing that is not as in the guide, and the first that nobody sees here
	note := func(to *finding, f finding) {
		if to.word == "" {
			*to = f
		}
	}
	some := func(q *resource.Quantity) bool { return q != nil && !q.IsZero() } // 0 is what KEDA makes of no answer. The number itself is 1 at least
	canAdd := func(h *autoscalingv2.HorizontalPodAutoscaler, ours func(*autoscalingv2.MetricIdentifier) bool) {
		up, why := &autoscalingv2.HPAScalingRules{}, "Look why (kubectl describe hpa "+h.Name+")"
		if b := h.Spec.Behavior; b != nil && b.ScaleUp != nil {
			up = b.ScaleUp
		}
		for _, x := range []struct {
			is      bool
			but, do string
		}{
			{up.SelectPolicy != nil && *up.SelectPolicy == autoscalingv2.DisabledPolicySelect, "is not allowed to add pods",
				"Take selectPolicy: Disabled out of its behavior.scaleUp, or the annotation autoscaling.keda.sh/paused-scale-out off the ScaledObject"},
			{h.Spec.MaxReplicas < a.Spec.MaxReplicas, fmt.Sprintf("runs %s at most, and this autoscaler calculates up to %d", pods(h.Spec.MaxReplicas), a.Spec.MaxReplicas),
				"Give both the same maxReplicas (maxReplicaCount for KEDA)"},
			{h.Spec.MinReplicas != nil && *h.Spec.MinReplicas == 0, "may go down to 0. For this autoscaler a target at 0 is paused, so its number brings no pod back, whatever comes in",
				"Give it the minReplicas of the autoscaler"},
			{slices.ContainsFunc(h.Status.Conditions, func(x autoscalingv2.HorizontalPodAutoscalerCondition) bool {
				return x.Type == autoscalingv2.ScalingActive && x.Status == corev1.ConditionFalse
			}), "says that it cannot scale (ScalingActive=False)", why},
			{!slices.ContainsFunc(h.Status.CurrentMetrics, func(m autoscalingv2.MetricStatus) bool {
				return m.External != nil && ours(&m.External.Metric) && (some(m.External.Current.Value) || some(m.External.Current.AverageValue))
			}), "shows no value for it, or 0. So the forecast adds no pods", why},
		} {
			if x.is {
				note(&wrong, lookAt(x.do+": "+guide, "HorizontalPodAutoscaler/%s has the number of this autoscaler among its metrics, but %s.", h.Name, x.but))
			}
		}
	}
	for _, x := range slices.Backward(found.Writers) { // they are sorted, and a ScaledObject says which HPA is its own
		h, so := &autoscalingv2.HorizontalPodAutoscaler{}, &unstructured.Unstructured{}
		so.SetGroupVersionKind(kedaScaledObjects.gv.WithKind("ScaledObject"))
		read := func(o client.Object) bool {
			_, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (struct{}, error) {
				return struct{}{}, c.api.Get(ctx, types.NamespacedName{Namespace: x.Namespace, Name: x.Name}, o)
			})
			return err == nil
		}
		switch {
		case x.Kind == "HorizontalPodAutoscaler" && x.Name == keda: // it is KEDA's own, and calls the metric of trigger 0 s0-prometheus
			taken, made = taken+1, true
			if !read(h) {
				note(&unseen, notChecked("Run the check again: "+guide, "HorizontalPodAutoscaler/%s could not be read. Whether it has a value for this autoscaler's number is not seen here.", x.Name))
			} else if known { // where the name of the metric is not known, any of those from outside
				canAdd(h, func(m *autoscalingv2.MetricIdentifier) bool { return strings.HasPrefix(m.Name, trigger) })
			}
		case x.Kind == "HorizontalPodAutoscaler" && read(h):
			ours := func(m *autoscalingv2.MetricIdentifier) bool {
				return m.Name == calculatedCount && m.Selector != nil && m.Selector.MatchLabels["autoscaler"] == a.Name
			}
			i := slices.IndexFunc(h.Spec.Metrics, func(m autoscalingv2.MetricSpec) bool { return m.External != nil && ours(&m.External.Metric) })
			if i < 0 {
				continue
			}
			taken++
			if t := h.Spec.Metrics[i].External.Target; t.AverageValue == nil || t.AverageValue.AsApproximateFloat64() != 1 { // the HPA goes by the field that has a value, and not by the type
				note(&wrong, lookAt(`Write target: {type: AverageValue, averageValue: "1"} for this metric: `+guide,
					"HorizontalPodAutoscaler/%s has this autoscaler's number among its metrics, but with another target than an averageValue of 1. The number is a count of pods, so the HPA makes another one of it.", x.Name))
			}
			canAdd(h, ours)
		case x.Kind == "ScaledObject" && x.Reason == "" && read(so):
			triggers, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
			formula, _, _ := unstructured.NestedString(so.Object, "spec", "advanced", "scalingModifiers", "formula")
			for i, t := range triggers {
				of, _ := t.(map[string]interface{})
				query, _, _ := unstructured.NestedString(of, "metadata", "query")
				ours, sure := asksForTheCount(query, a)
				if !ours {
					continue
				}
				own, _, _ := unstructured.NestedString(so.Object, "spec", "advanced", "horizontalPodAutoscalerConfig", "name")
				taken, keda = taken+1, cmp.Or(own, "keda-hpa-"+x.Name)
				target, _, _ := unstructured.NestedString(of, "metadata", "threshold")
				kind, _, _ := unstructured.NestedString(of, "metricType")
				null, _, _ := unstructured.NestedString(of, "metadata", "ignoreNullValues")
				least, _, _ := unstructured.NestedInt64(so.Object, "spec", "minReplicaCount")
				if _, idle, _ := unstructured.NestedInt64(so.Object, "spec", "idleReplicaCount"); sure && (least == 0 || idle) { // KEDA's default is 0
					note(&wrong, lookAt("Give it the minReplicas of the autoscaler as minReplicaCount, and take idleReplicaCount out: "+guide, "KEDA may take the pods of ScaledObject/%s down to 0. For this autoscaler a "+
						"target at 0 is paused, so its number brings no pod back, whatever comes in.", x.Name))
				}
				if sure && null != "false" && formula == "" {
					note(&wrong, lookAt(`Write ignoreNullValues: "false" for that trigger: `+guide, "ScaledObject/%s has this autoscaler's number among its triggers, but when there is none, KEDA takes that for 0, and the pods of the "+
						"forecast go at once.", x.Name))
				}
				switch one, _ := strconv.ParseFloat(target, 64); { // 0 when it is no number
				case !sure:
					known = false
					note(&unseen, notChecked("Compare it with the query there: "+guide, "ScaledObject/%s has a trigger that asks for %s in another way than the guide. Whether that is the number of this autoscaler "+
						"is not seen here.", x.Name, calculatedCount))
				case formula != "": // KEDA makes one metric of the triggers then, and leaves out those that the formula does not name
					note(&unseen, notChecked("Look whether the formula has the name of that trigger, times its own target: "+guide, "ScaledObject/%s has this autoscaler's number among its triggers, and a formula "+
						"(advanced.scalingModifiers) that says what KEDA makes of them. Whether the forecast adds pods there is not seen here.", x.Name))
				case one != 1 || kind != "" && kind != string(autoscalingv2.AverageValueMetricType):
					note(&wrong, lookAt(`Write threshold: "1" for that trigger, and no metricType: `+guide,
						"ScaledObject/%s has this autoscaler's number among its triggers, but with another target than 1 for each pod. The number is a count of pods, so KEDA makes another one of it.", x.Name))
				default:
					trigger = fmt.Sprintf("s%d-", i)
					health, _, _ := unstructured.NestedMap(so.Object, "status", "health")
					for metric, h := range health {
						if of, _ := h.(map[string]interface{}); strings.HasPrefix(metric, trigger) && of["status"] == "Failing" {
							note(&wrong, lookAt("Look why (kubectl describe scaledobject "+x.Name+"): "+guide, "KEDA has no value for this autoscaler's number (the status of ScaledObject/%s says Failing). So the forecast adds no "+
								"pods. With a fallback its HorizontalPodAutoscaler shows that in its place.", x.Name))
						}
					}
				}
				break
			}
		}
	}
	if n := len(found.Writers); n == 0 || taken < n {
		return finding{}
	}
	c.taken = known
	if keda != "" && !made {
		note(&wrong, lookAt("Look why (kubectl describe scaledobject): "+guide, "KEDA has this autoscaler's number among the triggers of %s, but has made no HorizontalPodAutoscaler with them. So the forecast adds no pods.",
			allOf(found.Conflicts)))
	}
	if wrong.word != "" {
		return wrong
	}
	var do []string
	says := "%s %s this autoscaler's number among the metrics, but the autoscaler takes no forecast into it. So it is the number for the present load."
	if a.Spec.ForecastEngine() == autoscalerv1alpha1.EngineStatistical { // the older engine's forecast takes part without this field, which the API server refuses with it, and without this value
		if why, first := noForecastEver(a); why != "" {
			says += " It can have none" + strings.ReplaceAll(why, "%", "%%") + "."
			do = append(do, first)
		}
		if a.Spec.CentralForecast() == nil {
			do = append(do, "Set spec.behavior.centralForecast")
		}
		if use, err := CentralForecastUseFromEnv(); err == nil && !use { // the check runs in the operator's own pod
			do = append(do, "Set operator.useCentralForecast: true and upgrade the release")
		}
	}
	if !predictionEnabled(a) {
		do = append(do, "Take spec.prediction.enabled: false out")
	}
	if do != nil {
		return lookAt(strings.Join(do, ". ")+": "+guide, says, allOf(found.Conflicts), verb(len(found.Conflicts), "has", "have"))
	}
	if unseen.word != "" {
		return unseen
	}
	return fine("%s %s this autoscaler's number among the metrics. That is how to keep it and have the forecast: leave the mode at Recommend.", allOf(found.Conflicts),
		verb(len(found.Conflicts), "has", "have"))
}

// noForecastEver says why no forecast can take part in the number of this autoscaler, however long all goes on like this ("": one can), and what to do about it.
func noForecastEver(a *autoscalerv1alpha1.PredictiveAutoscaler) (why, do string) {
	const change = "Change that"
	if !predictionEnabled(a) { // that has a word of its own
		return "", ""
	}
	settings, err := resolveV2Settings(a.Spec)
	if err != nil {
		return ": " + err.Error(), change
	}
	if settings.ExtraMaxReplicas == 0 || settings.ExtraMaxPercent == 0 {
		return ": spec.prediction.predictiveExtra allows no pod for it", change
	}
	ref := targetRef(a)
	if compiled, err := compileMetricQuery(requestsSource(a), ref.Namespace, ref.Name); err == nil {
		if why := replayRefusal(settings, compiled.Query); why != "" {
			return ": " + why, change
		}
	}
	ready, st := meta.FindStatusCondition(a.Status.Conditions, "PredictionReady"), a.Status.Prediction
	if ready == nil || ready.ObservedGeneration != a.Generation {
		return "", ""
	}
	switch ready.Reason {
	case v2AutoscalerLimitReached:
		return ": the forecasting service serves as many autoscalers as it is set up for, and this one is not among them", "Raise forecaster.statistical.maxAutoscalers (" + inDocs("helm", "How many autoscalers") + ")"
	case "LeadInsufficient":
		if st != nil && st.Lead != nil { // the operator has one: the service was late for one decision
			return "", ""
		}
		if st != nil && st.Startup != nil {
			if s := st.Startup; s.PendingSeconds != nil && s.DelaySeconds != nil && *s.PendingSeconds >= *s.DelaySeconds { // that pod stands for the time that a start takes
				return " while a pod does not become Ready, by now for " + lasting(time.Duration(*s.PendingSeconds)*time.Second), "Look at that pod (see Pods that come)"
			}
		}
		return ": " + ready.Message, change
	}
	return "", ""
}

// release is how each of the others lets go of the count. The operator takes only KEDA's word for a pause.
func release(writers []autoscalerv1alpha1.ReplicaWriter, mode string) string {
	keda := slices.ContainsFunc(writers, func(x autoscalerv1alpha1.ReplicaWriter) bool { return x.Kind == "ScaledObject" })
	var each []string
	for _, x := range writers {
		switch name := x.Kind + "/" + x.Name; {
		case x.Kind == "ScaledObject":
			each = append(each, "pause "+name+` (annotation autoscaling.keda.sh/paused: "true", without paused-replicas): KEDA then removes its HorizontalPodAutoscaler`)
		case x.Kind == "HorizontalPodAutoscaler" && keda && strings.HasPrefix(x.Name, "keda-hpa-"):
		case x.Kind == "HorizontalPodAutoscaler" || x.Reason == autoscalerv1alpha1.WriterReasonLegacyAPIGroup:
			each = append(each, "remove "+x.String())
		default:
			each = append(each, "set "+name+" to mode Recommend")
		}
	}
	do := allOf(each)
	if mode == autoscalerv1alpha1.ModeActive {
		return strings.ToUpper(do[:1]) + do[1:]
	}
	if !slices.ContainsFunc(writers, func(x autoscalerv1alpha1.ReplicaWriter) bool {
		return x.Kind != "HorizontalPodAutoscaler" && x.Kind != "ScaledObject" || x.Reason != ""
	}) {
		return "Keep it and give it the forecast (" + inDocs("predictive-scaling", "When you have an HPA or KEDA") + "). Or, before the switch, " + do
	}
	return "Before the switch, " + do
}

// --- 3: does a manifest set the count? --------------------------------------------------------------------------------

// manifestCount says only what holds: countRecord has what the API server notes, and what does not show. How `replicas` leaves a manifest without ending all pods but
// one (a field that nobody has any more gets its default, 1) depends on the tool that applies it, and which one that is cannot be seen for sure. So the guide says it.
func manifestCount(w *workload) finding {
	guide := inDocs("coexistence", "A manifest with replicas")
	r, err := w.countRecord()
	if err != nil {
		return notChecked("Look whether a pipeline applies a manifest with `replicas`: "+guide, "who set it is not known: %v.", err)
	}
	const unless = ", unless the tool ignores the field"
	sets := "sets"
	if w.Kind != deploymentKind { // Helm sends only what has changed since its last manifest
		sets = "can set"
	}
	var says []string
	if n := len(r.applied); n > 0 {
		says = append(says, fmt.Sprintf("%s %s it in a manifest. When that is applied again, the count goes back to the manifest's number, or the apply "+
			"stops at a conflict%s", allOf(r.applied), verb(n, "has", "have"), unless))
	}
	if r.noNumber {
		says = append(says, "the manifest of the last client-side apply has `replicas` without a number (annotation last-applied-configuration). Each time that it is applied, "+
			"the count goes to 1"+unless)
	}
	if r.manifestCount != nil {
		says = append(says, fmt.Sprintf("the manifest of the last client-side apply has replicas: %d (annotation last-applied-configuration). When it is applied again, "+
			"the count goes back to %[1]d%s", *r.manifestCount, unless))
	}
	if n := len(r.written); n > 0 {
		says = append(says, fmt.Sprintf("%s wrote it. If the chart or the manifest behind that has `replicas`, %s next run %s the count back to that number%s",
			allOf(r.written), verb(n, "its", "their"), sets, unless))
	}
	look := "Look there: with `replicas` in it, its next run " + sets + " the count back to that number" + unless + ": " + guide
	switch {
	case says != nil:
		return lookAt("Let the tool that applies it ignore the field, or take `replicas` out as the guide says for that tool. Done in another way, one pod is left: "+guide,
			"%s", sentences(says))
	case r.unknown:
		return notChecked("Look whether a pipeline applies a manifest with `replicas`: "+guide, "the cluster has no record of who set it (metadata.managedFields is empty).")
	case r.unseen != nil:
		return notChecked(look, "%s %s written to this %s. Whether a chart or manifest behind that has `replicas` does not show here.", allOf(r.unseen),
			verb(len(r.unseen), "has", "have"), w.Kind)
	case r.manifest:
		return fine("the manifest of the last client-side apply gives no number for `replicas`. If something else applies this %s too, look that its manifest gives none either.", w.Kind)
	case r.scaled:
		return notChecked("Look whether a pipeline applies one: with `replicas` in it, its next run "+sets+" the count back to that number"+unless+": "+guide,
			"whether a manifest has `replicas` cannot be seen any more, because this %s has been scaled since.", w.Kind)
	}
	return fine("no manifest claims it, as far as the cluster can tell. If a pipeline applies this %s, look that its manifest has no `replicas`.", w.Kind)
}

// --- 4 to 6: the pods --------------------------------------------------------------------------------------------------

// thatRun is the containers that run for as long as the pod does: the init containers that are always started again (native sidecars) among them.
func thatRun(s *corev1.PodSpec) []corev1.Container {
	all := slices.Clone(s.Containers)
	for _, c := range s.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			all = append(all, c)
		}
	}
	return all
}

// podsThatCome: every container counts. The pod is Ready when all of them are, and one without a probe is as soon as it runs. So the probe of a sidecar says nothing
// about the application. Which of them answers requests nobody has written down.
func podsThatCome(t *corev1.PodTemplateSpec) (f finding) {
	var without, readiness, startup []string
	for _, c := range thatRun(&t.Spec) {
		switch {
		case c.ReadinessProbe != nil:
			readiness = append(readiness, c.Name)
		case c.StartupProbe != nil: // the kubelet calls a container ready when that has succeeded and it has no other
			startup = append(startup, c.Name)
		default:
			without = append(without, c.Name)
		}
	}
	if n := len(without); n > 0 {
		f = lookAt("Give each container that answers requests or takes work from a queue a readinessProbe: "+inDocs("user-guide", "Pods that come and go"),
			"%s no readiness probe, so Kubernetes takes %s for ready as soon as it runs. If %s answers requests, a new pod can get some before it can serve them. "+
				"If %s takes work from a queue, a release can end old pods before the new ones take work.",
			containers(without)+verb(n, " has", " have"), verb(n, "it", "each"), verb(n, "it", "one of them"), verb(n, "it", "one of them"))
	}
	if n := len(readiness); n > 0 {
		f = f.and(fine("%s %s a readiness probe.", containers(readiness), verb(n, "has", "have")))
	}
	if n := len(startup); n > 0 {
		f = f.and(fine("%s %s a startup probe: a new pod is not Ready before that has succeeded.", containers(startup), verb(n, "has", "have")))
	}
	return f
}

// missingPods is why pods that are asked for do not serve now, an empty answer when all do. That a pod finds no node only the operator has seen.
func missingPods(a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload) (f finding) {
	switch {
	case w.Behind: // each write to the target makes a new generation, and its controller takes note of it within a second
		f = notChecked("Run the check again. If it says the same then, look whether its controller runs: "+inDocs("user-guide", "Conditions and reasons"), "the status of this %s is of an "+
			"earlier generation: its controller has not taken note of the last change yet. So how many pods are Ready, and of which version, is not known.", w.Kind)
	case w.Ready < w.Replicas:
		f = lookAt("If they are not just starting, look at them (kubectl describe): "+inDocs("user-guide", "Conditions and reasons"),
			"%s %s asked for now, and %d %s Ready.", pods(w.Replicas), verb(int(w.Replicas), "is", "are"), w.Ready, verb(int(w.Ready), "is", "are"))
	}
	if w.Mixed && !w.Behind {
		f = f.and(lookAt("Run the check again when all pods are of one version: "+inDocs("user-guide", "Switch to Active, and how to stop"), "pods run that are not of the present pod "+
			"template, because a release of this %s is under way, does not get on or was given up. What stands here about probes, pauses and requests is about the present template, "+
			"and may not hold for them.", w.Kind))
	}
	do := "The message of ScaleOutBlocked says more (kubectl describe pa). What to do: " + inDocs("user-guide", "Alerts")
	if is := foundTrue(a, w, "ScaleOutBlocked"); w.Blocked != "" && !w.Behind {
		blocked := w.Blocked
		if blocked == "FailedCreate" { // the condition of the Deployment has this reason for a deletion that has failed, too: its type says what is known
			blocked = "ReplicaFailure"
		}
		f = f.and(lookAt(do, "by the status of this %s something stands in the way of its pods (%s).", w.Kind, blocked))
	} else if is != nil {
		f = f.and(lookAt(do, "ScaleOutBlocked was True when the operator last looked (%s).", is.Reason))
	}
	return f
}

const (
	hardlyAny   = 2 // seconds between the stop signal and the end of a container: too few to end in order
	enoughPause = 3 // seconds: with one, requests get lost even in a cluster of one node that has nothing else to do
)

// podsThatGo: every container counts here too, because each gets a stop signal of its own. A native sidecar gets it when the others have ended.
func podsThatGo(t *corev1.PodTemplateSpec) (f finding) {
	grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
	if t.Spec.TerminationGracePeriodSeconds != nil {
		grace = *t.Spec.TerminationGracePeriodSeconds
	}
	docs, others, none := inDocs("user-guide", "Pods that come and go"), finding{}, []string(nil)
	for _, c := range t.Spec.Containers {
		s, known, by := int64(0), true, ""
		if c.Lifecycle != nil && c.Lifecycle.PreStop != nil {
			if s, known = pause(c.Lifecycle.PreStop); c.Lifecycle.PreStop.Exec != nil {
				by = ", by the sleep of its image"
			}
		}
		wait := strconv.FormatInt(s, 10) + verb(int(s), " second", " seconds") + " before its end (lifecycle.preStop" + by + ")"
		switch {
		case !known:
			others = others.and(notChecked("Look yourself: it has to wait some seconds before the application is told to end: "+docs,
				"container %s has a lifecycle.preStop, but whether it waits is not known here: only a plain sleep is understood.", c.Name))
		case s == 0: // a sleep of 0 is no pause
			none = append(none, c.Name)
		case s+hardlyAny >= grace:
			others = others.and(lookAt("Make terminationGracePeriodSeconds longer than the pause, by what the application needs to end: "+docs,
				"container %s is told to wait %s, and a pod has %d for all of its end (terminationGracePeriodSeconds). That leaves it hardly any time to end in "+
					"order after the stop signal.", c.Name, wait, grace))
		case s < enoughPause:
			others = others.and(lookAt("Let the container wait some seconds longer: "+docs, "container %s is told to wait only %s. What sends it requests can need longer "+
				"to learn that this pod goes, so some can still reach a pod that is gone.", c.Name, wait))
		default:
			others = others.and(fine("container %s is told to wait %s, of the %d that a pod has for it (terminationGracePeriodSeconds).", c.Name, wait, grace))
		}
	}
	if n := len(none); n > 0 {
		f = lookAt("Let each container that answers requests wait there for some seconds: "+docs,
			"%s end (lifecycle.preStop). If %s answers requests and ends as soon as it is told to, some can still reach a pod that is gone.",
			containers(none)+verb(n, " has no pause before its", " have no pause before their"), verb(n, "it", "one of them"))
	}
	return f.and(others)
}

var (
	aShell   = regexp.MustCompile(`^(?:(?:/usr)?/bin/)?(?:sh|bash|dash|ash)$`)
	aScript  = regexp.MustCompile(`^-[eux]*c$`)                       // the next argument is what the shell runs. Not with every letter: with -n it runs nothing
	twoWords = regexp.MustCompile(`^[ \t]*(\S+)[ \t]+(\S+)[ \t\n]*$`) // what else Go takes for a space belongs to the word for a shell
	aSleep   = regexp.MustCompile(`^(?:(?:/usr)?/bin/)?sleep$`)
	aTime    = regexp.MustCompile(`^([0-9]{1,6})([smhd]?)$`)
)

// pause is how long a preStop hook waits, in seconds, when it is nothing but a wait: the action sleep, or the sleep of the image, with a shell or without. What another
// command does cannot be told from here. One part of it can end it at once, and another can keep the shell from running any of it.
func pause(h *corev1.LifecycleHandler) (seconds int64, known bool) {
	if h.Sleep != nil {
		return h.Sleep.Seconds, true
	}
	if h.Exec == nil {
		return 0, false
	}
	c := h.Exec.Command
	if len(c) == 3 && aShell.MatchString(c[0]) && aScript.MatchString(c[1]) {
		if words := twoWords.FindStringSubmatch(c[2]); words != nil {
			c = words[1:]
		}
	}
	if len(c) != 2 || !aSleep.MatchString(c[0]) {
		return 0, false
	}
	m := aTime.FindStringSubmatch(c[1])
	if m == nil {
		return 0, false
	}
	seconds, err := strconv.ParseInt(m[1], 10, 64)
	return seconds * map[string]int64{"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}[m[2]], err == nil
}

func podRequests(t *corev1.PodTemplateSpec) finding {
	asks := func(r *corev1.ResourceRequirements, what corev1.ResourceName) bool {
		if r == nil {
			return false
		}
		q, ok := r.Requests[what]
		if !ok {
			q = r.Limits[what] // Kubernetes copies it when it creates the pod
		}
		return !q.IsZero()
	}
	var names, missing []string
	whole := 0 // how many of the two the pod itself asks for
	for _, what := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if asks(t.Spec.Resources, what) {
			whole++
		}
	}
	for _, c := range thatRun(&t.Spec) {
		var lacks []string
		if !asks(&c.Resources, corev1.ResourceCPU) && !asks(t.Spec.Resources, corev1.ResourceCPU) {
			lacks = append(lacks, "no CPU")
		}
		if !asks(&c.Resources, corev1.ResourceMemory) && !asks(t.Spec.Resources, corev1.ResourceMemory) {
			lacks = append(lacks, "no memory")
		}
		if names = append(names, c.Name); lacks != nil {
			missing = append(missing, fmt.Sprintf("container %s asks for %s", c.Name, allOf(lacks)))
		}
	}
	switch {
	case missing != nil:
		return lookAt("Write resources.requests into the pod template: "+inDocs("user-guide", "Switch to Active, and how to stop"),
			"%s. Unless a LimitRange of the namespace fills that in, the scheduler puts such pods on nodes without knowing what they need.", allOf(missing))
	case whole == 2:
		return fine("the pod as a whole asks for CPU and memory.")
	case whole == 1:
		return fine("CPU and memory are asked for, by the pod as a whole or by its containers.")
	}
	return fine("%s %s for CPU and memory.", containers(names), verb(len(names), "asks", "ask"))
}

// --- 7: may the operator write? ---------------------------------------------------------------------------------------

func (c *checker) permission(ctx context.Context, w *workload) finding {
	if c.taken {
		return fine("the operator needs none: in mode Recommend it writes nothing. What sets the count: see Other scalers.")
	}
	plural, _ := meta.UnsafeGuessKindToResource(schema.GroupVersionKind{Group: w.Group, Kind: w.Kind})
	var says, do []string
	refused := false
	allowlist, err := WriteAllowlistFromEnv()
	why := allowlist.refusal(w.Kind, w.Namespace, w.Name, w.UID)
	if err != nil {
		why = err.Error()
	}
	if why != "" {
		refused, says = true, append(says, why)
		do = append(do, fmt.Sprintf("Put namespace %s, name %s and uid %s into operator.writeAllowlist and upgrade the release: ", w.Namespace, w.Name, w.UID)+
			inDocs("helm", "Limiting the replica write to reviewed Deployments, by UID"))
	}
	// A write begins with a read of the count.
	mayNot, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (verbs []string, err error) {
		for _, does := range []string{"get", "update"} {
			ask := &authorizationv1.SelfSubjectAccessReview{Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: w.Namespace, Verb: does, Group: plural.Group, Resource: plural.Resource, Subresource: "scale", Name: w.Name}}}
			if err = c.api.Create(ctx, ask); err != nil {
				return verbs, err
			} else if !ask.Status.Allowed {
				verbs = append(verbs, does)
			}
		}
		return verbs, nil
	})
	switch {
	case err != nil:
		says = append(says, "Whether the operator has the permission is not known: "+apiWords(err))
		do = append(do, "Run the check again.")
	case mayNot != nil:
		refused = true
		says = append(says, fmt.Sprintf("the operator's service account may not %s %s/scale of %s/%s", allOf(mayNot), plural.Resource, w.Namespace, w.Name))
		grant := "operator.rbac.scaleWrite: true"
		if w.Kind != deploymentKind {
			grant += " and operator.rbac.argoRollouts: true"
		}
		do = append(do, fmt.Sprintf("Set %s, add %s to operator.rbac.scaleTargets if that names any, and upgrade the release: ",
			grant, w.Name)+inDocs("helm", "Limiting the replica write to named Deployments"))
	}
	switch {
	case refused:
		return lookAt(strings.Join(do, ". "), "in mode Active nothing could be written: %s", sentences(says))
	case err != nil:
		return notChecked("Run the check again.", "%s.", apiWords(err))
	case allowlist != nil:
		return fine("the operator may set the count of this %s, and operator.writeAllowlist has it as it is now.", w.Kind)
	}
	return fine("the operator may set the count of this %s.", w.Kind)
}

// --- 8: is maxReplicas enough? ----------------------------------------------------------------------------------------

const (
	peakRange = "[7d:1m]"       // the last seven days, one look a minute, as the operator usually decides: looks at the full five minutes miss a burst at each full hour
	aRateOnly = " >= 0 < +Inf"  // what is no number, infinite or below 0 is no rate, and the operator keeps the count then
	thinStep  = 7 * time.Minute // for how much of the week there is a rate, and what one pod got. Such looks go through all minutes of the hour: every five minutes, or every quarter of an hour, they would never see what comes, or is missing, at each full hour
	thinRange = "[7d:7m]"
	longAgo   = "946684800" // the year 2000: no store has anything from then
)

// bounds is what the operator found when it last looked, and then the week in the store. A decision counts a forecast too, and sees a burst that is shorter than a look.
func (c *checker) bounds(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload) (f finding) {
	if is := foundTrue(a, w, "ScalingLimited"); is != nil {
		f = lookAt(raiseMax(a), "ScalingLimited was True when the operator last looked (%s).", is.Reason)
	}
	return f.and(c.week(ctx, a, w))
}

func raiseMax(a *autoscalerv1alpha1.PredictiveAutoscaler) string {
	if hasCPU(requestsSource(a)) {
		return "Raise maxReplicas as far as the cluster and what the application depends on can take it, or give the pods more CPU: " + inDocs("user-guide", "Troubleshooting")
	}
	return "Look first whether the query counts the same as capacityPerReplica, and per second. If it does, raise maxReplicas as far as the cluster and what the application " +
		"depends on can take it, or measure capacityPerReplica again: " + inDocs("user-guide", "Troubleshooting")
}

var (
	addUp = "Look whether the query adds up all pods, as sum(...) does: " + inDocs("predictive-scaling", "The query")
	parts = "Run the query yourself, part by part: " + inDocs("predictive-scaling", "The query")
	aRate = "Correct the query. What can fall below 0 needs clamp_min(x, 0), and what it divides by must not be 0: " + inDocs("configuration", "The request-rate query")
	// Labels that can have another value for another pod or scrape target (app_kubernetes_io_instance is one of the whole application), and a number that a query has
	// without any counter.
	aPod    = regexp.MustCompile(`(?i)(^|_)pod(_?(name|ip|uid|id))?$|^(exported_)?(service_)?instance(_id)?$`)
	aVector = regexp.MustCompile(`(?i)\bvector\s*\(`)
)

// notAQuery is what to do when the query cannot be compiled. That of the operator for the CPU is not valid for one reason: the target's name is too long for it (cpuQuery).
func notAQuery(a *autoscalerv1alpha1.PredictiveAutoscaler) string {
	if hasCPU(requestsSource(a)) {
		return "The name of the target is too long for the operator's own query. Give the autoscaler one of its own, with another pattern for the names of the pods: " + inDocs("cpu", "What it stands for")
	}
	return "Correct the query (see Decisions): " + inDocs("user-guide", "Troubleshooting")
}

func (c *checker) week(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload) (f finding) {
	paused := w != nil && w.Replicas == 0
	yourself := "look up your highest rate yourself and divide it by capacityPerReplica: "
	if hasCPU(requestsSource(a)) {
		yourself = "look up the most CPU that your pods used together, and divide it by what one pod can take (CapacityConfigured says it): "
	}
	keeps := " While that is so, " + keepsCount + "."
	if paused { // nothing is written then (see Decisions)
		keeps = ""
	}
	afterADay := "Run the check again after a whole day with its peak: " + inDocs("predictive-scaling", "Switch to Active")
	perPod, _, ok := perReplicaCapacityRPM(a.Spec)
	if c.lacksCPU != "" {
		do := "Run the check again. If it says the same then, look at the target (see Other scalers): docs/cpu.md"
		if strings.Contains(c.lacksCPU, asksForNone) {
			do = "Write resources.requests.cpu into the pod template, or for a container that something else puts into the pods, there: docs/cpu.md"
			if w != nil && w.Mixed { // the pods of the new version may not serve yet, and are not asked then
				do = "Does the release that is under way put that right? Then wait until its pods have taken the place of the others, and run the check again. If it does not: write" + strings.TrimPrefix(do, "Write")
			}
			if c.askedNow {
				do = "The pods of the present template have it, or no longer have that container. Wait until no pod from before is left, and run the check again: docs/cpu.md"
			}
		}
		return notChecked(do, "spec.metrics.cpu.targetPercent is a part of the CPU that a pod asks for, and that is not known: %s.", c.lacksCPU)
	} else if !ok {
		return notChecked("Set capacityPerReplica: "+inDocs("configuration", "Measuring capacityPerReplica"),
			"what one pod can serve is not known (see Decisions), and without it a rate says nothing about a number of pods.")
	}
	ref := targetRef(a)
	compiled, err := compileMetricQuery(requestsSource(a), ref.Namespace, ref.Name)
	present, whose := compiled.Query, "as the autoscaler counts them"
	if err == nil && hasCPU(requestsSource(a)) && w != nil && w.Serving != "" {
		var active string
		if active, err = cpuQuery(ref.Namespace, ref.Name, w.Serving); w.Preview { // it is no demand, and the operator does not count it
			present = active
		} else { // for five minutes after a promotion the operator goes by the version before, too, and nobody tells this command which that was
			whose = "those of every version that is still there"
		}
	}
	if err != nil {
		return notChecked(notAQuery(a), "the autoscaler's query is not valid, so the store cannot be asked.")
	}
	query, several, wrong, parts := compiled.Query, severalSeries(0), notARate(""), parts
	if hasCPU(requestsSource(a)) {
		parts = "Look whether the store has both for these pods, container_cpu_usage_seconds_total of the kubelet and kube_pod_status_ready of kube-state-metrics: docs/cpu.md"
	}
	ctx, cancel := context.WithTimeout(ctx, checkStoreTimeout)
	defer cancel()

	// First the operator's own question, for which it waits as long. While that has no answer, the others have none either.
	now, labels, err := c.ask(ctx, metricsWaitPolicy.Request, present, nil)
	if err == nil {
		now, err = perMinute(now)
	}
	noRate := stderrors.Is(err, errNoSeries)
	if stderrors.As(err, &several) {
		return lookAt(addUp, "the autoscaler's query gives %d series now, and the operator needs exactly one.%s", several, keeps)
	} else if stderrors.As(err, &wrong) {
		return lookAt(aRate, "the value of the autoscaler's query is %s now, so it is no rate.%s", string(wrong), keeps)
	} else if err != nil && !noRate {
		return notChecked("Look at the query, whether the store runs, at prometheus.url and at networkPolicy.prometheus: "+inDocs("user-guide", "Troubleshooting"),
			"the metrics store gives no rate for the autoscaler's query: %s.%s", requestWords(err), keeps)
	}
	pod := ofOnePod(labels)
	if f = pod; noRate && !paused { // the pods of a paused target may be those that count the requests
		f = lookAt(parts, "the autoscaler's query has no answer now.%s", keeps)
	}
	alone := f // what is known when the week has no answer
	if needed := replicasFor(now, perPod); needed > a.Spec.MaxReplicas {
		alone = f.and(lookAt(raiseMax(a), "the rate is now %s%s. That needs %s, and maxReplicas is %d, too few for it.",
			perSecond(now, perPod), unitOf(requestsSource(a)), pods(needed), a.Spec.MaxReplicas))
	}
	if word := notReplayable(query); word != "" {
		return alone.and(notChecked("Compare it yourself: "+yourself+inDocs("configuration", "Evidence from the recorded demand"),
			"the autoscaler's query uses %q, which is not known to give for a past time what it gave then. So the store was not asked for the last 7 days.", word))
	}

	// A query that answers without the counter has an answer for each look, so nobody can count what the store has. Some stores refuse to look so far back.
	rate, _, err := c.ask(ctx, metricsWaitPolicy.Request, query, url.Values{"time": {longAgo}})
	always, hidden := err == nil, err != nil && !stderrors.Is(err, errNoSeries) && aVector.MatchString(query)
	if always {
		f = f.and(lookAt(`Take "or vector(0)", or what else answers there, out of the query: `+inDocs("predictive-scaling", "The query"),
			"the autoscaler's query answers when the store has nothing, too: of the year 2000 it says %g. So a failure of the monitoring looks like that rate, "+
				"and the operator goes by it.", rate))
	}

	looks, peakLooks, there := "of the last 7 days, one look a minute, ", peakRange, "("+query+")"+aRateOnly
	if hasCPU(requestsSource(a)) { // this query has the highest value of five minutes already, and one look costs what eleven of a usual query do
		looks, peakLooks, there = "of the last 7 days ", "[7d:5m]", cpuThere(ref.Namespace, ref.Name)
	}
	// max_lookback is VictoriaMetrics' own. Without it increase() gives all that was counted while no scrape worked to the first looks after that, which the
	// operator's own question does not (ml-engine/forecasting/history.py).
	inWeek := url.Values{"max_lookback": {"5m"}, "timeout": {checkStoreTimeout.String()}} // after that time nobody waits for the store's answer any more
	peak, labels, err := c.ask(ctx, checkStoreTimeout, "max_over_time(("+query+")"+peakLooks+")", inWeek)
	if err == nil {
		peak, err = perMinute(peak)
	}
	switch none := stderrors.Is(err, errNoSeries); {
	case stderrors.As(err, &several):
		return lookAt(addUp, "the autoscaler's query gave %d different series in the last 7 days, perhaps one after the other. The operator needs exactly one at any time.", several)
	case none && noRate && paused:
		return notChecked(parts, "the store has nothing for the autoscaler's query, neither now nor in the last 7 days.")
	case none && noRate:
		return f.and(notChecked(parts, "the store has nothing for it in the last 7 days either."))
	case none && hasCPU(requestsSource(a)):
		return alone.and(notChecked("Run the check again in five minutes. If it says the same then: "+inDocs("cpu", "Check it once"), "the autoscaler has a number now, but had none at any look at the last 7 days, "+
			"one every five minutes. That is so when all pods are new."))
	case none:
		return alone.and(notChecked("If the counter is new, run the check again after a whole day with its peak. If it is not, compare the times in the query with the scrape interval: "+
			inDocs("predictive-scaling", "The query"), "the autoscaler's query has an answer now, but it had none at any full minute of the last 7 days. That is so when the counter is "+
			"new, and when a time in the query is too short for the scrape interval: then the operator often finds no rate."))
	case stderrors.As(err, &wrong):
		return alone.and(lookAt(aRate, "the value of the autoscaler's query was %s in the last 7 days, at least for a time. While that is so, it is no rate, and %s.", string(wrong), keepsCount))
	case err != nil:
		return alone.and(notChecked("Run the check again. If it says the same then: "+yourself+inDocs("user-guide", "Troubleshooting"),
			"the store gave no number for the last 7 days: %s.", requestWords(err)))
	}
	if pod.word == "" { // there was no answer for now, or it came from another part of the query
		f = f.and(ofOnePod(labels))
	}
	steps, _, err := c.ask(ctx, checkStoreTimeout, "count_over_time(("+there+")"+thinRange+")", inWeek)
	part, less, do := "", false, afterADay // for how much of the week there is an answer, and whether the usual peak can be missing in it
	switch covered := time.Duration(steps) * thinStep; {
	case always || hidden:
		if part, less = "With such a query nobody can see for how much of them the store has anything", true; always {
			do = "" // the query comes first
		}
	case err != nil && !stderrors.Is(err, errNoSeries):
		part, less, do = "The store did not say for how much of them the query gives a rate", true, "Run the check again."
	case covered < thinStep:
		part, less = "The query gives a rate for only a few minutes of them", true
	case covered < 167*time.Hour: // an hour is less than the first decimal shows
		part, less = "The query gives a rate for roughly "+lasting(covered)+" of them", covered < 24*time.Hour
	}
	if part != "" {
		part = " " + part + map[bool]string{true: ", so the usual peak can be missing.", false: "."}[less]
	}
	if peak = max(peak, now); peak == 0 { // now is a look, too
		return f.and(lookAt("If the application had requests, the query is wrong: "+inDocs("predictive-scaling", "The query"),
			"the highest rate "+looks+"is 0. For that rate alone the operator calculates minReplicas, %d.%s", a.Spec.MinReplicas, part))
	}
	c.peak = peak
	needed, tooFew := replicasFor(peak, perPod), ""
	if needed > a.Spec.MaxReplicas {
		tooFew = ", too few for it"
	}
	says := fmt.Sprintf("the highest rate "+looks+"is %s%s. That needs %s, and maxReplicas is %d%s.%s", perSecond(peak, perPod), unitOf(requestsSource(a)), pods(needed),
		a.Spec.MaxReplicas, tooFew, part)
	if hasCPU(requestsSource(a)) && !noRate { // to be compared with what kubectl top says (docs/cpu.md)
		says = "the pods use " + perSecond(now, perPod) + " CPU cores now, " + whose + ". T" + strings.TrimPrefix(says, "t")
	}
	switch {
	case tooFew != "":
		return f.and(lookAt(raiseMax(a), "%s", says))
	case less:
		return f.and(notChecked(do, "%s", says))
	}
	return f.and(fine("%s", says))
}

// perSecond is a rate for the reader, with so many digits that the reader comes to the same number of pods. The operator calculates in requests per minute.
func perSecond(rpm, perPod float64) (text string) {
	form, digits := byte('f'), 1
	if rpm < 60 {
		form, digits = 'g', 2
	}
	for range 4 {
		text = strconv.FormatFloat(rpm/60, form, digits, 64)
		if read, err := strconv.ParseFloat(text, 64); err == nil && replicasFor(read*60, perPod) == replicasFor(rpm, perPod) {
			return text
		}
		digits++
	}
	return "a little more than " + strings.TrimSuffix(strings.TrimRight(text, "0"), ".")
}

// ask is the answer to one question to the metrics store, with its labels.
func (c *checker) ask(ctx context.Context, limit time.Duration, query string, more url.Values) (value float64, labels map[string]string, err error) {
	type answer struct {
		value  float64
		labels map[string]string
	}
	got, err := inTime(ctx, limit, func(ctx context.Context) (a answer, err error) {
		a.value, err = c.store.instant(ctx, query, more, &a.labels)
		return a, err
	})
	return got.value, got.labels, err
}

// ofOnePod is what to say of an answer with such a label. Its query looks right for as long as there is one pod. One that asks for a single value of the label can be right (a
// gateway counts for all pods) or wrong (a pod counts for itself), which the reader has to judge. The label is not printed: a store may write into an answer what it was sent.
func ofOnePod(labels map[string]string) (f finding) {
	for name := range labels {
		if aPod.MatchString(name) {
			return lookAt(addUp, "the answer to the autoscaler's query has a label like pod or instance, which can be another one for each pod or scrape target. With "+
				"two series the operator knows no rate.")
		}
	}
	return f
}

// --- 9: did a pod ever get as many requests as it is said to serve? ---------------------------------------------------

const (
	perPodQuantile = "0.98"          // the highest looks, half an hour a day, are left out: in a daily rise few pods are ready for many requests, and that they got them does not say that they could serve them
	perPodWeek     = 156 * time.Hour // six days and a half are the week, for what its usual peak is
	perPodSeen     = 0.8             // of capacityPerReplica: a capacity is about 80 % of what a load test gave

	// readsOfCPU in ten minutes are one every 40 seconds. With fewer the number is several times too high for five minutes when many pods end at once (docs/cpu.md).
	readsOfCPU = 15

	// roomForCPU: by the CPU and without an HPA, a pod should be able to use so many times what the autoscaler counts with (docs/cpu.md has the trial).
	roomForCPU = 2
)

// onePod compares capacityPerReplica with what a ready pod got in the last seven days. A number that nobody has measured is the usual reason for too few pods after the
// switch: until then there were enough of them to hide it, and from then on each one gets up to that many requests. Whether they were answered in time is not seen here.
func (c *checker) onePod(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler, w *workload) finding {
	if hasCPU(requestsSource(a)) {
		version := ""
		if w != nil {
			version = w.Serving
		}
		pod, err := cpuSeriesOf(targetRef(a).Namespace, targetRef(a).Name, version)
		if err != nil || c.lacksCPU != "" {
			return notChecked("See Bounds first: docs/cpu.md", "what one pod can take is not known: see Bounds.")
		}
		f := fine("nothing has to be measured. What one pod can take is %d %% of the CPU that it asks for (spec.metrics.cpu.targetPercent).", a.Spec.Metrics.CPU.TargetPercent)
		if c.room > 0 && c.room < roomForCPU && !c.taken {
			f = f.and(lookAt(fmt.Sprintf("Raise the limit to %d times that at least, or keep an HPA and give it the forecast: ", roomForCPU)+inDocs("cpu", "Without an HPA"),
				"but the CPU limit of %s is only %.1f times that. When the load jumps further, nobody sees how far, and without an HPA it takes minutes until there are enough pods.",
				c.whose, math.Floor(c.room*10)/10))
		}
		if w != nil {
			if n, _, err := c.ask(ctx, metricsWaitPolicy.Request, "count("+pod.settled+")", nil); err == nil && n > float64(max(w.Ready, w.Replicas)) {
				f = f.and(lookAt("If the store holds several clusters, write the query yourself, with the label of this one: "+inDocs("cpu", "When the query needs a change"),
					"the store shows %s of this name and namespace that have been Ready for two minutes, and the %s has %s. If none was removed in the last minute, the others are those of "+
						"another cluster, or of a Job with a name like %s-db5467, and their CPU counts, too.", pods(int32(min(n, math.MaxInt32))), w.Kind, pods(max(w.Ready, w.Replicas)),
					targetRef(a).Name))
			}
			if n, _, err := c.ask(ctx, metricsWaitPolicy.Request, pod.in("min(max by (pod) (count_over_time(USED[10m]) and USED offset 10m and last_over_time(USED[2m])))"), nil); err == nil && n > 0 && n < readsOfCPU {
				f = f.and(lookAt("Let it read the kubelets every 30 seconds or more often, or look why it could not read one of them in the last ten minutes: "+inDocs("cpu", "1. Create the autoscaler"), "the store has the CPU of the pods, or of some of them, only every %.0f seconds. That is too seldom: "+
					"when many pods end at once, the number is several times too high for five minutes.", 600/n))
			}
		}
		return f
	}
	measure, compare := inDocs("configuration", "Measuring capacityPerReplica"), inDocs("predictive-scaling", "What one pod can serve")
	if c.peak == 0 {
		return notChecked("See Bounds first. Then: "+measure, "this needs the capacity and the rates of the last 7 days too: see Bounds.")
	}
	perPod, _, _ := perReplicaCapacityRPM(a.Spec) // Bounds has compared both with the week
	ref := targetRef(a)
	compiled, err := compileMetricQuery(requestsSource(a), ref.Namespace, ref.Name)
	if err != nil {
		return notChecked(notAQuery(a), "the autoscaler's query is not valid.")
	}
	// Two clusters in one store can each have a workload of this name. Then the number of its pods is known only when it is the same in both.
	alike := func(series string) string { return "(max(" + series + ") == min(" + series + "))" }
	// A rate looks back, so right after pods have gone it has the requests of these, too. It belongs to the highest number of the last five minutes, not to that of now.
	// This autoscaler can have had another target, also one of the same name: a Deployment, and then a Rollout.
	ready := alike(fmt.Sprintf("max_over_time(predictive_autoscaler_target_ready_replicas{namespace=%q,autoscaler=%q,kind=%q,application=%q}[5m])", a.Namespace, a.Name, targetKind(a), ref.Name))
	from := "for a Rollout only the operator's own metrics say it"
	if known := readyPodsSeries(a); known != "" {
		ready, from = alike("max_over_time("+known+"[5m])")+" or "+ready, "kube_deployment_status_replicas_ready of kube-state-metrics, or the operator's own metrics"
	}
	each := "(((" + compiled.Query + ")" + aRateOnly + ") / on() ((" + ready + ") > 0))" + thinRange
	ctx, cancel := context.WithTimeout(ctx, checkStoreTimeout/2) // for both questions
	defer cancel()
	more := url.Values{"max_lookback": {"5m"}, "timeout": {(checkStoreTimeout / 2).String()}}
	looks, _, err := c.ask(ctx, checkStoreTimeout/2, "count_over_time("+each+")", more)
	covered := time.Duration(looks) * thinStep
	if stderrors.Is(err, errNoSeries) || err == nil && covered < 24*time.Hour {
		return notChecked("Run the check again after a whole day with its peak, or compare it yourself: "+compare, "for less than a whole day of the last 7 the store has both a rate and "+
			"how many pods were ready, one at least (%s; two different numbers, as from two clusters, are none). So nobody can see here how many requests one pod got.", from)
	}
	var got float64
	if err == nil {
		got, _, err = c.ask(ctx, checkStoreTimeout/2, "quantile_over_time("+perPodQuantile+", "+each+")", more)
	}
	if err == nil {
		got, err = perMinute(got)
	}
	if err != nil {
		return notChecked("Run the check again. If it says the same then: "+compare, "the store gave no number for the requests that one ready pod got: %s.", requestWords(err))
	}
	capacity := asWritten(perPod)
	says := fmt.Sprintf("in the last 7 days the query gave up to %s%s for each ready pod (the highest moments, 2 %% of the time, are left out), and capacityPerReplica is %s.", roundRate(got),
		unitOf(requestsSource(a)), capacity)
	most, active := perPod, capacity                                           // what a pod can get in mode Active
	if least := c.peak / float64(max(1, a.Spec.MinReplicas)); least < perPod { // minReplicas can be more than the requests need
		most, active = least, roundRate(least)
	}
	switch {
	case got >= perPodSeen*most && most < perPodSeen*perPod:
		return fine("%s With minReplicas %d a pod gets %s on average at the highest rate of these days, when all of them are ready. Whether the pods answered in time is not seen here.",
			says, a.Spec.MinReplicas, active)
	case got >= perPodSeen*most:
		return fine("%s Whether the pods answered in time is not seen here.", says)
	case covered < perPodWeek:
		return notChecked("Run the check again when a whole week is recorded, or measure it: "+measure, "%s But the store has both a rate and the number of ready pods for only roughly %s of these "+
			"days, so the usual peak can be missing.", says, lasting(covered))
	}
	begin := "measure it"
	if got >= 0.06 { // a thousandth of a request per second
		begin = "begin with " + roundRate(got) + ", but only if the pods kept up with that then (answers in time, no errors, no growing queue)"
	}
	return lookAt("If "+capacity+" comes from a load test, all is well. If nobody has measured it, "+begin+": "+measure,
		"%s In mode Active a pod gets up to %s, more than it did nearly all the time.", says, active)
}

// roundRate is a rate per minute as requests per second, for a reader who does not calculate with it.
func roundRate(rpm float64) string {
	if rps := rpm / 60; rps < 10 {
		return strconv.FormatFloat(rps, 'g', 2, 64)
	}
	return strings.TrimSuffix(strconv.FormatFloat(rpm/60, 'f', 1, 64), ".0")
}

// --- words -------------------------------------------------------------------------------------------------------------

// apiWords is a failed question to the API server: what was asked, and the kind of the answer. Nobody knows whose words the answer has. They can be those of a webhook, or
// of something in front of the API server that gives the request back, with the operator's token in it. So none of them are shown.
func apiWords(err error) (words string) {
	own, question, at, tooLarge, status := said(""), asked{}, (*url.Error)(nil), (*http.MaxBytesError)(nil), errors.APIStatus(nil)
	switch {
	case stderrors.As(err, &own):
		return own.Error()
	case stderrors.As(err, &tooLarge):
		words = fmt.Sprintf("the API server's answer is larger than what this command reads of one (%d MiB)", tooLarge.Limit>>20)
	case timeoutError(err):
		words = "the API server did not answer (timeout)"
	case stderrors.As(err, &at):
		words = "the API server cannot be reached: " + linkWords(at)
	case notThere(err):
		words = "the API server has no such object"
	case meta.IsNoMatchError(err):
		words = "the API server does not serve this kind"
	case stderrors.As(err, &status):
		code := int(status.Status().Code)
		words = strings.TrimSpace(fmt.Sprintf("HTTP %d %s", code, http.StatusText(code))) + " from the API server or from something in front of it (its text is not shown here)"
	}
	if words = cmp.Or(words, "the answer of the API server cannot be read"); stderrors.As(err, &question) {
		return question.what + ": " + words
	}
	return words
}

// notThere: the API server itself says that it has no such object, and not something in front of it.
func notThere(err error) bool {
	return errors.IsNotFound(err) && !errors.HasStatusCause(err, metav1.CauseTypeUnexpectedServerResponse)
}

// requestWords is a failed question to the metrics store. What the store, or something in front of it, has said is not shown: it can give the request back, or a login.
func requestWords(err error) string {
	at, refusal := (*url.Error)(nil), quoted{}
	switch {
	case timeoutError(err):
		return "no answer in time"
	case stderrors.As(err, &refusal):
		return fmt.Sprintf("HTTP %d (its text is not shown here)", refusal.code)
	case stderrors.As(err, &at):
		return storeFailure(at).Error()
	}
	return bare(strings.TrimPrefix(err.Error(), errMetricsUnavailable.Error()+": "))
}

// linkWords is a connection that failed, by its kind: its own text can quote what the other side has sent.
func linkWords(err error) string {
	var (
		lookup    *net.DNSError
		number    syscall.Errno
		untrusted *tls.CertificateVerificationError
	)
	switch {
	case stderrors.As(err, &lookup):
		return "name resolution of " + lookup.Name + " failed"
	case stderrors.As(err, &untrusted):
		return "its certificate cannot be verified"
	case stderrors.As(err, &number): // the system's words for a number, such as "connection refused"
		return number.Error()
	}
	return "the connection was cut or refused, or the answer is not valid HTTP"
}

var address = regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://)(?:[^\s/?#"@]*@)?([^\s/?#"'@]*)[^\s"]*`) // an apostrophe can stand in a path

// shown is a text of this command as it is printed: on one line, and of each address only the host. The name of a target is any text, and behind a host there can be a key.
func shown(text string) string { return oneLine(address.ReplaceAllString(text, "$1$2")) }

// oneLine is a text that fits into an item, whatever another service has put into its answer: pages, line ends, control characters.
func oneLine(text string) string {
	printable := strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, text)
	return shorten(strings.Join(strings.Fields(printable), " "), 1500)
}

// bare is a text without its full stop, or the line end of another service's answer.
func bare(text string) string { return strings.TrimRight(text, ". \r\n") }

// sentences puts a full stop behind each of the texts, which may have one, and begins each but the first with a capital letter.
func sentences(texts []string) string {
	var out []string
	for i, s := range texts {
		if s = bare(s) + "."; i > 0 {
			s = strings.ToUpper(s[:1]) + s[1:]
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

func allOf(names []string) string {
	if n := len(names); n > 1 {
		return strings.Join(names[:n-1], ", ") + " and " + names[n-1]
	}
	return strings.Join(names, "")
}

func containers(names []string) string {
	return verb(len(names), "container ", "containers ") + allOf(names)
}

func verb(n int, one, more string) string {
	if n == 1 {
		return one
	}
	return more
}

func pods(n int32) string { return fmt.Sprintf("%d %s", n, verb(int(n), "pod", "pods")) }

// lasting is a time for a sentence, never more than it was.
func lasting(d time.Duration) string {
	switch {
	case d >= 48*time.Hour:
		return strconv.FormatFloat(math.Floor(d.Hours()/2.4)/10, 'f', -1, 64) + " days"
	case d >= 2*time.Hour:
		return fmt.Sprintf("%d hours", d/time.Hour)
	case d >= 2*time.Minute:
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
	return fmt.Sprintf("%d seconds", max(0, d/time.Second))
}
