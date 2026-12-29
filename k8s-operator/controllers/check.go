package controllers

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"maps"
	"math"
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
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The check: /manager check <namespace>/<autoscaler>, what could go wrong with this autoscaler in mode Active. The operator can be right and a request is still
// lost, because whether it does good depends on things around it that it can read and never mentions. So somebody asks once, before the switch, and gets the
// answers to eight questions, always all of them and in the same order. It is a command and no condition: nothing runs all the time, and nothing holds a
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

	lastDecisionOf = `predictive_autoscaler_last_decision_timestamp_seconds{autoscaler=%q,namespace=%q} `
)

// Variables so that tests can change them: where the operator in the same pod serves its metrics (--metrics-bind-address), and how long the check waits, so that it
// ends within a minute whatever does not answer.
var (
	ownMetrics = "http://localhost:8080/metrics"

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
	} else if g.do != "" && !strings.Contains(f.do, g.do) {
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
}

func newChecker(cfg *rest.Config, scheme *runtime.Scheme, lease string) (*checker, error) {
	cfg = rest.CopyConfig(cfg)
	cfg.Timeout = checkAPITimeout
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

// Check runs the command with what follows its name on the command line, and returns its exit code: 0 there is nothing to look at, 1 there is something, or something
// that could not be checked, 2 the check could not be made. Then one line on problems says why, and what to type.
func Check(args []string, scheme *runtime.Scheme, lease string, out, problems io.Writer) int {
	ctrl.SetLogger(logr.Discard()) // what the libraries log is no part of the answer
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
		fmt.Fprintln(problems, "check: "+oneLine(err.Error()))
	}
	return code
}

// alone holds the one place that there is for a check, until done. Checks share the memory of the container with the operator, and thirty at a time ended it. Those that
// come meanwhile do not wait, because they would need memory for that. The lock is on the program's own file: it is there without a file system to write to, each
// container has its own, and it ends with the process. Where there is no such lock, there is no reason to refuse the check.
func alone() (done func(), err error) {
	exe, err := os.Executable()
	if err != nil {
		return func() {}, nil
	}
	f, err := os.Open(exe)
	if err != nil {
		return func() {}, nil
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); stderrors.Is(err, syscall.EWOULDBLOCK) {
		f.Close()
		return nil, stderrors.New("another check is running here, and there is memory for one at a time. Type the command again when it has ended, " +
			"in a minute at the latest")
	}
	return func() { f.Close() }, nil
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
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	a, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (*autoscalerv1alpha1.PredictiveAutoscaler, error) {
		a := &autoscalerv1alpha1.PredictiveAutoscaler{}
		return a, c.api.Get(ctx, key, a)
	})
	if err != nil {
		return 2, c.noAutoscaler(ctx, key, err)
	}
	target := strings.TrimPrefix(targetRef(a).String(), "/") // as the autoscaler names it: its namespace may be another one, or empty
	fmt.Fprintf(out, "%s scales %s %s, mode %s, %s\n\n", key, targetKind(a), target, a.Spec.EffectiveMode(), c.now().UTC().Format("2006-01-02 15:04:05 UTC"))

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
		{"Bounds", func() finding { return c.bounds(ctx, a) }},
		{"Permission", ofTarget(func() finding { return c.permission(ctx, w) })},
	}
	number := map[string]int{}
	for _, q := range questions {
		f := q.ask()
		number[f.word]++
		fmt.Fprintf(out, "%-6s%s: %s\n", f.word, q.title, oneLine(withoutAddresses(f.says)))
		if f.do != "" {
			fmt.Fprintf(out, "      %s\n", oneLine(f.do))
		}
	}
	failed := "" // for the reader: kubectl prints an exit code other than 0 like a failure
	if number[checkOK] < len(questions) {
		code, failed = 1, " That is what the exit code 1 means, not a failure of the command."
	}
	fmt.Fprintf(out, "\n%d to look at, %d not checked, %d ok.%s Nothing was changed: this command only reads.\n",
		number[checkLook], number[checkUnknown], number[checkOK], failed)
	fmt.Fprintf(out, "Not looked at: whether the cluster has room for %s (maxReplicas), and whether what they depend on can take them.\n", pods(a.Spec.MaxReplicas))
	return code, nil
}

// noAutoscaler is why there is nothing to check, and what to type. A frequent mistake is the name of the Deployment, so it names the autoscalers that are there.
func (c *checker) noAutoscaler(ctx context.Context, key types.NamespacedName, err error) error {
	if !errors.IsNotFound(err) {
		return fmt.Errorf("the autoscaler %s could not be read: %s. Type the command again; if the address of the API server has changed, compare "+
			"networkPolicy.kubeAPI.cidrs with it: %s", key, apiWords(err), inDocs("user-guide", "Troubleshooting"))
	}
	there, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (l autoscalerv1alpha1.PredictiveAutoscalerList, err error) {
		return l, c.api.List(ctx, &l, client.InNamespace(key.Namespace))
	})
	if err != nil || len(there.Items) == 0 {
		return fmt.Errorf("there is no autoscaler %s. This shows those of the cluster: kubectl --kubeconfig <file> --context <context> get pa -A", key)
	}
	const again = ". Type the same command with "
	var scaling, names []string
	for i := range there.Items {
		name := key.Namespace + "/" + there.Items[i].Name
		if names = append(names, name); targetRef(&there.Items[i]).Name == key.Name {
			scaling = append(scaling, name)
		}
	}
	if len(scaling) == 1 {
		return fmt.Errorf("there is no autoscaler %s. The one that scales %s is %s"+again+"%[3]s at its end", key, key.Name, scaling[0])
	}
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(alike(b, key.String())-alike(a, key.String()), strings.Compare(a, b))
	})
	near, which := names[:min(3, len(names))], "the right one"
	if len(near) == 1 {
		which = near[0]
	}
	return fmt.Errorf("there is no autoscaler %s. Near to that is %s"+again+"%s at its end", key, strings.Replace(allOf(near), " and ", " or ", 1), which)
}

// alike is how many characters two names have in common at their beginnings and at their ends: most mistakes are in one place.
func alike(a, b string) (n int) {
	short := min(len(a), len(b))
	for n < short && a[n] == b[n] {
		n++
	}
	for end := 1; n < short && a[len(a)-end] == b[len(b)-end]; end++ {
		n++
	}
	return n
}

// target reads the workload, or says why nothing can be said of it.
func (c *checker) target(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler) (*workload, finding) {
	kind, ref := targetKind(a), targetRef(a)
	if why := foreignTarget(a); why != "" {
		return nil, notChecked("Create the autoscaler in the namespace of its target: "+inDocs("user-guide", "Troubleshooting"), "the target is not read: %s.", why)
	}
	w, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (*workload, error) { return readWorkload(ctx, c.api, kind, ref) })
	if err == nil {
		return w, finding{}
	}
	_, message, absent := targetFailure(kind, ref.Name, err)
	if absent {
		return nil, notChecked("Correct the name in the autoscaler, or create the target, and run the check again: "+inDocs("user-guide", "Troubleshooting"),
			"there is no target to look at: %s.", message)
	}
	do := "What to do: " + inDocs("user-guide", "Troubleshooting")
	if words := apiWords(err); words != err.Error() { // it had no answer
		do, message = "Run the check again. If it says the same then: "+inDocs("user-guide", "Troubleshooting"), words
	}
	return nil, notChecked(do, "the target could not be read: %s.", message)
}

// foundTrue is a condition of this type that was True when the operator last looked (nil: it was not). It is no answer when the status is about the autoscaler before
// its last change, and while Ready is not True: the others are then from an earlier look.
func foundTrue(a *autoscalerv1alpha1.PredictiveAutoscaler, typ string) *metav1.Condition {
	if is := meta.FindStatusCondition(a.Status.Conditions, typ); is != nil && is.Status == metav1.ConditionTrue && a.Status.ObservedGeneration == a.Generation &&
		meta.IsStatusConditionTrue(a.Status.Conditions, "Ready") {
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
	if watched := WatchNamespacesFromEnv(); watched != nil && !slices.Contains(watched, a.Namespace) {
		return lookAt("Add it to operator.watchNamespaces and upgrade the release: "+inDocs("user-guide", "Install with Helm"),
			"the operator does not look at the namespace %s, only at %s. So it never decides for this autoscaler.", a.Namespace, allOf(watched))
	}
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
		return lookAt(again, "the operator has not decided yet. The autoscaler was created %s ago, and a decision is due every %s.",
			lasting(now.Sub(a.CreationTimestamp.Time)), lasting(interval))
	case a.Status.ObservedGeneration != a.Generation:
		return lookAt(again, "the operator has not decided since the last change of the autoscaler: its generation is %d, and the last decision was for %d.",
			a.Generation, a.Status.ObservedGeneration)
	}

	what := "What to do: " + inDocs("user-guide", "Troubleshooting")
	var atZero, found finding // what the target is now, and what the operator found when it last looked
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
			found = found.and(lookAt(what, "the status has no condition %s.", typ))
		case is.Status == metav1.ConditionTrue:
		case paused && typ == "TelemetryAvailable": // the operator's own words send the reader to a query that may be right
			atZero.says += " There is no request rate now, and that may be only because no pod runs that counts requests."
		default:
			do, why := what, bare(is.Message)
			if typ == "TelemetryAvailable" {
				do = "Until the rate is measured, the operator keeps the count as it is. What the metrics store answers now: see Bounds. " + what
			}
			if strings.Contains(why, errNotAsked.Error()) { // in words for somebody who does not know the operator's allowances
				why = "the operator did not ask the metrics store, because earlier questions to it have waited too long for an answer"
			}
			found = found.and(lookAt(do, "%s is %s (%s): %s.", typ, is.Status, is.Reason, why))
		}
	}
	// Only an autoscaler with behavior.centralForecast has the time of the last decision in its status. Any other status is written when something in it has
	// changed, so one that is right for days looks like one that nobody writes any more. The operator's own metric has the time for each of them. While Ready is
	// not True, neither goes on.
	var last time.Time
	unread := "the operator in this pod has noted no decision for this autoscaler"
	if e := a.Status.CentralForecast; ready.Status != metav1.ConditionTrue {
	} else if e != nil && e.LastLook != nil {
		last = e.LastLook.Time
	} else {
		var err error
		if last, err = inTime(ctx, checkMetricsTimeout, func(ctx context.Context) (time.Time, error) {
			return c.lastDecision(ctx, a.Namespace, a.Name)
		}); err != nil {
			unread = "the operator's metrics in this pod could not be read (" + requestWords(err) + ")"
		}
	}
	if !last.IsZero() && now.Sub(last).Abs() > late { // in the future, too: a clock is wrong then
		found = lookAt("Look at the operator's pod and its log, and at the clocks of the nodes: "+inDocs("user-guide", "Troubleshooting"),
			"the last decision that shows here is of %s, it is %s now, and one is due every %s.", last.UTC().Format("2006-01-02 15:04:05 UTC"),
			now.UTC().Format("2006-01-02 15:04:05"), lasting(interval)).and(found)
	} else if found.word != "" { // it may be over since then
		at := ""
		if !last.IsZero() {
			at = ", at " + last.UTC().Format("15:04:05 UTC")
		}
		found.says += " The operator found that when it last looked" + at + "; it looks again after " + lasting(interval) + " at the latest."
	}
	const works = "the request rate is measured and one pod's capacity is set"
	switch {
	case atZero.word != "" || found.word != "":
		return atZero.and(found)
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
	asked := fmt.Sprintf("%d %s asked for then", a.Status.CurrentReplicas, verb(int(a.Status.CurrentReplicas), "was", "were"))
	if w != nil {
		asked = fmt.Sprintf("%d %s asked for now", w.Replicas, verb(int(w.Replicas), "is", "are"))
	}
	cut := ""
	if foundTrue(a, "ScalingLimited") != nil {
		cut = " (maxReplicas: see Bounds)"
	}
	return fine("%s. The last decision was at %s; %s %s calculated%s, and %s.", works, last.UTC().Format("15:04:05 UTC"), pods(a.Status.CalculatedReplicas),
		verb(int(a.Status.CalculatedReplicas), "is", "are"), cut, asked)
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
	if n := len(found.Conflicts); n > 0 {
		says = append(says, fmt.Sprintf("%s also %s the count of this %s. In mode Active the operator writes nothing while that is so",
			allOf(found.Conflicts), verb(n, "sets", "set"), w.Kind))
		do = append(do, release(found.Writers, a.Spec.EffectiveMode()))
	}
	if n := len(found.Warnings); n > 0 {
		says = append(says, fmt.Sprintf("%s %s what the pods ask for, and with that what one pod can serve (capacityPerReplica)",
			allOf(found.Warnings), verb(n, "changes", "change")))
		do = append(do, "Set "+verb(n, "its", "their")+" updateMode to Off, or measure the capacity with "+verb(n, "it", "them"))
	}
	if err != nil {
		says = append(says, "Not everything could be read: "+apiWords(err))
		do = append(do, "Run the check again. While the operator cannot read this either, it writes nothing in mode Active")
	}
	switch {
	case found.Conflicts != nil || found.Warnings != nil:
		return lookAt(strings.Join(do, ". ")+more, "%s", sentences(says))
	case err != nil:
		return notChecked(strings.Join(do, ". ")+more, "%s.", apiWords(err))
	}
	return fine("no HorizontalPodAutoscaler, no unpaused ScaledObject and no other Active autoscaler has this %s, and no VerticalPodAutoscaler changes its pods.", w.Kind)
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
	return "Before the switch, " + do
}

// --- 3: does a manifest set the count? --------------------------------------------------------------------------------

// manifestCount says only what holds: countRecord has what the API server notes, and what it no longer shows. To take the count out of a manifest can end all pods but
// one: a field that nobody has any more gets its default, 1. There is an order that keeps the count, but not for Helm, which compares with its last manifest.
func manifestCount(w *workload) finding {
	r, err := w.countRecord()
	if err != nil {
		return notChecked("Look whether a pipeline applies a manifest with `replicas`: docs/coexistence.md", "who set it is not known: %v.", err)
	}
	const unless = ", unless the tool ignores the field"
	var says []string
	if n := len(r.applied); n > 0 {
		says = append(says, fmt.Sprintf("%s %s it in a manifest. When that is applied again, the count goes back to the manifest's number, or the apply "+
			"stops at a conflict%s", allOf(r.applied), verb(n, "has", "have"), unless))
	}
	if r.manifestCount != nil {
		by := r.manifestBy
		if by == "" {
			by = "the last client-side apply"
		}
		says = append(says, fmt.Sprintf("%s applied a manifest with replicas: %d. When that is applied again, the count goes back to %[2]d%s",
			by, *r.manifestCount, unless))
	}
	if n := len(r.written); n > 0 {
		says = append(says, fmt.Sprintf("%s wrote it. If the chart or the manifest behind that has `replicas`, %s next run sets the count back to that number",
			allOf(r.written), verb(n, "its", "their")))
		if r.mayBeDefault {
			says = append(says, "If it has none, Kubernetes has filled in the 1, and nothing sets it back")
		}
	}
	switch {
	case says != nil:
		const inOrder = "Take `replicas` out of that manifest in this order, or the count goes to 1: "
		do := "If it has, take `replicas` out of it at a quiet hour: the run that does that sets the count to 1, once, and ends pods. Set the count again right after it"
		if r.applied != nil {
			do = inOrder + "scale this " + w.Kind + " to another number, then apply the manifest without it"
		} else if r.manifestCount != nil {
			do = inOrder + "kubectl apply set-last-applied -f <the file without it>, then kubectl apply -f <the same file>"
		}
		return lookAt(do+". Or let the tool ignore the field, as Argo CD can: docs/coexistence.md", "%s", sentences(says))
	case r.manifest:
		return fine("the manifest of the last client-side apply has no `replicas`. If something else applies this %s too, look that its manifest has none either.", w.Kind)
	case r.unknown:
		return notChecked("Look whether a pipeline applies a manifest with `replicas`: docs/coexistence.md",
			"the cluster has no record of who set it (metadata.managedFields is empty).")
	case r.scaled && r.whole == nil:
		return notChecked("Look whether a pipeline applies one: with `replicas` in it, its next run sets the count back to that number: docs/coexistence.md",
			"whether a manifest has `replicas` cannot be seen any more, because this %s has been scaled since.", w.Kind)
	case r.scaled:
		return notChecked("Look there: with `replicas` in it, its next run sets the count back to that number: docs/coexistence.md",
			"%s %s written this %s. Whether its chart or manifest has `replicas` cannot be seen any more, because the %[3]s has been scaled since.", allOf(r.whole),
			verb(len(r.whole), "has", "have"), w.Kind)
	}
	return fine("no manifest claims it, as far as the cluster can tell. If a pipeline applies this %s, look that its manifest has no `replicas`.", w.Kind)
}

// --- 4 to 6: the pods --------------------------------------------------------------------------------------------------

// podsThatCome: every container counts. The pod is Ready when all of them are, and one without a probe is as soon as it runs. So the probe of a sidecar says nothing
// about the application. Which of them answers requests nobody has written down.
func podsThatCome(t *corev1.PodTemplateSpec) (f finding) {
	var without, readiness, startup []string
	for _, c := range t.Spec.Containers {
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
		f = lookAt("Give each container that answers requests a readinessProbe: "+inDocs("user-guide", "Pods that come and go"),
			"%s no readiness probe, so Kubernetes takes %s for ready as soon as it runs. If %s answers requests, a new pod can get some before it can serve them.",
			containers(without)+verb(n, " has", " have"), verb(n, "it", "each"), verb(n, "it", "one of them"))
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
	if w.Ready < w.Replicas {
		f = lookAt("If they are not just starting, look at them (kubectl describe): "+inDocs("user-guide", "Conditions and reasons"),
			"%s %s asked for now, and %d %s Ready.", pods(w.Replicas), verb(int(w.Replicas), "is", "are"), w.Ready, verb(int(w.Ready), "is", "are"))
	}
	do := "What to do (ScaleOutBlocked): " + inDocs("user-guide", "Alerts")
	if is := foundTrue(a, "ScaleOutBlocked"); w.Blocked != "" {
		f = f.and(lookAt(do, "a pod that is asked for cannot come (%s): %s.", w.Blocked, bare(w.BlockedMsg)))
	} else if is != nil {
		f = f.and(lookAt(do, "when the operator last looked, a pod that was asked for could not come (%s): %s.", is.Reason, bare(is.Message)))
	}
	return f
}

const (
	killAfter   = 2 // seconds that the kubelet leaves a container between the stop signal and its end, however long the pause before that was
	enoughPause = 3 // seconds: with one, requests get lost even in a cluster of one node that has nothing else to do
)

// podsThatGo: every container counts here too, because each gets a stop signal of its own.
func podsThatGo(t *corev1.PodTemplateSpec) (f finding) {
	grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
	if t.Spec.TerminationGracePeriodSeconds != nil {
		grace = *t.Spec.TerminationGracePeriodSeconds
	}
	docs, others, none := inDocs("user-guide", "Pods that come and go"), finding{}, []string(nil)
	for _, c := range t.Spec.Containers {
		s, known := 0.0, true
		if c.Lifecycle != nil && c.Lifecycle.PreStop != nil {
			s, known = pause(c.Lifecycle.PreStop)
		}
		wait := strconv.FormatFloat(s, 'f', -1, 64) + verb(int(math.Ceil(s)), " second", " seconds") + " before its end (lifecycle.preStop)"
		switch {
		case !known:
			others = others.and(notChecked("Look yourself: it has to wait some seconds before the application is told to end: "+docs,
				"container %s has a lifecycle.preStop, but whether it waits is not known here.", c.Name))
		case s == 0: // a sleep of 0 is no pause
			none = append(none, c.Name)
		case s+killAfter >= float64(grace):
			others = others.and(lookAt("Make terminationGracePeriodSeconds longer than the pause, by what the application needs to end: "+docs,
				"container %s is told to wait %s, and a pod has %d for all of its end (terminationGracePeriodSeconds). So it is killed about %d seconds after it "+
					"gets the stop signal.", c.Name, wait, grace, killAfter))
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

// sleepCommand finds the sleep that a command begins with, in a shell or without one.
var sleepCommand = regexp.MustCompile(`^(?:\S*/)?(?:[a-z]*sh\s+-[a-z]*c\s+)?\s*(?:\S*/)?sleep\s+([0-9]+(?:\.[0-9]+)?)([smhd]?)\s*(?:$|;|&&|\|\|)`)

// pause is how long a preStop hook waits first, in seconds, as far as that is written in it.
func pause(h *corev1.LifecycleHandler) (seconds float64, known bool) {
	if h.Sleep != nil {
		return float64(h.Sleep.Seconds), true
	}
	if h.Exec == nil {
		return 0, false
	}
	m := sleepCommand.FindStringSubmatch(strings.Join(h.Exec.Command, " "))
	if m == nil {
		return 0, false
	}
	seconds, err := strconv.ParseFloat(m[1], 64)
	return seconds * map[string]float64{"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}[m[2]], err == nil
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
	whole := true // the pod itself asks for both
	for _, what := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		whole = whole && asks(t.Spec.Resources, what)
	}
	for _, c := range t.Spec.Containers {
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
	case whole:
		return fine("the pod as a whole asks for CPU and memory.")
	}
	return fine("%s %s for CPU and memory.", containers(names), verb(len(names), "asks", "ask"))
}

// --- 7: is maxReplicas enough? ----------------------------------------------------------------------------------------

const (
	peakRange    = "[7d:1m]"  // the last seven days, one look a minute, as the operator usually decides: looks at the full five minutes miss a burst at each full hour
	coveredRange = "[7d:15m]" // how much of them the store has
	coveredStep  = 15 * time.Minute
	longAgo      = "946684800" // the year 2000: no store has anything from then
)

// bounds is what the operator found when it last looked, and then the week in the store. A decision counts a forecast too, and sees a burst that is shorter than a look.
func (c *checker) bounds(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler) (f finding) {
	if is := foundTrue(a, "ScalingLimited"); is != nil {
		f = lookAt(raiseMax, "ScalingLimited was True when the operator last looked: %s.", bare(is.Message))
	}
	return f.and(c.week(ctx, a))
}

var (
	raiseMax = "Raise maxReplicas if the cluster and what the application depends on can take it, or measure capacityPerReplica again: " +
		inDocs("user-guide", "Troubleshooting")
	putSum = "Put sum(...) around the query: " + inDocs("predictive-scaling", "The query")
	// Labels that have another value for another pod or scrape target (app_kubernetes_io_instance is one of the whole application), and a number that a query has
	// without any counter.
	aPod    = regexp.MustCompile(`(?i)(^|_)pod(_?(name|ip|uid|id))?$|^(exported_)?(service_)?instance(_id)?$`)
	aVector = regexp.MustCompile(`(?i)\bvector\s*\(`)
)

func (c *checker) week(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler) (f finding) {
	const (
		yourself = "look up your highest rate yourself and divide it by capacityPerReplica: "
		one      = "and the operator needs exactly one: with more at a time it knows no rate, and keeps the count as it is."
		some     = "what the store has of the last 7 days"
	)
	afterADay := "Run the check again after a whole day with its peak: " + inDocs("predictive-scaling", "Switch to Active")
	perPod, _, ok := perReplicaCapacityRPM(a.Spec)
	if !ok {
		return notChecked("Set capacityPerReplica: "+inDocs("configuration", "Measuring capacityPerReplica"),
			"what one pod can serve is not known (see Decisions), and without it a rate says nothing about a number of pods.")
	}
	ref := targetRef(a)
	compiled, err := compileMetricQuery(requestsSource(a), ref.Namespace, ref.Name)
	if err != nil {
		return notChecked("Correct the query (see Decisions): "+inDocs("user-guide", "Troubleshooting"), "the store cannot be asked: %v.", err)
	}
	query, several := compiled.Query, severalSeries(0)
	ctx, cancel := context.WithTimeout(ctx, checkStoreTimeout)
	defer cancel()

	// First the operator's own question, for which it waits as long. While that has no answer, the others have none either.
	_, labels, err := c.ask(ctx, metricsWaitPolicy.Request, query, nil)
	noRate := stderrors.Is(err, errNoSeries)
	if stderrors.As(err, &several) {
		return lookAt(putSum, "the autoscaler's query gives %d series now, "+one, several)
	} else if err != nil && !noRate {
		return notChecked("Look whether the store runs, then at prometheus.url, at networkPolicy.prometheus and at the query: "+inDocs("user-guide", "Troubleshooting"),
			"the metrics store does not answer the autoscaler's query: %s. While that is so, the operator keeps the count as it is.", requestWords(err))
	}
	if pod := ofOnePod(query, labels); pod.word != "" {
		return pod
	}
	if word := notReplayable(query); word != "" {
		return notChecked("Compare it yourself: "+yourself+inDocs("configuration", "Evidence from the recorded demand"),
			"the autoscaler's query uses %q, which is not known to give for a past time what it gave then. So the store was not asked for the last 7 days.", word)
	}

	// A query that answers without the counter has an answer for each look, so nobody can count what the store has. Some stores refuse to look so far back.
	rate, _, err := c.ask(ctx, metricsWaitPolicy.Request, query, url.Values{"time": {longAgo}})
	always, hidden := err == nil, err != nil && !stderrors.Is(err, errNoSeries) && aVector.MatchString(query)
	if always {
		f = lookAt(`Take "or vector(0)", or what else answers there, out of the query: `+inDocs("predictive-scaling", "The query"),
			"the autoscaler's query answers when the store has nothing, too: of the year 2000 it says %g. So a failure of the monitoring looks like that rate, "+
				"and in mode Active only the pods for it stay.", rate)
	}

	// max_lookback is VictoriaMetrics' own. Without it increase() gives all that was counted while no scrape worked to the first looks after that, which the
	// operator's own question does not (ml-engine/forecasting/history.py).
	lookback := url.Values{"max_lookback": {"5m"}}
	peak, labels, err := c.ask(ctx, checkStoreTimeout, "max_over_time(("+query+")"+peakRange+")", lookback)
	if err == nil {
		peak, err = perMinute(peak)
	}
	switch none := stderrors.Is(err, errNoSeries); {
	case stderrors.As(err, &several):
		return lookAt(putSum, "the autoscaler's query gave %d series in the last 7 days, "+one, several)
	case none && noRate:
		return notChecked("Run the query yourself, part by part: "+inDocs("predictive-scaling", "The query"),
			"the store has nothing for the autoscaler's query in the last 7 days.")
	case none:
		return f.and(notChecked(afterADay, "the autoscaler's query has an answer now, but it had none at any full minute of the last 7 days. So the counter is new, "+
			"and its highest rate is not known yet."))
	case err != nil:
		return f.and(notChecked("Run the check again. If it says the same then: "+yourself+inDocs("user-guide", "Troubleshooting"),
			"the store gave no number for the last 7 days: %s.", requestWords(err)))
	}
	if pod := ofOnePod(query, labels); pod.word != "" {
		return pod
	}
	steps, _, err := c.ask(ctx, checkStoreTimeout, "count_over_time(("+query+")"+coveredRange+")", lookback)
	of, less, do := "the last 7 days", "", "" // less: why the usual peak can be missing
	switch covered := time.Duration(steps) * coveredStep; {
	case always:
		of = some
	case hidden:
		of, less, do = some, "With vector() in the query nobody can see how much that is, so", afterADay
	case err != nil && !stderrors.Is(err, errNoSeries):
		of, less, do = some, "It did not say how much that is, so", "Run the check again."
	case covered < coveredStep:
		of, less, do = "the few minutes that the store has of the last 7 days", "That is less than a day, so", afterADay
	case covered < 167*time.Hour: // an hour is less than the first decimal shows
		if of = "the " + lasting(covered) + " that the store has of the last 7 days"; covered < 24*time.Hour {
			less, do = "That is less than a day, so", afterADay
		}
	}
	if peak == 0 {
		return f.and(lookAt("If the application did get requests, the query is wrong: "+inDocs("predictive-scaling", "The query"),
			"the autoscaler's query was 0 for %s, one look a minute. While that is so, the count goes down to minReplicas, %d, in mode Active.", of, a.Spec.MinReplicas))
	}
	perSecond := strconv.FormatFloat(peak/60, 'f', 1, 64)
	if peak < 60 {
		perSecond = strconv.FormatFloat(peak/60, 'g', 2, 64)
	}
	headroom := a.Spec.ScaleDownHeadroomPercent()
	plain := replicasFor(peak, perPod)
	needed, with := max(plain, headroomFloor(peak, perPod, headroom, math.MaxInt32)), ""
	if headroom > 0 {
		with = fmt.Sprintf(" with %d %% headroom", headroom)
	}
	says := fmt.Sprintf("the highest rate of %s, one look a minute, is %s requests per second. It needs %s%s, and maxReplicas is %d.",
		of, perSecond, pods(needed), with, a.Spec.MaxReplicas)
	switch {
	case plain > a.Spec.MaxReplicas:
		return f.and(lookAt(raiseMax, "%s At such a time the application has too few pods.", says))
	case needed > a.Spec.MaxReplicas:
		return f.and(lookAt(raiseMax, "%s At such a time less than %d %% is spare.", says, headroom))
	case less != "":
		return f.and(notChecked(do, "%s %s the usual peak can be missing.", says, less))
	}
	return f.and(fine("%s", says))
}

// ask is the answer to one question to the metrics store, with its labels.
func (c *checker) ask(ctx context.Context, limit time.Duration, query string, more url.Values) (value float64, labels map[string]string, err error) {
	type answer struct {
		value  float64
		labels json.RawMessage
	}
	got, err := inTime(ctx, limit, func(ctx context.Context) (a answer, err error) {
		a.value, err = c.store.instant(ctx, query, more, &a.labels)
		return a, err
	})
	_ = json.Unmarshal(got.labels, &labels) // an answer without a list of labels has none
	return got.value, labels, err
}

// ofOnePod is what to say of an answer with such a label, and nothing when the query itself names its value. Such a query looks right for as long as there is one pod.
func ofOnePod(query string, labels map[string]string) (f finding) {
	var of []string
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		if aPod.MatchString(name) && !strings.Contains(query, labels[name]) {
			of = append(of, fmt.Sprintf("%s=%q", name, labels[name]))
		}
	}
	if of == nil {
		return f
	}
	return lookAt(putSum, "the answer to the autoscaler's query is the series of one pod or scrape target: %s. The operator needs exactly one for all of them together: "+
		"as soon as there is another beside it, it knows no rate, and keeps the count as it is.", strings.Join(of, ", "))
}

// --- 8: may the operator write? ---------------------------------------------------------------------------------------

func (c *checker) permission(ctx context.Context, w *workload) finding {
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
	may, err := inTime(ctx, checkAPITimeout, func(ctx context.Context) (answer authorizationv1.SubjectAccessReviewStatus, err error) {
		for _, does := range []string{"get", "update"} {
			ask := &authorizationv1.SelfSubjectAccessReview{Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: w.Namespace, Verb: does, Group: plural.Group, Resource: plural.Resource, Subresource: "scale", Name: w.Name}}}
			if err = c.api.Create(ctx, ask); err != nil || !ask.Status.Allowed {
				return ask.Status, err
			}
			answer = ask.Status
		}
		return answer, nil
	})
	switch {
	case err != nil:
		says = append(says, "Whether the operator has the permission is not known: "+apiWords(err))
		do = append(do, "Run the check again.")
	case !may.Allowed:
		refused = true
		says = append(says, strings.TrimSpace(fmt.Sprintf("the operator's service account may not update %s/scale of %s/%s. %s %s",
			plural.Resource, w.Namespace, w.Name, may.Reason, may.EvaluationError)))
		grant := "operator.rbac.scaleWrite: true"
		if w.Kind != deploymentKind {
			grant += " and operator.rbac.argoRollouts: true"
		}
		do = append(do, fmt.Sprintf("Set %s, add %s to operator.rbac.scaleTargets and %s to operator.watchNamespaces if these name any, and upgrade the release: ",
			grant, w.Name, w.Namespace)+inDocs("helm", "Limiting the replica write to named Deployments"))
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

// --- words -------------------------------------------------------------------------------------------------------------

// apiWords is a failed question to the API server.
func apiWords(err error) string {
	if at := (*url.Error)(nil); timeoutError(err) {
		return "the API server did not answer (timeout)"
	} else if stderrors.As(err, &at) {
		return "the API server cannot be reached: " + at.Err.Error()
	}
	return err.Error()
}

// requestWords is a failed request to the metrics store, in the words of metrics_store.go, or to the operator's metrics. It leaves out the address.
func requestWords(err error) string {
	if at := (*url.Error)(nil); timeoutError(err) {
		return "no answer in time"
	} else if stderrors.As(err, &at) {
		return at.Err.Error()
	}
	return bare(strings.TrimPrefix(err.Error(), errMetricsUnavailable.Error()+": "))
}

var (
	address = regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://)(?:[^\s/?#"'@]*@)?([^\s/?#"'@]*)[^\s"']*`)
	aKey    = regexp.MustCompile(`(?i)[a-z].*[0-9]|[0-9].*[a-z]`) // in a path. The number of a tenant is none
)

// withoutAddresses leaves only the host of each address: behind it there can be a key, the state of a login or the whole query, and this output gets into tickets.
// The message of a condition has such addresses, and a store that does not know a path quotes it, or a part of it.
func withoutAddresses(text string) string {
	text = address.ReplaceAllString(text, "$1$2")
	at, err := url.Parse(prometheusURL())
	if err != nil {
		return text
	}
	for _, path := range []string{at.Path, at.EscapedPath()} {
		text = strings.ReplaceAll(text, strings.TrimRight(path, "/")+"/api/v1/query", "/api/v1/query")
		for _, part := range strings.Split(path, "/") {
			if len(part) > 5 && aKey.MatchString(part) {
				text = strings.ReplaceAll(text, part, "(not shown)")
			}
		}
	}
	return text
}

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

// sentences puts a full stop behind each of the texts, which may have one.
func sentences(texts []string) string {
	var out []string
	for _, s := range texts {
		out = append(out, bare(s)+".")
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
