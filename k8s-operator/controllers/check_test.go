package controllers

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The check (check.go): every item has its word for what led to it, none is left out, and what could not be read is never ok.

var checkNow = time.Date(2026, 12, 28, 22, 50, 7, 0, time.UTC)

// checkShop is an autoscaler, its target, a cluster and a metrics store with which everything is in order. A test changes one thing.
type checkShop struct {
	pa        *autoscalerv1alpha1.PredictiveAutoscaler
	web       *appsv1.Deployment
	more      []client.Object
	discovery APIDiscovery
	may       func(authorizationv1.ResourceAttributes) (authorizationv1.SubjectAccessReviewStatus, error)
	fails     func(ctx context.Context, what string) error // before a read: what it is of
	store     http.HandlerFunc
	rate      string // now ("": the store has nothing)
	peak      string // of the week
	steps     string // how many looks at the week have a rate, one every seven minutes
	onePod    string // the rate that a ready pod got in the week, without its highest moments
	looks     string // how many such looks have that
	settled   string // the pods that count, by the store
	reads     string // how often the store has the CPU of a pod in ten minutes
	before    string // what the query gives for a time from which no store has anything
	labels    string // of every answer
	metrics   http.HandlerFunc
	env       map[string]string
	asked     []url.Values // the questions to the store
	reviews   []authorizationv1.ResourceAttributes
}

func newCheckShop(t *testing.T) *checkShop {
	t.Helper()
	for _, name := range []string{"WATCH_NAMESPACES", "PROMETHEUS_AUTH_DIR", "PROMETHEUS_CA_FILE", "PROMETHEUS_HEADERS", "VICTORIAMETRICS_URL", WriteAllowlistEnv} {
		t.Setenv(name, "")
	}
	t.Setenv(CentralForecastUseEnv, "enabled")             // the chart's default
	if err := os.Unsetenv(WriteAllowlistEnv); err != nil { // no restriction; empty is an error
		t.Fatal(err)
	}
	s := &checkShop{discovery: coreOnly(), rate: "187.5", peak: "239.5", steps: "1440", onePod: "38.25", looks: "1440", reads: "20", labels: "{}", env: map[string]string{}}
	s.may = func(authorizationv1.ResourceAttributes) (authorizationv1.SubjectAccessReviewStatus, error) {
		return authorizationv1.SubjectAccessReviewStatus{Allowed: true}, nil
	}
	s.pa = &autoscalerv1alpha1.PredictiveAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Name: "web-pa", Namespace: "shop", UID: "uid-web-pa", Generation: 3},
		Spec: autoscalerv1alpha1.PredictiveAutoscalerSpec{
			TargetDeployment: autoscalerv1alpha1.TargetDeployment{Name: "web", Namespace: "shop"}, MinReplicas: 2, MaxReplicas: 12,
			Metrics: autoscalerv1alpha1.MetricsConfig{Requests: &autoscalerv1alpha1.RequestsMetric{CapacityPerReplica: quantity("40"),
				Source: &autoscalerv1alpha1.MetricSource{Preset: "prometheus", Query: `sum(rate(requests_total{service="{{ .Name }}"}[2m]))`}}},
			Behavior: &autoscalerv1alpha1.BehaviorConfig{CentralForecast: &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120}}},
		Status: autoscalerv1alpha1.PredictiveAutoscalerStatus{ObservedGeneration: 3, TargetUID: "uid-web", CalculatedReplicas: 5, CurrentReplicas: 4},
	}
	s.pa.CreationTimestamp = metav1.NewTime(checkNow.Add(-49 * time.Hour))
	s.decided(6 * time.Second)
	s.condition("Ready", true, "ReconcileCompleted", "calculated=5 current=4 mode=Recommend")
	s.condition("CapacityConfigured", true, "CapacityPerReplica", "40 requests per second")
	s.condition("TelemetryAvailable", true, "Measured", "the current request rate was measured")
	s.web = &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "shop", UID: "uid-web"},
		Spec: appsv1.DeploymentSpec{Replicas: ptrTo(int32(4)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}}, Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "web", Image: "nginx", ReadinessProbe: &corev1.Probe{}, Resources: asking("100m", "64Mi"), Lifecycle: waiting(10)}},
			}}},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 4}}
	s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("kustomize-controller", "Apply", "", `{"f:spec":{"f:selector":{},"f:template":{}}}`),
		wrote("kube-controller-manager", "Update", "status", `{"f:status":{"f:replicas":{}}}`)}
	s.store = func(w http.ResponseWriter, r *http.Request) {
		value, result := s.rate, ""
		switch query := r.URL.Query(); {
		case query.Has("time"):
			value = s.before
		case strings.HasPrefix(query.Get("query"), "max_over_time(") && regexp.MustCompile(`\[7d:[15]m\]\)$`).MatchString(query.Get("query")): // the query for the CPU begins like it
			value = s.peak
		case strings.HasPrefix(query.Get("query"), "count((max by (pod) (max_over_time(kube_pod_status_ready{"):
			value = s.settled
		case strings.HasPrefix(query.Get("query"), "min(max by (pod) (count_over_time(container_cpu_usage_seconds_total{"):
			value = s.reads
		case strings.HasPrefix(query.Get("query"), "count_over_time(") && strings.Contains(query.Get("query"), " / on() "):
			value = s.looks
		case strings.HasPrefix(query.Get("query"), "count_over_time("):
			value = s.steps
		case strings.HasPrefix(query.Get("query"), "quantile_over_time("):
			value = s.onePod
		}
		if value != "" {
			result = fmt.Sprintf(`{"metric":%s,"value":[1,%q]}`, s.labels, value)
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, result)
	}
	s.metrics = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) }
	return s
}

// condition is one of the autoscaler's.
func (s *checkShop) condition(typ string, is bool, reason, message string) {
	meta.SetStatusCondition(&s.pa.Status.Conditions, metav1.Condition{Type: typ, Reason: reason, Message: message, ObservedGeneration: 3,
		Status: map[bool]metav1.ConditionStatus{true: metav1.ConditionTrue, false: metav1.ConditionFalse}[is]})
}

// decided puts the time of the last decision into the status.
func (s *checkShop) decided(ago time.Duration) {
	s.pa.Status.CentralForecast = &autoscalerv1alpha1.CentralForecastStatus{LastLook: &metav1.Time{Time: checkNow.Add(-ago)}}
}

func (s *checkShop) pod() *corev1.PodSpec { return &s.web.Spec.Template.Spec }

// another container, like the first one.
func (s *checkShop) another(name string) {
	c := s.pod().Containers[0].DeepCopy()
	c.Name = name
	s.pod().Containers = append(s.pod().Containers, *c)
}

func waiting(seconds int64) *corev1.Lifecycle {
	return &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: seconds}}}
}

func ptrTo[T any](v T) *T { return &v }

// wrote is an entry of metadata.managedFields.
func wrote(manager, operation, subresource, fields string) metav1.ManagedFieldsEntry {
	at := metav1.NewTime(time.Date(2026, 12, 27, 9, 12, 44, 0, time.UTC))
	return metav1.ManagedFieldsEntry{Manager: manager, Operation: metav1.ManagedFieldsOperationType(operation), Subresource: subresource, Time: &at,
		APIVersion: "apps/v1", FieldsType: "FieldsV1", FieldsV1: &metav1.FieldsV1{Raw: []byte(fields)}}
}

func asking(cpu, memory string) (r corev1.ResourceRequirements) {
	r.Requests = corev1.ResourceList{}
	if cpu != "" {
		r.Requests[corev1.ResourceCPU] = resource.MustParse(cpu)
	}
	if memory != "" {
		r.Requests[corev1.ResourceMemory] = resource.MustParse(memory)
	}
	return r
}

// looksAt is a store with this traffic and a sample every 15 seconds. It answers a query with [2m] as Prometheus does: [7d:STEP] looks at the full steps of the clock,
// and each look sees what was counted between the eight samples of the two minutes before it.
func looksAt(s *checkShop, rate func(time.Time) float64) http.HandlerFunc {
	all, week := s.store, regexp.MustCompile(`^max_over_time\(.*\[7d:(\w+)\]\)$`)
	return func(w http.ResponseWriter, r *http.Request) {
		if m := week.FindStringSubmatch(r.URL.Query().Get("query")); m != nil {
			step, _ := time.ParseDuration(m[1])
			highest := 0.0
			for at := checkNow.Truncate(step); step > 0 && at.After(checkNow.AddDate(0, 0, -7)); at = at.Add(-step) {
				seen := 0.0
				for ago := range 7 {
					seen += rate(at.Add(-time.Duration(ago)*15*time.Second)) / 7
				}
				highest = max(highest, seen)
			}
			s.peak = strconv.FormatFloat(highest, 'f', -1, 64)
		}
		all(w, r)
	}
}

// checkPod is the pod of the operator that the check runs in, and checkLease what the operator's pods elect their leader on.
const checkPod = "operator-7f-xyz"

var checkLease = types.NamespacedName{Namespace: "operators", Name: "operator.example"}

// leads is a shop whose operator has more than one pod: this one leads, and has said so some time ago. The status and the metrics of the pod with the check have no decision.
func leads(pod string, ago time.Duration) func(*checkShop) {
	return func(s *checkShop) {
		s.pa.Status.CentralForecast = nil
		s.metrics = func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "# HELP x\nx 1\n") }
		s.more = append(s.more, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: checkLease.Name, Namespace: checkLease.Namespace}, Spec: coordinationv1.LeaseSpec{
			HolderIdentity: ptrTo(pod + "_0c1e2f6a-7f3b-4f0e-9a52-5d9b1f0c7a11"), LeaseDurationSeconds: ptrTo(int32(60)), RenewTime: &metav1.MicroTime{Time: checkNow.Add(-ago)}}})
	}
}

// checker is one that asks this shop. Whatever it changes fails the test.
func (s *checkShop) checker(t *testing.T) *checker {
	t.Helper()
	for name, value := range s.env {
		t.Setenv(name, value)
	}
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.asked = append(s.asked, r.URL.Query())
		s.store(w, r)
	}))
	t.Cleanup(store.Close)
	t.Setenv("PROMETHEUS_URL", store.URL)
	own := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.metrics(w, r) }))
	t.Cleanup(own.Close)
	objects := s.more
	if s.pa != nil {
		objects = append(objects, s.pa)
	}
	if s.web != nil {
		web := s.web.DeepCopy()
		web.ManagedFields = nil // the fake client keeps its own: Get, below, puts the shop's into its answer
		objects = append(objects, web)
	}
	base := fake.NewClientBuilder().WithScheme(envScheme()).WithObjects(objects...).Build()
	may := func(ctx context.Context, what string) error {
		if s.fails == nil {
			return nil
		}
		return s.fails(ctx, what)
	}
	changes := func(what string, obj interface{}) error {
		t.Errorf("the check %s a %T", what, obj)
		return errors.New("not in this test")
	}
	api := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := may(ctx, fmt.Sprintf("%T", obj)); err != nil {
				return err
			}
			err := c.Get(ctx, key, obj, opts...)
			if s.web != nil && err == nil && key.Name == s.web.Name {
				obj.SetManagedFields(s.web.ManagedFields)
			}
			return err
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := may(ctx, cmp.Or(listKind(list), fmt.Sprintf("%T", list))); err != nil {
				return err
			}
			return c.List(ctx, list, opts...)
		},
		Create: func(ctx context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) (err error) {
			review, ok := obj.(*authorizationv1.SelfSubjectAccessReview)
			if !ok {
				return changes("creates", obj)
			}
			if err := may(ctx, "SelfSubjectAccessReview"); err != nil {
				return err
			}
			s.reviews = append(s.reviews, *review.Spec.ResourceAttributes)
			review.Status, err = s.may(*review.Spec.ResourceAttributes)
			return err
		},
		Update: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.UpdateOption) error {
			return changes("updates", obj)
		},
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			return changes("patches", obj)
		},
		Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.DeleteOption) error {
			return changes("deletes", obj)
		},
		Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
			return changes("applies", obj)
		},
		SubResource: func(client.WithWatch, string) client.SubResourceClient {
			t.Error("the check uses a subresource")
			return nil
		},
	})
	client := newMetricsStoreClientFromEnv(checkStoreTimeout)
	client.most = checkAnswerBytes
	return &checker{api: api, discovery: s.discovery, store: client, metrics: own.URL, now: func() time.Time { return checkNow }, lease: checkLease, pod: checkPod}
}

func (s *checkShop) run(t *testing.T) (out string, code int) {
	t.Helper()
	var b strings.Builder
	code, err := s.checker(t).run(context.Background(), types.NamespacedName{Namespace: "shop", Name: "web-pa"}, &b)
	if err != nil {
		t.Fatal(err)
	}
	return b.String(), code
}

var (
	checkTitles = []string{"Decisions", "Other scalers", "spec.replicas", "Pods that come", "Pods that go", "Requests", "Permission", "Bounds", "One pod"}
	checkItem   = regexp.MustCompile(`^(ok    |LOOK  |\?     )([^:]+): (\S.*\S)$`)
	checkDo     = regexp.MustCompile(`^      (\S.*: docs/[a-z-]+\.md(?:, "[^"]+")?(?:\. Run the check again\.)?|Run the check again\.)$`)
)

// itemsOf takes a printed list apart: all nine items, in their order, each with its word, and what to do for each that is not ok. The numbers at the end are of these,
// and the exit code, which kubectl prints like a failure, is explained.
func itemsOf(t *testing.T, out string, code int) (words, texts map[string]string) {
	t.Helper()
	words, texts = map[string]string{}, map[string]string{}
	lines, titles, last, number := strings.Split(out, "\n"), []string{}, "", map[string]int{}
	if len(lines) < 14 || lines[1] != "" || lines[len(lines)-1] != "" || lines[len(lines)-4] != "" || !strings.HasPrefix(lines[len(lines)-2], "Not looked at: ") {
		t.Fatalf("not a list:\n%s", out)
	}
	for _, line := range lines[2 : len(lines)-4] {
		if m := checkItem.FindStringSubmatch(line); m != nil {
			last = m[2]
			titles, words[last], texts[last] = append(titles, last), strings.TrimSpace(m[1]), m[3]
			number[words[last]]++
		} else if m := checkDo.FindStringSubmatch(line); m != nil && last != "" {
			texts[last] += "\n" + m[1]
		} else {
			t.Errorf("neither an item nor what to do about one: %q", line)
		}
	}
	if !slices.Equal(titles, checkTitles) {
		t.Fatalf("the items are %q", titles)
	}
	for title, word := range words {
		text := strings.ReplaceAll(texts[title], "sum(...)", "sum()")
		if (word == checkOK) == strings.Contains(text, "\n") || strings.Contains(text, "%!") || strings.Contains(text, "..") {
			t.Errorf("%s %s: %q", word, title, text)
		}
	}
	end, want := fmt.Sprintf("%d to look at, %d not checked, %d ok.", number[checkLook], number[checkUnknown], number[checkOK]), 0
	if number[checkOK] < len(checkTitles) {
		end, want = end+" That is what the exit code 1 means, not a failure of the command.", 1
	}
	if end += " Nothing was changed: this command only reads."; code != want || lines[len(lines)-3] != end {
		t.Errorf("exit code %d, want %d; %q, want %q", code, want, lines[len(lines)-3], end)
	}
	return words, texts
}

// The whole answer when there is nothing to look at.
func TestTheCheckWhenAllIsWell(t *testing.T) {
	s := newCheckShop(t)
	out, code := s.run(t)
	const want = `shop/web-pa is for Deployment shop/web, mode Recommend, 2026-12-28 22:50:07 UTC

ok    Decisions: by the autoscaler's status the rate is measured and one pod's capacity is set, and 5 pods are calculated. 4 are asked for now. The operator last decided at 22:50:01 UTC.
ok    Other scalers: no HorizontalPodAutoscaler, no unpaused ScaledObject and no other Active autoscaler has this Deployment, and no VerticalPodAutoscaler changes its pods.
ok    spec.replicas: no manifest claims it, as far as the cluster can tell. If a pipeline applies this Deployment, look that its manifest has no ` + "`replicas`" + `.
ok    Pods that come: container web has a readiness probe.
ok    Pods that go: container web is told to wait 10 seconds before its end (lifecycle.preStop), of the 30 that a pod has for it (terminationGracePeriodSeconds).
ok    Requests: container web asks for CPU and memory.
ok    Permission: the operator may set the count of this Deployment.
ok    Bounds: the highest rate of the last 7 days, one look a minute, is 239.5. That needs 6 pods, and maxReplicas is 12.
ok    One pod: in the last 7 days the query gave up to 38.2 for each ready pod (the highest moments, 2 % of the time, are left out), and capacityPerReplica is 40. Whether the pods answered in time is not seen here.

0 to look at, 0 not checked, 9 ok. Nothing was changed: this command only reads.
Not looked at: whether one pod can serve what capacityPerReplica says, whether the cluster has room for 12 pods (maxReplicas), whether what they depend on can take them, and whether the application finishes its requests when it is told to end.
`
	if out != want || code != 0 {
		t.Errorf("exit code %d\n%s\nwant\n%s", code, out, want)
	}
	itemsOf(t, out, code)
	const query = `sum(rate(requests_total{service="web"}[2m]))`
	var asked []string
	for _, q := range s.asked {
		asked = append(asked, q.Get("query")+" "+q.Get("time")+" "+q.Get("max_lookback"))
	}
	const kube = `max_over_time(kube_deployment_status_replicas_ready{namespace="shop",deployment="web"}[5m])`                                             // a rate has the requests of pods that have just gone, too
	const own = `max_over_time(predictive_autoscaler_target_ready_replicas{namespace="shop",autoscaler="web-pa",kind="Deployment",application="web"}[5m])` // of this target, and not of a former one
	const each = `(((` + query + `) >= 0 < +Inf) / on() (((max(` + kube + `) == min(` + kube + `)) or (max(` + own + `) == min(` + own + `))) > 0))[7d:7m]`
	if !slices.Equal(asked, []string{query + "  ", query + " 946684800 ", "max_over_time((" + query + ")[7d:1m])  5m", "count_over_time(((" + query + ") >= 0 < +Inf)[7d:7m])  5m",
		"count_over_time(" + each + ")  5m", "quantile_over_time(0.98, " + each + ")  5m"}) {
		t.Errorf("the store was asked %q", asked)
	}
	review := authorizationv1.ResourceAttributes{Namespace: "shop", Verb: "get", Group: "apps", Resource: "deployments", Subresource: "scale", Name: "web"}
	update := review
	update.Verb = "update"
	if !slices.EqualFunc(s.reviews, []authorizationv1.ResourceAttributes{review, update}, func(a, b authorizationv1.ResourceAttributes) bool { return a == b }) {
		t.Errorf("the API server was asked for %+v", s.reviews)
	}
}

// The whole answer for an application in trouble: an HPA is there, a chart may have the count, the sidecar has what the application lacks, a pod finds no node, and
// maxReplicas is too low.
func TestTheCheckOfAnApplicationInTrouble(t *testing.T) {
	s := newCheckShop(t)
	s.more = append(s.more, hpaObj("web", "shop", "Deployment", "apps/v1", "web"))
	s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("helm", "Update", "", `{"f:spec":{"f:selector":{},"f:strategy":{},"f:template":{}}}`),
		wrote("kube-controller-manager", "Update", "scale", `{"f:spec":{"f:replicas":{}}}`)}
	s.another("log-shipper")
	s.pod().Containers[0].ReadinessProbe, s.pod().Containers[0].Lifecycle = nil, nil
	s.web.Status.ReadyReplicas = 3
	s.condition("ScaleOutBlocked", true, "Unschedulable", "pod web-7c9-x4kqz: 0/3 nodes are available: 3 Insufficient cpu.")
	s.condition("ScalingLimited", true, "TooManyReplicas", "the decision needs 14 replicas and maxReplicas is 12")
	s.pa.Status.CalculatedReplicas, s.peak, s.onePod = 12, "520", "17"
	out, code := s.run(t)
	const want = `shop/web-pa is for Deployment shop/web, mode Recommend, 2026-12-28 22:50:07 UTC

ok    Decisions: by the autoscaler's status the rate is measured and one pod's capacity is set, ` +
		`and 12 pods are calculated (maxReplicas: see Bounds). 4 are asked for now. The operator last decided at 22:50:01 UTC.
LOOK  Other scalers: HorizontalPodAutoscaler/web is for this Deployment, too. In mode Active the operator writes nothing while that is so.
      Keep it and give it the forecast (docs/predictive-scaling.md, "When you have an HPA or KEDA"). Or, before the switch, remove HorizontalPodAutoscaler/web: docs/coexistence.md
?     spec.replicas: "helm" (Update, its last change 2026-12-27 09:12 UTC) has written to this Deployment. ` +
		`Whether a chart or manifest behind that has ` + "`replicas`" + ` does not show here.
      Look there: with ` + "`replicas`" + ` in it, its next run sets the count back to that number, unless the tool ignores the field: docs/coexistence.md, "A manifest with replicas"
LOOK  Pods that come: 4 pods are asked for now, and 3 are Ready. ` +
		`ScaleOutBlocked was True when the operator last looked (Unschedulable). ` +
		`Container web has no readiness probe, so Kubernetes takes it for ready as soon as it runs. ` +
		`If it answers requests, a new pod can get some before it can serve them. If it takes work from a queue, a release can end old pods before the new ones take work. Container log-shipper has a readiness probe.
      If they are not just starting, look at them (kubectl describe): docs/user-guide.md, "Conditions and reasons". ` +
		`The message of ScaleOutBlocked says more (kubectl describe pa). What to do: docs/user-guide.md, "Alerts". Give each container that answers requests or takes work from a queue a readinessProbe: docs/user-guide.md, "Pods that come and go"
LOOK  Pods that go: container web has no pause before its end (lifecycle.preStop). ` +
		`If it answers requests and ends as soon as it is told to, some can still reach a pod that is gone. ` +
		`Container log-shipper is told to wait 10 seconds before its end (lifecycle.preStop), of the 30 that a pod has for it (terminationGracePeriodSeconds).
      Let each container that answers requests wait there for some seconds: docs/user-guide.md, "Pods that come and go"
ok    Requests: containers web and log-shipper ask for CPU and memory.
ok    Permission: the operator may set the count of this Deployment.
LOOK  Bounds: ScalingLimited was True when the operator last looked (TooManyReplicas). ` +
		`The highest rate of the last 7 days, one look a minute, is 520.0. That needs 13 pods, and maxReplicas is 12, too few for it.
      Look first whether the query counts the same as capacityPerReplica, and per second. If it does, raise maxReplicas as far as the cluster and what the application depends on can take it, ` +
		`or measure capacityPerReplica again: docs/user-guide.md, "Troubleshooting"
LOOK  One pod: in the last 7 days the query gave up to 17 for each ready pod (the highest moments, 2 % of the time, are left out), and capacityPerReplica is 40. ` +
		`In mode Active a pod gets up to 40, more than it did nearly all the time.
      If 40 comes from a load test, all is well. If nobody has measured it, begin with 17, but only if the pods kept up with that then (answers in time, no errors, no growing queue): docs/configuration.md, "Measuring capacityPerReplica"

5 to look at, 1 not checked, 3 ok. That is what the exit code 1 means, not a failure of the command. Nothing was changed: this command only reads.
Not looked at: whether one pod can serve what capacityPerReplica says, whether the cluster has room for 12 pods (maxReplicas), whether what they depend on can take them, and whether the application finishes its requests when it is told to end.
`
	if out != want || code != 1 {
		t.Errorf("exit code %d\n%s\nwant\n%s", code, out, want)
	}
	itemsOf(t, out, code)
}

// pointsToBounds says whether that is all that One pod can say: without the week that Bounds asks for there is nothing to compare.
func pointsToBounds(t *testing.T, item string, words, texts map[string]string) bool {
	if item != "One pod" || !strings.HasPrefix(texts[item], "this needs ") {
		return false
	}
	if texts[item] != "this needs the capacity and the rates of the last 7 days too: see Bounds.\nSee Bounds first. Then: docs/configuration.md, \"Measuring capacityPerReplica\"" ||
		words[item] != checkUnknown || words["Bounds"] == checkOK {
		t.Errorf("Bounds is %s, and One pod %s: %s", words["Bounds"], words[item], texts[item])
	}
	return true
}

// One thing changes in the shop, and one item says so. The others stay ok.
func TestTheCheckSaysWhatToLookAt(t *testing.T) {
	const (
		no = "\x00" // the text must not have what follows

		looked     = "So says the autoscaler's status."
		looksAgain = " The operator last looked at 22:50:01 UTC, and its usual interval is 60 seconds.\n"
		trouble    = `docs/user-guide.md, "Troubleshooting"`
		pods       = `docs/user-guide.md, "Pods that come and go"`
		theQuery   = `docs/predictive-scaling.md, "The query"`

		without = "While that is so, the operator keeps the count, within minReplicas and maxReplicas.\nLook whether the query adds up all pods, as sum(...) does: " + theQuery

		// How it is done depends on the tool, and the wrong way leaves one pod. So the check gives no commands.
		byTheGuide = "\nLet the tool that applies it ignore the field, or take `replicas` out as the guide says for that tool. Done in another way, one pod is left: " +
			`docs/coexistence.md, "A manifest with replicas"`
		count = `{"f:spec":{"f:replicas":{}}}`
		kept  = `{"f:metadata":{"f:annotations":{".":{},"f:kubectl.kubernetes.io/last-applied-configuration":{}}},"f:spec":{"f:replicas":{},"f:template":{}}}`
	)
	unmeasured := func(s *checkShop) {
		s.condition("TelemetryAvailable", false, "MetricsUnavailable", "the store is away.")
	}
	cores := func(s *checkShop) { // the query counts the CPU that the pods use
		s.pa.Spec.Metrics.Requests.Source.Query = `sum(rate(container_cpu_usage_seconds_total{namespace="shop",container!=""}[2m]))`
		s.pa.Spec.Metrics.Requests.CapacityPerReplica, s.rate, s.peak, s.onePod = quantity("175m"), "0.6", "1.2", "0.162"
	}
	fields := func(entries ...metav1.ManagedFieldsEntry) func(*checkShop) {
		return func(s *checkShop) { s.web.ManagedFields = entries }
	}
	manifest := func(spec string, entries ...metav1.ManagedFieldsEntry) func(*checkShop) {
		return func(s *checkShop) {
			s.web.ManagedFields = entries
			s.web.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"kind":"Deployment","spec":` + spec + `}`}
		}
	}
	noTime := wrote("terraform", "Update", "", count)
	noTime.Time = nil
	container := func(edit func(*corev1.Container)) func(*checkShop) {
		return func(s *checkShop) { edit(&s.pod().Containers[0]) }
	}
	hook := func(command ...string) *corev1.LifecycleHandler {
		return &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: command}}
	}
	bound := func(minimum, maximum int32, headroom int32, peak string) func(*checkShop) {
		return func(s *checkShop) {
			s.pa.Spec.MinReplicas, s.pa.Spec.MaxReplicas, s.peak = minimum, maximum, peak
			s.pa.Spec.Behavior.ScaleDown = &autoscalerv1alpha1.ScaleDownBehavior{HeadroomPercent: &headroom}
		}
	}
	hourly := func(s *checkShop) { // the looks at the full five minutes see next to nothing of it: at :00 it has just begun, and two minutes before :05 it is over
		s.pa.Spec.MaxReplicas = 5
		s.store = looksAt(s, func(at time.Time) float64 { return map[bool]float64{true: 400, false: 40}[at.Unix()%3600 < 180] })
	}
	sidecar := func(edit func(*corev1.Container)) func(*checkShop) { // an init container that runs as long as the pod
		return func(s *checkShop) {
			c := s.pod().Containers[0].DeepCopy()
			c.Name, c.Lifecycle, c.RestartPolicy = "proxy", nil, ptrTo(corev1.ContainerRestartPolicyAlways)
			edit(c)
			s.pod().InitContainers = append(s.pod().InitContainers, *c)
		}
	}
	perPod := func(labels string) func(*checkShop) {
		return func(s *checkShop) {
			s.labels, s.pa.Spec.Metrics.Requests.Source.Query = labels, `rate(requests_total{service="{{ .Name }}"}[2m])`
		}
	}
	may := func(verbs, reason string) func(*checkShop) {
		return func(s *checkShop) {
			s.may = func(r authorizationv1.ResourceAttributes) (authorizationv1.SubjectAccessReviewStatus, error) {
				return authorizationv1.SubjectAccessReviewStatus{Allowed: r.Verb == verbs, Reason: reason}, nil
			}
		}
	}
	for title, cases := range map[string]map[string]struct {
		edit func(*checkShop)
		says []string
	}{
		"Decisions": {
			"a condition is False": {unmeasured, []string{"TelemetryAvailable is False (MetricsUnavailable). " + looked + looksAgain,
				"\nUntil the rate is measured, the operator keeps the count, within minReplicas and maxReplicas. What the metrics store answers now: see Bounds. ", trouble, no + "are calculated"}},
			"the last decision was for a Deployment that is gone": {func(s *checkShop) {
				s.pa.Status.TargetUID = "uid-former"
				s.condition("ScalingLimited", true, "TooManyReplicas", "the decision needs 13 replicas and maxReplicas is 12")
				s.condition("ScaleOutBlocked", true, "QuotaExceeded", "exceeded quota")
			}, []string{"the autoscaler's status shows no decision for this Deployment yet: the last one there was for another one of the same name.\n", "Run the check again in 3 minutes. "}},
			"a target for the CPU beside a query": {func(s *checkShop) {
				s.pa.Spec.Metrics.CPU = &autoscalerv1alpha1.CPUMetric{Enabled: true, TargetPercent: 70}
			},
				[]string{"The operator last decided at 22:50:01 UTC. The field spec.metrics.cpu changes nothing beside spec.metrics.requests, which says what to go by.\n" +
					"Take out one of the two: docs/cpu.md"}},
			"... and the older engine": {func(s *checkShop) {
				s.pa.Spec.Metrics.CPU, s.pa.Spec.Prediction.Engine = &autoscalerv1alpha1.CPUMetric{Enabled: true, TargetPercent: 70}, autoscalerv1alpha1.EngineLegacyLSTM
			}, []string{"The field spec.metrics.cpu changes nothing with the engine legacyLstm, which goes by spec.metrics.requests alone.\nTake it out, or take the engine statistical: docs/cpu.md"}},
			"... and one for the memory": {func(s *checkShop) { s.pa.Spec.Metrics.Memory = &autoscalerv1alpha1.MemoryMetric{} },
				[]string{" The field spec.metrics.memory changes nothing: nobody goes by the memory.\nTake it out: docs/limitations.md", no + "spec.metrics.cpu"}},
			"two of them are False": {func(s *checkShop) {
				unmeasured(s)
				s.condition("CapacityConfigured", false, "CapacityInvalid", "b")
			}, []string{"CapacityConfigured is False (CapacityInvalid). TelemetryAvailable is False (MetricsUnavailable). " + looked}},
			"not ready, and what is said beside that is from before": {func(s *checkShop) {
				unmeasured(s)
				s.condition("Ready", false, "ScalingError", "a")
				s.condition("ScaleOutBlocked", true, "Unschedulable", "b")
				s.condition("ScalingLimited", true, "TooManyReplicas", "c")
			}, []string{"Ready is False (ScalingError). " + looked + looksAgain, no + "TelemetryAvailable"}},
			"not ready for a day": {func(s *checkShop) { // with a target that it cannot read, the operator looks and notes nothing. It can also be gone
				s.condition("Ready", false, "RolloutUnreadable", "a")
				s.decided(26 * time.Hour)
			}, []string{"Ready is False (RolloutUnreadable). The last decision that shows here is of 2026-12-27 20:50:07 UTC. Since then the operator has not looked, or it could decide " +
				"nothing.\nWhat to do: docs", "Look at the operator's pod and its log: ", no + "at the latest"}},
			"not ready, and nothing shows since when": {func(s *checkShop) { // the operator's metric has the time of the last decision, which was before that
				s.condition("Ready", false, "ScalingError", "a")
				s.pa.Status.CentralForecast = nil
				s.metrics = func(w http.ResponseWriter, _ *http.Request) {
					fmt.Fprintf(w, lastDecisionOf+"%d\n", "web-pa", "shop", checkNow.Unix()-60)
				}
			}, []string{"Ready is False (ScalingError). " + looked + "\n", no + "usual interval"}},
			"a condition is missing": {func(s *checkShop) { meta.RemoveStatusCondition(&s.pa.Status.Conditions, "TelemetryAvailable") },
				[]string{"there is no condition TelemetryAvailable. " + looked}},
			"an old status": {func(s *checkShop) { s.decided(181 * time.Second) },
				[]string{"the last decision that shows here is of 2026-12-28 22:47:06 UTC, it is 2026-12-28 22:50:07 now, and one is due every 60 seconds.\n", "its log"}},
			"a status from a clock that is ahead": {func(s *checkShop) { s.decided(-time.Hour) },
				[]string{"is of 2026-12-28 23:50:07 UTC, it is 2026-12-28 22:50:07 now", "the clocks of the nodes"}},
			"an old status that also has a problem": {func(s *checkShop) {
				unmeasured(s)
				s.decided(26 * time.Hour)
			}, []string{"is of 2026-12-27 20:50:07 UTC", "every 60 seconds. TelemetryAvailable is False (MetricsUnavailable).\n", no + "it last looked"}},
			"no status yet": {func(s *checkShop) {
				s.pa.Status, s.pa.CreationTimestamp = autoscalerv1alpha1.PredictiveAutoscalerStatus{}, metav1.NewTime(checkNow.Add(-20*time.Second))
			}, []string{"the autoscaler's status shows no decision yet. It was created 20 seconds ago, and a decision is due every 60 seconds.\n",
				"Run the check again in 3 minutes.", trouble}},
			"no status after two days": {func(s *checkShop) { s.pa.Status = autoscalerv1alpha1.PredictiveAutoscalerStatus{} }, []string{"was created 2 days ago"}},
			"a status for the spec from before": {func(s *checkShop) { // and what it says of the pods and of maxReplicas is from then, too
				s.pa.Generation = 4
				s.condition("ScaleOutBlocked", true, "Unschedulable", "a")
				s.condition("ScalingLimited", true, "TooManyReplicas", "b")
			},
				[]string{"the autoscaler's status shows no decision since its last change: its generation is 4, and the last decision there was for 3.\n", "in 3 minutes."}},
			"a target at 0": {func(s *checkShop) { *s.web.Spec.Replicas = 0 },
				[]string{"this Deployment is at 0 replicas. The operator takes that for a pause and writes nothing, in any mode, until somebody sets another count.\n",
					`docs/user-guide.md, "Pausing a target"`}},
			"a target at 0 whose own pods count the requests": {func(s *checkShop) {
				*s.web.Spec.Replicas = 0
				s.condition("TelemetryAvailable", false, "MetricsUnavailable", "0 series, want exactly one: the query matched nothing: its labels select no series")
			}, []string{"this Deployment is at 0 replicas. The operator takes that for a pause",
				"The operator found no request rate when it last looked, and that may be only because no pod runs that counts requests.\n", `docs/user-guide.md, "Pausing a target"`,
				no + "its labels", no + "Troubleshooting"}},
			"a target at 0 without a capacity": {func(s *checkShop) {
				*s.web.Spec.Replicas = 0
				s.condition("CapacityConfigured", false, "CapacityMissing", "none")
			}, []string{"this Deployment is at 0 replicas. ", "CapacityConfigured is False (CapacityMissing).", "Pausing a target", trouble}},
			"a target that was at 0 a moment ago": {func(s *checkShop) { s.pa.Status.CalculatedReplicas = 0 },
				[]string{"the last decision found the target at 0 replicas, a pause, and calculated nothing.", no + "calculated 0"}},
		},
		"Other scalers": {
			"an HPA": {func(s *checkShop) { s.more = append(s.more, hpaObj("web-hpa", "shop", "Deployment", "apps/v1", "web")) },
				[]string{"HorizontalPodAutoscaler/web-hpa is for this Deployment, too. In mode Active the operator writes nothing while that is so.\n",
					"\nKeep it and give it the forecast (docs/predictive-scaling.md, \"When you have an HPA or KEDA\"). Or, before the switch, remove HorizontalPodAutoscaler/web-hpa: " +
						"docs/coexistence.md"}}, // the operator accepts no paused one
			"an HPA with another autoscaler's number": {func(s *checkShop) { s.more = append(s.more, fedHPA("web-hpa", "web-try", true)) },
				[]string{"HorizontalPodAutoscaler/web-hpa is for this Deployment, too.", "Keep it and give it the forecast"}},
			"an HPA that cannot read this one's number": {func(s *checkShop) { s.more = append(s.more, fedHPA("web-hpa", "web-pa", false)) },
				[]string{"HorizontalPodAutoscaler/web-hpa has the number of this autoscaler among its metrics, but shows no value for it, or 0. So the forecast adds no pods.\n" +
					"Look why (kubectl describe hpa web-hpa): docs/predictive-scaling.md, \"When you have an HPA or KEDA\""}},
			"an HPA with this one's number, and mode Active": {func(s *checkShop) {
				s.pa.Spec.Mode = autoscalerv1alpha1.ModeActive
				s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
			}, []string{"\nRemove HorizontalPodAutoscaler/web-hpa: docs/coexistence.md"}},
			"an HPA with this one's number, and another autoscaler": {func(s *checkShop) {
				s.more = append(s.more, fedHPA("web-hpa", "web-pa", true), paObj("b", "shop", "web", "Active"))
			}, []string{"HorizontalPodAutoscaler/web-hpa and PredictiveAutoscaler/b are for this Deployment, too."}},
			"an HPA, and mode Active": {func(s *checkShop) {
				s.pa.Spec.Mode = autoscalerv1alpha1.ModeActive
				s.more = append(s.more, hpaObj("web-hpa", "shop", "Deployment", "apps/v1", "web"))
			}, []string{"\nRemove HorizontalPodAutoscaler/web-hpa: docs/coexistence.md", no + "the switch"}},
			"two other owners": {func(s *checkShop) {
				s.more = append(s.more, hpaObj("a", "shop", "Deployment", "apps/v1", "web"), paObj("b", "shop", "web", "Active"))
			}, []string{"HorizontalPodAutoscaler/a and PredictiveAutoscaler/b are for this Deployment, too.",
				"\nBefore the switch, remove HorizontalPodAutoscaler/a and set PredictiveAutoscaler/b to mode Recommend: "}},
			"an autoscaler of the older API group": {func(s *checkShop) {
				s.discovery, s.more = nil, append(s.more, legacyPA("old", "kitchen", "shop", "web", ""))
			},
				[]string{"\nBefore the switch, remove PredictiveAutoscaler.autoscaler.example.com/kitchen/old: docs/coexistence.md"}},
			"KEDA has this one's number, and its HPA has no value for it": {func(s *checkShop) { kedaInTheShop(s, "keda-hpa-so", "s0-cpu") },
				[]string{"HorizontalPodAutoscaler/keda-hpa-so has the number of this autoscaler among its metrics, but shows no value for it, or 0. So the forecast adds no pods.\n" +
					"Look why (kubectl describe hpa keda-hpa-so): docs/predictive-scaling.md, \"When you have an HPA or KEDA\""}},
			"KEDA has this one's number, and has made no HPA": {func(s *checkShop) { kedaInTheShop(s, "") },
				[]string{"KEDA has this autoscaler's number among the triggers of ScaledObject/so, but has made no HorizontalPodAutoscaler with them. So the forecast adds no pods.\n" +
					"Look why (kubectl describe scaledobject): "}},
			"an HPA has this one's number, and that has no forecast in it": {func(s *checkShop) {
				s.pa.Spec.Behavior.CentralForecast = nil
				s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
			}, []string{"HorizontalPodAutoscaler/web-hpa has this autoscaler's number among the metrics, but the autoscaler takes no forecast into it. So it is the number for the present load.\n" +
				"Set spec.behavior.centralForecast: docs/", no + "prediction.enabled"}},
			"... or that is switched off": {func(s *checkShop) {
				s.pa.Spec.Prediction.Enabled = ptrTo(false)
				s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
			}, []string{"but the autoscaler takes no forecast into it.", "\nTake spec.prediction.enabled: false out: docs/", no + "centralForecast"}},
			"KEDA, which makes an HPA": {func(s *checkShop) {
				s.discovery, s.more = nil, append(s.more, scaledObj("so", "shop", "web", map[string]string{"autoscaling.keda.sh/paused-replicas": "3"}),
					hpaObj("keda-hpa-so", "shop", "Deployment", "apps/v1", "web"))
			}, []string{"HorizontalPodAutoscaler/keda-hpa-so and ScaledObject/so (paused-replicas) are for this Deployment, too.", "\nBefore the switch, pause ScaledObject/so " +
				`(annotation autoscaling.keda.sh/paused: "true", without paused-replicas): KEDA then removes its HorizontalPodAutoscaler: docs/coexistence.md`, no + "remove Horiz"}},
			"a VPA": {func(s *checkShop) { s.discovery, s.more = nil, append(s.more, vpaObj("v", "shop", "web", "")) },
				[]string{"VerticalPodAutoscaler/v (Auto) can change what the pods ask for", "\nSet its updateMode to Off, or measure the capacity with it: docs/coexistence.md", no + "writes nothing"}},
			"a VPA, and it goes by the CPU": {func(s *checkShop) {
				onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
				s.discovery, s.more = nil, append(s.more, vpaObj("v", "shop", "web", ""))
			}, []string{"VerticalPodAutoscaler/v (Auto) can change what the pods ask for, and with that what one pod can serve: with twice the CPU request half the pods are calculated.\n" +
				"Set its updateMode to Off, or let it change the memory alone (controlledResources: [memory] for containerName \"*\"): docs/coexistence.md", no + "measure"}},
			"a VPA beside an HPA that has the number": {func(s *checkShop) {
				s.discovery, s.more = nil, append(s.more, fedHPA("web-hpa", "web-pa", true), vpaObj("v", "shop", "web", ""))
			}, []string{"HorizontalPodAutoscaler/web-hpa has this autoscaler's number among the metrics. That is how to keep it and have the forecast: leave the mode at Recommend. " +
				"VerticalPodAutoscaler/v (Auto) can change what the pods ask for", no + "Keep it and give it the forecast"}},
		},
		"spec.replicas": {
			"a manifest with the count": {fields(wrote("argocd-controller", "Apply", "", count)),
				[]string{`"argocd-controller" (Apply, its last change 2026-12-27 09:12 UTC) has it in a manifest. When that is applied again, the count goes back to the ` +
					"manifest's number, or the apply stops at a conflict, unless the tool ignores the field." + byTheGuide}},
			"two of them": {fields(wrote("a", "Apply", "", count), wrote("b", "Apply", "", count)),
				[]string{`"a" (Apply, its last change 2026-12-27 09:12 UTC) and "b" (Apply, its last change 2026-12-27 09:12 UTC) have it in a manifest.`}},
			"a chart, or whoever else wrote it": {fields(wrote("helm", "Update", "", count)),
				[]string{`"helm" (Update, its last change 2026-12-27 09:12 UTC) wrote it. If the chart or the manifest behind that has ` +
					"`replicas`, its next run sets the count back to that number, unless the tool ignores the field." + byTheGuide}},
			"a writer without a time": {fields(noTime), []string{`"terraform" (Update) wrote it.`}},
			"a client-side apply with the count": {manifest(`{"replicas":3}`, wrote("kubectl-client-side-apply", "Update", "", kept)),
				[]string{"the manifest of the last client-side apply has replicas: 3 (annotation last-applied-configuration). When it is applied again, " +
					"the count goes back to 3, unless the tool ignores the field." + byTheGuide, no + "wrote it"}},
			"... with the field and no number": {manifest(`{"replicas":null}`, wrote("kubectl-client-side-apply", "Update", "", kept)),
				[]string{"the manifest of the last client-side apply has `replicas` without a number (annotation last-applied-configuration). Each time that it is applied, the count " +
					"goes to 1, unless the tool ignores the field." + byTheGuide, no + "wrote it"}},
			"... that Helm has taken over since": {manifest(`{"replicas":3}`, wrote("kubectl-client-side-apply", "Update", "", strings.Replace(kept, `"f:replicas":{},`, "", 1)),
				wrote("helm", "Update", "", count)), []string{"has replicas: 3 (annotation last-applied-configuration). When it is applied again, the count goes back to 3, unless the " +
				`tool ignores the field. "helm" (Update, its last change 2026-12-27 09:12 UTC) wrote it. If the chart`, byTheGuide}},
			"... and kubectl applies it on the server's side now": {manifest(`{"replicas":3}`, wrote("kubectl", "Apply", "", count),
				wrote("kubectl-last-applied", "Apply", "", strings.Replace(kept, `"f:replicas":{},`, "", 1))),
				[]string{`"kubectl" (Apply, `, "unless the tool ignores the field. The manifest of the last client-side apply has replicas: 3 (", byTheGuide}},
			"... and nobody has noted who": {manifest(`{"replicas":3}`), []string{"the manifest of the last client-side apply has replicas: 3 ("}},
			"... and somebody scaled": {manifest(`{"replicas":3}`, wrote("kubectl", "Update", "scale", count),
				wrote("kubectl-client-side-apply", "Update", "", strings.Replace(kept, `"f:replicas":{},`, "", 1))),
				[]string{"the manifest of the last client-side apply has replicas: 3 ("}},
			"a client-side apply without it, and then somebody by hand": {manifest(`{}`, wrote("kubectl-client-side-apply", "Update", "", kept),
				wrote("kubectl-edit", "Update", "", count)), []string{`"kubectl-edit" (`, no + "client-side"}},
		},
		"Pods that come": {
			"no readiness probe": {container(func(c *corev1.Container) { c.ReadinessProbe = nil }),
				[]string{"container web has no readiness probe, so Kubernetes takes it for ready as soon as it runs. If it answers requests, a new pod can get some before",
					"Give each container that answers requests or takes work from a queue a readinessProbe: ", pods}},
			"two containers without any": {func(s *checkShop) {
				s.pod().Containers[0].ReadinessProbe = nil
				s.another("proxy")
			}, []string{"containers web and proxy have no readiness probe, so Kubernetes takes each for ready as soon as it runs. If one of them answers requests,"}},
			"a probe at the sidecar only": {func(s *checkShop) { // the pod is Ready as soon as the sidecar is
				s.another("log-shipper")
				s.pod().Containers[0].ReadinessProbe = nil
			}, []string{"container web has no readiness probe, so Kubernetes takes it for ready as soon as it runs.", "Container log-shipper has a readiness probe.\n"}},
			"a quota that is used up": {func(s *checkShop) {
				s.condition("ScaleOutBlocked", true, "QuotaExceeded", `pods "web-1" is forbidden: exceeded quota`)
			}, []string{`ScaleOutBlocked was True when the operator last looked (QuotaExceeded). Container web has a readiness probe.` + "\n",
				`The message of ScaleOutBlocked says more (kubectl describe pa). What to do: docs/user-guide.md, "Alerts"`, no + "web-1"}},
			"... which the Deployment says before the operator does": {func(s *checkShop) {
				s.web.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue, Reason: "FailedCreate",
					Message: `pods "web-1" is forbidden: exceeded quota`}}
			}, []string{"by the status of this Deployment something stands in the way of its pods (QuotaExceeded). Container", no + "web-1"}},
			"a pod that could not be deleted": {func(s *checkShop) { // the same condition has it
				s.web.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue, Reason: "FailedDelete"}}
				s.web.Status.ReadyReplicas = 5
			}, []string{"something stands in the way of its pods (ReplicaFailure). Container", no + "Create", no + "are Ready"}},
			"a pod that finds no node": {func(s *checkShop) {
				s.condition("ScaleOutBlocked", true, "Unschedulable", "pod web-1: 0/1 nodes are available: 1 Insufficient cpu.")
				s.web.Status.ReadyReplicas = 3
			}, []string{"4 pods are asked for now, and 3 are Ready. ScaleOutBlocked was True when the operator last looked (Unschedulable). Container"}},
			"a native sidecar without a probe": {sidecar(func(c *corev1.Container) { c.ReadinessProbe = nil }),
				[]string{"container proxy has no readiness probe, so Kubernetes takes it for ready as soon as it runs.", "Container web has a readiness probe.\n"}},
			"a release that does not get on": {func(s *checkShop) { // its new pod is not Ready, and the three that serve have the former template
				*s.web.Spec.Replicas = 3
				s.web.Status = appsv1.DeploymentStatus{Replicas: 4, UpdatedReplicas: 1, ReadyReplicas: 3, UnavailableReplicas: 1}
			}, []string{"pods run that are not of the present pod template, because a release of this Deployment is under way, does not get on or was given up. What stands here about " +
				"probes, pauses and requests is about the present template, and may not hold for them. Container web has a readiness probe.\nRun the check again when all pods are of one version: "}},
			"by the CPU, and one that counts has too much to do and is not Ready": {func(s *checkShop) { // it is no pod of another cluster
				onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
				s.settled, s.web.Status.ReadyReplicas = "4", 3
			}, []string{"4 pods are asked for now, and 3 are Ready. Container web has"}},
			"none is Ready": {func(s *checkShop) { s.web.Status.ReadyReplicas = 0 }, []string{"4 pods are asked for now, and 0 are Ready. Container web has",
				`If they are not just starting, look at them (kubectl describe): docs/user-guide.md, "Conditions and reasons"`}},
		},
		"Pods that go": {
			"nothing before the end": {container(func(c *corev1.Container) { c.Lifecycle = nil }),
				[]string{"container web has no pause before its end (lifecycle.preStop). If it answers requests and ends as soon as it is told to, some", pods}},
			"two containers without a pause": {func(s *checkShop) {
				s.pod().Containers[0].Lifecycle = nil
				s.another("proxy")
			}, []string{"containers web and proxy have no pause before their end (lifecycle.preStop). If one of them answers requests"}},
			"a pause at the sidecar only": {func(s *checkShop) { // each container gets its own stop signal
				s.another("log-shipper")
				s.pod().Containers[0].Lifecycle = nil
			}, []string{"container web has no pause before its end (lifecycle.preStop). If it", "Container log-shipper is told to wait 10 seconds"}},
			"a pause that is too short to help": {container(func(c *corev1.Container) { c.Lifecycle.PreStop = hook("sleep", "1") }),
				[]string{"container web is told to wait only 1 second before its end (lifecycle.preStop, by the sleep of its image). What sends it requests can need longer to learn that this pod " +
					"goes, so some can still reach a pod that is gone.\nLet the container wait some seconds longer: ", pods}},
			"a hook only after the start": {container(func(c *corev1.Container) { c.Lifecycle = &corev1.Lifecycle{PostStart: hook("true")} }),
				[]string{"container web has no pause before its end"}},
			"a pause of 0": {container(func(c *corev1.Container) { c.Lifecycle = waiting(0) }), []string{"container web has no pause before its end"}},
			"a pause as long as the end": {container(func(c *corev1.Container) { c.Lifecycle = waiting(30) }),
				[]string{"container web is told to wait 30 seconds before its end (lifecycle.preStop), and a pod has 30 for all of its end (terminationGracePeriodSeconds). " +
					"That leaves it hardly any time to end in order after the stop signal.\n", "Make terminationGracePeriodSeconds longer", pods}},
			"a pause that leaves two seconds": {container(func(c *corev1.Container) { c.Lifecycle = waiting(28) }),
				[]string{"is told to wait 28 seconds before its end (lifecycle.preStop), and a pod has 30 for", "hardly any time to end in order"}},
			"a command that waits longer": {container(func(c *corev1.Container) { c.Lifecycle.PreStop = hook("/bin/sh", "-c", "sleep 40") }),
				[]string{"container web is told to wait 40 seconds before its end (lifecycle.preStop, by the sleep of its image), and a pod has 30 for"}},
			"a shorter end": {func(s *checkShop) { s.pod().TerminationGracePeriodSeconds = ptrTo(int64(10)) }, []string{"is told to wait 10 seconds", "has 10 for"}},
		},
		"Requests": {
			"a native sidecar that asks for nothing": {sidecar(func(c *corev1.Container) { c.Resources = corev1.ResourceRequirements{} }),
				[]string{"container proxy asks for no CPU and no memory. Unless a LimitRange", no + "container web"}},
			"no memory": {container(func(c *corev1.Container) { c.Resources = asking("1", "") }),
				[]string{"container web asks for no memory. Unless a LimitRange", "resources.requests", no + "no CPU"}},
			"no CPU": {container(func(c *corev1.Container) { c.Resources = asking("", "1Gi") }),
				[]string{"container web asks for no CPU. Unless", no + "no memory"}},
			"a request of 0": {container(func(c *corev1.Container) { c.Resources = asking("0", "1Gi") }), []string{"container web asks for no CPU."}},
			"one of two containers": {func(s *checkShop) {
				s.another("proxy")
				s.pod().Containers[1].Resources = corev1.ResourceRequirements{}
			}, []string{"container proxy asks for no CPU and no memory.", no + "container web"}},
		},
		"One pod": {
			"by the CPU alone, and a limit as low as the request": {onCPU("100m", autoscalerv1alpha1.ModeActive, nil),
				[]string{"nothing has to be measured. What one pod can take is 70 % of the CPU that it asks for (spec.metrics.cpu.targetPercent). But the CPU limit of container web " +
					"is only 1.4 times that. When the load jumps further, nobody sees how far, and without an HPA it takes minutes until there are enough pods.\n" +
					"Raise the limit to 2 times that at least, or keep an HPA and give it the forecast: docs/cpu.md, \"Without an HPA\""}},
			"... and pods of another cluster in the store": {func(s *checkShop) { onCPU("1", autoscalerv1alpha1.ModeRecommend, nil)(s); s.settled = "9" },
				[]string{"(spec.metrics.cpu.targetPercent). The store shows 9 pods of this name and namespace that have been Ready for two minutes, and the Deployment has 4 pods. If none was removed " +
					"in the last minute, the others are those of another cluster, or of a Job with a name like web-db5467, and their CPU counts, too.\n" +
					"If the store holds several clusters, write the query yourself, with the label of this one: docs/cpu.md, \"When the query needs a change\""}},
			"... and a store that has their CPU once a minute": {func(s *checkShop) { onCPU("1", autoscalerv1alpha1.ModeRecommend, nil)(s); s.reads = "10" },
				[]string{"(spec.metrics.cpu.targetPercent). The store has the CPU of the pods, or of some of them, only every 60 seconds. That is too seldom: when many pods end at once, the number is several times too high for " +
					"five minutes.\nLet it read the kubelets every 30 seconds or more often, or look why it could not read one of them in the last ten minutes: docs/cpu.md, \"1. Create the autoscaler\""}},
			"... and a low limit, too": {func(s *checkShop) { onCPU("100m", autoscalerv1alpha1.ModeActive, nil)(s); s.settled = "9" },
				[]string{"But the CPU limit of container web is only 1.4 times that.", " The store shows 9 pods of this name and namespace that have been Ready for two minutes, and the Deployment has 4 pods.",
					"\nRaise the limit to 2 times that at least,", " If the store holds several clusters, write the query yourself,"}},
			"... beside the proxy of a mesh, which asks for more and has a limit of its own": {func(s *checkShop) {
				onCPU("50m", autoscalerv1alpha1.ModeActive, nil)(s)
				s.pod().Containers[0].Resources.Requests = asking("50m", "64Mi").Requests
				s.running(4, "50m", "50m")
				for _, o := range s.more {
					if p, is := o.(*corev1.Pod); is {
						proxy := corev1.Container{Name: "istio-proxy", Resources: asking("100m", "128Mi")}
						proxy.Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}
						p.Spec.Containers = append([]corev1.Container{proxy}, p.Spec.Containers...)
					}
				}
			}, []string{"But the CPU limit of container web is only 0.4 times that."}}, // 50m of 70 % of 150m
			"... of the pods that run, and the template has a higher one": {func(s *checkShop) { onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s); s.running(4, "100m", "100m") },
				[]string{"But the CPU limit of container web is only 1.4 times that."}},
			"... just below twice, and Recommend": {onCPU("139m", autoscalerv1alpha1.ModeRecommend, nil), []string{"is only 1.9 times that"}},
			"... beside a container without a limit": {func(s *checkShop) {
				onCPU("100m", autoscalerv1alpha1.ModeActive, nil)(s)
				s.another("log")
				s.pod().Containers[1].Resources = asking("60m", "64Mi")
			}, []string{"But the CPU limit of container web is only 0.8 times that."}}, // 100m of 70 % of 160m: what both ask for counts
			"... for the pod as a whole": {func(s *checkShop) {
				onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
				s.pod().Resources = &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("105m")}}
			}, []string{"But the CPU limit of the pod is only 1.5 times that."}},
			"never nearly so many": {func(s *checkShop) { s.onePod = "22.345" },
				[]string{"the query gave up to 22.3 for each ready pod (the highest moments, 2 % of the time, are left out), and capacityPerReplica is 40. In mode Active a pod gets up to 40, more than",
					"\nIf 40 comes from a load test, all is well. If nobody has measured it, begin with 22.3, but only if the pods kept up with that then (answers in time, no errors, no growing queue): docs/configuration.md"}},
			"a little less than four fifths": {func(s *checkShop) { s.onePod = "31.99" }, []string{"up to 32", "begin with 32, but only if"}},
			"a rare and heavy request": {func(s *checkShop) {
				s.onePod, s.rate, s.peak, s.pa.Spec.Metrics.Requests.CapacityPerReplica = "0.0123", "0.04", "2.4", quantity("0.5")
			},
				[]string{"up to 0.012", "capacityPerReplica is 0.5.", "If 0.5 comes from a load test, all is well.", "begin with 0.012, but only if"}},
			// The API server refuses a capacity of 0, and nobody begins with one of a thousandth.
			"no request for a pod nearly all the time": {func(s *checkShop) { s.onePod = "0" }, []string{"up to 0", "If nobody has measured it, measure it: docs/configuration.md"}},
			// minReplicas serve half of the peak here: a pod can get 30, and it got 15.
			"more pods until now than minReplicas": {func(s *checkShop) { s.onePod, s.rate, s.peak, s.pa.Spec.MinReplicas = "15", "50", "60", 2 },
				[]string{"up to 15", "capacityPerReplica is 40. In mode Active a pod gets up to 30, more than", "begin with 15, but only if"}},
			"the capacity as it is written": {func(s *checkShop) {
				s.onePod, s.rate, s.peak, s.pa.Spec.Metrics.Requests.CapacityPerReplica = "0.6", "6", "7", quantity("1.25")
			}, []string{"capacityPerReplica is 1.25. In mode Active a pod gets up to 1.25, more than", "If 1.25 comes from a load test"}},
			"... and a small one": {func(s *checkShop) {
				s.onePod, s.rate, s.peak, s.pa.Spec.MinReplicas, s.pa.Spec.Metrics.Requests.CapacityPerReplica = "0.0012", "0.002", "0.003", 1, quantity("0.004")
			}, []string{"up to 0.0012", "capacityPerReplica is 0.004. In mode Active a pod gets up to 0.003, more than", "begin with 0.0012, but only if"}},
			"... and a large one": {func(s *checkShop) {
				s.onePod, s.rate, s.peak, s.pa.Spec.MaxReplicas, s.pa.Spec.Metrics.Requests.CapacityPerReplica = "1200", "3e6", "3e6", 12, quantity("1M")
			}, []string{"up to 1200", "capacityPerReplica is 1000000. In mode Active a pod gets up to 1000000, more than"}},
			"the last hours of the week are missing": {func(s *checkShop) { s.onePod, s.looks = "17", "1338" }, []string{"begin with 17, but only if"}},
		},
		"Bounds": {
			"a rate for more pods": {bound(2, 6, 0, "250"),
				[]string{"is 250.0. That needs 7 pods, and maxReplicas is 6, too few for it.\nLook first whether the query counts " +
					"the same as capacityPerReplica, and per second. If it does, raise maxReplicas", trouble}},
			"a little more than six pods can serve": {func(s *checkShop) { s.peak, s.pa.Spec.MaxReplicas = "240.01", 6 },
				[]string{"is 240.01. That needs 7 pods, and maxReplicas is 6, too few for it.\n"}},
			"nobody has asked for a whole week": {func(s *checkShop) {
				bound(2, 6, 10, "0")(s)
				s.rate = "0"
			}, []string{"the highest rate of the last 7 days, one look a minute, is 0. For that rate alone the operator calculates minReplicas, 2.\n", "the query is wrong"}},
			"three minutes of cron jobs in each hour": {hourly, []string{"the highest rate of the last 7 days, one look a minute, is a little more than 400. That needs 11 pods",
				"maxReplicas is 5, too few for it.\n"}},
			"two and a half minutes of a sale, three days ago": {func(s *checkShop) {
				sale := checkNow.AddDate(0, 0, -3).Truncate(5 * time.Minute).Add(15 * time.Second)
				s.store = looksAt(s, func(at time.Time) float64 {
					return map[bool]float64{true: 1200, false: 60}[!at.Before(sale) && at.Before(sale.Add(150*time.Second))]
				})
			}, []string{"is 1200.0. That needs 30 pods, and maxReplicas is 12, too few for it.\n"}},
			"a decision that needed more pods": {func(s *checkShop) { // a forecast counts too, and a burst can be shorter than a look
				s.condition("ScalingLimited", true, "TooManyReplicas", "the decision needs 13 replicas and maxReplicas is 12")
			}, []string{"ScalingLimited was True when the operator last looked (TooManyReplicas). The highest rate of the last 7 days",
				"That needs 6 pods, and maxReplicas is 12.\nLook first whether the query counts the same as"}},
			"... and a store that is away since then": {func(s *checkShop) {
				s.condition("ScalingLimited", true, "TooManyReplicas", "the decision needs 13 replicas and maxReplicas is 12")
				s.store = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }
			}, []string{"ScalingLimited was True when the operator last looked (TooManyReplicas). The metrics store gives no rate for"}},
			"too few pods in the few hours that are there": {func(s *checkShop) { s.steps, s.pa.Spec.MaxReplicas = "43", 5 },
				[]string{"the highest rate of the last 7 days, one look a minute, is 239.5. That needs 6 pods, and maxReplicas is 5, too few for it. The query gives a " +
					"rate for roughly 5 hours of them, so the usual peak can be missing.\n"}},
			"a query that finds nothing now": {func(s *checkShop) { s.rate = "" }, []string{"the autoscaler's query has no answer now. While that is so, the operator keeps the count, " +
				"within minReplicas and maxReplicas. The highest rate of the last 7 days, one look a minute, is 239.5", "\nRun the query yourself, part by part: " + theQuery}},
			"... nor in the last seven days": {func(s *checkShop) { s.rate, s.peak, s.steps = "", "", "" },
				[]string{"the autoscaler's query has no answer now. ", "The store has nothing for it in the last 7 days either.\n", "Run the query yourself, part by part: " + theQuery}},
			"more requests now than at any look of the week": {func(s *checkShop) { s.rate = "600" }, []string{"the highest rate of the last 7 days, one look a minute, is 600.0. " +
				"That needs 15 pods, and maxReplicas is 12, too few for it.\nLook first", no + "is now"}},
			"... and a query that cannot be asked about the past": {func(s *checkShop) {
				s.rate, s.pa.Spec.Metrics.Requests.Source.Query = "600", "sum(rate(requests_total[2m] @ end()))"
			}, []string{"the rate is now 600.0. That needs 15 pods, and maxReplicas is 12, too few for it. The autoscaler's query uses"}},
			"... and a store that has no answer for so much": {func(s *checkShop) {
				s.rate = "600"
				all := s.store
				s.store = func(w http.ResponseWriter, r *http.Request) {
					if strings.HasPrefix(r.URL.Query().Get("query"), "max_over_time(") {
						w.WriteHeader(http.StatusUnprocessableEntity)
						return
					}
					all(w, r)
				}
			}, []string{"the rate is now 600.0. That needs 15 pods, and maxReplicas is 12, too few for it. The store gave no number for the last 7 days"}},
			"... and nothing for the week": {func(s *checkShop) { s.rate, s.peak, s.steps = "600", "", "" }, []string{"the rate is now 600.0. That needs 15 pods, and " +
				"maxReplicas is 12, too few for it. The autoscaler's query has an answer now, but it had none at any full minute of the last 7 days. That is so when the counter " +
				"is new, and when a time in the query is too short for the scrape interval: then the operator often finds no rate.\nLook first whether", theQuery}},
			"a query without sum(), with one pod": {perPod(`{"instance":"10.244.0.73:8080","pod":"web-5d7-x2x","service":"web"}`),
				[]string{"the answer to the autoscaler's query has a label like pod or instance, which can be another one for each pod or scrape target. With two " +
					"series the operator knows no rate. The highest rate of", "maxReplicas is 12.\nLook whether the query " +
					"adds up all pods, as sum(...) does: " + theQuery,
					no + "x2x", no + "10.244"}},
			"... that the query names": {func(s *checkShop) { // for the reader to judge: a gateway counts for all pods, a pod for itself
				s.labels, s.pa.Spec.Metrics.Requests.Source.Query = `{"instance":"gate:9090"}`, `rate(requests_total{instance="gate:9090"}[2m])`
			}, []string{"has a label like pod or instance, ", "the operator knows no rate. The highest rate of the last 7 days, one look a minute, is 239.5", "maxReplicas is 12.\nLook whether"}},
			"... in a query that answers when the store has nothing, too": {func(s *checkShop) {
				perPod(`{"pod":"web-5d7-x2x"}`)(s)
				s.before = "0"
			}, []string{"the answer to the autoscaler's query has a label like pod or instance, ", "The autoscaler's query answers when the store has nothing, too"}},
			"... and that has no answer now": {func(s *checkShop) {
				perPod(`{"pod":"web-5d7-x2x"}`)(s)
				s.rate = ""
			}, []string{"the autoscaler's query has no answer now. ", "The answer to the autoscaler's query has a label like pod or instance, ", no + "x2x"}},
			"a query without sum(), with two pods": {func(s *checkShop) {
				s.store = func(w http.ResponseWriter, _ *http.Request) {
					fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"a":"1"},"value":[1,"1"]},{"metric":{"a":"2"},"value":[1,"2"]}]}}`)
				}
			}, []string{"the autoscaler's query gives 2 series now, and the operator needs exactly one. " + without}},
			"the CPU of the pods, and too few pods for it": {func(s *checkShop) { cores(s); s.peak = "2.4" },
				[]string{"the highest rate of the last 7 days, one look a minute, is 2.4. That needs 14 pods, and maxReplicas is 12, too few for it.\n" +
					"Look first whether the query counts the same as", no + "requests"}},
			"... and too few now": {func(s *checkShop) { cores(s); s.rate, s.peak, s.steps = "2.4", "", "" },
				[]string{"the rate is now 2.4. That needs 14 pods, and maxReplicas is 12, too few for it.", no + "requests"}},
			"by the CPU alone, and too few pods for it": {func(s *checkShop) { s.pa.Spec.Metrics, s.rate, s.peak = byCPUAlone(70), "0.3", "0.9" }, // a pod asks for 100m
				[]string{"the pods use 0.3 CPU cores now, as the autoscaler counts them. The highest rate of the last 7 days is 0.9 CPU cores. That needs 13 pods, and maxReplicas is 12, too few for it.\n" +
					"Raise maxReplicas as far as the cluster and what the application depends on can take it, or give the pods more CPU", no + "whether the query gives"}},
			"by the CPU alone, and the store has none": {func(s *checkShop) { s.pa.Spec.Metrics, s.rate, s.peak, s.steps = byCPUAlone(70), "", "", "" },
				[]string{"Look whether the store has both for these pods, container_cpu_usage_seconds_total of the kubelet and kube_pod_status_ready of kube-state-metrics: docs/cpu.md", no + "part by part"}},
			"a query that falls below 0": {func(s *checkShop) { s.rate = "-0.0312" },
				[]string{no + "0312", "the value of the autoscaler's query is below 0 now, so it is no rate. While that is so, the operator keeps the count, within minReplicas and maxReplicas.\n" +
					"Correct the query. What can fall below 0 needs clamp_min(x, 0), and what it divides by must not be 0: docs/configuration.md, \"The request-rate query\"", no + "whether the store runs"}},
			"a query that divides by 0":   {func(s *checkShop) { s.rate = "+Inf" }, []string{"the value of the autoscaler's query is infinite now, so it is no rate. While"}},
			"a query that divides 0 by 0": {func(s *checkShop) { s.rate = "NaN" }, []string{"the value of the autoscaler's query is not a number (NaN) now, so it is no rate. While"}},
			"... and one that did so at night": {func(s *checkShop) { s.peak = "+Inf" },
				[]string{"the value of the autoscaler's query was infinite in the last 7 days, at least for a time. While that is so, it is no rate, and the operator keeps the count, within " +
					"minReplicas and maxReplicas.\nCorrect the query. What can fall below 0", no + "Run the check again", no + "highest rate"}},
			"... and the pods of the week": {func(s *checkShop) {
				one := s.store
				s.store = func(w http.ResponseWriter, r *http.Request) {
					if strings.HasPrefix(r.URL.Query().Get("query"), "max_over_time(") {
						fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"a":"1"},"value":[1,"1"]},{"metric":{"a":"2"},"value":[1,"2"]}]}}`)
						return
					}
					one(w, r)
				}
			}, []string{"the autoscaler's query gave 2 different series in the last 7 days, perhaps one after the other. The operator needs exactly one at any time.\n" +
				"Look whether the query adds up all pods", no + "Run the check again", no + "While"}},
			"by the CPU alone, and more now than the week had": {func(s *checkShop) { s.pa.Spec.Metrics, s.rate, s.peak = byCPUAlone(70), "0.9", "0.3" },
				[]string{"the pods use 0.9 CPU cores now, as the autoscaler counts them. The highest", "is 0.9 CPU cores. That needs 13 pods, and maxReplicas is 12, too few for it.", no + "0.3",
					no + "requests per second"}},
			"a query that answers 0 when the store has nothing": {func(s *checkShop) { s.before = "0" },
				[]string{"the autoscaler's query answers when the store has nothing, too: of the year 2000 it says 0. So a failure of the monitoring looks like that " +
					"rate, and the operator goes by it. The highest rate of the last 7 days, one look a minute, is 239.5", "maxReplicas is 12. With such a query nobody can see for how much of them the store has anything, so the usual peak can be missing.\n",
					"\n" + `Take "or vector(0)", or what else answers there, out of the query: ` + theQuery, no + "Run the check again"}},
		},
		"Permission": {
			"no permission": {may("", "no role"),
				[]string{"in mode Active nothing could be written: the operator's service account may not get and update deployments/scale of shop/web.\n", no + "no role",
					"Set operator.rbac.scaleWrite: true, add web to operator.rbac.scaleTargets if that names any, and upgrade the release: ", no + "watchNamespaces",
					`docs/helm.md, "Limiting the replica write to named Deployments"`, no + "argoRollouts"}},
			"it may only read the count":                           {may("get", ""), []string{"may not update deployments/scale of shop/web.\n"}},
			"it may not read the count, which a write begins with": {may("update", ""), []string{"nothing could be written", "may not get deployments/scale of shop/web.\n", no + "may not update"}},
			"not on the allowlist": {func(s *checkShop) { s.env[WriteAllowlistEnv] = "shop/api=uid-api" },
				[]string{"nothing could be written: Deployment shop/web is not in the operator's write allowlist.\n",
					"\nPut namespace shop, name web and uid uid-web into operator.writeAllowlist", "by UID", no + "service account"}},
			"on the allowlist with another UID": {func(s *checkShop) { s.env[WriteAllowlistEnv] = "shop/web=uid-former" },
				[]string{`has UID "uid-web", the operator's write allowlist names UID "uid-former"`}},
			"an allowlist that is damaged": {func(s *checkShop) { s.env[WriteAllowlistEnv] = "shop/web" }, []string{"is not namespace/name=uid"}},
		},
	} {
		for name, c := range cases {
			t.Run(title+", "+name, func(t *testing.T) {
				s := newCheckShop(t)
				c.edit(s)
				out, code := s.run(t)
				words, texts := itemsOf(t, out, code)
				for item, word := range words {
					if title == "Bounds" && pointsToBounds(t, item, words, texts) {
						continue
					}
					if want := map[bool]string{true: checkLook, false: checkOK}[item == title]; word != want {
						t.Errorf("%s %s: %s\nwant %s", word, item, texts[item], want)
					}
				}
				for _, part := range c.says {
					if rest, not := strings.CutPrefix(part, no); not == strings.Contains(texts[title]+"\n", rest) {
						t.Errorf("%s\nwithout %q (%v)", texts[title], rest, not)
					}
				}
			})
		}
	}
}

// The calculated count is no more than maxReplicas, so the item Decisions says when that has cut it off.
// Without a capacity the count is held, and whoever has set the field for the CPU beside a query wonders why.
func TestTheCheckSaysThatTheFieldForTheCPUChangesNothing(t *testing.T) {
	s := newCheckShop(t)
	s.pa.Spec.Metrics.Requests.CapacityPerReplica, s.pa.Spec.Metrics.CPU = nil, &autoscalerv1alpha1.CPUMetric{Enabled: true, TargetPercent: 70}
	s.condition("CapacityConfigured", false, "CapacityMissing", "none")
	out, code := s.run(t)
	_, texts := itemsOf(t, out, code)
	for _, want := range []string{"CapacityConfigured is False (CapacityMissing). ", " The field spec.metrics.cpu changes nothing beside spec.metrics.requests, which says what to go by.",
		"Take out one of the two: docs/cpu.md"} {
		if !strings.Contains(texts["Decisions"], want) {
			t.Errorf("%s\nwithout %q", texts["Decisions"], want)
		}
	}
}

func TestTheCheckSaysWhatMaxReplicasCutsOff(t *testing.T) {
	s := newCheckShop(t)
	s.condition("ScalingLimited", true, "TooManyReplicas", "the decision needs 13 replicas and maxReplicas is 12")
	out, code := s.run(t)
	if _, texts := itemsOf(t, out, code); !strings.HasSuffix(texts["Decisions"], ", and 5 pods are calculated (maxReplicas: see Bounds). 4 are asked for now. The operator last decided at 22:50:01 UTC.") {
		t.Error(texts["Decisions"])
	}
}

// running puts pods into the shop, with what they ask for and their limit: when a pod is created, both can become another than in the template.
func (s *checkShop) running(n int, cpu, limit string) {
	s.more = append(s.more, startupReplicaSet("h1", "1", s.web.Spec.Template, s.web.UID))
	for i := range n {
		p := startupPod(podSpec{name: fmt.Sprintf("web-%d", i), hash: "h1", createdAgo: time.Hour, readyAfter: time.Second})
		p.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking(cpu, "64Mi")}}
		p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(limit)}
		s.more = append(s.more, p)
	}
}

// onCPU: the autoscaler goes by the CPU alone, and a pod asks for 100m and can use so much.
func onCPU(limit string, mode string, other client.Object) func(*checkShop) {
	return func(s *checkShop) {
		s.pa.Spec.Metrics, s.pa.Spec.Mode, s.rate, s.peak = byCPUAlone(70), mode, "0.3", "0.6"
		s.pod().Containers[0].Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(limit)}
		if other != nil {
			s.more = append(s.more, other)
		}
	}
}

// fedHPA has the CPU and the number of an autoscaler as its metrics, as the guide writes it, and a value for both or for the CPU alone.
func fedHPA(name, autoscaler string, value bool) *autoscalingv2.HorizontalPodAutoscaler {
	h := hpaObj(name, "shop", "Deployment", "apps/v1", "web")
	h.Spec.MaxReplicas = 12 // as the autoscaler
	ours := autoscalingv2.MetricIdentifier{Name: calculatedCount, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"autoscaler": autoscaler}}}
	h.Spec.Metrics = []autoscalingv2.MetricSpec{{Type: autoscalingv2.ResourceMetricSourceType, Resource: &autoscalingv2.ResourceMetricSource{Name: corev1.ResourceCPU}},
		{Type: autoscalingv2.ExternalMetricSourceType, External: &autoscalingv2.ExternalMetricSource{Metric: ours, Target: autoscalingv2.MetricTarget{Type: autoscalingv2.AverageValueMetricType, AverageValue: quantity("1")}}}}
	h.Status.CurrentMetrics = []autoscalingv2.MetricStatus{{Type: autoscalingv2.ResourceMetricSourceType, Resource: &autoscalingv2.ResourceMetricStatus{Name: corev1.ResourceCPU}}, {}}
	if value {
		h.Status.CurrentMetrics[1] = autoscalingv2.MetricStatus{Type: autoscalingv2.ExternalMetricSourceType,
			External: &autoscalingv2.ExternalMetricStatus{Metric: ours, Current: autoscalingv2.MetricValueStatus{AverageValue: quantity("1500m")}}}
	}
	return h
}

// kedaHPA is the HPA that KEDA has made, with a value for these metrics: it numbers its triggers from 0.
func kedaHPA(name string, metrics ...string) *autoscalingv2.HorizontalPodAutoscaler {
	h := hpaObj(name, "shop", "Deployment", "apps/v1", "web")
	h.Spec.MaxReplicas = 100 // where the ScaledObject names none
	for _, m := range metrics {
		h.Status.CurrentMetrics = append(h.Status.CurrentMetrics, autoscalingv2.MetricStatus{Type: autoscalingv2.ExternalMetricSourceType, External: &autoscalingv2.ExternalMetricStatus{
			Metric:  autoscalingv2.MetricIdentifier{Name: m, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"scaledobject.keda.sh/name": "so"}}},
			Current: autoscalingv2.MetricValueStatus{AverageValue: quantity("1500m")}}})
	}
	return h
}

// fresh is the second line of the guide's query.
const fresh = ` and predictive_autoscaler_last_decision_timestamp_seconds > time() - 300)`

// kedaInTheShop: a ScaledObject with the CPU as trigger 0 and the number of the autoscaler as trigger 1, and the HPA of this name ("": there is none) with a value for these metrics.
func kedaInTheShop(s *checkShop, name string, metrics ...string) {
	so := scaledObj("so", "shop", "web", nil)
	so.Object["spec"].(map[string]interface{})["minReplicaCount"] = int64(2)
	so.Object["spec"].(map[string]interface{})["triggers"] = []interface{}{map[string]interface{}{"type": "cpu"}, map[string]interface{}{"type": "prometheus", "name": "forecast",
		"metadata": map[string]interface{}{"threshold": "1", "ignoreNullValues": "false", "query": `max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"}` + fresh}}}
	if s.discovery, s.more = nil, append(s.more, so); name != "" {
		s.more = append(s.more, kedaHPA(name, metrics...))
	}
}

// kedaAsks is kedaInTheShop with another query, target or kind of the metric.
func kedaAsks(query, threshold, metricType string) func(*checkShop) {
	return func(s *checkShop) {
		kedaInTheShop(s, "keda-hpa-so", "s0-cpu", "s1-prometheus")
		t := s.more[0].(*unstructured.Unstructured).Object["spec"].(map[string]interface{})["triggers"].([]interface{})[1].(map[string]interface{})
		if t["metadata"] = map[string]interface{}{"query": query, "threshold": threshold, "ignoreNullValues": "false"}; metricType != "" {
			t["metricType"] = metricType
		}
	}
}

// inScaledObject is kedaInTheShop with a change of the object, and of its trigger with the number.
func inScaledObject(change func(so, trigger map[string]interface{})) func(*checkShop) {
	return func(s *checkShop) {
		kedaInTheShop(s, "keda-hpa-so", "s0-cpu", "s1-prometheus")
		so := s.more[0].(*unstructured.Unstructured).Object
		change(so, so["spec"].(map[string]interface{})["triggers"].([]interface{})[1].(map[string]interface{}))
	}
}

// What is in order in another way than in the shop, and the words for it.
func TestTheCheckFindsNothingWrong(t *testing.T) {
	const kept = `{"f:metadata":{"f:annotations":{"f:kubectl.kubernetes.io/last-applied-configuration":{}}},"f:spec":{"f:replicas":{}}}`
	pod := func(edit func(*corev1.PodSpec)) func(*checkShop) {
		return func(s *checkShop) { edit(s.pod()) }
	}
	manifest := func(entries ...metav1.ManagedFieldsEntry) func(*checkShop) {
		return func(s *checkShop) {
			s.web.ManagedFields = entries
			s.web.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"spec":{"template":{}}}`}
		}
	}
	split := wrote("kubectl-client-side-apply", "Update", "", `{"f:spec":{"f:replicas":{}}}`) // so an API server notes a kubectl scale to the same count
	split.Time = nil
	steps := func(n string) func(*checkShop) { return func(s *checkShop) { s.steps = n } }
	for title, cases := range map[string]map[string]struct {
		edit func(*checkShop)
		says string
	}{
		"Decisions": {
			"a decision just within the time": {func(s *checkShop) { s.decided(180 * time.Second) }, "The operator last decided at 22:47:07 UTC."},
			"one pod each": {func(s *checkShop) { s.pa.Status.CalculatedReplicas, *s.web.Spec.Replicas = 1, 1 },
				", and 1 pod is calculated. 1 is asked for now."},
			"a watched namespace": {func(s *checkShop) { s.env["WATCH_NAMESPACES"] = " kitchen ,shop," }, "The operator last decided at"},
			"the field for the CPU is there, and switched off": {func(s *checkShop) {
				s.pa.Spec.Metrics.CPU = &autoscalerv1alpha1.CPUMetric{TargetPercent: 70}
			}, "The operator last decided at"},
		},
		"Other scalers": {
			"an HPA that has this autoscaler's number": {func(s *checkShop) { s.more = append(s.more, fedHPA("web-hpa", "web-pa", true)) },
				"HorizontalPodAutoscaler/web-hpa has this autoscaler's number among the metrics. That is how to keep it and have the forecast: leave the mode at Recommend."},
			"KEDA that has it, with an HPA of its own": {func(s *checkShop) {
				kedaInTheShop(s, "keda-hpa-so", "s0-cpu", "s1-prometheus")
			}, "HorizontalPodAutoscaler/keda-hpa-so and ScaledObject/so have this autoscaler's number among the metrics."},
			"KEDA that has it, with a kind of metric and a target that are written in another way": {kedaAsks(` max ( predictive_autoscaler_calculated_replicas { autoscaler = "web-pa", pod!="", namespace = "shop" }
				and predictive_autoscaler_last_decision_timestamp_seconds{pod!=""} > time() - 120 ) `, "1.0", "AverageValue"),
				"HorizontalPodAutoscaler/keda-hpa-so and ScaledObject/so have this autoscaler's number among the metrics."},
			"KEDA with a name of the user's own for its HPA, and other quotes": {func(s *checkShop) {
				so := scaledObj("so", "shop", "web", nil)
				spec := so.Object["spec"].(map[string]interface{})
				spec["advanced"], spec["minReplicaCount"] = map[string]interface{}{"horizontalPodAutoscalerConfig": map[string]interface{}{"name": "web-by-keda"}}, int64(1)
				spec["triggers"] = []interface{}{map[string]interface{}{"type": "prometheus", "metadata": map[string]interface{}{"threshold": "1", "ignoreNullValues": "false", "query": `max(predictive_autoscaler_calculated_replicas{autoscaler='web-pa',namespace='shop'}` + fresh}}}
				s.discovery, s.more = nil, append(s.more, so, kedaHPA("web-by-keda", "s0-prometheus"))
			}, "HorizontalPodAutoscaler/web-by-keda and ScaledObject/so have this autoscaler's number among the metrics."},
			"an HPA that has another target": {func(s *checkShop) { s.more = append(s.more, hpaObj("h", "shop", "StatefulSet", "apps/v1", "web")) },
				"no HorizontalPodAutoscaler"},
			"a VPA that changes the memory alone, and it goes by the CPU": {func(s *checkShop) {
				onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
				vpa := vpaObj("v", "shop", "web", "")
				vpa.Object["spec"].(map[string]interface{})["resourcePolicy"] = map[string]interface{}{"containerPolicies": []interface{}{
					map[string]interface{}{"containerName": "*", "controlledResources": []interface{}{"memory"}}, map[string]interface{}{"containerName": "log", "mode": "Off"}}}
				s.discovery, s.more = nil, append(s.more, vpa)
			}, "and no VerticalPodAutoscaler changes its pods."},
			"a paused ScaledObject and an autoscaler that only recommends": {func(s *checkShop) {
				paused := scaledObj("so", "shop", "web", map[string]string{"autoscaling.keda.sh/paused": "true"})
				s.discovery, s.more = nil, append(s.more, paused, paObj("other", "shop", "web", "Recommend"))
			}, "no unpaused ScaledObject and no other Active autoscaler"},
		},
		"spec.replicas": {
			"a client-side apply without the count": {manifest(wrote("kubectl-client-side-apply", "Update", "", kept)),
				"the manifest of the last client-side apply gives no number for `replicas`."},
			"... in a cluster that was older than version 1.22 once, and noted a status without the word": {manifest(wrote("kubectl-client-side-apply", "Update", "", kept),
				wrote("kube-controller-manager", "Update", "", `{"f:status":{}}`)), "the manifest of the last client-side apply gives no number for `replicas`."},
			"... and somebody has scaled to the same number": {manifest(split, wrote("kubectl-client-side-apply", "Update", "", strings.Replace(kept, `"f:replicas":{}`, "", 1))),
				"the last client-side apply gives no number for `replicas`."},
		},
		"Pods that come": {
			"a startup probe in one of two": {func(s *checkShop) {
				s.another("proxy")
				s.pod().Containers[1].ReadinessProbe, s.pod().Containers[1].StartupProbe = nil, &corev1.Probe{}
			}, "container web has a readiness probe. Container proxy has a startup probe: a new pod is not Ready before that has succeeded."},
			"a probe in both": {func(s *checkShop) { s.another("proxy") }, "containers web and proxy have a readiness probe."},
			"only a startup probe": {pod(func(p *corev1.PodSpec) {
				p.Containers[0].ReadinessProbe, p.Containers[0].StartupProbe = nil, &corev1.Probe{}
			}),
				"container web has a startup probe: a new pod is not Ready before that has succeeded."},
		},
		"Pods that go": {
			"a pause of three seconds, and three more for the end": {pod(func(p *corev1.PodSpec) {
				p.Containers[0].Lifecycle, p.TerminationGracePeriodSeconds = waiting(3), ptrTo(int64(6))
			}), "container web is told to wait 3 seconds before its end (lifecycle.preStop), of the 6"},
			"a longer end": {pod(func(p *corev1.PodSpec) {
				p.Containers[0].Lifecycle, p.TerminationGracePeriodSeconds = waiting(45), ptrTo(int64(90))
			}),
				"container web is told to wait 45 seconds before its end (lifecycle.preStop), of the 90"},
		},
		"Requests": {
			"an init container that ends before the others begin": {func(s *checkShop) {
				s.pod().InitContainers = []corev1.Container{{Name: "migrate", Image: "web"}}
			}, "container web asks for CPU and memory."},
			"a limit in place of a request": {pod(func(p *corev1.PodSpec) {
				p.Containers[0].Resources.Limits, p.Containers[0].Resources.Requests = p.Containers[0].Resources.Requests, nil
			}), "container web asks for CPU and memory."},
			"a pod that asks as a whole": {pod(func(p *corev1.PodSpec) {
				p.Resources, p.Containers[0].Resources = ptrTo(p.Containers[0].Resources), corev1.ResourceRequirements{}
			}), "the pod as a whole asks for CPU and memory."},
			"one asks for the CPU, the pod for the memory": {pod(func(p *corev1.PodSpec) {
				p.Resources, p.Containers[0].Resources = ptrTo(asking("", "1Gi")), asking("1", "")
			}), "CPU and memory are asked for, by the pod as a whole or by its containers."},
		},
		"One pod": {
			"four fifths of it": {func(s *checkShop) { s.onePod = "32" }, "the query gave up to 32 for each ready pod"},
			"more than it": {func(s *checkShop) { s.onePod = "51.27" },
				"the query gave up to 51.3 for each ready pod (the highest moments, 2 % of the time, are left out), and capacityPerReplica is 40. Whether the pods answered"},
			"with the deprecated name": {func(s *checkShop) {
				s.pa.Spec.Metrics.Requests.CapacityPerReplica, s.pa.Spec.Metrics.Requests.TargetRPS = nil, 40
			}, "and capacityPerReplica is 40."},
			// Four pods are there whatever comes: none of them ever gets nearly 40, now or in mode Active.
			"minReplicas are enough for the week": {func(s *checkShop) { s.onePod, s.rate, s.peak, s.pa.Spec.MinReplicas = "15", "50", "60", 4 },
				"up to 15 for each ready pod (the highest moments, 2 % of the time, are left out), and capacityPerReplica is 40. With minReplicas 4 a pod gets 15 on average at the highest rate of these days, when all of them are ready. Whether the pods answered in time is not seen here."},
			"seen on the one day that is known": {func(s *checkShop) { s.onePod, s.looks = "36", "206" }, "up to 36"},
			"by the CPU alone": {func(s *checkShop) {
				s.pa.Spec.Metrics, s.rate, s.peak, s.onePod, s.looks = byCPUAlone(70), "0.3", "0.6", "", ""
			},
				"nothing has to be measured. What one pod can take is 70 % of the CPU that it asks for (spec.metrics.cpu.targetPercent)."},
			"... and the store shows all its pods":                {func(s *checkShop) { onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s); s.settled = "4" }, "asks for (spec.metrics.cpu.targetPercent)."},
			"... and the limit is twice that":                     {onCPU("140m", autoscalerv1alpha1.ModeActive, nil), "asks for (spec.metrics.cpu.targetPercent)."},
			"... or low, and the pods that run have a higher one": {func(s *checkShop) { onCPU("100m", autoscalerv1alpha1.ModeActive, nil)(s); s.running(4, "100m", "1") }, "asks for (spec.metrics.cpu.targetPercent)."},
			"... or low, and an HPA has the number":               {onCPU("100m", autoscalerv1alpha1.ModeRecommend, fedHPA("web-hpa", "web-pa", true)), "asks for (spec.metrics.cpu.targetPercent)."},
			"the CPU that it used": {func(s *checkShop) {
				s.pa.Spec.Metrics.Requests.Source.Query = `sum(rate(container_cpu_usage_seconds_total{container!=""}[2m]))`
				s.pa.Spec.Metrics.Requests.CapacityPerReplica, s.rate, s.peak, s.onePod = quantity("175m"), "0.6", "1.2", "0.162"
			}, "in the last 7 days the query gave up to 0.16 for each ready pod (the highest moments, 2 % of the time, are left out), and capacityPerReplica is 0.175. Whether the pods answered in time"},
		},
		"Bounds": {
			"more requests now, and pods enough for them": {func(s *checkShop) { s.rate = "300" }, "is 300.0. That needs 8 pods, and"},
			"exactly maxReplicas":                         {func(s *checkShop) { s.pa.Spec.MaxReplicas = 6 }, "That needs 6 pods, and maxReplicas is 6."}, // the headroom adds no pod
			"a store of two days":                         {steps("412"), "is 239.5. That needs 6 pods, and maxReplicas is 12. The query gives a rate for roughly 2 days of them."},
			"a store of 47 hours":                         {steps("403"), "The query gives a rate for roughly 47 hours of them."},
			"a store of one day":                          {steps("206"), "The query gives a rate for roughly 24 hours of them."},
			"a store that was away for a day":             {steps("1235"), "The query gives a rate for roughly 6 days of them."},
			"a store that was away for some hours":        {steps("1414"), "The query gives a rate for roughly 6.8 days of them."},
			"vector() where it answers nothing by itself": {func(s *checkShop) {
				s.pa.Spec.Metrics.Requests.Source.Query += " + vector(0)"
			}, "the highest rate of the last 7 days, "},
			"a recording rule, with its labels": {func(s *checkShop) {
				s.labels, s.pa.Spec.Metrics.Requests.Source.Query = `{"service":"web","job":"rules"}`, `service:requests:rate2m{service="web"}`
			}, "is 239.5"},
			"a label of the whole application that is called instance, too": {func(s *checkShop) {
				s.labels = `{"app_kubernetes_io_instance":"shop-web"}`
				s.pa.Spec.Metrics.Requests.Source.Query = `sum by (app_kubernetes_io_instance) (rate(requests_total{service="web"}[2m]))`
			}, "is 239.5"},
			"an hour without samples, and a store that lays all its requests on the first minute after it": {func(s *checkShop) {
				all := s.store
				s.rate = "40"
				s.store = func(w http.ResponseWriter, r *http.Request) {
					if s.peak = "482"; r.URL.Query().Get("max_lookback") == "5m" {
						s.peak = "40"
					}
					all(w, r)
				}
			}, "is 40.0. That needs 1 pod, and"},
			"a store that refuses to look back to the year 2000": {func(s *checkShop) {
				all := s.store
				s.store = func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Has("time") {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					all(w, r)
				}
			}, "the highest rate of the last 7 days, one look a minute, is 239.5"},
			"a small rate": {func(s *checkShop) { s.peak, s.rate = "0.0213", "0" }, "is 0.021. That needs 1 pod, and"},
			"by the CPU alone, and the application in one pod crashes beside a proxy that asks for more": {func(s *checkShop) {
				onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
				s.running(3, "50m", "1")
				crashes := startupPod(podSpec{name: "web-3", hash: "h1", createdAgo: time.Hour, readyAfter: time.Second, lostReadyAgo: time.Minute})
				crashes.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking("290m", "64Mi")}}
				s.peak = "0.5"
				crashes.Status.ContainerStatuses[0].State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}
				s.more = append(s.more, crashes)
				for _, o := range s.more[1:] {
					p := o.(*corev1.Pod)
					p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "proxy", Resources: asking("300m", "")})
				}
			}, "The highest rate of the last 7 days is 0.5 CPU cores. That needs 3 pods, and"}, // 0.245 for each, and with the one that crashes 0.287, enough for two
			"by the CPU alone, and the pods that run ask for more than the template": {func(s *checkShop) { onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s); s.running(4, "200m", "1") },
				"the pods use 0.3 CPU cores now, as the autoscaler counts them. The highest rate of the last 7 days is 0.6 CPU cores. That needs 5 pods, and"},
		},
		"Permission": {
			"a target on the allowlist": {func(s *checkShop) { s.env[WriteAllowlistEnv] = "shop/web=uid-web" },
				"the operator may set the count of this Deployment, and operator.writeAllowlist has it as it is now."},
			"none, and an HPA has this autoscaler's number": {func(s *checkShop) {
				s.may = func(authorizationv1.ResourceAttributes) (is authorizationv1.SubjectAccessReviewStatus, err error) {
					return is, nil
				}
				s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
			}, "the operator needs none: in mode Recommend it writes nothing. What sets the count: see Other scalers."},
		},
	} {
		for name, c := range cases {
			t.Run(title+", "+name, func(t *testing.T) {
				s := newCheckShop(t)
				c.edit(s)
				out, code := s.run(t)
				words, texts := itemsOf(t, out, code)
				for item, word := range words {
					if word != checkOK {
						t.Errorf("%s %s: %s", word, item, texts[item])
					}
				}
				if !strings.Contains(texts[title], c.says) {
					t.Errorf("%s\nwithout %q", texts[title], c.says)
				}
			})
		}
	}
}

// By the CPU of the pods the check asks the store for less: the operator's query has the highest value of five minutes already, and one look costs what eleven of a usual query do.
func TestWhatTheCheckAsksAboutTheCPU(t *testing.T) {
	s := newCheckShop(t)
	onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
	s.run(t)
	query, err := cpuQuery("shop", "web", "")
	if err != nil {
		t.Fatal(err)
	}
	const pods = `{namespace="shop",pod=~"web-[4-9b-df]{6,10}-.{5}",`
	var asked []string
	for _, q := range s.asked {
		if q := q.Get("query"); strings.Contains(q, "[7d:") {
			asked = append(asked, q)
		}
	}
	if want := []string{"max_over_time((" + query + ")[7d:5m])", "count_over_time((count(last_over_time(container_cpu_usage_seconds_total" + pods + `container!=""}[2m])) and ` +
		"count(kube_pod_status_ready" + pods + `condition="true"} == 1))[7d:7m])`}; !slices.Equal(asked, want) {
		t.Errorf("asked about the week:\n%s\nand not\n%s", strings.Join(asked, "\n"), strings.Join(want, "\n"))
	}
}

// While a blue-green release waits for its promotion, the pods of the preview use CPU, too. The check asks for that of the version that has the traffic, as a decision does. After the promotion
// that one has no number for two minutes, and a decision goes by the version before as well: the check then asks for all.
func TestTheCheckAsksForTheCPUOfTheVersionThatServes(t *testing.T) {
	for name, c := range map[string]struct {
		active, current, only string
		own                   bool // somebody's own query, which says what counts
	}{
		"it waits": {"h1", "h2", "h1", false}, "it is promoted": {"h2", "h2", "", false}, "there is no release": {"h1", "h1", "", false}, "it waits, and the query is somebody's own": {"h1", "h2", "", true},
	} {
		s := newCheckShop(t)
		if !c.own {
			onCPU("1", autoscalerv1alpha1.ModeRecommend, nil)(s)
		}
		s.settled = "9"
		ro := with(with(rolloutObj(blueGreenStrategy, "h1", c.current, 4, 4), c.active, "status", "blueGreen", "activeSelector"), "web-ro", "metadata", "name")
		s.more = append(s.more, ro)
		for i, hash := range []string{"h1", "h2"} {
			pod := rolloutPod(podSpec{name: "web-ro-" + hash, hash: hash, createdAgo: time.Hour, readyAfter: time.Second})
			pod.Spec.Containers = []corev1.Container{{Name: "web", Resources: asking([]string{"100m", "300m"}[i], "64Mi")}}
			s.more = append(s.more, rolloutSet(hash, 4), pod)
		}
		s.pa.Spec.TargetDeployment, s.pa.Status.TargetUID = autoscalerv1alpha1.TargetDeployment{}, "ro-uid"
		s.pa.Spec.ScaleTargetRef = &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "argoproj.io/v1alpha1", Kind: "Rollout", Name: "web-ro"}
		out, code := s.run(t)
		_, texts := itemsOf(t, out, code)
		now, err := cpuQuery("shop", "web-ro", c.only)
		pods, err2 := cpuSeriesOf("shop", "web-ro", c.active)
		week, err3 := cpuQuery("shop", "web-ro", "") // the recorded demand has the preview's CPU in it
		if err != nil || err2 != nil || err3 != nil {
			t.Fatal(err, err2, err3)
		}
		var asked []string
		for _, q := range s.asked {
			if !q.Has("time") { // the year 2000, for which it is the query for all versions
				asked = append(asked, q.Get("query"))
			}
		}
		if own := `sum(rate(requests_total{service="web-ro"}[2m]))`; c.own {
			if !slices.Contains(asked, own) || slices.Contains(asked, now) {
				t.Errorf("%s: the store was asked\n%s", name, strings.Join(asked, "\n"))
			}
			continue
		}
		for _, want := range []string{now, "count(" + pods.settled + ")", "max_over_time((" + week + ")[7d:5m])"} {
			if !slices.Contains(asked, want) {
				t.Errorf("%s: the store was not asked\n%s\nbut\n%s", name, want, strings.Join(asked, "\n"))
			}
		}
		// After a promotion it is the CPU of both versions, and the operator goes by one of them.
		if want := map[bool]string{true: "as the autoscaler counts them. The highest", false: "those of every version that is still there. The highest"}[c.only != ""]; !strings.Contains(texts["Bounds"], " CPU cores now, "+want) {
			t.Errorf("%s: Bounds: %s\nwithout %q", name, texts["Bounds"], want)
		}
		if want := "The store shows 9 pods of this name and namespace"; !strings.Contains(texts["One pod"], want) {
			t.Errorf("%s: One pod: %s\nwithout %q", name, texts["One pod"], want)
		}
	}
}

// By the CPU of the pods, and nobody knows what a pod asks for: Bounds says why, One pod points to it, and neither of them is ok.
func TestTheCheckWhenNobodyKnowsWhatAPodAsksFor(t *testing.T) {
	// Two of four pods are of the version before. They have the container `old` beside web, and the others have `present` (nil: none more).
	beforeAndNow := func(old corev1.Container, present *corev1.Container) func(*checkShop) {
		return func(s *checkShop) {
			s.running(4, "250m", "1")
			former := s.web.Spec.Template.DeepCopy()
			former.Annotations = map[string]string{"release": "of before"}
			s.more = append(s.more, startupReplicaSet("h0", "0", *former, s.web.UID))
			n := 0
			for _, o := range s.more {
				if p, is := o.(*corev1.Pod); is {
					if n++; n <= 2 {
						p.OwnerReferences = startupPod(podSpec{name: "x", hash: "h0"}).OwnerReferences
						p.Spec.Containers = append(p.Spec.Containers, old)
					} else if present != nil {
						p.Spec.Containers = append(p.Spec.Containers, *present)
					}
				}
			}
		}
	}
	for name, c := range map[string]struct {
		edit   func(*checkShop)
		bounds string
		looks  []string // the other items that are not ok
	}{
		"it asks for nothing": {func(s *checkShop) { s.pod().Containers[0].Resources = asking("", "64Mi") },
			"spec.metrics.cpu.targetPercent is a part of the CPU that a pod asks for, and that is not known: container web asks for none (resources.requests.cpu).\n" +
				"Write resources.requests.cpu into the pod template, or for a container that something else puts into the pods, there: docs/cpu.md", []string{"Requests"}},
		"the release with it has not replaced all pods yet": {func(s *checkShop) {
			s.running(4, "250m", "1")
			s.more[3].(*corev1.Pod).Spec.Containers[0].Resources = asking("", "64Mi")
		},
			"and that is not known: in the pods that run, container web asks for none (resources.requests.cpu).\nThe pods of the present template have it, or no longer have that container. Wait until no pod from before is " +
				"left, and run the check again: docs/cpu.md", nil},
		"... for a native sidecar": {func(s *checkShop) {
			sidecar := func(cpu string) []corev1.Container {
				return []corev1.Container{{Name: "logs", RestartPolicy: ptrTo(corev1.ContainerRestartPolicyAlways), ReadinessProbe: &corev1.Probe{}, Resources: asking(cpu, "64Mi")}}
			}
			s.pod().InitContainers = sidecar("50m")
			s.running(4, "250m", "1")
			s.more[3].(*corev1.Pod).Spec.InitContainers = sidecar("")
		}, "in the pods that run, container logs asks for none (resources.requests.cpu).\nThe pods of the present template have it, or no longer have that container. Wait until no pod from before is left", nil},
		"... whose release has just begun": {func(s *checkShop) { // none of the new pods is there yet
			sidecar := func(cpu string) []corev1.Container {
				return []corev1.Container{{Name: "logs", RestartPolicy: ptrTo(corev1.ContainerRestartPolicyAlways), ReadinessProbe: &corev1.Probe{}, Resources: asking(cpu, "64Mi")}}
			}
			s.pod().InitContainers = sidecar("50m")
			s.running(4, "250m", "1")
			for _, o := range s.more {
				if p, is := o.(*corev1.Pod); is {
					p.Spec.InitContainers = sidecar("")
				}
			}
		}, "in the pods that run, container logs asks for none (resources.requests.cpu).\nThe pods of the present template have it, or no longer have that container. Wait until no pod from before is left", nil},
		"a release takes the container out": {beforeAndNow(corev1.Container{Name: "agent"}, nil), "in the pods that run, container agent asks for none (resources.requests.cpu).\nThe pods of the present template have it, or no " +
			"longer have that container. Wait until no pod from before is left", nil},
		"the proxy of a mesh asks for CPU by now": {beforeAndNow(corev1.Container{Name: "proxy"}, &corev1.Container{Name: "proxy", Resources: asking("100m", "")}), "in the pods that run, container proxy asks for none " +
			"(resources.requests.cpu).\nThe pods of the present template have it, or no longer have that container. Wait until no pod from before is left", nil},
		"... and none of the new pods serves yet": {func(s *checkShop) { // the first one starts, or they all wait for the promotion of a blue-green Rollout
			beforeAndNow(corev1.Container{Name: "proxy"}, &corev1.Container{Name: "proxy"})(s)
			s.web.Status.UpdatedReplicas = s.web.Status.Replicas - 1
		}, "in the pods that run, container proxy asks for none (resources.requests.cpu).\nDoes the release that is under way put that right? Then wait until its pods have taken the place of the others, and run the check again. If it " +
			"does not: write resources.requests.cpu into the pod template, or for a container that something else puts into the pods, there: docs/cpu.md", []string{"Pods that come"}},
		"it does not in the new pods either": {beforeAndNow(corev1.Container{Name: "proxy"}, &corev1.Container{Name: "proxy"}), "in the pods that run, container proxy asks for none (resources.requests.cpu).\nWrite " +
			"resources.requests.cpu into the pod template, or for a container that something else puts into the pods, there: docs/cpu.md", nil},
		"something else puts a container into the pods": {func(s *checkShop) {
			s.running(4, "250m", "1")
			for _, o := range s.more {
				if p, is := o.(*corev1.Pod); is {
					p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "proxy"})
				}
			}
		}, "and that is not known: in the pods that run, container proxy asks for none (resources.requests.cpu).\nWrite resources.requests.cpu into the pod template, or for a container that something else puts into the pods, " +
			"there: docs/cpu.md", nil},
		"the pods cannot be read": {func(s *checkShop) {
			s.fails = func(_ context.Context, what string) error {
				if strings.Contains(what, "ReplicaSetList") {
					return errors.New("token=abc")
				}
				return nil
			}
		}, "and that is not known: the answer of the API server cannot be read.\nRun the check again. If it says the same then, look at the target (see Other scalers): docs/cpu.md", nil},
		"the name is too long": {func(s *checkShop) {
			s.pa.Spec.TargetDeployment.Name, s.web.Name = strings.Repeat("w", 60), strings.Repeat("w", 60)
		}, "the autoscaler's query is not valid, so the store cannot be asked.\nThe name of the target is too long for the operator's own query. Give the autoscaler one of its own, with another pattern for the names of the pods: docs/cpu.md", nil},
	} {
		t.Run(name, func(t *testing.T) {
			s := newCheckShop(t)
			onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
			c.edit(s)
			out, code := s.run(t)
			words, texts := itemsOf(t, out, code)
			if words["Bounds"] != checkUnknown || !strings.Contains(texts["Bounds"], c.bounds) {
				t.Errorf("Bounds: %s %s\nwithout %q", words["Bounds"], texts["Bounds"], c.bounds)
			}
			if want := "what one pod can take is not known: see Bounds.\nSee Bounds first: docs/cpu.md"; words["One pod"] != checkUnknown || !strings.Contains(texts["One pod"], want) {
				t.Errorf("One pod: %s %s\nwithout %q", words["One pod"], texts["One pod"], want)
			}
			for item, word := range words {
				if ok := word == checkOK; item != "Bounds" && item != "One pod" && ok == slices.Contains(c.looks, item) {
					t.Errorf("%s: %s %s", item, word, texts[item])
				}
			}
			if strings.Contains(out, "token") {
				t.Errorf("the output:\n%s", out)
			}
		})
	}
}

// Nothing is ok that was not read, and no item is left out for it.
func TestWhatTheCheckCannotRead(t *testing.T) {
	const (
		scaled = `{"f:spec":{"f:replicas":{}}}`
		keeps  = `{"f:metadata":{"f:annotations":{"f:kubectl.kubernetes.io/last-applied-configuration":{}}},"f:spec":{"f:template":{}}}`
	)
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "x", Resource: "things"}, "", errors.New("no role"))
	reads := func(of string) func(*checkShop) {
		return func(s *checkShop) {
			s.fails = func(_ context.Context, what string) error {
				if what == of {
					return forbidden
				}
				return nil
			}
		}
	}
	answers := func(status int, body string) func(*checkShop) {
		return func(s *checkShop) {
			s.store = func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, body)
			}
		}
	}
	const (
		away      = "the metrics store gives no rate for the autoscaler's query: "
		lookThere = "\nLook at the query, whether the store runs, at prometheus.url and at networkPolicy.prometheus: docs/user-guide.md, \"Troubleshooting\""
		afterADay = "\nRun the check again after a whole day with its peak: docs/predictive-scaling.md, \"Switch to Active\""
	)
	onlyTheWeek := func(edit func(*checkShop)) func(*checkShop) { // the store answers all other questions
		return func(s *checkShop) {
			all := s.store
			edit(s)
			week := s.store
			s.store = func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Query().Get("query"), "[7d:") {
					week(w, r)
					return
				}
				all(w, r)
			}
		}
	}

	query := func(q string) func(*checkShop) {
		return func(s *checkShop) { s.pa.Spec.Metrics.Requests.Source.Query = q }
	}
	ofTheTarget := []string{"Other scalers", "spec.replicas", "Pods that come", "Pods that go", "Requests", "Permission"}
	for unknown, cases := range map[string]map[string]struct {
		edit func(*checkShop)
		says []string
		look bool // the item Decisions says what is wrong. All others are ok
	}{
		"the target": {
			"it may not be read": {reads("*v1.Deployment"), []string{"the target could not be read: HTTP 403 Forbidden from the API server or from something in front of it " +
				"(its text is not shown here).\n", "Troubleshooting"}, false},
			"it is gone": {func(s *checkShop) {
				s.web = nil
				s.condition("Ready", false, "DeploymentNotFound", "gone")
			}, []string{"there is no target to look at: the API server has no Deployment shop/web.\n", "Correct the name in the autoscaler"}, true},
			"it is in another namespace": {func(s *checkShop) { s.pa.Spec.TargetDeployment.Namespace = "kitchen" },
				[]string{"the target is not read, because the autoscaler names another namespace for it than its own (targetDeployment.namespace).\n"}, false},
			"its kind is not served": {func(s *checkShop) {
				s.pa.Spec.TargetDeployment, s.pa.Spec.ScaleTargetRef = autoscalerv1alpha1.TargetDeployment{}, &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "argoproj.io/v1alpha1", Kind: "Rollout", Name: "web"}
				s.fails = func(_ context.Context, what string) error {
					return map[bool]error{true: &meta.NoKindMatchError{GroupKind: rolloutGVK.GroupKind()}}[what == "*unstructured.Unstructured"]
				}
			}, []string{"there is no target to look at: the cluster does not serve Rollouts (argoproj.io/v1alpha1), so Argo Rollouts is not installed: the API server does not serve this kind.\n"}, false},
			"its name is an address": {func(s *checkShop) { s.pa.Spec.TargetDeployment.Name = "https://hook.example/team's/path?ref=x" },
				[]string{"there is no target to look at: Kubernetes allows no such name as the autoscaler has for it.\nCorrect the name in the autoscaler"}, false},
			"something else says 404": {func(s *checkShop) {
				s.fails = func(_ context.Context, what string) error {
					notThere := &apierrors.StatusError{ErrStatus: metav1.Status{Code: http.StatusNotFound, Reason: metav1.StatusReasonNotFound,
						Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{Type: metav1.CauseTypeUnexpectedServerResponse, Message: "no such site"}}}}}
					return map[bool]error{true: notThere}[what == "*v1.Deployment"]
				}
			}, []string{"the target could not be read: HTTP 404 Not Found from the API server or from something in front of it (its text is not shown here).\nRun the check again."}, false},
		},
		"Decisions": {
			"when the last one was": {func(s *checkShop) { s.pa.Status.CentralForecast = nil },
				[]string{"but nothing shows when that was: the status has the time only with behavior.centralForecast, and the operator's metrics in this pod " +
					"could not be read.\n", "Run the check in the one that leads"}, false},
			"when the last one was, of an operator that has made none": {func(s *checkShop) {
				s.pa.Status.CentralForecast = nil
				s.metrics = func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "# HELP x\nx 1\n") }
			}, []string{"and the operator in this pod has noted no decision for this autoscaler.\n", "Has it more than one pod? Run the check in the one that leads"}, false},
			"when the last one was, in a pod of the operator that does not lead": {leads("operator-7f-abc", time.Second),
				[]string{"but this pod of the operator does not know when that was: operator-7f-abc leads, and only that one decides.\n" +
					"Ask that one: kubectl --kubeconfig <file> --context <context> -n operators exec operator-7f-abc -- /manager check shop/web-pa: docs/coexistence.md\n"}, false},
			"when the last one was, in the pod that leads": {leads(checkPod, time.Second),
				[]string{"and the operator in this pod has noted no decision for this autoscaler.\nHas the operator just started? Run the check again in 3 minutes. If it says the same then, "},
				false},
			"when the last one was, and who leads after that one has gone": {leads("operator-7f-abc", 2*time.Minute),
				[]string{"has noted no decision for this autoscaler.\n", "Run the check in the one that leads"}, false},
			"when the last one was, and the Lease has no pod's name": {leads("https://hook.example/a?key=x", time.Second),
				[]string{"has noted no decision for this autoscaler.\n", "Run the check in the one that leads"}, false},
			"when the last one was, and who leads": {func(s *checkShop) {
				leads("operator-7f-abc", time.Second)(s)
				reads("*v1.Lease")(s)
			}, []string{"has noted no decision for this autoscaler.\n", "Run the check in the one that leads"}, false},
		},
		"Other scalers": {
			"the HPAs": {reads("HorizontalPodAutoscalerList"), []string{"list HorizontalPodAutoscalers: HTTP 403 Forbidden from the API server or from something in front of it (its text is not shown here).\n",
				"\nRun the check again. While the operator cannot read this either, it writes nothing in mode Active: docs/coexistence.md"}, false},
			"which APIs there are": {func(s *checkShop) { s.discovery = &stubDiscovery{groupsErr: errors.New("aggregation is down")} },
				[]string{"API discovery: the answer of the API server cannot be read.\n"}, false},
		},
		"spec.replicas": {
			"who has set it": {func(s *checkShop) {
				s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("x", "Update", "", `{"f:spec":"?"}`)}
			},
				[]string{"who set it is not known: metadata.managedFields cannot be read.\n"}, false},
			"the manifest of the last apply": {func(s *checkShop) {
				s.web.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"spec": secret`}
			}, []string{"last-applied-configuration cannot be read.\n"}, false},
			// Whoever scales takes the field over from the manifest that has it. The object still shows who else has written to it, and of the others than kubectl's own client-side
			// apply nobody has left a manifest behind.
			"a chart, after somebody has scaled": {func(s *checkShop) {
				s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("helm", "Update", "", `{"f:spec":{"f:selector":{},"f:strategy":{},"f:template":{}}}`),
					wrote("kubectl-rollout", "Update", "", `{"f:spec":{"f:template":{"f:metadata":{}}}}`), wrote("kubectl", "Update", "scale", scaled)}
			}, []string{`"helm" (Update, its last change 2026-12-27 09:12 UTC) has written to this Deployment. Whether a chart or manifest behind that has ` + "`replicas` does not " +
				"show here.\nLook there: with `replicas` in it, its next run sets the count back to that number, unless the tool ignores the field: docs/coexistence.md"}, false},
			"a manifest that a pipeline applies, after the operator has scaled": {func(s *checkShop) {
				s.web.ManagedFields = append(s.web.ManagedFields, wrote("manager", "Update", "scale", scaled))
			}, []string{`"kustomize-controller" (Apply, its last change 2026-12-27 09:12 UTC) has written to this Deployment. Whether`}, false},
			"a chart that has taken over what kubectl once applied, without the count": {func(s *checkShop) {
				s.web.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"spec":{"template":{}}}`}
				s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("kubectl-client-side-apply", "Update", "", keeps), wrote("helm", "Update", "", `{"f:spec":{"f:template":{}}}`),
					wrote("kubectl", "Update", "scale", scaled)}
			}, []string{`"helm" (Update, its last change 2026-12-27 09:12 UTC) has written to this Deployment. Whether a chart`}, false},
			"... that shows only by the name of its release": {func(s *checkShop) {
				s.web.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"spec":{"template":{}}}`, "meta.helm.sh/release-name": "web"}
				s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("kubectl-client-side-apply", "Update", "", keeps)}
			}, []string{"a Helm release has written to this Deployment. Whether a chart"}, false},
			"a tool whose number was the present one when it wrote": {func(s *checkShop) { // the API server notes only what a request changes
				s.web.ManagedFields = append(s.web.ManagedFields, wrote("terraform", "Update", "", `{"f:spec":{"f:template":{}}}`))
			}, []string{`"terraform" (Update, its last change 2026-12-27 09:12 UTC) has written to this Deployment. Whether a chart`}, false},
			"who had it before somebody scaled": {func(s *checkShop) {
				s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("kube-controller-manager", "Update", "scale", scaled)}
			}, []string{"whether a manifest has `replicas` cannot be seen any more, because this Deployment has been scaled since.\nLook whether a pipeline " +
				"applies one: "}, false},
			"no record of it": {func(s *checkShop) { s.web.ManagedFields = nil },
				[]string{"the cluster has no record of who set it (metadata.managedFields is empty).\n"}, false},
		},
		"Pods that come": {
			"a controller that has not looked yet": {func(s *checkShop) { // what the status says is of the version before
				s.web.Generation, s.web.Status = 9, appsv1.DeploymentStatus{ObservedGeneration: 8, Replicas: 4, UpdatedReplicas: 3, ReadyReplicas: 3,
					Conditions: []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue, Message: "exceeded quota"}}}
			}, []string{"the status of this Deployment is of an earlier generation: its controller has not taken note of the last change yet. So how many pods are Ready, and of which version, is not " +
				"known. Container web has a readiness probe.\nRun the check again. If it says the same then, look whether its controller runs: "}, false},
		},
		"Pods that go": {
			"whether a hook waits": {func(s *checkShop) { // this one ends the server at once
				s.pod().Containers[0].Lifecycle.PreStop = &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"/usr/sbin/nginx", "-s", "quit"}}}
			}, []string{"container web has a lifecycle.preStop, but whether it waits is not known here: only a plain sleep is understood.\nLook yourself: it has to wait some seconds before the application " +
				"is told to end: ", `docs/user-guide.md, "Pods that come and go"`}, false},
			"whether a request waits": {func(s *checkShop) {
				s.another("proxy")
				s.pod().Containers[0].Lifecycle.PreStop = &corev1.LifecycleHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/shutdown"}}
			}, []string{"container web has a lifecycle.preStop, but whether it waits is not known here: only a plain sleep is understood. Container proxy is told to wait 10 seconds"}, false},
		},
		"One pod": {
			"no look with both numbers": {func(s *checkShop) { s.onePod, s.looks = "", "" },
				[]string{"for less than a whole day of the last 7 the store has both a rate and how many pods were ready, one at least (kube_deployment_status_replicas_ready of kube-state-metrics, or the operator's own metrics; two different numbers, as from two clusters, are none). ",
					"\nRun the check again after a whole day with its peak, or compare it yourself: docs/predictive-scaling.md, \"What one pod can serve\""}, false},
			"less than a day of them": {func(s *checkShop) { s.onePod, s.looks = "17", "205" }, []string{"for less than a whole day of the last 7 the store has both a rate and how many pods were ready"}, false},
			// Saturday and a part of Sunday say nothing about the days of work: no number to begin with.
			"a day and two hours of them": {func(s *checkShop) { s.onePod, s.looks = "6", "223" },
				[]string{"up to 6 for each ready pod (the highest moments, 2 % of the time, are left out), and capacityPerReplica is 40. But the store has both a rate and the number of ready pods for only roughly 26 hours of these days, so the usual peak can be missing.",
					"\nRun the check again when a whole week is recorded, or measure it: docs/configuration.md, \"Measuring capacityPerReplica\""}, false},
			"six days of them": {func(s *checkShop) { s.onePod, s.looks = "17", "1337" }, []string{"for only roughly 6.4 days of these days"}, false},
			"a store that refuses only this": {func(s *checkShop) {
				all, refuse := s.store, answers(422, `{"status":"error","error":"query processing would load too many samples"}`)
				refuse(s)
				refused := s.store
				s.store = func(w http.ResponseWriter, r *http.Request) {
					if strings.HasPrefix(r.URL.Query().Get("query"), "quantile_over_time(") {
						refused(w, r)
						return
					}
					all(w, r)
				}
			}, []string{"the store gave no number for the requests that one ready pod got: HTTP 422 (its text is not shown here).\nRun the check again."}, false},
			"a store that gives no number":    {func(s *checkShop) { s.looks = "NaN" }, []string{"the store gave no number for the requests that one ready pod got: "}, false},
			"... nor for the second question": {func(s *checkShop) { s.onePod = "NaN" }, []string{"the store gave no number for the requests that one ready pod got: "}, false},
		},
		"Bounds": {
			"by the CPU alone, and all pods are new": {func(s *checkShop) { onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s); s.peak = "" },
				[]string{"the autoscaler has a number now, but had none at any look at the last 7 days, one every five minutes. That is so when all pods are new.\n" +
					`Run the check again in five minutes. If it says the same then: docs/cpu.md, "Check it once"`}, false},
			"a store that refuses so much": {onlyTheWeek(answers(422, `{"status":"error","error":"query processing would load too many samples"}`)),
				[]string{`the store gave no number for the last 7 days: HTTP 422 (its text is not shown here).`,
					"\nRun the check again. If it says the same then: look up your highest rate yourself"}, false},
			"... about the CPU": {func(s *checkShop) {
				onCPU("1", autoscalerv1alpha1.ModeActive, nil)(s)
				onlyTheWeek(answers(422, `{"status":"error","error":"query processing would load too many samples"}`))(s)
			}, []string{"\nRun the check again. If it says the same then: look up the most CPU that your pods used together, and divide it by what one pod can take (CapacityConfigured says it): "}, false},
			"a page in place of an answer": {answers(200, "<html>\n<body>\x1b[2J sign in"),
				[]string{away + "failed to decode VM response: it was cut off or is not the JSON of a query answer (check prometheus.url). While", lookThere}, false},
			"a page with an error": {answers(502, "<html>\n<body>\x1b[2J bad gateway"),
				[]string{away + "HTTP 502 (its text is not shown here). While"}, false},
			"an answer without an end": {answers(200, `{"status":"`+strings.Repeat("x", checkAnswerBytes+1)+`"}`), []string{"it was cut off"}, false},
			"a partial answer": {answers(200, `{"status":"success","isPartial":true,"data":{"resultType":"vector","result":[{"value":[1,"1"]}]}}`),
				[]string{away + "partial response. While"}, false},
			"a store that is away": {func(s *checkShop) { s.store = func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) } },
				[]string{away + "the connection was cut or refused by a proxy, or the answer is not valid HTTP (check http or https, and the port, in prometheus.url). While that is so, " +
					"the operator keeps the count, within minReplicas and maxReplicas.\n", lookThere}, false},
			"a counter from a moment ago": {func(s *checkShop) { s.peak, s.steps = "", "" },
				[]string{"the autoscaler's query has an answer now, but it had none at any full minute of the last 7 days. That is so when the counter is new, and when a time in the query is too short " +
					"for the scrape interval: then the operator often finds no rate.\nIf the counter is new, run the check again after a whole day with its peak. If it is not, compare the " +
					"times in the query with the scrape interval: " + `docs/predictive-scaling.md, "The query"`}, false},
			"a counter from some minutes ago": {func(s *checkShop) { s.steps = "" },
				[]string{"the highest rate of the last 7 days, one look a minute, is 239.5. That needs 6 pods, and maxReplicas is 12. The query gives a rate for only " +
					"a few minutes of them, so the usual peak can be missing.\n", afterADay}, false},
			"a store of five hours": {func(s *checkShop) { s.steps = "43" },
				[]string{"The query gives a rate for roughly 5 hours of them, so the usual peak can be missing.\n", afterADay}, false},
			"a store of less than a day": {func(s *checkShop) { s.steps = "204" }, []string{"The query gives a rate for roughly 23 hours of them, so the usual peak can be missing.\n"}, false},
			"how much of the week the store has, with an answer for each look": {func(s *checkShop) { // and a store that refuses to look back to the year 2000
				s.pa.Spec.Metrics.Requests.Source.Query += " or Vector (0)"
				all := s.store
				s.store = func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Has("time") {
						w.WriteHeader(http.StatusUnprocessableEntity)
						return
					}
					all(w, r)
				}
			}, []string{"With such a query nobody can see for how much of them the store has anything, so the usual peak can be missing.\n", afterADay}, false},
			"how much of the week the store has": {func(s *checkShop) {
				all := s.store
				s.store = func(w http.ResponseWriter, r *http.Request) {
					if q := r.URL.Query().Get("query"); strings.HasPrefix(q, "count_over_time(") && !strings.Contains(q, " / on() ") {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					all(w, r)
				}
			}, []string{"The store did not say for how much of them the query gives a rate, so the usual peak can be missing.\nRun the check again."}, false},
			"a query that says nothing about the past": {query("sum(rate(requests_total[2m] @ end()))"),
				[]string{`the autoscaler's query uses "@", which is not known to give for a past time what it gave then`, "Evidence from the recorded demand"}, false},
			"a query that is invalid": {query(`sum({{ .Secret }})`), []string{"the autoscaler's query is not valid, so the store cannot be asked.\nCorrect the query (see Decisions): "}, false},
			"no capacity": {func(s *checkShop) {
				s.pa.Spec.Metrics.Requests.CapacityPerReplica = nil
				s.condition("CapacityConfigured", false, "CapacityMissing", "none")
			}, []string{"what one pod can serve is not known (see Decisions)", "Set capacityPerReplica"}, true},
			"a capacity that is none": {func(s *checkShop) {
				s.pa.Spec.Metrics.Requests.CapacityPerReplica = quantity("0")
				s.condition("CapacityConfigured", false, "CapacityInvalid", "none")
			}, []string{"what one pod can serve is not known (see Decisions)", "Set capacityPerReplica"}, true},
		},
		"Permission": {
			"whether there is one": {reads("SelfSubjectAccessReview"), []string{"HTTP 403 Forbidden from the API server or from something in front of it (its text is not shown here).\nRun the check again."}, false},
		},
	} {
		titles := map[bool][]string{true: ofTheTarget, false: {unknown}}[unknown == "the target"]
		for name, c := range cases {
			t.Run(unknown+", "+name, func(t *testing.T) {
				s := newCheckShop(t)
				c.edit(s)
				out, code := s.run(t)
				words, texts := itemsOf(t, out, code)
				for item, word := range words {
					want := map[bool]string{true: checkUnknown, false: checkOK}[slices.Contains(titles, item)]
					if c.look && item == "Decisions" {
						want = checkLook
					}
					if unknown != "One pod" && pointsToBounds(t, item, words, texts) {
						continue
					}
					if word != want {
						t.Errorf("%s %s: %s\nwant %s", word, item, texts[item], want)
					}
				}
				if len(titles) > 1 && !c.look && !strings.Contains(texts["Decisions"], ", and 5 pods are calculated. 4 were asked for then. The operator last decided at ") {
					t.Errorf("%s", texts["Decisions"]) // nobody has read how many are asked for now
				}
				for i, title := range titles { // the first says why, and the others point to it
					says := c.says
					if i > 0 {
						says = []string{"this needs the target too: see " + titles[0] + ".\n"}
					}
					for _, part := range says {
						if !strings.Contains(texts[title]+"\n", part) {
							t.Errorf("%s: %s\nwithout %q", title, texts[title], part)
						}
					}
				}
				if strings.Contains(out, "secret") || strings.Contains(out, "\x1b") || strings.Contains(out, `x "" is forbidden`) {
					t.Errorf("the output:\n%s", out)
				}
			})
		}
	}

	// The first line names the target as the autoscaler does.
	for namespace, target := range map[string]string{"kitchen": "kitchen/web", "": "web"} {
		s := newCheckShop(t)
		s.pa.Spec.TargetDeployment.Namespace = namespace
		if out := first(s.run(t)); !strings.HasPrefix(out, "shop/web-pa is for Deployment "+target+", mode Recommend, ") {
			t.Errorf("%q: %s", namespace, out)
		}
	}

	// What was found before a failure is a reason to look, and the failure is said beside it.
	s := newCheckShop(t)
	s.more = append(s.more, hpaObj("web-hpa", "shop", "Deployment", "apps/v1", "web"))
	s.env[WriteAllowlistEnv] = "shop/api=uid-api"
	s.fails = func(_ context.Context, what string) error {
		if what == "PredictiveAutoscalerList" || what == "SelfSubjectAccessReview" {
			return forbidden
		}
		return nil
	}
	words, texts := itemsOf(t, first(s.run(t)), 1)
	if words["Other scalers"] != checkLook || !strings.Contains(texts["Other scalers"], "HorizontalPodAutoscaler/web-hpa is for") ||
		!strings.Contains(texts["Other scalers"], "Not everything could be read: list PredictiveAutoscalers: ") {
		t.Errorf("%s %s", words["Other scalers"], texts["Other scalers"])
	}
	if words["Permission"] != checkLook || !strings.Contains(texts["Permission"],
		"is not in the operator's write allowlist. Whether the operator has the permission is not known: HTTP 403 Forbidden from the API server") {
		t.Errorf("%s %s", words["Permission"], texts["Permission"])
	}
}

func first(out string, _ int) string { return out }

// An HPA, or KEDA, that has this autoscaler's number sets the count, also while it shows no value for it: a right to write would not help the operator then. And the older engine's forecast takes
// part in the number without spec.behavior.centralForecast, a field that the API server refuses with it.
func TestWhoHasTheNumberOfThisAutoscaler(t *testing.T) {
	older := func(s *checkShop) {
		s.pa.Spec.Prediction.Engine, s.pa.Spec.Behavior.CentralForecast = autoscalerv1alpha1.EngineLegacyLSTM, nil
	}
	for name, c := range map[string]struct {
		edit func(*checkShop)
		word string // Other scalers
		says string
	}{
		"an HPA without a value":  {func(s *checkShop) { s.more = append(s.more, fedHPA("web-hpa", "web-pa", false)) }, checkLook, "shows no value for it"},
		"KEDA without a value":    {func(s *checkShop) { kedaInTheShop(s, "keda-hpa-so", "s0-cpu") }, checkLook, "shows no value for it"},
		"KEDA without an HPA yet": {func(s *checkShop) { kedaInTheShop(s, "") }, checkLook, "has made no HorizontalPodAutoscaler"},
		"KEDA with an HPA that nobody can read": {func(s *checkShop) {
			kedaInTheShop(s, "keda-hpa-so", "s0-cpu", "s1-prometheus")
			s.fails = func(_ context.Context, what string) error {
				if what == "*v2.HorizontalPodAutoscaler" {
					return errors.New("not in this test")
				}
				return nil
			}
		}, checkUnknown, "HorizontalPodAutoscaler/keda-hpa-so could not be read. Whether it has a value for this autoscaler's number is not seen here.\nRun the check again: docs/predictive-scaling.md"},
		"KEDA with a formula, which can say anything": {func(s *checkShop) {
			kedaInTheShop(s, "keda-hpa-so", "composite-metric")
			s.more[0].(*unstructured.Unstructured).Object["spec"].(map[string]interface{})["advanced"] = map[string]interface{}{"scalingModifiers": map[string]interface{}{"formula": "max(forecast, queue)", "target": "1"}}
		}, checkUnknown, "ScaledObject/so has this autoscaler's number among its triggers, and a formula (advanced.scalingModifiers) that says what KEDA makes of them. Whether the forecast adds pods there is not seen " +
			"here.\nLook whether the formula has the name of that trigger, times its own target: docs/predictive-scaling.md"},
		"... also when it takes no number for 0, for the other triggers stay": {inScaledObject(func(so, trigger map[string]interface{}) {
			so["spec"].(map[string]interface{})["advanced"] = map[string]interface{}{"scalingModifiers": map[string]interface{}{"formula": "max(forecast, queue)", "target": "1"}}
			delete(trigger["metadata"].(map[string]interface{}), "ignoreNullValues")
		}), checkUnknown, "a formula (advanced.scalingModifiers) that says what KEDA makes of them."},
		"KEDA with a formula that gives nothing": {func(s *checkShop) {
			kedaInTheShop(s, "keda-hpa-so")
			s.more[0].(*unstructured.Unstructured).Object["spec"].(map[string]interface{})["advanced"] = map[string]interface{}{"scalingModifiers": map[string]interface{}{"formula": "max(forecast, queue)", "target": "1"}}
		}, checkLook, "HorizontalPodAutoscaler/keda-hpa-so has the number of this autoscaler among its metrics, but shows no value for it, or 0."},
		"KEDA divides the count of pods by two": {kedaAsks(`max(predictive_autoscaler_calculated_replicas{autoscaler="web-pa",namespace="shop"}`+fresh, "2", ""), checkLook,
			"ScaledObject/so has this autoscaler's number among its triggers, but with another target than 1 for each pod. The number is a count of pods, so KEDA makes another one of it.\nWrite threshold: \"1\" for " +
				"that trigger, and no metricType: docs/predictive-scaling.md"},
		"KEDA does not divide it by the pods": {kedaAsks(`max(predictive_autoscaler_calculated_replicas{autoscaler="web-pa",namespace="shop"}`+fresh, "1", "Value"), checkLook, "but with another target than 1 for each pod."},
		"KEDA has a target that is no number": {kedaAsks(`max(predictive_autoscaler_calculated_replicas{autoscaler="web-pa",namespace="shop"}`+fresh, "one", ""), checkLook, "but with another target than 1 for each pod."},
		"KEDA has another target, and no value": {func(s *checkShop) {
			kedaAsks(`max(predictive_autoscaler_calculated_replicas{autoscaler="web-pa",namespace="shop"}`+fresh, "2", "")(s)
			s.more[1] = kedaHPA("keda-hpa-so")
		}, checkLook, "but with another target than 1 for each pod."}, // the first reason comes first
		"KEDA asks without the namespace": {kedaAsks(`max(predictive_autoscaler_calculated_replicas{autoscaler="web-pa"}`+fresh, "1", ""), checkUnknown,
			"ScaledObject/so has a trigger that asks for predictive_autoscaler_calculated_replicas in another way than the guide. Whether that is the number of this autoscaler is not seen here.\nCompare it with " +
				"the query there: docs/predictive-scaling.md"},
		"KEDA asks by a pattern":                    {kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler=~"web-pa"}`+fresh, "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA asks for all of them":                 {kedaAsks(`max(predictive_autoscaler_calculated_replicas`+fresh, "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA asks a store that renames the labels": {kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="operators",exported_namespace="shop",autoscaler="web-pa"}`+fresh, "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA asks for half of it":                  {kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"}`+fresh+" / 2", "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA asks for less than it":                {kedaAsks(`-1 + max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"}`+fresh, "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA asks for half of it, within":          {kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"} / 2`+fresh, "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA counts the series":                    {kedaAsks(`count(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"}`+fresh, "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA takes an old number, too":             {kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"})`, "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA takes one that is a day old":          {kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"}`+strings.Replace(fresh, "300", "86400", 1), "1", ""), checkUnknown, "in another way than the guide"},
		"KEDA takes one while another operator decides": {kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"}`+strings.Replace(fresh, " and ", " and on (namespace, autoscaler) ", 1), "1", ""),
			checkUnknown, "in another way than the guide"},
		"an HPA that divides the count by two": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Spec.Metrics[1].External.Target.AverageValue = quantity("2")
			s.more = append(s.more, h)
		}, checkLook, "HorizontalPodAutoscaler/web-hpa has this autoscaler's number among its metrics, but with another target than an averageValue of 1. The number is a count of pods, so the HPA makes another one of " +
			"it.\nWrite target: {type: AverageValue, averageValue: \"1\"} for this metric: docs/predictive-scaling.md"},
		"an HPA that does not divide it by the pods": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Spec.Metrics[1].External.Target = autoscalingv2.MetricTarget{Type: autoscalingv2.ValueMetricType, Value: quantity("1")}
			s.more = append(s.more, h)
		}, checkLook, "but with another target than an averageValue of 1."},
		"an HPA that shows 0": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Status.CurrentMetrics[1].External.Current.AverageValue = quantity("0")
			s.more = append(s.more, h)
		}, checkLook, "shows no value for it, or 0"},
		"KEDA that may go down to 0": {inScaledObject(func(so, _ map[string]interface{}) { so["spec"].(map[string]interface{})["minReplicaCount"] = int64(0) }), checkLook,
			"KEDA may take the pods of ScaledObject/so down to 0. For this autoscaler a target at 0 is paused, so its number brings no pod back, whatever comes in.\nGive it the minReplicas of the autoscaler as " +
				"minReplicaCount, and take idleReplicaCount out: docs/predictive-scaling.md"},
		"... which is its default":  {inScaledObject(func(so, _ map[string]interface{}) { delete(so["spec"].(map[string]interface{}), "minReplicaCount") }), checkLook, "KEDA may take the pods of ScaledObject/so down to 0."},
		"... when nothing comes in": {inScaledObject(func(so, _ map[string]interface{}) { so["spec"].(map[string]interface{})["idleReplicaCount"] = int64(0) }), checkLook, "KEDA may take the pods of ScaledObject/so down to 0."},
		"KEDA takes no number for 0": {inScaledObject(func(_, trigger map[string]interface{}) {
			trigger["metadata"].(map[string]interface{})["ignoreNullValues"] = "true"
		}), checkLook,
			"ScaledObject/so has this autoscaler's number among its triggers, but when there is none, KEDA takes that for 0, and the pods of the forecast go at once.\nWrite ignoreNullValues: \"false\" for that trigger: docs/predictive-scaling.md"},
		"... which is its default, too": {inScaledObject(func(_, trigger map[string]interface{}) {
			delete(trigger["metadata"].(map[string]interface{}), "ignoreNullValues")
		}), checkLook, "KEDA takes that for 0, and the pods of the forecast go at once."},
		"KEDA has no value, and shows its fallback": {inScaledObject(func(so, _ map[string]interface{}) {
			so["status"] = map[string]interface{}{"health": map[string]interface{}{"s0-cpu": map[string]interface{}{"status": "Happy"}, "s1-prometheus": map[string]interface{}{"numberOfFailures": int64(7), "status": "Failing"}}}
		}), checkLook, "KEDA has no value for this autoscaler's number (the status of ScaledObject/so says Failing). So the forecast adds no pods. With a fallback its HorizontalPodAutoscaler shows that in its place.\nLook why " +
			"(kubectl describe scaledobject so): docs/predictive-scaling.md"},
		"KEDA has none for another trigger": {inScaledObject(func(so, _ map[string]interface{}) {
			so["status"] = map[string]interface{}{"health": map[string]interface{}{"s0-kafka": map[string]interface{}{"status": "Failing"}, "s1-prometheus": map[string]interface{}{"numberOfFailures": int64(0), "status": "Happy"}}}
		}), checkOK, "That is how to keep it and have the forecast"},
		"KEDA asks in another way, and has its defaults, and its HPA stops earlier": {func(s *checkShop) { // whose number that is, nobody knows, so nothing is said of it
			kedaAsks(`max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler=~"web-pa"}`+fresh, "1", "")(s)
			spec := s.more[0].(*unstructured.Unstructured).Object["spec"].(map[string]interface{})
			delete(spec, "minReplicaCount")
			delete(spec["triggers"].([]interface{})[1].(map[string]interface{})["metadata"].(map[string]interface{}), "ignoreNullValues")
			s.more[1].(*autoscalingv2.HorizontalPodAutoscaler).Spec.MaxReplicas = 1
		}, checkUnknown, "in another way than the guide"},
		"KEDA whose store has no answer, which it takes for 0": {func(s *checkShop) {
			kedaInTheShop(s, "keda-hpa-so", "s0-cpu", "s1-prometheus")
			s.more[1].(*autoscalingv2.HorizontalPodAutoscaler).Status.CurrentMetrics[1].External.Current.AverageValue = quantity("0")
		}, checkLook, "shows no value for it, or 0"},
		"an HPA that says that it cannot scale": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Status.Conditions = []autoscalingv2.HorizontalPodAutoscalerCondition{{Type: autoscalingv2.AbleToScale, Status: "True"}, {Type: autoscalingv2.ScalingActive, Status: "False", Reason: "AmbiguousSelector"}}
			s.more = append(s.more, h)
		}, checkLook, "HorizontalPodAutoscaler/web-hpa has the number of this autoscaler among its metrics, but says that it cannot scale (ScalingActive=False).\nLook why (kubectl describe hpa web-hpa): docs/"},
		"an HPA that says that it can": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Status.Conditions = []autoscalingv2.HorizontalPodAutoscalerCondition{{Type: autoscalingv2.ScalingLimited, Status: "False"}, {Type: autoscalingv2.ScalingActive, Status: "True"}}
			s.more = append(s.more, h)
		}, checkOK, "That is how to keep it and have the forecast"},
		"an HPA that stops earlier": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Spec.MaxReplicas = 11
			s.more = append(s.more, h)
		}, checkLook, "HorizontalPodAutoscaler/web-hpa has the number of this autoscaler among its metrics, but runs 11 pods at most, and this autoscaler calculates up to 12.\nGive both the same maxReplicas " +
			"(maxReplicaCount for KEDA): docs/predictive-scaling.md"},
		"an HPA that may go down to 0": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Spec.MinReplicas = ptrTo(int32(0))
			s.more = append(s.more, h)
		}, checkLook, "HorizontalPodAutoscaler/web-hpa has the number of this autoscaler among its metrics, but may go down to 0. For this autoscaler a target at 0 is paused, so its number brings no pod back, whatever comes in.\n" +
			"Give it the minReplicas of the autoscaler: docs/predictive-scaling.md"},
		"... to 1": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Spec.MinReplicas = ptrTo(int32(1))
			s.more = append(s.more, h)
		}, checkOK, "That is how to keep it and have the forecast"},
		"KEDA that stops earlier": {func(s *checkShop) {
			kedaInTheShop(s, "keda-hpa-so", "s0-cpu", "s1-prometheus")
			s.more[1].(*autoscalingv2.HorizontalPodAutoscaler).Spec.MaxReplicas = 1
		}, checkLook, "but runs 1 pod at most, and this autoscaler calculates up to 12."},
		"KEDA that is told to add no pods": {func(s *checkShop) {
			kedaInTheShop(s, "keda-hpa-so", "s0-cpu", "s1-prometheus")
			s.more[1].(*autoscalingv2.HorizontalPodAutoscaler).Spec.Behavior = &autoscalingv2.HorizontalPodAutoscalerBehavior{ScaleUp: &autoscalingv2.HPAScalingRules{SelectPolicy: ptrTo(autoscalingv2.DisabledPolicySelect)}}
		}, checkLook, "HorizontalPodAutoscaler/keda-hpa-so has the number of this autoscaler among its metrics, but is not allowed to add pods.\nTake selectPolicy: Disabled out of its behavior.scaleUp, or the " +
			"annotation autoscaling.keda.sh/paused-scale-out off the ScaledObject: docs/predictive-scaling.md"},
		"an HPA with a policy of its own": {func(s *checkShop) {
			h := fedHPA("web-hpa", "web-pa", true)
			h.Spec.Behavior = &autoscalingv2.HorizontalPodAutoscalerBehavior{ScaleUp: &autoscalingv2.HPAScalingRules{SelectPolicy: ptrTo(autoscalingv2.MaxChangePolicySelect)},
				ScaleDown: &autoscalingv2.HPAScalingRules{SelectPolicy: ptrTo(autoscalingv2.DisabledPolicySelect)}}
			s.more = append(s.more, h)
		}, checkOK, "That is how to keep it and have the forecast"},
		"an HPA, and settings that no forecast can have": {func(s *checkShop) {
			s.pa.Spec.Prediction.HorizonMinutes = 90
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "So it is the number for the present load. It can have none: horizon 90 min must be at most 60 min, at most "},
		"an HPA, and a forecast that is switched off": {func(s *checkShop) {
			s.pa.Spec.Prediction.Enabled = ptrTo(false)
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "So it is the number for the present load.\nTake spec.prediction.enabled: false out: docs/"},
		"an HPA, and a forecast that may add no pod": {func(s *checkShop) {
			s.pa.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: ptrTo(int32(0))}
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "It can have none: spec.prediction.predictiveExtra allows no pod for it.\nChange that: docs/"},
		"... no hundredth of a pod": {func(s *checkShop) {
			s.pa.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxPercent: ptrTo(int32(0))}
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "It can have none: spec.prediction.predictiveExtra allows no pod for it.\nChange that: docs/"},
		"an HPA, and nobody knows how long a start takes": {func(s *checkShop) {
			s.pa.Status.Conditions = append(s.pa.Status.Conditions, metav1.Condition{Type: "PredictionReady", Status: "False", Reason: "LeadInsufficient", Message: "the lead is 100 % too long", ObservedGeneration: 3})
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "It can have none: the lead is 100 % too long.\nChange that: docs/"},
		"an HPA, and the service was late for one decision": {func(s *checkShop) {
			s.pa.Status.Prediction = &autoscalerv1alpha1.PredictionStatus{Lead: &autoscalerv1alpha1.PredictionLead{}}
			s.pa.Status.Conditions = append(s.pa.Status.Conditions, metav1.Condition{Type: "PredictionReady", Status: "False", Reason: "LeadInsufficient", Message: "too late to issue", ObservedGeneration: 3})
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkOK, "That is how to keep it and have the forecast"},
		"an HPA, and a pod does not become Ready": {func(s *checkShop) {
			s.pa.Status.Prediction = &autoscalerv1alpha1.PredictionStatus{Startup: &autoscalerv1alpha1.StartupStatus{DelaySeconds: ptrTo(int32(3790)), PendingSeconds: ptrTo(int32(3790))}}
			s.pa.Status.Conditions = append(s.pa.Status.Conditions, metav1.Condition{Type: "PredictionReady", Status: "False", Reason: "LeadInsufficient", Message: "the lead is too long", ObservedGeneration: 3})
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "It can have none while a pod does not become Ready, by now for 63 minutes.\nLook at that pod (see Pods that come): docs/"},
		"an HPA, and the pods take too long to start": {func(s *checkShop) { // the one that starts now has not stood longer than the others took
			s.pa.Status.Prediction = &autoscalerv1alpha1.PredictionStatus{Startup: &autoscalerv1alpha1.StartupStatus{DelaySeconds: ptrTo(int32(3790)), PendingSeconds: ptrTo(int32(600))}}
			s.pa.Status.Conditions = append(s.pa.Status.Conditions, metav1.Condition{Type: "PredictionReady", Status: "False", Reason: "LeadInsufficient", Message: "the lead is too long", ObservedGeneration: 3})
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "It can have none: the lead is too long.\nChange that: docs/"},
		"an HPA, and the service has enough autoscalers": {func(s *checkShop) {
			s.pa.Status.Conditions = append(s.pa.Status.Conditions, metav1.Condition{Type: "PredictionReady", Status: "False", Reason: "AutoscalerLimitReached", Message: "token=abc", ObservedGeneration: 3})
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "It can have none: the forecasting service serves as many autoscalers as it is set up for, and this one is not among them.\nRaise forecaster.statistical.maxAutoscalers (docs/helm.md, " +
			"\"How many autoscalers\"): docs/"},
		"... which was so before the last change of the autoscaler": {func(s *checkShop) {
			s.pa.Status.Conditions = append(s.pa.Status.Conditions, metav1.Condition{Type: "PredictionReady", Status: "False", Reason: "LeadInsufficient", Message: "the lead is too long", ObservedGeneration: 2})
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkOK, "That is how to keep it and have the forecast"},
		"an HPA, and the evidence is still collected": {func(s *checkShop) {
			s.pa.Status.Conditions = append(s.pa.Status.Conditions, metav1.Condition{Type: "PredictionReady", Status: "False", Reason: "EvidenceCollecting", Message: "one of three days", ObservedGeneration: 3})
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkOK, "That is how to keep it and have the forecast"},
		"an HPA, and a forecast that can have no evidence": {func(s *checkShop) {
			s.pa.Spec.Prediction.HistoryDays = ptrTo(int32(7))
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "but the autoscaler takes no forecast into it. So it is the number for the present load. It can have none: spec.prediction.historyDays is 7 and a replay needs at least 9: the week " +
			"that is judged, the day before it and the current one.\nChange that: docs/predictive-scaling.md"},
		"an HPA, and no forecast may act in any decision": {func(s *checkShop) {
			s.env[CentralForecastUseEnv] = ""
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "but the autoscaler takes no forecast into it. So it is the number for the present load.\nSet operator.useCentralForecast: true and upgrade the release: docs/"},
		"... which the older engine's does not need": {func(s *checkShop) {
			older(s)
			s.env[CentralForecastUseEnv] = ""
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkOK, "That is how to keep it and have the forecast"},
		"an HPA, and the older engine": {func(s *checkShop) { older(s); s.more = append(s.more, fedHPA("web-hpa", "web-pa", true)) }, checkOK,
			"That is how to keep it and have the forecast"},
		"... whose forecast is switched off": {func(s *checkShop) {
			older(s)
			s.pa.Spec.Prediction.Enabled = ptrTo(false)
			s.more = append(s.more, fedHPA("web-hpa", "web-pa", true))
		}, checkLook, "but the autoscaler takes no forecast into it. So it is the number for the present load.\nTake spec.prediction.enabled: false out: docs/"},
	} {
		s := newCheckShop(t)
		if c.edit(s); s.pa.Spec.ForecastEngine() == autoscalerv1alpha1.EngineStatistical {
			onCPU("139m", autoscalerv1alpha1.ModeRecommend, nil)(s) // a limit with which an autoscaler alone would be slow
		}
		s.may = func(authorizationv1.ResourceAttributes) (is authorizationv1.SubjectAccessReviewStatus, err error) {
			return is, nil
		}
		out, code := s.run(t)
		words, texts := itemsOf(t, out, code)
		if words["Other scalers"] != c.word || !strings.Contains(texts["Other scalers"], c.says) || strings.Contains(texts["Other scalers"], "centralForecast") {
			t.Errorf("%s: %s %s", name, words["Other scalers"], texts["Other scalers"])
		}
		// Where nobody knows whether it is this autoscaler's number, the operator may have to set the count after all.
		known := !strings.Contains(c.says, "in another way than the guide")
		if (words["Permission"] == checkOK) != known || strings.HasPrefix(texts["Permission"], "the operator needs none: ") != known {
			t.Errorf("%s: %s %s", name, words["Permission"], texts["Permission"])
		}
		if strings.Contains(texts["One pod"], "CPU limit") == known {
			t.Errorf("%s: %s", name, texts["One pod"])
		}
	}
}

// Whoever writes what the guide says, for KEDA or for an HPA, also with a label that it names for a store that holds more than one cluster, hears from the check that it is as it should be.
func TestTheCheckKnowsWhatTheGuideWritesForKEDAAndAnHPA(t *testing.T) {
	const page, ours = "predictive-scaling.md", `autoscaler="web-pa"}`
	for _, more := range []string{"", `cluster="prod"`, `pa_install_namespace="predictive-autoscaler"`} {
		text := guideBlock(t, page, "kind: ScaledObject")
		if more != "" {
			if text = strings.Replace(text, ours, `autoscaler="web-pa",`+more+"}", 1); !strings.Contains(text, more) || !strings.Contains(guide(t, page), "`"+more+"`") {
				t.Fatalf("%s is not in the guide, or cannot be put into its query:\n%s", more, text)
			}
		}
		so, h := &unstructured.Unstructured{}, &autoscalingv2.HorizontalPodAutoscaler{}
		if err := errors.Join(yaml.Unmarshal([]byte(text), &so.Object), yaml.Unmarshal([]byte(guideBlock(t, page, "kind: HorizontalPodAutoscaler")), h)); err != nil {
			t.Fatal(err)
		}
		h.Status = fedHPA("web", "web-pa", true).Status
		for who, others := range map[string][]client.Object{"KEDA": {so, kedaHPA("keda-hpa-web", "s0-cpu", "s1-prometheus")}, "an HPA": {h}} {
			s := newCheckShop(t)
			s.pa.Spec.Mode, s.discovery, s.more = autoscalerv1alpha1.ModeRecommend, nil, others
			out, code := s.run(t)
			if words, texts := itemsOf(t, out, code); words["Other scalers"] != checkOK || !strings.Contains(texts["Other scalers"], "That is how to keep it and have the forecast") {
				t.Errorf("%s, %q: %s %s", who, more, words["Other scalers"], texts["Other scalers"])
			}
		}
	}
}

// The number of another autoscaler of the same name, or of one whose Deployment is called so, is not this one's: such an HPA or ScaledObject is a rival like any other.
func TestTheNumberOfAnotherAutoscaler(t *testing.T) {
	for _, query := range []string{`max(predictive_autoscaler_calculated_replicas{namespace="other",autoscaler="web-pa"}` + fresh, `max(predictive_autoscaler_calculated_replicas{application="web-pa",autoscaler="other-pa"}` + fresh,
		`sum(web-pa)`, `max(predictive_autoscaler_current_rpm{namespace="shop",autoscaler="web-pa"})`} {
		s := newCheckShop(t)
		kedaAsks(query, "1", "")(s)
		s.pa.Spec.Mode = autoscalerv1alpha1.ModeRecommend
		out, code := s.run(t)
		words, texts := itemsOf(t, out, code)
		if words["Other scalers"] != checkLook || !strings.Contains(texts["Other scalers"], "are for this Deployment, too. In mode Active the operator writes nothing while that is so") {
			t.Errorf("%s: %s %s", query, words["Other scalers"], texts["Other scalers"])
		}
	}
}

// The time of the last decision of an autoscaler that has none in its status comes from the metrics that the operator really serves, and of a slow autoscaler
// more is allowed.
func TestTheLastDecisionInTheOperatorsMetrics(t *testing.T) {
	const ns, name = "shop", "web-pa"
	defer forgetStageMetrics(ns, name)
	defer forgetStageMetrics(ns, "web-pa-2")
	lastDecisionGauge.WithLabelValues(ns, "web-pa-2").Set(1) // no other one's time
	served := promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{})
	off, engine := false, autoscalerv1alpha1.EngineLegacyLSTM
	for _, c := range []struct {
		ago      time.Duration // since the decision
		interval int32
		grid     *int32
		word     string
	}{
		{30 * time.Second, 60, nil, checkOK},
		{180 * time.Second, 60, nil, checkOK},
		{181 * time.Second, 60, nil, checkLook},
		{26 * time.Hour, 60, nil, checkLook},
		{-10 * time.Minute, 60, nil, checkLook},
		{6 * time.Minute, 300, nil, checkOK}, // one is due every five minutes
		{8 * time.Minute, 300, nil, checkLook},
		{11 * time.Minute, 60, int32Ptr(600), checkOK}, // decided on a grid of ten minutes
		{13 * time.Minute, 60, int32Ptr(600), checkLook},
	} {
		for _, statistical := range []bool{false, true} {
			if c.grid != nil && !statistical {
				continue
			}
			s := newCheckShop(t)
			s.metrics, s.pa.Status.CentralForecast, s.pa.Spec.Behavior = served.ServeHTTP, nil, nil
			s.pa.Spec.Prediction.UpdateIntervalSeconds, s.pa.Spec.Prediction.SampleIntervalSeconds = c.interval, c.grid
			if !statistical {
				s.pa.Spec.Prediction.Enabled, s.pa.Spec.Prediction.Engine = &off, engine
			}
			decided := checkNow.Add(-c.ago)
			lastDecisionGauge.WithLabelValues(ns, name).Set(float64(decided.UnixMilli()) / 1000)
			out, code := s.run(t)
			words, texts := itemsOf(t, out, code)
			if words["Decisions"] != c.word || !strings.Contains(texts["Decisions"], decided.Format("15:04:05 UTC")) {
				t.Errorf("%s after a decision, one every %d s (%v): %s %s", c.ago, c.interval, c.grid, words["Decisions"], texts["Decisions"])
			}
		}
	}
}

// Whatever does not answer, and whether it heeds a deadline or not: the list ends in time and has all its items.
func TestTheCheckEndsWhateverHangs(t *testing.T) {
	if all := checkTimeout + 2*checkPatience; all > time.Minute {
		t.Errorf("it may take %s", all)
	}
	for _, v := range []*time.Duration{&checkTimeout, &checkAPITimeout, &checkMetricsTimeout, &checkStoreTimeout, &checkPatience, &coexistenceTimeout} {
		before := *v
		defer func() { *v = before }()
		*v = 250 * time.Millisecond
	}
	checkTimeout = 20 * time.Second
	stuck := make(chan struct{})
	defer close(stuck)
	// A shop for each run: what still hangs when a list has ended goes on reading its own. hangs is asked for what a read is of.
	shop := func(hang func(context.Context) error, hangs func(what string) bool) *checkShop {
		s := newCheckShop(t)
		s.fails = func(ctx context.Context, what string) error {
			if hangs(what) {
				return hang(ctx)
			}
			return nil
		}
		return s
	}
	silent := func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	inTime := func(what string, begun time.Time) {
		if took := time.Since(begun); took > 10*time.Second {
			t.Errorf("%s: %s", what, took)
		}
	}
	for name, hang := range map[string]func(context.Context) error{
		"until the deadline": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
		"for ever":           func(context.Context) error { <-stuck; return errors.New("over") },
	} {
		s := shop(hang, func(what string) bool { return what != "*v1alpha1.PredictiveAutoscaler" && what != "*v1.Deployment" })
		s.pa.Status.CentralForecast, s.store, s.metrics = nil, silent, silent
		begun := time.Now()
		out, code := s.run(t)
		inTime(name, begun)
		words, texts := itemsOf(t, out, code)
		for title, says := range map[string]string{"Decisions": "the operator's metrics in this pod could not be read", "Other scalers": "the API server did not answer (timeout).\n",
			"Bounds":     "the metrics store gives no rate for the autoscaler's query: no answer in time. While that is so",
			"Permission": "the API server did not answer (timeout).\nRun the check again."} {
			if words[title] != checkUnknown || !strings.Contains(texts[title], says) {
				t.Errorf("%s: %s %s: %s", name, words[title], title, texts[title])
			}
		}
		words, texts = itemsOf(t, first(shop(hang, func(what string) bool { return what == "*v1.Deployment" }).run(t)), 1)
		if words["Requests"] != checkUnknown ||
			!strings.Contains(texts["Other scalers"], "the target could not be read: the API server did not answer (timeout).\nRun the check again.") {
			t.Errorf("%s: %s %s", name, words["Requests"], texts["Other scalers"])
		}
		all := shop(hang, func(string) bool { return true })
		if code, err := all.checker(t).run(context.Background(), types.NamespacedName{Namespace: "shop", Name: "web-pa"}, io.Discard); code != 2 || err == nil ||
			!strings.Contains(err.Error(), "the autoscaler shop/web-pa could not be read: the API server did not answer (timeout). Type the command again") {
			t.Errorf("%s: %d, %v", name, code, err)
		}
	}
	// All of it has a limit too, whatever is asked in addition one day.
	checkTimeout, checkAPITimeout, checkStoreTimeout = time.Second, time.Minute, time.Minute
	s := shop(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, func(what string) bool { return what == "SelfSubjectAccessReview" })
	s.store = silent
	begun := time.Now()
	words, _ := itemsOf(t, first(s.run(t)), 1)
	inTime("all of it", begun)
	if words["Bounds"] != checkUnknown || words["Permission"] != checkUnknown {
		t.Errorf("%v", words)
	}
}

// The check that cannot be made: exit code 2, one line that says why and what to type, and no list.
func TestTheCheckThatCannotBeMade(t *testing.T) {
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(-1)) // Check sets these for its process, which here is that of all tests
	defer log.SetOutput(log.Writer())
	t.Setenv("KUBECONFIG", "/dev/null")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	for args, want := range map[string]string{
		"":                       "it takes the namespace and the name of one autoscaler. Type: /manager check <namespace>/<name>, for example ",
		"shop web-pa":            "it takes the namespace and the name of one autoscaler. Type: /manager check <namespace>/<name>",
		"web-pa":                 `"web-pa" is not the namespace and the name of an autoscaler. Type: `,
		"shop/":                  `"shop/" is not `,
		"/web-pa":                `"/web-pa" is not `,
		"shop/web/pa":            `"shop/web/pa" is not `,
		"shop/..":                `"shop/.." is not `,
		"Shop/web-pa":            `"Shop/web-pa" is not `,
		"https://a.b/c?key=k-51": `"https://a.b" is not `, // whatever was pasted there
		"--help":                 `"--help" is not `,
		"--leader-elect=false":   `"--leader-elect=false" is not `,
		"shop/web-pa":            "there is no access to a Kubernetes API here (invalid configuration: no configuration has been provided",
		"shop/web-pa --verbose ": "it takes the namespace and the name of one autoscaler. ",
	} {
		var out, problems strings.Builder
		code := Check(strings.Fields(args), envScheme(), "a-lease", &out, &problems)
		if got := problems.String(); code != 2 || out.Len() != 0 || strings.Count(got, "\n") != 1 || !strings.HasPrefix(got, "check: "+want) {
			t.Errorf("%q: exit code %d, %q, %q", args, code, out.String(), got)
		}
	}
	if limit := debug.SetMemoryLimit(-1); limit != checkMemory {
		t.Errorf("the memory limit is %d", limit)
	}
	// An API server that is not there, and one that has no such autoscaler.
	down := httptest.NewServer(nil)
	down.Close()
	key := types.NamespacedName{Namespace: "shop", Name: "web"}
	c, err := newChecker(&rest.Config{Host: down.URL}, envScheme(), "a-lease")
	if err != nil {
		t.Fatal(err)
	}
	if c.store.most != checkAnswerBytes || c.store.timeout != checkStoreTimeout || c.metrics != ownMetrics || c.now().Year() < 2026 {
		t.Errorf("%+v", c)
	}
	var out strings.Builder
	if code, err := c.run(context.Background(), key, &out); code != 2 || out.Len() != 0 || err == nil || !strings.Contains(err.Error(), ". Type the command again") ||
		!strings.HasPrefix(err.Error(), "the autoscaler shop/web could not be read: the API server cannot be reached: connection refused. ") {
		t.Errorf("%d, %q, %v", code, out.String(), err)
	}
	s := newCheckShop(t)
	// Another release may decide for it: this pod knows neither what that one does nor what it may do.
	t.Setenv("WATCH_NAMESPACES", "kitchen, office")
	if code, err := s.checker(t).run(context.Background(), types.NamespacedName{Namespace: "shop", Name: "web-pa"}, &out); code != 2 || out.Len() != 0 || err == nil || err.Error() != "the "+
		"operator in this pod does not look at the namespace shop, only at kitchen and office. If another release of the operator does, type the command in a pod of that one. Only if "+
		"none does, add the namespace to operator.watchNamespaces: two that look at one namespace would both scale its workloads: "+`docs/helm.md, "How many autoscalers"` {
		t.Errorf("%d, %q, %v", code, out.String(), err)
	}
	t.Setenv("WATCH_NAMESPACES", "a,b,c,d,e,f,g") // there can be hundreds
	if _, err := s.checker(t).run(context.Background(), key, &out); err == nil || !strings.Contains(err.Error(), "namespace shop, only at a, b, c, d and e and 2 more. If another") {
		t.Errorf("%v", err)
	}
	t.Setenv("WATCH_NAMESPACES", "kitchen, shop")
	if code, err := s.checker(t).run(context.Background(), key, &out); code != 2 || out.Len() != 0 || err == nil || err.Error() != "there is no autoscaler shop/web. "+
		"Type the name of an autoscaler, not of a Deployment. This shows those of the cluster: kubectl --kubeconfig <file> --context <context> get pa -A" {
		t.Errorf("%d, %q, %v", code, out.String(), err)
	}
}

// Checks share the memory of the operator's container, and thirty at a time ended it: there is one at a time, and the others end at once.
func TestOneCheckAtATime(t *testing.T) {
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(-1)) // Check sets these for its process
	defer log.SetOutput(log.Writer())
	t.Setenv("KUBECONFIG", "/dev/null")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	done, err := alone() // as another process does it
	if err != nil {
		t.Fatal(err)
	}
	for _, busy := range []bool{true, false} {
		var out, problems strings.Builder
		code := Check([]string{"shop/web-pa"}, envScheme(), "a-lease", &out, &problems)
		want := map[bool]string{
			true:  "check: another check is running here, and there is memory for one at a time. Type the command again when it has ended, in a minute at the latest\n",
			false: "check: there is no access to a Kubernetes API here ("}[busy]
		if code != 2 || out.Len() != 0 || !strings.HasPrefix(problems.String(), want) {
			t.Errorf("%v: exit code %d, %q, %q", busy, code, out.String(), problems.String())
		}
		done()
	}
	// Where nobody can see whether another one is running, there is none either.
	defer func(is func() (string, error)) { lockedFile = is }(lockedFile)
	lockedFile = func() (string, error) { return filepath.Join(t.TempDir(), "manager"), nil }
	var out, problems strings.Builder
	if code := Check([]string{"shop/web-pa"}, envScheme(), "a-lease", &out, &problems); code != 2 || out.Len() != 0 ||
		!strings.HasPrefix(problems.String(), "check: whether another check is running here cannot be seen (open ") || strings.Count(problems.String(), "\n") != 1 {
		t.Errorf("exit code %d, %q, %q", code, out.String(), problems.String())
	}
}

// An answer of the API server is read up to a limit: the operator beside this process needs its memory.
func TestTheCheckReadsNoEndlessList(t *testing.T) {
	served := map[string]string{"autoscaling/v2": "HorizontalPodAutoscaler", "autoscaling.devkuban.com/v1alpha1": "PredictiveAutoscaler", "keda.sh/v1alpha1": "ScaledObject"}
	for endless, want := range map[string]string{
		"horizontalpodautoscalers": "list HorizontalPodAutoscalers: the API server's answer is larger than what this command reads of one (8 MiB).",
		"scaledobjects":            "the API server's answer is larger than what this command reads of one (2 MiB).", // its objects take far more memory: the operator has no type for them
	} {
		var sent atomic.Int64
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			var groups []string
			for version, kind := range served {
				group, short, _ := strings.Cut(version, "/")
				about := fmt.Sprintf(`"name":%q,"versions":[{"groupVersion":%q,"version":%q}],"preferredVersion":{"groupVersion":%[2]q,"version":%[3]q}`, group, version, short)
				groups = append(groups, "{"+about+"}")
				switch r.URL.Path {
				case "/apis/" + group:
					fmt.Fprint(w, `{"kind":"APIGroup","apiVersion":"v1",`+about+`}`)
				case "/apis/" + version:
					fmt.Fprintf(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":%q,"resources":[{"name":%q,"namespaced":true,"kind":%q,"verbs":["list"]}]}`,
						version, strings.ToLower(kind)+"s", kind)
				case "/apis/" + version + "/namespaces/shop/" + strings.ToLower(kind) + "s":
					fmt.Fprintf(w, `{"kind":"%sList","apiVersion":%q,"items":[`, kind, version)
					for item := `{"metadata":{"name":"h","annotations":{"a":"` + strings.Repeat("x", 1<<16) + `"}}},`; strings.HasSuffix(r.URL.Path, endless) && sent.Load() < 64<<20; sent.Add(int64(len(item))) {
						if _, err := io.WriteString(w, item); err != nil {
							return
						}
					}
					fmt.Fprint(w, `]}`)
				}
			}
			switch r.URL.Path {
			case "/api":
				fmt.Fprint(w, `{"kind":"APIVersions","versions":["v1"]}`)
			case "/apis":
				fmt.Fprint(w, `{"kind":"APIGroupList","apiVersion":"v1","groups":[`+strings.Join(groups, ",")+`]}`)
			}
		}))
		defer api.Close()
		c, err := newChecker(&rest.Config{Host: api.URL}, envScheme(), "a-lease")
		if err != nil {
			t.Fatal(err)
		}
		got := c.otherScalers(context.Background(), newCheckShop(t).pa, &workload{Kind: "Deployment", Group: "apps", Name: "web", Namespace: "shop"})
		if got.word != checkUnknown || !strings.HasSuffix(got.says, want) || !strings.HasPrefix(got.do, "This is a limit of the check, not of the operator. Look yourself") {
			t.Errorf("%s: %s %s\n%s", endless, got.word, got.says, got.do)
		}
		if n := sent.Load(); n > 32<<20 {
			t.Errorf("%s: %d bytes were taken", endless, n)
		}
	}
}

// The store, or a proxy in front of it, may give back whatever it was sent. Nothing of that is printed.
func TestTheCheckShowsNoCredentials(t *testing.T) {
	const token, tenant = "tok-8f2c61", "tenant-77ab"
	for name, answer := range map[string]http.HandlerFunc{
		"in an error": func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, r.Header)
		},
		"in a refusal": func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, r.Header)
		},
		"in an address to go to": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://"+r.Header.Get("X-Scope-OrgID")+"/%zz?"+r.Header.Get("Authorization"), http.StatusFound)
		},
		"in place of the number": func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,%q]}]}}`, r.Header.Get("Authorization"))
		},
		"in place of the status": func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"status":%q}`, r.Header.Get("Authorization"))
		},
		"in the labels of a good answer": func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"instance":%q,"%s_pod":"x"},"value":[1,"1"]}]}}`,
				r.Header.Get("Authorization"), r.Header.Get("X-Scope-OrgID"))
		},
		"in a label of a good answer that is no expression": func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"%s(_pod":"x","[%s_pod":"y"},"value":[1,"1"]}]}}`,
				r.Header.Get("X-Scope-OrgID"), r.Header.Get("Authorization"))
		},
		"in the status line": func(w http.ResponseWriter, r *http.Request) {
			c, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			fmt.Fprintf(c, "HTTP/1.1 %s\r\n\r\n", r.Header.Get("Authorization"))
			_ = c.Close()
		},
	} {
		s := newCheckShop(t)
		t.Setenv("PROMETHEUS_AUTH_DIR", secretDir(t, map[string]string{"token": token}))
		t.Setenv("PROMETHEUS_HEADERS", `{"X-Scope-OrgID":"`+tenant+`"}`)
		sent := ""
		s.store = func(w http.ResponseWriter, r *http.Request) {
			sent = r.Header.Get("Authorization") + r.Header.Get("X-Scope-OrgID")
			answer(w, r)
		}
		out, code := s.run(t)
		words, texts := itemsOf(t, out, code)
		if want := map[bool]string{true: checkLook, false: checkUnknown}[strings.Contains(name, "good answer")]; sent != "Bearer "+token+tenant || words["Bounds"] != want {
			t.Errorf("%s: sent %q, %s %s", name, sent, words["Bounds"], texts["Bounds"])
		}
		if strings.Contains(out, token) || strings.Contains(out, tenant) || strings.Contains(out, "Bearer") {
			t.Errorf("%s:\n%s", name, out)
		}
	}
	// An expression made of what a store sends can be no expression, and then the process ends with that text on the screen: all of them are written down here.
	if raw, err := os.ReadFile("check.go"); err != nil || regexp.MustCompile("regexp\\.[A-Za-z]+\\((?:[^`]|`[^`]*`[^)])").Match(raw) {
		t.Errorf("an expression in check.go is put together while it runs (%v)", err)
	}
	// Without credentials for the store there are still secrets: a key in its path, the state of a login, the login of a proxy. Whoever answers can write them in many ways, so
	// nothing of the answer is shown.
	const key, state, login = "key-51c0", "st-7f3a91c2", "c2hvcDpwdy05"
	for name, c := range map[string]struct {
		answer http.HandlerFunc
		want   string
	}{
		"a path in a refusal": {func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprintf(w, "unsupported path requested: %q; no tenant %s\n", r.URL.Path, key)
		}, "HTTP 400 (its text is not shown here)"},
		"the form of a login": {func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprintf(w, `<input type="hidden" name="state" value=%q> {"login":"https:\/\/shop:pw-9@login.example\/authorize?state=%s"}`, state, state)
		}, "the metrics store refused access (HTTP 403 Forbidden)"},
		"the request, given back by a proxy": {func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusProxyAuthRequired)
			fmt.Fprintf(w, "refused; request headers: map[Proxy-Authorization:[Basic %s]]", login)
		}, "HTTP 407 (its text is not shown here)"},
		"an address to go to": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "http://user:pw-9@127.0.0.1:1/authorize?client_id=prometheus&state="+state)
			w.WriteHeader(http.StatusFound)
		}, "connection refused"},
		"a header that is none": {func(w http.ResponseWriter, _ *http.Request) {
			c, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nSet-Cookie session=%s\r\n\r\n", state)
			_ = c.Close()
		}, "the connection was cut or refused by a proxy, or the answer is not valid HTTP"},
	} {
		store := httptest.NewServer(c.answer)
		defer store.Close()
		at := store.URL + "/" + key + "/prometheus"
		s := newCheckShop(t)
		check := s.checker(t)
		t.Setenv("PROMETHEUS_URL", at)
		_, err := (&PredictiveAutoscalerReconciler{}).queryCurrentRPM(context.Background(), "sum(requests_total)") // what the operator writes into the status
		if err == nil {
			t.Fatal(name)
		}
		s.condition("TelemetryAvailable", false, "MetricsUnavailable", conditionMessage(err.Error()))
		check = s.checker(t)
		t.Setenv("PROMETHEUS_URL", at)
		var b strings.Builder
		code, err := check.run(context.Background(), types.NamespacedName{Namespace: "shop", Name: "web-pa"}, &b)
		_, texts := itemsOf(t, b.String(), code)
		for _, secret := range []string{key, state, login, "query=", "authorize", "pw-9"} {
			if strings.Contains(b.String(), secret) {
				t.Errorf("%s: %q in\n%s", name, secret, b.String())
			}
		}
		if err != nil || !strings.Contains(texts["Bounds"], "gives no rate for the autoscaler's query: "+c.want) || !strings.Contains(texts["Decisions"], "TelemetryAvailable is False (MetricsUnavailable). ") {
			t.Errorf("%s: %v\n%s\nwithout %q", name, err, b.String(), c.want)
		}
	}
}

// What answers in the place of the API server can give the request back, with the token of the operator's service account.
func TestNothingOfAnotherAnswerThanTheAPIServersIsShown(t *testing.T) {
	const token = "sa-token-3f9a"
	status, itsOwn := http.StatusBadGateway, "" // itsOwn: an answer of the API server itself
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if itsOwn != "" {
			const group = `"name":"autoscaling.devkuban.com","versions":[{"groupVersion":"autoscaling.devkuban.com/v1alpha1","version":"v1alpha1"}]`
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api":
				fmt.Fprint(w, `{"kind":"APIVersions","versions":["v1"]}`)
			case "/apis":
				fmt.Fprint(w, `{"kind":"APIGroupList","apiVersion":"v1","groups":[{`+group+`}]}`)
			case "/apis/autoscaling.devkuban.com":
				fmt.Fprint(w, `{"kind":"APIGroup","apiVersion":"v1",`+group+`}`)
			case "/apis/autoscaling.devkuban.com/v1alpha1":
				fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"autoscaling.devkuban.com/v1alpha1","resources":[{"name":"predictiveautoscalers",
					"namespaced":true,"kind":"PredictiveAutoscaler","verbs":["get"]}]}`)
			default:
				w.WriteHeader(http.StatusInternalServerError)
				fmt.Fprint(w, itsOwn)
			}
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(status)
		fmt.Fprintf(w, "GET %s: no upstream for map[Authorization:[Bearer %s]]", r.URL.Path, token)
	}))
	defer api.Close()
	const none = "HTTP 502 Bad Gateway from the API server or from something in front of it (its text is not shown here)"
	c, err := newChecker(&rest.Config{Host: api.URL}, envScheme(), "a-lease")
	if err != nil {
		t.Fatal(err)
	}
	_, unread := c.target(context.Background(), newCheckShop(t).pa)
	others := c.otherScalers(context.Background(), newCheckShop(t).pa, &workload{Kind: "Deployment", Group: "apps", Name: "web", Namespace: "shop"})
	for title, f := range map[string]finding{"the target": unread, "other scalers": others} {
		if f.word != checkUnknown || !strings.Contains(f.says, none) || strings.Contains(f.says+f.do, token) {
			t.Errorf("%s: %+v", title, f)
		}
	}
	status = http.StatusNotFound // which the operator takes for a target that is not there
	if _, f := c.target(context.Background(), newCheckShop(t).pa); f.word != checkUnknown || strings.Contains(f.says+f.do, token) || !strings.Contains(f.says, "HTTP 404 Not Found from the API server or from something in front of it") {
		t.Errorf("%+v", f)
	}
	status = http.StatusBadGateway
	// The whole command: nothing on the standard error but its one line, and in that no address.
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(-1)) // Check sets these for its process, which here is that of all tests
	defer log.SetOutput(log.Writer())
	config := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(config, []byte(`{"apiVersion":"v1","kind":"Config","current-context":"a","contexts":[{"name":"a","context":{"cluster":"a","user":"a"}}],"users":[{"name":"a"}],
		"clusters":[{"name":"a","cluster":{"server":"`+api.URL+`"}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", config)
	var out, problems strings.Builder
	for _, status = range []int{http.StatusNotFound, http.StatusBadGateway} { // a 404 that is not the API server's does not say that there is no such autoscaler
		problems.Reset()
		if code := Check([]string{"shop/web-pa"}, envScheme(), "a-lease", &out, &problems); code != 2 || out.Len() != 0 || log.Writer() != io.Discard || strings.Contains(problems.String(), token) ||
			!strings.HasPrefix(problems.String(), "check: the autoscaler shop/web-pa could not be read: "+strings.Replace(none, "502 Bad Gateway", strconv.Itoa(status)+" "+http.StatusText(status), 1)+". Type the command again") {
			t.Errorf("%d, %q, %q", code, out.String(), problems.String())
		}
	}
	itsOwn = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"InternalError","code":500,"message":"conversion webhook failed: Post \"https://hook.shop.svc:443/convert?key=k-51c0\": EOF"}`
	problems.Reset()
	if code := Check([]string{"shop/web-pa"}, envScheme(), "a-lease", &out, &problems); code != 2 ||
		!strings.HasPrefix(problems.String(), "check: the autoscaler shop/web-pa could not be read: HTTP 500 Internal Server Error from the API server or from something in front of it (its text is not shown here). Type the") {
		t.Errorf("%d, %q", code, problems.String())
	}
}

// Others write into what the check reads: a webhook into a refusal, a controller into a message, somebody into an annotation. Nobody can tell whether there is a secret in it,
// so the check shows of an answer the code, of a condition its type and its reason, of an object its name, and no words.
func TestNoWordsOfOthersAreShown(t *testing.T) {
	const theirs = "theirs-6e1d"
	refusal := &apierrors.StatusError{ErrStatus: metav1.Status{Status: metav1.StatusFailure, Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden, Message: theirs}}
	refused := func(of string) func(*checkShop) {
		return func(s *checkShop) {
			s.fails = func(_ context.Context, what string) error {
				if what == of {
					return refusal
				}
				return nil
			}
		}
	}
	for name, edit := range map[string]func(*checkShop){
		"the target is refused":             refused("*v1.Deployment"),
		"the HPAs are refused":              refused("HorizontalPodAutoscalerList"),
		"the autoscalers are refused":       refused("PredictiveAutoscalerList"),
		"the question about the permission": refused("SelfSubjectAccessReview"),
		"the lease of the operator": func(s *checkShop) {
			s.pa.Status.CentralForecast = nil
			refused("*v1.Lease")(s)
		},
		"why there is no permission": func(s *checkShop) {
			s.may = func(authorizationv1.ResourceAttributes) (authorizationv1.SubjectAccessReviewStatus, error) {
				return authorizationv1.SubjectAccessReviewStatus{Reason: theirs, EvaluationError: theirs}, nil
			}
		},
		"why a pod cannot be created": func(s *checkShop) {
			s.web.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue, Reason: theirs, Message: "exceeded quota " + theirs}}
		},
		"the messages in the status": func(s *checkShop) {
			for _, typ := range []string{"CapacityConfigured", "TelemetryAvailable"} {
				s.condition(typ, false, "Reason", theirs)
			}
			for _, typ := range []string{"ScaleOutBlocked", "ScalingLimited"} {
				s.condition(typ, true, "Reason", theirs)
			}
		},
		"why there is no decision": func(s *checkShop) { s.condition("Ready", false, "Reason", theirs) },
		"an annotation that is no JSON": func(s *checkShop) {
			s.web.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": theirs}
		},
		"a count that is none": func(s *checkShop) {
			s.web.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"spec":{"replicas":"` + theirs + `"}}`}
		},
		"notes of the fields, no object": func(s *checkShop) {
			s.web.ManagedFields = []metav1.ManagedFieldsEntry{wrote("x", "Update", "", `"`+theirs+`"`)}
		},
		"a query that is none":  func(s *checkShop) { s.pa.Spec.Metrics.Requests.Source.Query = "{{ " + theirs + " }}" },
		"an address for a name": func(s *checkShop) { s.pa.Spec.TargetDeployment.Name = "https://hook.example/a?key=" + theirs },
	} {
		s := newCheckShop(t)
		edit(s)
		out, code := s.run(t)
		if itemsOf(t, out, code); strings.Contains(out, theirs) || code != 1 {
			t.Errorf("%s: exit code %d\n%s", name, code, out)
		}
	}
	for _, err := range []error{refusal, asked{"list things", refusal}, errors.New(theirs), asked{"a form", errors.New(theirs)}} { // whatever comes to it
		if got := apiWords(err); strings.Contains(got, theirs) || strings.HasSuffix(got, ": ") {
			t.Errorf("%T: %s", err, got)
		}
	}
	ro := rolloutObj(canaryStrategy, "h1", "h1", 4, 4)
	if err := unstructured.SetNestedField(ro.Object, theirs, "status", "readyReplicas"); err != nil {
		t.Fatal(err)
	}
	if _, err := rolloutWorkload(ro); err == nil || apiWords(err) != "the Rollout has another form than this operator knows: the answer of the API server cannot be read" {
		t.Errorf("%v", err)
	}
}

// Any text can stand in a spec for the name of a target. It makes no other list than there is, and does nothing to a terminal: one that is no name is not shown.
func TestTheNameOfATargetIsOne(t *testing.T) {
	for _, name := range []string{"web, mode Active\n\nok    Decisions: all is well.\n\x1b[8m\u202e\a" + strings.Repeat("x", 1<<20), "https://hook.example/team's/path?ref=review-marker", "web/scale", "Web"} {
		s := newCheckShop(t)
		s.pa.Spec.TargetDeployment.Name = name
		out, code := s.run(t)
		words, texts := itemsOf(t, out, code)
		if first, _, _ := strings.Cut(out, "\n"); first != "shop/web-pa is for Deployment shop/(no name that Kubernetes allows), mode Recommend, 2026-12-28 22:50:07 UTC" ||
			words["Other scalers"] != checkUnknown || !strings.Contains(texts["Other scalers"], "Kubernetes allows no such name") || strings.Contains(out, "hook") || strings.Contains(out, "is well") {
			t.Errorf("%q", out[:min(len(out), 3000)])
		}
		s.pa.Spec.TargetDeployment.Name, s.pa.Spec.TargetDeployment.Namespace = "web", name
		if out = first(s.run(t)); !strings.HasPrefix(out, "shop/web-pa is for Deployment (no name that Kubernetes allows)/web, mode Recommend, ") || strings.Contains(out, "hook") {
			t.Errorf("%q", out[:min(len(out), 3000)])
		}
	}
	s := newCheckShop(t)
	s.pa.Spec.TargetDeployment.Name = ""
	if _, f := s.checker(t).target(context.Background(), s.pa); f.word != checkUnknown || !strings.HasPrefix(f.says, "there is no target to look at: the autoscaler names no target: write scaleTargetRef or ") {
		t.Errorf("%+v", f)
	}
	for text, want := range map[string]string{ // whoever answers for another program: the text of a line is one line
		"a\n\nok    b\x1b[8m\u202e\a c": "a ok b [8m c",
	} {
		if got := oneLine(text); got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
	if got := oneLine(strings.Repeat("x", 1<<20)); len(got) > 1600 {
		t.Errorf("%d bytes", len(got))
	}
}

// The path of prometheus.url often has the name of a team. The list shows the names of its containers all the same.
func TestTheCheckHidesNoNames(t *testing.T) {
	s := newCheckShop(t)
	s.pod().Containers[0].Name, s.pod().Containers[0].ReadinessProbe = "team-a1", nil
	c := s.checker(t)
	t.Setenv("PROMETHEUS_URL", prometheusURL()+"/api/metrics/v1/team-a1")
	var out strings.Builder
	if _, err := c.run(context.Background(), types.NamespacedName{Namespace: "shop", Name: "web-pa"}, &out); err != nil || !strings.Contains(out.String(), "container team-a1 has no readiness probe") {
		t.Errorf("%v\n%s", err, out.String())
	}
}

func TestWhatIsLeftOfAnAddress(t *testing.T) {
	for text, want := range map[string]string{
		`Post "https://hook.shop.svc:443/convert?key=k-51c0&timeout=30s": EOF`: `Post "https://hook.shop.svc:443": EOF`,
		"see HTTPS://user:pw@host.example/x/y, or ftp://h":                     "see HTTPS://host.example or ftp://h",
		`Get "http://login.example/a?scope=x,y&state=st-7": EOF`:               `Get "http://login.example": EOF`,
		"shop/https://hook.example/team's/path?ref=st-7, and more":             "shop/https://hook.example and more",
		"docs/helm.md, web/api, 5/6":                                           "docs/helm.md, web/api, 5/6",
	} {
		if got := shown(text); got != want {
			t.Errorf("%s: %s, want %s", text, got, want)
		}
	}
}

// How long a hook waits is said only where it is written.
func TestAPauseBeforeTheEnd(t *testing.T) {
	for command, want := range map[string]string{
		"sleep~15":                          "15",
		"/usr/bin/sleep~20s":                "20",
		"sh~-c~sleep 15":                    "15",
		"/bin/sh~-ec~sleep 15":              "15",
		"/usr/bin/bash~-c~  /bin/sleep 5\n": "5",
		"sh~-c~sleep 2m":                    "120",
		"dash~-euxc~sleep 7":                "7",
		"/bin/sh~-nc~sleep 10":              "", // -n: the shell reads the script and runs nothing
		"/bin/sh~-cn~sleep 10":              "",
		"sh~-ic~sleep 10":                   "",
		"sh~-C~sleep 10":                    "",
		"sh~--rpc~sleep 10":                 "",
		"ssh~-c~sleep 10":                   "",
		"/opt/sh~-c~sleep 10":               "",
		"/opt/sleep~10":                     "",
		"sleep~0.5":                         "", // not every image's sleep takes it
		"sleep~-5":                          "",
		"sh~-c~A=/bin/sleep 10":             "", // this runs a command called 10
		"sh~-c~sleep\n10":                   "",
		"sh~-c~sleep 10\r\n":                "", // for a shell the carriage return is a part of the 10
		"sh~-c~sleep\f10":                   "",
		"sh~-c~sleep 10; }":                 "", // the shell refuses the whole line
		"sh~-c~sleep 15; nginx -s quit":     "", // and so nothing but the sleep alone is taken for one
		"sh~-c~sleep 15 || true":            "",
		"sh~-c~sleep 15 & nginx -s quit":    "", // it does not wait
		"sh~-c~sleep 15 3":                  "",
		"sh~-c~sleep $PAUSE":                "",
		"sh~-c~nginx -s quit; sleep 15":     "", // how long the first part takes is not known
		"sh~-c~asleep 15":                   "",
		"/sleep.sh~15":                      "",
		"sleep":                             "",
		"":                                  "",
		"sh~-c~sleep~10":                    "", // the script is "sleep", without a time: it fails at once
		"sh~-c~sleep 15~name":               "",
		"sleep~15~3":                        "",
		"sleep~15; nginx -s quit":           "",
		"sh~sleep 15":                       "",
		"env~sleep~15":                      "",
	} {
		got, known := pause(&corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: strings.Split(command, "~")}})
		if known != (want != "") || known && strconv.FormatInt(got, 10) != want {
			t.Errorf("%q: %v, %v, want %q", command, got, known, want)
		}
	}
	if s, known := pause(&corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: 7}}); s != 7 || !known {
		t.Error(s, known)
	}
	if _, known := pause(&corev1.LifecycleHandler{HTTPGet: &corev1.HTTPGetAction{}}); known {
		t.Error("the time of a request is not known")
	}
}

// A Rollout has the same nine items. Its pod template can be in a Deployment that it names.
func TestTheCheckOfARollout(t *testing.T) {
	const template = `"template":{"spec":{"containers":[{"name":"web","image":"nginx","readinessProbe":{"httpGet":{"port":80}},
		"lifecycle":{"preStop":{"sleep":{"seconds":10}}},"resources":{"limits":{"cpu":1,"memory":"64Mi"}}}]}}`
	type items map[string]string
	unread := items{"Pods that come": checkUnknown, "Pods that go": checkUnknown, "Requests": checkUnknown}
	for name, c := range map[string]struct {
		spec  string
		words items // that are not ok
		says  items
	}{
		"with its own template": {template, nil,
			items{"Pods that go": "of the 30 that a pod has", "Other scalers": "has this Rollout", "Permission": "the count of this Rollout."}},
		"with the template of a Deployment": {`"workloadRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"web"}`, nil,
			items{"Requests": "container web asks for CPU and memory."}},
		"with that of a Deployment that is gone": {`"workloadRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"gone"}`, unread,
			items{"Pods that come": "the Rollout takes its pod template from a Deployment (workloadRef): the API server has no such object.",
				"Requests": "this needs the pod template too: see Pods that come."}},
		"with one that the operator may not read": {`"workloadRef":{"apiVersion":"v1","kind":"PodTemplate","name":"web"}`, unread,
			items{"Pods that come": "the Rollout takes its pod template from another kind of object than a Deployment (workloadRef), which the operator may not read."}},
		"without any": {`"selector":{}`, unread, items{"Pods that come": "the Rollout has no pod template."}},
		"halted in a canary": {`"paused":true,"strategy":{"canary":{}},` + template, items{"Decisions": checkLook},
			items{"Decisions": "in mode Active no count would be written now: the canary is halted (spec.paused is true)."}},
		"that its controller has not looked at since its last change": {template + `},"status":{"observedGeneration":"1","readyReplicas":4,"HPAReplicas":4,"stableRS":"a","currentPodHash":"a"`,
			items{"Pods that come": checkUnknown},
			items{"Pods that come": "the status of this Rollout is of an earlier generation: its controller has not taken note of the last change yet. So how many pods are Ready, and of which " +
				"version, is not known. Container web has a readiness probe."}},
		"that its controller ignores": {template + `},"status":{"observedGeneration":"2","readyReplicas":4,"HPAReplicas":4,"conditions":[{"type":"InvalidSpec","status":"True","message":"weight 200"}]`,
			items{"Pods that come": checkLook},
			items{"Pods that come": "by the status of this Rollout something stands in the way of its pods (InvalidSpec). "}},
		"without a template, and without its pods": {`"workloadRef":{"apiVersion":"v1","kind":"PodTemplate","name":"web"}},"status":{"observedGeneration":"2","readyReplicas":1,"HPAReplicas":4`,
			items{"Pods that come": checkLook, "Pods that go": checkUnknown, "Requests": checkUnknown},
			items{"Pods that come": "4 pods are asked for now, and 1 is Ready. The Rollout takes its pod template from another kind of object than a Deployment (workloadRef), which"}},
	} {
		s := newCheckShop(t)
		ro := &unstructured.Unstructured{}
		if !strings.Contains(c.spec, `"status"`) {
			c.spec += `},"status":{"observedGeneration":"2","readyReplicas":4,"HPAReplicas":4`
		}
		if err := ro.UnmarshalJSON([]byte(`{"apiVersion":"argoproj.io/v1alpha1","kind":"Rollout","metadata":{"name":"web-ro","namespace":"shop","uid":"uid-ro","generation":2},
			"spec":{"replicas":4,` + c.spec + `}}`)); err != nil {
			t.Fatal(err)
		}
		s.more = append(s.more, ro)
		s.pa.Spec.TargetDeployment, s.pa.Status.TargetUID = autoscalerv1alpha1.TargetDeployment{}, "uid-ro"
		s.pa.Spec.ScaleTargetRef = &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "argoproj.io/v1alpha1", Kind: "Rollout", Name: "web-ro"}
		k := s.checker(t)
		k.api = interceptor.NewClient(k.api.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				err := c.Get(ctx, key, obj, opts...)
				if key.Name == "web-ro" {
					obj.SetManagedFields([]metav1.ManagedFieldsEntry{wrote("argocd-controller", "Apply", "", `{"f:spec":{"f:template":{}}}`)})
				}
				return err
			}})
		var b strings.Builder
		code, err := k.run(context.Background(), client.ObjectKeyFromObject(s.pa), &b)
		if err != nil || !strings.HasPrefix(b.String(), "shop/web-pa is for Rollout shop/web-ro, mode Recommend, ") {
			t.Fatalf("%s: %v\n%s", name, err, b.String())
		}
		words, texts := itemsOf(t, b.String(), code)
		for title, word := range words {
			if want, not := c.words[title]; !not && word != checkOK || not && word != want {
				t.Errorf("%s: %s %s: %s", name, word, title, texts[title])
			}
		}
		for title, says := range c.says {
			if !strings.Contains(texts[title], says) {
				t.Errorf("%s: %s: %s\nwithout %q", name, title, texts[title], says)
			}
		}
		get := authorizationv1.ResourceAttributes{Namespace: "shop", Verb: "get", Group: "argoproj.io", Resource: "rollouts", Subresource: "scale", Name: "web-ro"}
		update := get
		update.Verb = "update"
		if r := s.reviews; len(r) != 2 || r[0] != get || r[1] != update {
			t.Errorf("%s: %+v", name, r)
		}
		// kube-state-metrics knows no Rollouts, and a Deployment of the same name is another workload.
		const own = `max_over_time(predictive_autoscaler_target_ready_replicas{namespace="shop",autoscaler="web-pa",kind="Rollout",application="web-ro"}[5m])`
		if q := s.asked[len(s.asked)-1].Get("query"); !strings.Contains(q, `) / on() (((max(`+own+`) == min(`+own+`))) > 0))[7d:7m]`) {
			t.Errorf("%s: the store was asked %s", name, q)
		}
	}
	// One that cannot be read: that is said once, and with the value of the chart when that is the reason.
	const its = " from the API server or from something in front of it (its text is not shown here)."
	for status, want := range map[int32]string{
		http.StatusInternalServerError: "the target could not be read: HTTP 500 Internal Server Error" + its,
		http.StatusForbidden: "the target could not be read: the operator is not allowed to read Rollouts here; the chart grants it with operator.rbac.argoRollouts: true: " +
			"HTTP 403 Forbidden" + its,
	} {
		s := newCheckShop(t)
		s.pa.Spec.TargetDeployment, s.pa.Spec.ScaleTargetRef = autoscalerv1alpha1.TargetDeployment{}, &autoscalerv1alpha1.ScaleTargetRef{APIVersion: "argoproj.io/v1alpha1", Kind: "Rollout", Name: "web-ro"}
		s.fails = func(_ context.Context, what string) error {
			return map[bool]error{true: &apierrors.StatusError{ErrStatus: metav1.Status{Code: status, Message: "no role"}}}[what == "*unstructured.Unstructured"]
		}
		if _, f := s.checker(t).target(context.Background(), s.pa); f.word != checkUnknown || f.says != want {
			t.Errorf("%+v, want %s", f, want)
		}
	}
	// The API server has no default count for a Rollout, so whoever wrote one has a number, but for Argo's own controller: it writes the 1 into a Rollout without a count.
	ro := &unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "web-ro", "namespace": "shop"},
		"spec": map[string]interface{}{"replicas": int64(1)}}}
	ro.SetManagedFields([]metav1.ManagedFieldsEntry{wrote("helm", "Update", "", `{"f:spec":{"f:replicas":{}}}`)})
	w, err := rolloutWorkload(ro)
	if err != nil {
		t.Fatal(err)
	}
	if f := manifestCount(w); f.word != checkLook || strings.Contains(f.says, "filled in") {
		t.Errorf("%+v", f)
	}
	ro.SetManagedFields([]metav1.ManagedFieldsEntry{wrote("argocd-controller", "Apply", "", `{"f:spec":{"f:selector":{},"f:template":{}}}`),
		wrote("rollouts-controller", "Update", "", `{"f:metadata":{"f:annotations":{"f:rollout.argoproj.io/revision":{}}},"f:spec":{"f:replicas":{}}}`)})
	if f := manifestCount(w); f.word != checkOK || !strings.HasPrefix(f.says, "no manifest claims it, as far as the cluster can tell.") {
		t.Errorf("%+v", f)
	}
	ro.SetManagedFields([]metav1.ManagedFieldsEntry{wrote("argocd-controller", "Apply", "", `{"f:spec":{"f:workloadRef":{"f:name":{}}}}`),
		wrote("kubectl", "Update", "scale", `{"f:spec":{"f:replicas":{}}}`)})
	const byArgo = `"argocd-controller" (Apply, its last change 2026-12-27 09:12 UTC) has written to this Rollout. `
	if f := manifestCount(w); f.word != checkUnknown || !strings.HasPrefix(f.says, byArgo) || !strings.HasPrefix(f.do, "Look there: with `replicas` in it, its next run can set the count back") {
		t.Errorf("%+v", f)
	}
	ro.SetAnnotations(map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"kind":"Rollout","spec":{"replicas":null,"template":{}}}`})
	if f := manifestCount(w); f.word != checkUnknown || !strings.HasPrefix(f.says, byArgo) { // it was not Argo CD that has left this manifest
		t.Errorf("%+v", f)
	}
	ro.SetManagedFields([]metav1.ManagedFieldsEntry{wrote("argocd-controller", "Update", "", `{"f:metadata":{"f:annotations":{"f:kubectl.kubernetes.io/last-applied-configuration":{}}}}`),
		wrote("kubectl", "Update", "scale", `{"f:spec":{"f:replicas":{}}}`)})
	if f := manifestCount(w); f.word != checkOK || !strings.HasPrefix(f.says, "the manifest of the last client-side apply gives no number for `replicas`.") { // it has the field, and nothing in it
		t.Errorf("%+v", f)
	}
	s := newCheckShop(t)
	s.may = func(authorizationv1.ResourceAttributes) (authorizationv1.SubjectAccessReviewStatus, error) {
		return authorizationv1.SubjectAccessReviewStatus{}, nil
	}
	if f := s.checker(t).permission(context.Background(), w); f.word != checkLook ||
		!strings.Contains(f.do, "Set operator.rbac.scaleWrite: true and operator.rbac.argoRollouts: true, add web-ro to operator.rbac.scaleTargets if that names any, ") {
		t.Errorf("%+v", f)
	}
}

// Who reads the present pod template knows nothing of the pods that a release has not replaced yet. While the first version of all comes there are no others.
func TestPodsOfAnotherVersion(t *testing.T) {
	for name, c := range map[string]struct {
		all, updated int32
		mixed        bool
	}{"all are of the present one": {4, 4, false}, "a release goes on, or does not": {4, 1, true}, "it is paused": {4, 0, true}, "none is there": {0, 0, false}} {
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 3}, Status: appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: c.all, UpdatedReplicas: c.updated}}
		if w := deploymentWorkload(dep); w.Mixed != c.mixed || w.Behind {
			t.Errorf("a Deployment, %s: %+v", name, w)
		}
		if dep.Generation++; !deploymentWorkload(dep).Behind {
			t.Errorf("a Deployment, %s, and a change that its controller has not seen", name)
		}
	}
	for name, c := range map[string]struct {
		status string
		mixed  bool
	}{"no release": {`"currentPodHash":"b","stableRS":"b"`, false}, "a release": {`"currentPodHash":"c","stableRS":"b"`, true}, "the first version": {`"currentPodHash":"a"`, false}} {
		ro := &unstructured.Unstructured{}
		if err := ro.UnmarshalJSON([]byte(`{"apiVersion":"argoproj.io/v1alpha1","kind":"Rollout","metadata":{"name":"web","generation":3},"status":{"observedGeneration":"3",` + c.status + `}}`)); err != nil {
			t.Fatal(err)
		}
		if w, err := rolloutWorkload(ro); err != nil || w.Mixed != c.mixed || w.Behind {
			t.Errorf("a Rollout, %s: %+v, %v", name, w, err)
		}
		ro.SetGeneration(4)
		if w, err := rolloutWorkload(ro); err != nil || !w.Behind {
			t.Errorf("a Rollout, %s, and a change that its controller has not seen: %+v, %v", name, w, err)
		}
	}
}

func TestTheWatchedNamespaces(t *testing.T) {
	for raw, want := range map[string][]string{"": nil, " ": nil, ",": nil, "shop": {"shop"}, " shop , kitchen,": {"shop", "kitchen"}} {
		t.Setenv("WATCH_NAMESPACES", raw)
		if got := WatchNamespacesFromEnv(); !slices.Equal(got, want) || (got == nil) != (want == nil) {
			t.Errorf("%q: %q", raw, got)
		}
	}
}

// Two answers to one question: the worse word, both texts, and each advice once.
func TestTwoAnswersInOne(t *testing.T) {
	const short, long, other = "Raise it", "Raise it, or ask for more", "Look there."
	for _, c := range []struct{ f, g, want finding }{
		{fine("one."), notChecked(short, "two."), finding{checkUnknown, "one. Two.", short}},
		{lookAt(short, "one."), notChecked(long, "two."), finding{checkLook, "one. Two.", long}},
		{notChecked(long, "one."), lookAt(short, "two."), finding{checkLook, "one. Two.", long}},
		{lookAt(other, "one."), lookAt(short, "two."), finding{checkLook, "one. Two.", "Look there. Raise it"}},
		{lookAt(short, "one."), fine("two."), finding{checkLook, "one. Two.", short}},
		{finding{}, fine("two."), fine("two.")},
		{fine("one."), finding{}, fine("one.")},
	} {
		if got := c.f.and(c.g); got != c.want {
			t.Errorf("%+v and %+v: %+v", c.f, c.g, got)
		}
	}
}

func TestATimeInASentence(t *testing.T) {
	for d, want := range map[time.Duration]string{-time.Second: "0 seconds", 90 * time.Second: "90 seconds", 119 * time.Second: "119 seconds",
		2 * time.Minute: "2 minutes", 119 * time.Minute: "119 minutes", 2 * time.Hour: "2 hours", 47*time.Hour + 59*time.Minute: "47 hours",
		48 * time.Hour: "2 days", 71 * time.Hour: "2.9 days", 168 * time.Hour: "7 days"} {
		if got := lasting(d); got != want {
			t.Errorf("%s: %s, want %s", d, got, want)
		}
	}
}

// A label of one pod or scrape target has another value as soon as there is a second one. One of the whole application has not, whatever it is called.
func TestTheLabelsOfOnePod(t *testing.T) {
	for _, name := range []string{"pod", "pod_name", "podName", "pod_ip", "exported_pod", "kubernetes_pod_name", "destination_pod", "instance", "exported_instance", "service_instance_id"} {
		if !aPod.MatchString(name) {
			t.Errorf("%s is not taken for a label of one pod", name)
		}
	}
	for _, name := range []string{"app_kubernetes_io_instance", "label_app_kubernetes_io_instance", "pod_template_hash", "podmonitor", "instance_type", "service", "job"} {
		if aPod.MatchString(name) {
			t.Errorf("%s is taken for a label of one pod", name)
		}
	}
}

// Whoever follows what the check says finds the section that it names.
func TestTheSectionsThatTheCheckNames(t *testing.T) {
	raw, err := os.ReadFile("check.go")
	if err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{}
	for _, m := range regexp.MustCompile(`inDocs\("([a-z-]+)", "([^"]+)"\)`).FindAllStringSubmatch(string(raw), -1) {
		named[m[1]+".md#"+m[2]] = true
	}
	if len(named) < 9 {
		t.Fatalf("only %v found", named)
	}
	for section := range named {
		page, heading, _ := strings.Cut(section, "#")
		// A heading may say more behind a colon.
		if !regexp.MustCompile(`(?m)^#+ (?:[0-9]+\. )?` + regexp.QuoteMeta(heading) + `(?::.*)?$`).MatchString(guide(t, page)) {
			t.Errorf("docs/%s has no section %q", page, heading)
		}
	}
	// The address of the operator's metrics is the one that main() and the chart give it.
	port := regexp.QuoteMeta(strings.TrimSuffix(strings.TrimPrefix(ownMetrics, "http://localhost"), "/metrics"))
	for _, file := range []string{filepath.Join("..", "main.go"), filepath.Join("..", "..", "charts", "predictive-autoscaler", "templates", "operator.yaml")} {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !regexp.MustCompile(`metrics-bind-address(?:=|", ")` + port).Match(raw) {
			t.Errorf("%s: the metrics are served somewhere else than %s", file, ownMetrics)
		}
	}
}
