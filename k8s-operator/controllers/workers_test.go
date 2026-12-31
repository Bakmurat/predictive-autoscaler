package controllers

import (
	"cmp"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Several autoscalers at the same time (memory.go, forecast_wait.go): none waits for the answers that another one waits for, and nobody
// decides anything else than with one worker. The race detector runs over all of it.

// decideAll decides once for every autoscaler, as that many workers of the manager would.
func decideAll(t *testing.T, r *PredictiveAutoscalerReconciler, reqs []ctrl.Request, workers int, after func(ctrl.Request)) {
	t.Helper()
	queue := make(chan ctrl.Request, len(reqs))
	for _, q := range reqs {
		queue <- q
	}
	close(queue)
	var all sync.WaitGroup
	for range workers {
		all.Go(func() {
			for q := range queue {
				if _, err := r.Reconcile(context.Background(), q); err != nil {
					t.Errorf("%s: %v", q.Name, err)
				}
				if after != nil {
					after(q)
				}
			}
		})
	}
	all.Wait()
}

// storeFor is a metrics store that says rps for the workload in the query, after arrived has run.
func storeFor(t *testing.T, rps func(name string) float64, arrived func(name string, req *http.Request)) {
	t.Helper()
	workload := regexp.MustCompile(`destination_workload="([^"]+)"`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		name := workload.FindStringSubmatch(req.URL.Query().Get("query"))[1]
		if arrived != nil {
			arrived(name, req)
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%g"]}]}}`, rps(name))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("PROMETHEUS_URL", srv.URL)
}

// workingFleet is n autoscalers with the central forecast and a recorded demand, each with a rate of its own.
func workingFleet(t *testing.T, n, workers int) (*v2Fixture, *recording, []ctrl.Request) {
	t.Helper()
	f, rec := recordingHarness(t, autoscalerv1alpha1.ModeActive, nil)
	f.r.Workers, f.r.process = workers, "one"
	f.r.MLAPI = newMLAPIClient("", "", 30*time.Second)
	return f, rec, fleet(t, f.r, f.req, n)
}

// Fourteen autoscalers that differ in mode, engine and target. The store and the service have faults, and autoscalers and targets are
// changed, deleted and made again. Many workers, whose waits end in any order, decide and write down what one worker does.
func TestTheSameDecisionsWithAnyNumberOfWorkers(t *testing.T) {
	const n, minutes = 14, 18
	// What differs between any two runs: random identities and the real time.
	volatile := regexp.MustCompile(`"(lookup_id|fresh_attempt_id|prior_issuance_id|returned_issuance_id|operator_run_id|issuance_id|forecast_issued_at|at|cache_age_seconds|event_seq)":("[^"]*"|[-0-9.e]+|null),?`)
	decided := func(workers int, seed int64) map[string][]string {
		f, rec, reqs := workingFleet(t, n, workers)
		out := map[string][]string{}
		f.r.Recorder = nil
		ctx, plain := context.Background(), f.r.Client.(client.WithWatch)
		var mu sync.Mutex
		rng := rand.New(rand.NewSource(seed))
		nap := func() {
			mu.Lock()
			d := time.Duration(rng.Intn(400)) * time.Microsecond
			mu.Unlock()
			if workers > 1 {
				time.Sleep(d)
			}
		}
		index := func(name string) int {
			return slices.IndexFunc(reqs, func(q ctrl.Request) bool { return q.Name == name })
		}
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		edit := func(i int, change func(*autoscalerv1alpha1.PredictiveAutoscalerSpec)) {
			t.Helper()
			a := getPA(t, f.r, reqs[i])
			change(&a.Spec)
			a.Generation++
			must(plain.Update(ctx, a))
		}
		target := func(i int) *appsv1.Deployment {
			t.Helper()
			var d appsv1.Deployment
			must(plain.Get(ctx, reqs[i].NamespacedName, &d))
			return &d
		}
		scale := func(i int, count int32) {
			t.Helper()
			d := target(i)
			d.Spec.Replicas = &count
			must(plain.Update(ctx, d))
		}
		edit(1, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Mode = autoscalerv1alpha1.ModeRecommend })
		edit(2, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Behavior.CentralForecast = nil })
		edit(5, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.TargetDeployment.Name = reqs[4].Name })
		edit(10, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
			s.Prediction, s.Behavior.CentralForecast, s.Behavior.Startup = legacyPrediction(), nil, nil
		})
		minute := 0
		// The store: a wave of its own for each, and an error now and then for one.
		workload := regexp.MustCompile(`destination_workload="([^"]+)"`)
		store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			nap()
			i := index(workload.FindStringSubmatch(req.URL.Query().Get("query"))[1])
			if i == 8 && minute%4 == 2 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%d"]}]}}`, 15+10*((minute/2+i)%5)+i)
		}))
		defer store.Close()
		t.Setenv("PROMETHEUS_URL", store.URL)
		// The service: the stand-in, and the older engine beside it.
		stub, err := url.Parse(os.Getenv("ML_API_URL"))
		must(err)
		statistical := httputil.NewSingleHostReverseProxy(stub)
		service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			nap()
			if req.URL.Path != "/predict" {
				statistical.ServeHTTP(w, req)
				return
			}
			echoProvenance(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, `{"predictions":[3600,3600,3600,3600,3600,3600],"confidence":0.9,"model_name":"m","model_version":"1"}`)
			})(w, req)
		}))
		defer service.Close()
		t.Setenv("ML_API_URL", service.URL)
		f.r.Client = interceptor.NewClient(plain, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				nap()
				defer nap()
				return c.Get(ctx, key, o, opts...)
			},
			List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
				nap()
				defer nap()
				return c.List(ctx, l, opts...)
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, o client.Object, opts ...client.SubResourceUpdateOption) error {
				nap()
				defer nap()
				return c.SubResource(sub).Update(ctx, o, opts...)
			},
		})
		hpa := &autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: f.req.Namespace},
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{
				APIVersion: "apps/v1", Kind: deploymentKind, Name: reqs[12].Name}}}
		var gone *autoscalerv1alpha1.PredictiveAutoscaler
		var goneTarget *appsv1.Deployment
		for ; minute < minutes; minute++ {
			switch minute {
			case 3:
				edit(7, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) {
					s.Metrics.Requests.Source = &autoscalerv1alpha1.MetricSource{Preset: "prometheus", Query: "sum(rate(x{{ .Nothing }}[1m]))"}
				})
			case 4:
				gone = getPA(t, f.r, reqs[6])
				must(plain.Delete(ctx, gone.DeepCopy()))
			case 5:
				scale(3, 0)
				goneTarget = target(11)
				must(plain.Delete(ctx, goneTarget.DeepCopy()))
			case 6:
				edit(7, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.Metrics.Requests.Source = nil })
				must(plain.Create(ctx, &autoscalerv1alpha1.PredictiveAutoscaler{Spec: gone.Spec,
					ObjectMeta: metav1.ObjectMeta{Name: gone.Name, Namespace: gone.Namespace, UID: "again"}}))
				must(plain.Create(ctx, hpa.DeepCopy()))
			case 7:
				edit(13, func(s *autoscalerv1alpha1.PredictiveAutoscalerSpec) { s.MaxReplicas = 4 })
			case 8:
				scale(3, 3)
				must(plain.Create(ctx, &appsv1.Deployment{Spec: goneTarget.Spec,
					ObjectMeta: metav1.ObjectMeta{Name: goneTarget.Name, Namespace: goneTarget.Namespace, UID: "another"}}))
			case 10:
				must(plain.Delete(ctx, hpa.DeepCopy()))
			}
			f.at(10 + 60*minute)
			if minute == 0 { // the stand-in for the recorded demand takes the lead from the first autoscaler's status
				decideAll(t, f.r, reqs[:1], 1, nil)
			}
			queue := slices.Clone(reqs)
			if workers > 1 { // the queue's order is anybody's guess
				rng.Shuffle(len(queue), func(i, j int) { queue[i], queue[j] = queue[j], queue[i] })
			}
			decideAll(t, f.r, queue, workers, nil)
			for i, q := range reqs {
				line := fmt.Sprintf("minute %d: ", minute)
				var d appsv1.Deployment
				if err := plain.Get(ctx, q.NamespacedName, &d); err == nil {
					line += fmt.Sprintf("%d pods, ", *d.Spec.Replicas)
				}
				var a autoscalerv1alpha1.PredictiveAutoscaler
				if err := plain.Get(ctx, q.NamespacedName, &a); err == nil {
					if p := a.Status.Prediction; p != nil {
						p.IssuanceID = ""
					}
					a.Status.LastScaleTime, a.Status.LastPrediction = nil, nil
					for j := range a.Status.Conditions {
						a.Status.Conditions[j].LastTransitionTime = metav1.Time{}
						if i == 10 && a.Status.Conditions[j].Type == "ForecastAvailable" {
							a.Status.Conditions[j].Message = "" // the older engine's names the real time
						}
					}
					st, err := json.Marshal(a.Status)
					must(err)
					line += string(st)
				}
				out[q.Name] = append(out[q.Name], line)
			}
		}
		raw, err := os.ReadFile(f.path)
		must(err)
		for l := range strings.Lines(string(raw)) {
			var d struct{ Event, Application string }
			if err := json.Unmarshal([]byte(l), &d); err != nil {
				t.Fatalf("a line of the ledger is broken: %v: %.200s", err, l)
			}
			if d.Event == "decision" {
				key := "ledger " + d.Application
				out[key] = append(out[key], volatile.ReplaceAllString(l, ""))
			}
		}
		slices.Sort(out["ledger "+reqs[4].Name]) // two autoscalers have this target: their lines come in the queue's order
		if rec.asked.Load() < n-2 || !strings.Contains(out[reqs[0].Name][minutes-1], `"inUse":true`) {
			t.Errorf("setup: the recorded demand was asked for %d times; at the end: %s", rec.asked.Load(), out[reqs[0].Name][minutes-1])
		}
		return out
	}
	want := decided(1, 0)
	for seed, workers := range []int{2, 5, maxWorkers} {
		got := decided(workers, int64(seed+1))
		for k := range want {
			if len(got[k]) != len(want[k]) {
				t.Errorf("%d workers, %s: %d lines, want %d", workers, k, len(got[k]), len(want[k]))
				continue
			}
			for i, w := range want[k] {
				if g := got[k][i]; g != w {
					at := 0
					for at < min(len(g), len(w)) && g[at] == w[at] {
						at++
					}
					t.Errorf("%d workers, %s, line %d: not what one worker decides: ...%.300s\nwant ...%.300s", workers, k, i, g[max(0, at-60):], w[max(0, at-60):])
					break
				}
			}
		}
	}
}

// The older engine numbers the lines of its ledger. With many workers every line is whole, no number is missing or out of its order, and every request that
// began has its end, for the autoscaler that began it.
func TestTheOlderEnginesLedgerWithManyWorkers(t *testing.T) {
	const n, workers, rounds = 12, 8, 6
	r, reqs, path, _ := fleetHarness(t, autoscalerv1alpha1.EngineLegacyLSTM, n)
	r.Workers = workers
	soon := func() { time.Sleep(time.Duration(rand.Intn(3000)) * time.Microsecond) }
	storeFor(t, func(string) float64 { return 50 }, func(string, *http.Request) { soon() })
	service := httptest.NewServer(echoProvenance(func(w http.ResponseWriter, _ *http.Request) {
		if soon(); rand.Intn(5) == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, `{"predictions":[3600,3600,3600,3600,3600,3600],"confidence":0.9,"model_name":"m","model_version":"1"}`)
	}))
	defer service.Close()
	t.Setenv("ML_API_URL", service.URL)
	for range rounds {
		decideAll(t, r, reqs, workers, nil)
		for _, q := range reqs { // the next minute; some forecasts are too old then
			m := r.of(q.String())
			m.lastReconcile = time.Time{}
			if rand.Intn(2) == 0 && m.prediction != nil {
				m.prediction.fetchedAt = m.prediction.fetchedAt.Add(-predictionCacheTTL)
			}
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	number, begun, decisions := uint64(0), map[string]string{}, map[string]int{}
	for line := range strings.Lines(string(raw)) {
		var e struct {
			Event   string `json:"event"`
			Number  uint64 `json:"event_seq"`
			Attempt string `json:"attempt_id"`
			Name    string `json:"autoscaler_name"`
			Target  string `json:"application"`
		}
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("%v: %.200s", err, line)
		}
		if e.Number != 0 {
			if number++; e.Number != number {
				t.Fatalf("line %d has the number %d", number, e.Number)
			}
		}
		switch e.Event {
		case "forecast_attempt_started":
			begun[e.Attempt] = e.Name
		case "forecast_attempt_completed":
			if begun[e.Attempt] != e.Name {
				t.Errorf("request %s of %q ends for %q", e.Attempt, begun[e.Attempt], e.Name)
			}
			delete(begun, e.Attempt)
		case "decision":
			decisions[e.Target]++
		}
	}
	for _, q := range reqs {
		if decisions[q.Name] != rounds {
			t.Errorf("%s has %d decisions, want %d", q.Name, decisions[q.Name], rounds)
		}
	}
	if len(begun) != 0 || number < 2*n {
		t.Errorf("%d numbered lines; without an end: %v", number, begun)
	}
}

// An operator that is stopped in the middle of its decisions writes none of them down: what it could not read any more is no reason.
// Here all are waiting for the rate, and below one is stopped after any of its requests.
func TestAStoppedOperatorWritesDownNoDecision(t *testing.T) {
	const workers = 4
	f, _, reqs := workingFleet(t, workers, workers)
	ctx, stop := context.WithCancel(context.Background())
	asked := newMeeting(workers)
	storeFor(t, func(string) float64 { return 50 }, func(_ string, req *http.Request) {
		asked.arrive(t, "the rate")
		stop()
		<-req.Context().Done()
	})
	writes := countScaleWrites(f.r)
	var all sync.WaitGroup
	for _, q := range reqs {
		all.Go(func() {
			if _, err := f.r.Reconcile(ctx, q); !errors.Is(err, context.Canceled) {
				t.Errorf("%s: %v", q.Name, err)
			}
		})
	}
	all.Wait()
	if raw, err := os.ReadFile(f.path); strings.Contains(string(raw), `"event":"decision"`) || len(writes) != 0 {
		t.Errorf("writes %v, ledger (%v): %s", writes, err, raw)
	}
}

func TestAStopAfterAnyRequestOfADecision(t *testing.T) {
	counts := map[bool]int{}
	for k := 1; ; k++ {
		f, _, reqs := workingFleet(t, 1, 1)
		plain := f.r.Client
		ctx, stop := context.WithCancel(context.Background())
		n, last := 0, ""
		// A real client sends nothing after the stop, and an answer that comes then is none.
		ask := func(who context.Context, what string, send func() error) error {
			if who == context.Background() {
				return send() // the test's own
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			err := send()
			if n++; n == k {
				last = what
				stop()
			}
			return cmp.Or(ctx.Err(), err)
		}
		storeFor(t, func(string) float64 { return 50 }, func(string, *http.Request) { _ = ask(ctx, "the rate", func() error { return nil }) })
		wrapClient(f.r, interceptor.Funcs{
			Get: func(who context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				return ask(who, fmt.Sprintf("get %T", o), func() error { return c.Get(context.Background(), key, o, opts...) })
			},
			List: func(who context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
				return ask(who, fmt.Sprintf("list %T", l), func() error { return c.List(context.Background(), l, opts...) })
			},
			SubResourceGet: func(who context.Context, c client.Client, sub string, o, s client.Object, opts ...client.SubResourceGetOption) error {
				return ask(who, "get "+sub, func() error { return c.SubResource(sub).Get(context.Background(), o, s, opts...) })
			},
			SubResourceUpdate: func(who context.Context, c client.Client, sub string, o client.Object, opts ...client.SubResourceUpdateOption) error {
				return ask(who, "update "+sub, func() error { return c.SubResource(sub).Update(context.Background(), o, opts...) })
			},
		})
		_, err := f.r.Reconcile(ctx, reqs[0])
		if last == "" {
			stop()
			break // the decision has fewer requests
		}
		dep := &appsv1.Deployment{}
		if err := plain.Get(context.Background(), reqs[0].NamespacedName, dep); err != nil {
			t.Fatal(err)
		}
		raw, _ := os.ReadFile(f.path)
		sent, lines := *dep.Spec.Replicas == 5, strings.Count(string(raw), `"event":"decision"`)
		if lines != map[bool]int{true: 1}[sent] {
			t.Errorf("a stop after request %d (%s): %d replicas, %v, ledger: %s", k, last, *dep.Spec.Replicas, err, raw)
		}
		counts[sent]++
	}
	if counts[false] < 10 || counts[true] < 2 {
		t.Errorf("setup: %d requests before the count was sent, %d after", counts[false], counts[true])
	}
}

// Each worker finds an open connection to the metrics store and to the forecasting service. (Go keeps two for each host.)
func TestTheConnectionsOfAllWorkersStayOpen(t *testing.T) {
	const workers, rounds = 6, 4
	var opened atomic.Int32
	together := make(chan *meeting, 1)
	server := func() *httptest.Server {
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			m := <-together
			together <- m
			m.arrive(t, "a round")
			fmt.Fprint(w, "{}")
		}))
		srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
			if s == http.StateNew {
				opened.Add(1)
			}
		}
		t.Cleanup(srv.Close)
		return srv
	}
	srv, plain := server(), server()
	srv.StartTLS()
	plain.Start()
	ca := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	storeWith := func(ca, scheme string) func() (*http.Client, error) {
		store := &metricsStoreClient{caFile: ca}
		return func() (*http.Client, error) {
			transport, err := store.storeTransport(scheme)
			return &http.Client{Transport: transport}, err
		}
	}
	for name, client := range map[string]func() (*http.Client, error){
		"the metrics store": storeWith(ca, "https"), "the metrics store without a CA": storeWith("", "http"),
		"the forecasting service":              newMLAPIClient("", ca, 30*time.Second).httpClient,
		"the forecasting service without a CA": newMLAPIClient("", "", 30*time.Second).httpClient,
	} {
		url := srv.URL
		if strings.HasSuffix(name, "without a CA") {
			url = plain.URL
		}
		opened.Store(0)
		for range rounds {
			together <- newMeeting(workers)
			var all sync.WaitGroup
			for range workers {
				all.Go(func() {
					c, err := client()
					if err != nil {
						t.Error(err)
						return
					}
					resp, err := c.Get(url)
					if err != nil {
						t.Error(err)
						return
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				})
			}
			all.Wait()
			<-together
		}
		if n := opened.Load(); n != workers {
			t.Errorf("%s: %d connections for %d rounds of %d workers", name, n, rounds, workers)
		}
	}
}

// meeting lets requests go on when `need` of them are inside at the same moment.
type meeting struct {
	mu     sync.Mutex
	inside int
	all    chan struct{}
	need   int
}

func newMeeting(need int) *meeting { return &meeting{need: need, all: make(chan struct{})} }

func (m *meeting) arrive(t *testing.T, where string) {
	m.mu.Lock()
	if m.inside++; m.inside == m.need {
		close(m.all)
	}
	m.mu.Unlock()
	select {
	case <-m.all:
	case <-time.After(4 * time.Second): // less than a request's deadline
		t.Errorf("%s: fewer than %d requests at the same time", where, m.need)
	}
}

// The three things that a decision asks the network for: the rate, the forecast and the recorded demand. All workers wait for each of
// them at the same time.
func TestTheWaitsOfAllWorkersOverlap(t *testing.T) {
	const workers = 4
	f, rec, reqs := workingFleet(t, workers, workers)
	rate, forecast, recorded := newMeeting(workers), newMeeting(workers), newMeeting(workers)
	storeFor(t, func(string) float64 { return 50 }, func(string, *http.Request) { rate.arrive(t, "the rate") })
	f.stub.mu.Lock()
	f.stub.after = func() { forecast.arrive(t, "the forecast") } // written, and not yet sent
	f.stub.mu.Unlock()
	rec.before = func() { recorded.arrive(t, "the recorded demand") }
	decideAll(t, f.r, reqs, workers, nil)
	for _, q := range reqs {
		if st := getPA(t, f.r, q).Status.CentralForecast; st == nil || st.History == nil {
			t.Errorf("%s: no replay: %+v", q.Name, st)
		}
	}
}

// One workload whose query hangs: the decisions of all others are made while it hangs, and it holds up one worker for one deadline.
func TestAQueryThatHangsHoldsUpNobodyElse(t *testing.T) {
	const workers = 2
	r, reqs, _, _ := fleetHarness(t, autoscalerv1alpha1.EngineStatistical, 9)
	r.Workers = workers
	hangs, others, free := reqs[0].Name, atomic.Int32{}, make(chan struct{})
	storeFor(t, func(string) float64 { return 50 }, func(name string, req *http.Request) {
		if name == hangs {
			select {
			case <-free:
			case <-req.Context().Done():
			}
		}
	})
	decideAll(t, r, reqs, workers, func(q ctrl.Request) {
		if q.Name == hangs {
			if n := others.Load(); n != int32(len(reqs)-1) {
				t.Errorf("only %d of the other %d were decided while it hung", n, len(reqs)-1)
			}
		} else if others.Add(1) == int32(len(reqs)-1) {
			close(free)
		}
	})
	if c := condition(t, r, reqs[0].NamespacedName, "TelemetryAvailable"); c.Status != "True" {
		t.Fatalf("its own answer came in time: %+v", c)
	}
}

// One hangs, another one works on: the check speaks of the one that hangs.
func TestTheLivenessCheckLooksAtEveryWorker(t *testing.T) {
	limit := stuckAfter
	t.Cleanup(func() { stuckAfter = limit })
	stuckAfter = 200 * time.Millisecond
	r := &PredictiveAutoscalerReconciler{}
	end := r.busy.begin("a")
	time.Sleep(stuckAfter + 50*time.Millisecond)
	for range 3 {
		r.busy.begin("b")()
	}
	if r.Alive(nil) == nil {
		t.Error("the work of another worker hides the one that hangs")
	}
	if end(); r.Alive(nil) != nil {
		t.Error("it has ended")
	}
}

func TestHowManyWorkers(t *testing.T) {
	for v, want := range map[string]int{"": 8, " 1 ": 1, "4": 4, "16": 16, "0": 0, "17": 0, "-1": 0, "four": 0, "2.0": 0} {
		t.Setenv(WorkersEnv, v)
		if n, err := WorkersFromEnv(); n != want || (err == nil) != (want > 0) {
			t.Errorf("%q: %d workers, %v", v, n, err)
		}
	}
}

// The allowance for several workers: five seconds for each, and what one request may take is booked before it is sent.
func TestRequestsUnderWayCannotSpendTheSameSeconds(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_800_000_000, 0)}
	a := &waitAllowance{policy: &forecastWaitPolicy, workers: 4, now: clock.now}
	type request struct {
		budget time.Duration
		done   func(error) error
	}
	send := func(key string) (q request, err error) {
		ctx, done, err := a.bounded(context.Background(), key, "the service")
		if err == nil {
			at, _ := ctx.Deadline()
			q = request{time.Until(at).Round(100 * time.Millisecond), done}
		}
		return q, err
	}
	var hung []request
	for i := range 4 {
		q, err := send(fmt.Sprint("pa-", i))
		if err != nil || q.budget != 5*time.Second {
			t.Fatalf("worker %d has a share of its own: %+v, %v", i, q, err)
		}
		hung = append(hung, q)
	}
	if _, err := send("pa-5"); !errors.Is(err, errNotAsked) {
		t.Fatalf("all is booked: %v", err)
	}
	clock.t = clock.t.Add(5 * time.Second)
	for _, q := range hung {
		if err := q.done(context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	if a.waited != 20*time.Second || a.asking != 0 {
		t.Fatalf("charged %s, %d under way", a.waited, a.asking)
	}
	// 20 seconds are spent, and those five have brought back 3.3. Each worker has a share of that, and each the same.
	clock.t = clock.t.Add(9 * time.Second) // 6 seconds more: 4 x 5 s in 30 s
	var quick []request
	for i := range 4 {
		q, err := send(fmt.Sprint("quick-", i))
		if err != nil || q.budget != 2300*time.Millisecond {
			t.Fatalf("worker %d: %+v, %v", i, q, err)
		}
		quick = append(quick, q)
	}
	before := a.fleet.left
	clock.t = clock.t.Add(50 * time.Millisecond)
	for _, q := range quick {
		if err := q.done(nil); err != nil {
			t.Fatal(err)
		}
	}
	if left := (a.fleet.left - before).Round(100 * time.Millisecond); left != 9200*time.Millisecond || a.waited != 20*time.Second+4*50*time.Millisecond {
		t.Fatalf("a quick answer gives back what it did not need: %s; charged %s", left, a.waited)
	}
}

// round is one interval: the workers of a take one autoscaler after the other from the queue, all at its beginning, as after a start of the operator.
// takes is how long the store needs for each at that moment (time.Hour: it never answers; below 0: it refuses at once), work the rest of a decision: half
// before the requests, half after them. forecasts is the allowance of the second request, for which the service asks the same store (nil: there is none).
// answered: before the deadline of the first question. later: by the second decision that Reconcile makes for want of the rate (missingRateLook; not when
// `once`). used: how many of the first decisions had a forecast.
func (c *fakeClock) round(a, forecasts *waitAllowance, once bool, work time.Duration, queue []int, takes func(i int) time.Duration) (answered, later map[int]bool, used int) {
	type question struct {
		i     int
		due   time.Time
		again bool
	}
	type worker struct {
		next time.Time // its request ends, or it is free
		end  func()
	}
	began, workers, waiting := c.t, make([]worker, a.workers), []question{}
	for _, i := range queue {
		waiting = append(waiting, question{i, began, false})
	}
	for i := range workers {
		workers[i].next = began
	}
	answered, later = map[int]bool{}, map[int]bool{}
	for {
		w := &workers[0]
		for i := range workers {
			if workers[i].next.Before(w.next) {
				w = &workers[i]
			}
		}
		if c.t = w.next; w.end != nil {
			end := w.end
			w.end = nil
			end()
			continue
		}
		// ask sends a request, and then is what the worker does when it knows whether that had its answer.
		ask := func(a *waitAllowance, key string, limit, need time.Duration, then func(ok bool)) {
			budget, _ := a.grant(key)
			budget = min(budget, limit)
			ctx, cancel := context.WithTimeout(context.Background(), limit)
			defer cancel()
			_, done, err := a.bounded(ctx, key, "the service")
			if err != nil { // not sent
				then(false)
				return
			}
			w.next, w.end = c.t.Add(min(max(0, need), budget)), func() {
				switch {
				case need < 0:
					err = done(errors.New("refused"))
				case need >= budget:
					err = done(context.DeadlineExceeded)
				default:
					err = done(nil)
				}
				then(err == nil)
			}
		}
		if len(waiting) == 0 {
			if !slices.ContainsFunc(workers, func(w worker) bool { return w.end != nil }) {
				return answered, later, used
			}
			w.next = c.t.Add(work / 2)
			continue
		}
		next := slices.MinFunc(waiting, func(x, y question) int { return x.due.Compare(y.due) })
		if next.due.After(c.t) {
			w.next = next.due
			continue
		}
		waiting = slices.DeleteFunc(waiting, func(q question) bool { return q == next })
		name := fmt.Sprint("pa-", next.i)
		key, limit := name, time.Hour
		if next.again {
			key, limit = name+againKey, secondQuestion
			if a.mayTry() {
				need := takes(next.i)
				w.next, w.end = c.t.Add(min(max(0, need), shortTry)), func() {
					if need >= 0 && need < shortTry {
						a.answersNow()
					}
					waiting = append(waiting, question{next.i, c.t, true}) // and then it looks at what that told
				}
				continue
			}
			if rest := began.Add(time.Minute).Sub(c.t); !a.room(name, rest) {
				if rest-missingRateLook >= missingRateRest {
					waiting = append(waiting, question{next.i, c.t.Add(missingRateLook), true})
				}
				continue
			}
		}
		c.t = c.t.Add(work / 2)
		ask(a, key, limit, takes(next.i), func(ok bool) {
			switch {
			case ok && next.again:
				later[next.i] = true
			case ok:
				answered[next.i] = true
			}
			rest := func(ok bool) {
				if ok && !next.again {
					used++
				}
				w.next = c.t.Add(work / 2)
				if due := w.next.Add(missingRateLook); !once && !next.again && !answered[next.i] && began.Add(time.Minute).Sub(due) >= missingRateRest {
					waiting = append(waiting, question{next.i, due, true})
				}
			}
			if forecasts == nil {
				rest(false)
				return
			}
			ask(forecasts, name, time.Hour, takes(next.i), rest)
		})
		if w.end == nil && w.next.Before(c.t) { // nothing was sent
			w.next = c.t
		}
	}
}

// The store stands still for some seconds at the beginning of an interval, or refuses everything because it starts again: everybody has the rate in the
// same interval all the same. And where a second question cannot help, because the store is too slow for so many autoscalers, it costs no first one its answer.
func TestSecondQuestionsTakeNothingFromTheFirstOnes(t *testing.T) {
	const n, rounds = 64, 20
	const refuses = -1
	for _, tc := range []struct {
		name   string
		answer time.Duration
		sick   int                                      // so many hang always
		away   func(second time.Duration) time.Duration // in every third interval, so long after its beginning: what a request takes beside the answer
		total  float64                                  // the smallest share of the others that have the rate in the end
	}{
		{"nothing is wrong", 20 * time.Millisecond, 0, nil, 1},
		{"it stands still for 8 s", 20 * time.Millisecond, 0, still(8), 1},
		{"it stands still for 14 s", 20 * time.Millisecond, 0, still(14), 1},
		{"it stands still for 22 s", 20 * time.Millisecond, 0, still(22), 1},
		{"it stands still for 38 s", 20 * time.Millisecond, 0, still(38), 0.95},
		{"it stands still for 14 s and needs 250 ms", 250 * time.Millisecond, 0, still(14), 1},
		{"it refuses for 10 s", 20 * time.Millisecond, 0, refused(10), 1},
		{"it refuses for 38 s", 20 * time.Millisecond, 0, refused(38), 0.95},
		{"it needs 1 s", time.Second, 0, nil, 0.85},
		{"it needs 1.5 s", 1500 * time.Millisecond, 0, nil, 0.45},
		{"it needs 2.5 s", 2500 * time.Millisecond, 0, nil, 0.2},
		{"it needs 3.5 s", 3500 * time.Millisecond, 0, nil, 0.1},
		{"16 hang always", 250 * time.Millisecond, 16, nil, 0.98},
		{"32 hang always", 20 * time.Millisecond, 32, nil, 0.9},
		{"16 hang always, it needs 1 s", time.Second, 16, nil, 0.5},
	} {
		for _, work := range []time.Duration{60 * time.Millisecond, 500 * time.Millisecond} { // what a decision takes beside its requests
			share := func(once bool) (first, total, used float64) {
				for seed := range int64(10) {
					rng, clock := rand.New(rand.NewSource(seed)), &fakeClock{t: time.Unix(1_800_000_000, 0)}
					a := &waitAllowance{policy: &metricsWaitPolicy, workers: 8, now: clock.now}
					f := &waitAllowance{policy: &forecastWaitPolicy, workers: 8, now: clock.now}
					for round := range rounds {
						began := time.Unix(1_800_000_000, 0).Add(time.Duration(round) * time.Minute)
						if clock.t.After(began) {
							t.Fatalf("%s: interval %d is over by %s", tc.name, round-1, clock.t.Sub(began))
						}
						clock.t = began
						answered, later, forecasts := clock.round(a, f, once, work, rng.Perm(n), func(i int) time.Duration {
							if i < tc.sick {
								return time.Hour
							}
							if tc.away != nil && round%3 == 2 {
								switch more := tc.away(clock.t.Sub(began)); {
								case more == refuses:
									return refuses
								case more > 0:
									return more + tc.answer
								}
							}
							return tc.answer
						})
						first += float64(len(answered)) / float64(10*rounds*(n-tc.sick))
						total += float64(len(answered)+len(later)) / float64(10*rounds*(n-tc.sick))
						used += float64(forecasts) / float64(10*rounds*(n-tc.sick))
					}
					if a.asking != 0 || a.returns != 0 || f.asking != 0 {
						t.Fatalf("%s, seed %d: %d requests and %s are still booked", tc.name, seed, a.asking, a.returns)
					}
				}
				return first, total, used
			}
			before, _, usedBefore := share(true)
			first, total, used := share(false)
			t.Logf("%-42s %-6s first %5.1f %% (%5.1f), in all %5.1f %%, forecasts %5.1f %% (%5.1f)", tc.name, work, 100*first, 100*before, 100*total, 100*used, 100*usedBefore)
			if first < before-0.01 || used < usedBefore-0.01 || total < tc.total-1e-9 {
				t.Errorf("%s, %s for a decision: %.1f %% by the first question (%.1f %% without second ones), %.1f %% in all, %.1f %% with a forecast (%.1f %%)", tc.name, work,
					100*first, 100*before, 100*total, 100*used, 100*usedBefore)
			}
		}
	}
}

// The same for few and many workers and autoscalers, with a store that answers after 20 ms, 300 ms or a second, and stands still for a while or not:
// of a hundred first questions at most one loses its answer, or its forecast, by the second ones.
func TestSecondQuestionsWithAnyNumberOfWorkers(t *testing.T) {
	calculates(t)
	const rounds, seeds = 20, 3
	cases, gain := 0, 0.0
	for _, workers := range []int{1, 4, 8, 16} {
		for _, n := range []int{8, 20, 40, 64, 100} {
			for _, answer := range []time.Duration{20 * time.Millisecond, 300 * time.Millisecond, time.Second} {
				for _, stands := range []int{0, 5, 14, 25} {
					const work = 60 * time.Millisecond
					if time.Duration(n/workers)*(work+2*answer) > 40*time.Second {
						continue // too many for so few workers with any rule
					}
					share := func(once bool) (first, total, used float64) {
						for seed := range int64(seeds) {
							rng, clock := rand.New(rand.NewSource(seed)), &fakeClock{t: time.Unix(1_800_000_000, 0)}
							a := &waitAllowance{policy: &metricsWaitPolicy, workers: workers, now: clock.now}
							f := &waitAllowance{policy: &forecastWaitPolicy, workers: workers, now: clock.now}
							for round := range rounds {
								began := time.Unix(1_800_000_000, 0).Add(time.Duration(round) * time.Minute)
								if clock.t.After(began) {
									t.Fatalf("%d workers, %d autoscalers, %s, away for %d s: interval %d is over by %s", workers, n, answer, stands, round-1, clock.t.Sub(began))
								}
								clock.t = began
								answered, later, forecasts := clock.round(a, f, once, work, rng.Perm(n), func(int) time.Duration {
									if round%3 == 2 {
										return answer + still(stands)(clock.t.Sub(began))
									}
									return answer
								})
								first += float64(len(answered)) / float64(seeds*rounds*n)
								total += float64(len(answered)+len(later)) / float64(seeds*rounds*n)
								used += float64(forecasts) / float64(seeds*rounds*n)
							}
						}
						return first, total, used
					}
					before, _, usedBefore := share(true)
					first, total, used := share(false)
					if cases, gain = cases+1, gain+total-before; first < before-0.01 || used < usedBefore-0.01 {
						t.Errorf("%d workers, %d autoscalers, %s, away for %d s: %.1f %% by the first question (%.1f %% without second ones), %.1f %% in all, %.1f %% with a forecast (%.1f %%)",
							workers, n, answer, stands, 100*first, 100*before, 100*total, 100*used, 100*usedBefore)
					}
				}
			}
		}
	}
	t.Logf("%d cases, %.1f %% more have the rate in their interval", cases, 100*gain/float64(cases))
}

func still(seconds int) func(time.Duration) time.Duration {
	return func(second time.Duration) time.Duration { return max(0, time.Duration(seconds)*time.Second-second) }
}

func refused(seconds int) func(time.Duration) time.Duration {
	return func(second time.Duration) time.Duration {
		if second < time.Duration(seconds)*time.Second {
			return -1
		}
		return 0
	}
}

// One late answer costs an autoscaler nothing more: its next request is sent, whoever else asks at that moment. And those that
// never get an answer leave the others theirs. Sixty-four autoscalers, all decided at the beginning of each minute, in another order each time.
func TestOneLateAnswerCostsOneAnswer(t *testing.T) {
	const n, rounds = 64, 20
	for _, tc := range []struct {
		name    string
		answer  time.Duration
		hangs   func(round, i int) bool
		sick    int     // so many hang always
		healthy float64 // the smallest share of the others' requests that are answered
		back    int     // after so many rounds at most one that hung is answered again
	}{
		{"one is late once", 20 * time.Millisecond, func(round, i int) bool { return round == 2 && i == 0 }, 0, 1, 1},
		{"one is late once, slower answers", 250 * time.Millisecond, func(round, i int) bool { return round == 2 && i == 0 }, 0, 1, 1},
		{"nobody is answered for three minutes", 20 * time.Millisecond, func(round, i int) bool { return round > 1 && round < 5 }, 0, 0.98, 2},
		{"eight hang for three minutes", 20 * time.Millisecond, func(round, i int) bool { return i < 8 && round > 1 && round < 5 }, 0, 0.98, 1},
		{"eight hang always, one more is late once", 20 * time.Millisecond, func(round, i int) bool { return i < 8 || round == 2 && i == 8 }, 8, 0.99, 1},
		{"sixteen hang always", 250 * time.Millisecond, func(round, i int) bool { return i < 16 }, 16, 0.9, 0},
	} {
		for _, workers := range []int{8, 16} {
			t.Run(fmt.Sprintf("%s, %d workers", tc.name, workers), func(t *testing.T) {
				asked, good := 0, 0
				for seed := range int64(30) {
					rng, clock := rand.New(rand.NewSource(seed)), &fakeClock{t: time.Unix(1_800_000_000, 0)}
					a := &waitAllowance{policy: &metricsWaitPolicy, workers: workers, now: clock.now}
					hung := map[int]int{} // since when an autoscaler has had no answer
					for round := range rounds {
						clock.t = time.Unix(1_800_000_000, 0).Add(time.Duration(round) * time.Minute)
						takes := func(i int) time.Duration {
							if tc.hangs(round, i) {
								return time.Hour
							}
							return tc.answer
						}
						answered, _, _ := clock.round(a, nil, false, 60*time.Millisecond, rng.Perm(n), takes)
						for i := tc.sick; i < n; i++ {
							if tc.hangs(round, i) {
								hung[i] = round
								continue
							}
							if asked++; answered[i] {
								good++
								delete(hung, i)
							} else if since, has := hung[i]; has && round-since >= tc.back {
								t.Fatalf("seed %d: the last request of pa-%d that hung was in round %d, and it has no answer in round %d", seed, i, since, round)
							}
						}
					}
					if a.asking != 0 || a.returns != 0 {
						t.Fatalf("seed %d: %d requests and %s are still booked", seed, a.asking, a.returns)
					}
				}
				if share := float64(good) / float64(asked); share < tc.healthy {
					t.Errorf("%.1f %% of the healthy requests were answered, want at least %.1f %%", 100*share, 100*tc.healthy)
				}
			})
		}
	}
}

// The process stands still for 25 seconds while all its workers wait: a frozen node, no CPU. The store is healthy, and at the next minute everybody has an
// answer: what a request took beyond its deadline is not charged as waiting.
func TestAPauseOfTheProcessCostsNobodyTheNextAnswer(t *testing.T) {
	for _, workers := range []int{1, 8, 16} {
		clock := &fakeClock{t: time.Unix(1_800_000_000, 0)}
		a := &waitAllowance{policy: &metricsWaitPolicy, workers: workers, now: clock.now}
		var under []func(error) error
		for i := range workers {
			_, done, err := a.bounded(context.Background(), fmt.Sprint("pa-", i), "the store")
			if err != nil {
				t.Fatal(err)
			}
			under = append(under, done)
		}
		clock.t = clock.t.Add(25 * time.Second)
		for _, done := range under {
			_ = done(context.DeadlineExceeded)
		}
		clock.t = clock.t.Add(35 * time.Second)
		answered, _, _ := clock.round(a, nil, true, 60*time.Millisecond, rand.New(rand.NewSource(1)).Perm(2*workers), func(int) time.Duration { return 20 * time.Millisecond })
		for i := range 2 * workers {
			if !answered[i] {
				t.Errorf("%d workers: pa-%d has no answer in the round after the pause", workers, i)
			}
		}
	}
}

// All are decided in the same seconds, so a store that stands still then says nobody's rate. That costs these seconds and not the whole interval: a decision
// that holds the count for want of the rate is followed by another one as soon as the store answers again. An answer that will be the same then is not asked
// for again.
func TestAMissingRateIsAskedForAgain(t *testing.T) {
	const down, up, once, noSeries, refusal = "", "3000", "for one question", "no series", "refusal"
	for _, engine := range []string{autoscalerv1alpha1.EngineStatistical, autoscalerv1alpha1.EngineLegacyLSTM} {
		r, reqs, path, _ := fleetHarness(t, engine, 1)
		start, answer := v2Origin, down
		now := start
		r.Clock = func() time.Time { return now }
		r.metricsWait.now = r.Clock
		store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			switch answer {
			case down:
				w.WriteHeader(http.StatusServiceUnavailable)
			case refusal:
				w.WriteHeader(http.StatusUnprocessableEntity)
			case noSeries:
				fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
			case once:
				fmt.Fprint(w, rateBody(t, up))
				answer = down
			default:
				fmt.Fprint(w, rateBody(t, answer))
			}
		}))
		defer store.Close()
		t.Setenv("PROMETHEUS_URL", store.URL)
		// The statistical engine decides at fixed times, every 300 seconds here; the older one a minute after the decision before.
		usual := func(second int) time.Duration {
			if engine == autoscalerv1alpha1.EngineLegacyLSTM {
				return time.Minute
			}
			return time.Duration(300-(second-1)%300) * time.Second
		}
		for i, step := range []struct {
			at        int // seconds
			answer    string
			decisions int
			action    string
			next      time.Duration
		}{
			{1, down, 1, "keep_current", 5 * time.Second},
			{3, up, 1, "keep_current", 3 * time.Second}, // the status that was written wakes the operator
			{6, up, 2, "scale_up", usual(6)},
			{301, down, 3, "keep_current", 5 * time.Second},
			{306, down, 3, "keep_current", 5 * time.Second}, // it asks, and decides nothing
			{311, up, 4, "at_target", usual(311)},
			{601, refusal, 5, "keep_current", usual(601)},
			{901, noSeries, 6, "keep_current", usual(901)},
			{1201, up, 7, "at_target", usual(1201)},
			{1501, down, 8, "keep_current", 5 * time.Second},
			{1506, once, 9, "keep_current", usual(1506)}, // there is one second decision in an interval, whatever comes of it
			{1511, up, 9, "keep_current", usual(1511)},
		} {
			now, answer = start.Add(time.Duration(step.at)*time.Second), step.answer
			if step.at%300 == 1 {
				r.of(reqs[0].String()).lastReconcile = time.Time{} // the older engine's interval goes by the computer's clock
			}
			res, err := r.Reconcile(context.Background(), reqs[0])
			if err != nil {
				t.Fatal(err)
			}
			if d := lastDecision(t, path); decisions(t, path) != step.decisions || d.Action != step.action || res.RequeueAfter.Round(time.Second) != step.next {
				t.Errorf("%s, step %d (second %d): %d decisions, the last one %s, the next after %s; want %d, %s, %s",
					engine, i, step.at, decisions(t, path), d.Action, res.RequeueAfter, step.decisions, step.action, step.next)
			}
		}
	}
}

func decisions(t *testing.T, path string) int {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Count(string(raw), `"event":"decision"`)
}

// While the store is away one autoscaler asks for all of them, once in five seconds, and nobody decides. The first answer lets all of them decide, as soon as
// the time that all share allows it, and not in the last seconds before the next interval.
func TestOneAsksForAllWhetherTheStoreAnswersAgain(t *testing.T) {
	const n = 3
	r, reqs, path, _ := fleetHarness(t, autoscalerv1alpha1.EngineStatistical, n)
	now, up, empty := v2Origin, false, false
	r.Clock = func() time.Time { return now }
	r.metricsWait.now = r.Clock
	var queries atomic.Int64
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		switch queries.Add(1); {
		case empty:
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
		case up:
			fmt.Fprint(w, rateBody(t, "3000"))
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer store.Close()
	t.Setenv("PROMETHEUS_URL", store.URL)
	round := func(what string, second, wantQueries, wantDecisions int, next time.Duration) {
		t.Helper()
		now = v2Origin.Add(time.Duration(second) * time.Second)
		asked, decided := queries.Load(), decisions(t, path)
		for _, q := range reqs {
			res, err := r.Reconcile(context.Background(), q)
			if err != nil {
				t.Fatal(err)
			}
			if res.RequeueAfter != next {
				t.Errorf("%s, second %d: %s is looked at again after %s, want %s", what, second, q.Name, res.RequeueAfter, next)
			}
		}
		if a, d := int(queries.Load()-asked), decisions(t, path)-decided; a != wantQueries || d != wantDecisions {
			t.Errorf("%s, second %d: %d queries and %d decisions, want %d and %d", what, second, a, d, wantQueries, wantDecisions)
		}
	}
	const look = 5 * time.Second
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	round("the store is away", 1, n, n, look)
	round("still away", 6, 1, 0, look)
	round("still away", 11, 1, 0, look)
	up = true
	round("it is back", 16, 1+n, n, 285*time.Second)
	round("nothing is missing", 17, 0, 0, 284*time.Second)
	up = false
	round("away again", 301, n, n, look)
	up, r.metricsWait.fleet = true, waitBucket{left: -20 * time.Second, at: v2Origin.Add(306 * time.Second)}
	round("back, and the first questions of others need all the time that is left", 306, 1, 0, look)
	r.metricsWait.fleet = waitBucket{left: 4 * time.Second, at: v2Origin.Add(311 * time.Second)}
	round("now there is time", 311, n, n, 290*time.Second)
	up = false
	round("away once more", 601, n, n, look)
	up, r.metricsWait.answers = true, true
	round("somebody else had an answer", 606, n, n, 295*time.Second)
	up = false
	round("away for long", 901, n, n, look)
	round("the last time that another look is left", 1181, 1, 0, look)
	round("the usual decision comes first", 1186, 1, 0, 15*time.Second)
	round("a new interval", 1201, n, n, look)
	empty = true
	round("it is back without the series", 1206, 1+n, n, 295*time.Second)
	empty = false
	round("away for the last time", 1501, n, n, look)
	round("nobody had time for a look before the next interval", 1801, n, n, look)
	for _, q := range reqs {
		r.forget(q.String()) // as after a start of the operator
	}
	round("a first decision has no second one so late", 2082, n, n, 19*time.Second)
	r.metricsWait.workers = 8 // so many can fill the allowance of all again in a few seconds
	round("away", 2101, n, n, look)
	up = true
	round("the look comes late, when the usual decision is near", 2398, 0, 0, 3*time.Second)
	round("the usual decision", 2401, n, n, 300*time.Second)
}

// The autoscaler cannot be read past the cache at the moment at which the second decision is due: it is made as soon as it can, and is still the second one.
// When the read takes so long that the next interval is near, or has begun, there is no second decision: the next one is that interval's first.
func TestTheSecondDecisionIsNotLostWithAFailedRead(t *testing.T) {
	r, reqs, path, _ := fleetHarness(t, autoscalerv1alpha1.EngineStatistical, 1)
	pa := getPA(t, r, reqs[0])
	pa.Spec.Behavior.CentralForecast = &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120}
	if err := r.Client.Update(context.Background(), pa); err != nil {
		t.Fatal(err)
	}
	now, refuses, takes := v2Origin, false, time.Duration(0)
	var answers atomic.Int64 // so many more questions of the rate
	r.Clock = func() time.Time { return now }
	r.metricsWait.now = r.Clock
	r.APIReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, is := obj.(*autoscalerv1alpha1.PredictiveAutoscaler); is && refuses {
			return errors.New("it does not answer")
		}
		now, takes = now.Add(takes), 0
		return c.Get(ctx, key, obj, opts...)
	}})
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if answers.Add(-1) < 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, rateBody(t, "3000"))
	}))
	defer store.Close()
	t.Setenv("PROMETHEUS_URL", store.URL)
	for _, step := range []struct {
		second    int
		answers   int64
		refuses   bool
		takes     time.Duration
		decisions int
		next      time.Duration
	}{
		{1, 0, false, 0, 1, missingRateLook},
		{6, 9, true, 0, 1, staleDecisionRetry},
		{11, 9, false, 0, 2, 290 * time.Second},
		{16, 9, false, 0, 2, 285 * time.Second},
		{301, 0, false, 0, 3, missingRateLook},
		{584, 9, false, 4 * time.Second, 3, 13 * time.Second},
		{601, 9, false, 0, 4, 300 * time.Second},
		{901, 0, false, 0, 5, missingRateLook},
		{1184, 1, false, 20 * time.Second, 6, missingRateLook}, // the store has gone again: a second decision would not be repeated
	} {
		now, refuses, takes = v2Origin.Add(time.Duration(step.second)*time.Second), step.refuses, step.takes
		answers.Store(step.answers)
		res, err := r.Reconcile(context.Background(), reqs[0])
		if err != nil || res.RequeueAfter != step.next || decisions(t, path) != step.decisions {
			t.Errorf("second %d: %d decisions, the next after %s, %v; want %d, %s", step.second, decisions(t, path), res.RequeueAfter, err, step.decisions, step.next)
		}
	}
}

// Some answers are the same some seconds later: a refusal of the question, and a whole answer that is no measurement.
func TestWhichAnswersAreAskedForAgain(t *testing.T) {
	r := &PredictiveAutoscalerReconciler{}
	vector := func(series string) string {
		return `{"status":"success","data":{"resultType":"vector","result":[` + series + `]}}`
	}
	for _, tc := range []struct {
		body    string
		code    int
		settled bool
	}{
		{"bad query", 400, true}, {"", 401, true}, {"", 403, true}, {"", 404, true}, {"bad query", 422, true},
		{"", 408, false}, {"", 425, false}, {"", 429, false}, {"", 500, false}, {"", 502, false}, {"", 503, false}, {"", 504, false},
		{vector(""), 200, true},
		{vector(`{"value":[1,"1"]},{"value":[1,"2"]}`), 200, true},
		{vector(`{"value":[1,"NaN"]}`), 200, true},
		{vector(`{"value":[1,"-1"]}`), 200, true},
		{`{"status":"success","data":{"resultType":"matrix","result":[]}}`, 200, true},
		{`{"status":"error","errorType":"timeout"}`, 200, false},
		{`{"status":"success","isPartial":true,"data":{"resultType":"vector","result":[{"value":[1,"5"]}]}}`, 200, false},
		{`{"status":"succ`, 200, false},
	} {
		vmServer(t, tc.body, tc.code)
		_, err := r.measureRPM(context.Background(), "shop/web", "up", false)
		if err == nil || errors.As(err, new(settledError)) != tc.settled {
			t.Errorf("%d %q: settled=%t, want %t: %v", tc.code, tc.body, !tc.settled, tc.settled, err)
		}
	}
}

// Right after a promotion two versions are asked for. A store that needs 2.7 seconds for each answer has an account for each question, and the next decision has both again: on one the second
// question would not have the time that it needs. In the second decision of an interval both wait no longer than one would.
func TestTheQuestionAboutTheVersionBeforeHasItsOwnAccount(t *testing.T) {
	clock := &fakeClock{t: startupNow}
	r := &PredictiveAutoscalerReconciler{Workers: 4}
	r.metricsWait.now = clock.now
	var asked atomic.Int32 // nobody waits for the end of a question that is given up
	slow := false
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		n := asked.Add(1)
		switch {
		case !slow:
			clock.t = clock.t.Add(2700 * time.Millisecond)
		case n == 1:
			time.Sleep(1400 * time.Millisecond)
		default:
			<-q.Context().Done()
			return
		}
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"0.7"]}]}}`)
	}))
	t.Cleanup(store.Close)
	t.Setenv("PROMETHEUS_URL", store.URL)
	of, never := &workload{Namespace: "shop", Name: "web"}, func(float64) bool { return false }
	for range 3 {
		if rpm, err := r.measureCPU(context.Background(), "shop/web", of, []string{"h2", "h1"}, false, never); err != nil || rpm != 42 {
			t.Fatal(rpm, err)
		}
		for _, key := range []string{"shop/web", "shop/web before"} {
			if left := r.metricsWait.keys[key].left.Round(100 * time.Millisecond); left < 2300*time.Millisecond || left > 2600*time.Millisecond { // the first one's has got a little again
				t.Errorf("%s has %s left", key, left)
			}
		}
		clock.t = clock.t.Add(time.Minute)
	}
	slow = true
	asked.Store(0)
	began := time.Now()
	_, err := r.measureCPU(context.Background(), "shop/web", of, []string{"h2", "h1"}, true, never)
	if took := time.Since(began); asked.Load() != 2 || err == nil || took < secondQuestion || took > secondQuestion+1100*time.Millisecond {
		t.Errorf("%d questions in %s: %v", asked.Load(), took, err)
	}
	if left := r.metricsWait.keys; len(left) != 4 || left["shop/web again"] == nil || left["shop/web before again"] == nil {
		t.Errorf("the accounts are %v", slices.Collect(maps.Keys(left)))
	}
}

// A store that never answers holds the second question for two seconds, and that takes nothing from the autoscaler's next one.
func TestTheSecondQuestionIsShortAndHasItsOwnAccount(t *testing.T) {
	rawURL, _ := deafService(t, false)
	t.Setenv("PROMETHEUS_URL", rawURL)
	r := &PredictiveAutoscalerReconciler{}
	began := time.Now()
	_, err := r.measureRPM(context.Background(), "shop/web", "up", true)
	if took := time.Since(began); took < secondQuestion || took > 4*time.Second || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "did not answer within 2s") {
		t.Errorf("after %s: %v", took, err)
	}
	r.metricsWait.mu.Lock()
	if d, _ := r.metricsWait.grant("shop/web"); d < 2900*time.Millisecond { // two of the five seconds that all share are gone, and none of its own
		t.Errorf("the next question may take %s", d)
	}
	before := r.metricsWait.waited
	r.metricsWait.mu.Unlock()
	// Whoever asks only whether it answers again waits for half a second, and that is charged to nobody.
	began = time.Now()
	if r.answersAgain(context.Background(), "shop/web", "up", time.Hour) {
		t.Error("it does not answer")
	}
	if took := time.Since(began); took < shortTry || took > 4*shortTry || r.metricsWait.waited != before {
		t.Errorf("the try took %s, and %s are charged", took, r.metricsWait.waited-before)
	}
}

// What became of every request is counted, for each kind apart: it is what tells an owner that there are too few workers.
func TestWhatBecameOfEveryRequestIsCounted(t *testing.T) {
	shortWaits(t, waitPolicy{Request: 200 * time.Millisecond, Fleet: time.Hour, Key: time.Millisecond, Minimum: 100 * time.Millisecond})
	outcomes := []string{"answered", "failed", "timeout", "not_sent"}
	counted := func() (out map[string]float64) {
		out = map[string]float64{}
		for _, request := range []string{"rate", "forecast", "recorded_demand"} {
			for _, outcome := range outcomes {
				out[request+" "+outcome] = testutil.ToFloat64(decisionRequestsTotal.WithLabelValues(request, outcome))
			}
		}
		return out
	}
	f, rec, _ := workingFleet(t, 1, 1)
	silent := false
	storeFor(t, func(string) float64 { return 50 }, func(_ string, req *http.Request) {
		if silent {
			<-req.Context().Done()
		}
	})
	want := func(when string, changes map[string]float64, before map[string]float64) {
		t.Helper()
		for k, n := range counted() {
			if n-before[k] != changes[k] {
				t.Errorf("%s: %s grew by %g, want %g", when, k, n-before[k], changes[k])
			}
		}
	}
	before := counted()
	f.decide(t, 0)
	want("a first decision", map[string]float64{"rate answered": 1, "forecast answered": 1, "recorded_demand answered": 1}, before)
	rec.asked.Store(0)
	f.stub.set("status:500", 0)
	before = counted()
	f.decide(t, 1)
	want("the service has an error", map[string]float64{"rate answered": 1, "forecast failed": 1}, before)
	silent, before = true, counted()
	f.decide(t, 2)
	want("the store is silent", map[string]float64{"rate timeout": 1, "forecast failed": 1}, before)
	before = counted()
	f.decide(t, 3)
	want("nothing is left for the store", map[string]float64{"rate not_sent": 1, "forecast failed": 1}, before)
}

// Whatever the answers take and whoever hangs: all requests together wait at most five seconds for each worker and a sixth of the
// time, no request waits longer than five seconds, and answers of a quarter of a second reach eighty autoscalers a round.
func TestTheBoundHoldsForAnyNumberOfWorkers(t *testing.T) {
	for seed := range int64(200) {
		rng := rand.New(rand.NewSource(seed))
		workers := []int{1, 2, 4, 8}[seed%4]
		clock := &fakeClock{t: time.Unix(1_800_000_000, 0)}
		began := clock.t
		a := &waitAllowance{policy: &forecastWaitPolicy, workers: workers, now: clock.now}
		type request struct {
			key  string
			end  time.Time
			late bool
			done func(error) error
		}
		var under []request
		slow := rng.Float64()
		for range 600 {
			if len(under) < workers && rng.Intn(3) > 0 {
				key := fmt.Sprint("pa-", rng.Intn(40))
				a.mu.Lock()
				budget, ok := a.grant(key)
				a.mu.Unlock()
				_, done, err := a.bounded(context.Background(), key, "the service")
				if ok != (err == nil) || ok && (budget > forecastWaitPolicy.Request || budget < forecastWaitPolicy.Minimum) {
					t.Fatalf("seed %d: granted %s (%v), then %v", seed, budget, ok, err)
				}
				if err != nil {
					clock.t = clock.t.Add(time.Duration(rng.Intn(200)) * time.Millisecond)
					continue
				}
				takes := time.Duration(rng.Intn(300)) * time.Millisecond
				if rng.Float64() < slow {
					takes = time.Duration(rng.Intn(9000)) * time.Millisecond
				}
				under = append(under, request{key, clock.t.Add(min(takes, budget)), takes >= budget, done})
				continue
			}
			clock.t = clock.t.Add(time.Duration(rng.Intn(400)) * time.Millisecond)
			under = slices.DeleteFunc(under, func(q request) bool {
				if clock.t.Before(q.end) {
					return false
				}
				now := clock.t
				clock.t = q.end // it ended then
				err := error(nil)
				if q.late {
					err = context.DeadlineExceeded
				}
				_ = q.done(err)
				clock.t = now
				return true
			})
			elapsed := clock.t.Sub(began)
			if bound := time.Duration(workers) * (5*time.Second + elapsed/6); a.waited > bound || a.fleet.left > a.full() {
				t.Fatalf("seed %d, %d workers: %s waited in %s, bound %s; %s left", seed, workers, a.waited, elapsed, bound, a.fleet.left)
			}
		}
	}
	clock := &fakeClock{t: time.Unix(1_800_000_000, 0)}
	a := &waitAllowance{policy: &forecastWaitPolicy, workers: 4, now: clock.now}
	for round := range 10 {
		sent := 0
		for i := 0; i < 80; i += 4 {
			var under []func(error) error
			for j := range 4 {
				if _, done, err := a.bounded(context.Background(), fmt.Sprint("pa-", i+j), "the service"); err == nil {
					under, sent = append(under, done), sent+1
				}
			}
			clock.t = clock.t.Add(250 * time.Millisecond)
			for _, done := range under {
				_ = done(nil)
			}
		}
		if sent != 80 {
			t.Fatalf("round %d: %d of 80 were asked", round, sent)
		}
		clock.t = clock.t.Add(25 * time.Second) // 30 seconds a round
	}
}

// managed is the operator as it runs, with its manager and cache, for n autoscalers of a target each. Its requests to the API
// server go through `send`.
type managed struct {
	c     client.Client
	ns    string
	names []string
	began time.Time
	stop  func()
}

func startManaged(t *testing.T, workers, n int, send func(r *http.Request, next http.RoundTripper) (*http.Response, error), before ...func()) *managed {
	t.Helper()
	f := envHarness(t, autoscalerv1alpha1.ModeActive)
	for _, do := range before {
		do()
	}
	ctx, stop := context.WithCancel(context.Background())
	m := &managed{c: f.c, ns: f.req.Namespace, names: []string{"web"}}
	for i := 1; i < n; i++ {
		name := fmt.Sprint("web-", i)
		dep, pa := f.deployment(t), getPA(t, f.r, f.req)
		dep.ObjectMeta = metav1.ObjectMeta{Name: name, Namespace: m.ns}
		pa.ObjectMeta = metav1.ObjectMeta{Name: name, Namespace: m.ns}
		pa.Spec.TargetDeployment.Name = name
		for _, o := range []client.Object{dep, pa} {
			if err := f.c.Create(ctx, o); err != nil {
				t.Fatal(err)
			}
		}
		m.names = append(m.names, name)
	}
	cfg := rest.CopyConfig(envCfg)
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(r *http.Request) (*http.Response, error) { return send(r, next) })
	})
	yes := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: envScheme(), Metrics: metricsserver.Options{BindAddress: "0"}, Logger: logr.Discard(), MapperProvider: NewRESTMapper,
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{m.ns: {}}}, Controller: config.Controller{SkipNameValidation: &yes}})
	if err != nil {
		t.Fatal(err)
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := &PredictiveAutoscalerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Scheme: mgr.GetScheme(), Log: logr.Discard(),
		Discovery: RESTDiscovery{Client: dc.RESTClient()}, Workers: workers}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	m.stop = sync.OnceFunc(func() {
		stop()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(m.stop)
	m.began = time.Now()
	go func() { stopped <- mgr.Start(ctx) }()
	return m
}

// scaled waits until every target has five pods, and says after how long each had them.
func (m *managed) scaled(t *testing.T, limit time.Duration) map[string]time.Duration {
	t.Helper()
	after := map[string]time.Duration{}
	for len(after) < len(m.names) {
		var all appsv1.DeploymentList
		if err := m.c.List(context.Background(), &all, client.InNamespace(m.ns)); err != nil {
			t.Fatal(err)
		}
		for _, d := range all.Items {
			if _, has := after[d.Name]; !has && *d.Spec.Replicas == 5 {
				after[d.Name] = time.Since(m.began).Round(10 * time.Millisecond)
			}
		}
		if time.Since(m.began) > limit {
			t.Fatalf("after %s only %d of %d targets are scaled: %v", limit, len(after), len(m.names), after)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return after
}

// refusal is what a busy API server answers: try again after that many seconds. The client library waits for them in its call.
func refusal(r *http.Request, seconds int) *http.Response {
	body := fmt.Sprintf(`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"TooManyRequests","details":{"retryAfterSeconds":%d},"code":429}`, seconds)
	return &http.Response{StatusCode: http.StatusTooManyRequests, Status: "429 Too Many Requests", ProtoMajor: 1, ProtoMinor: 1, Request: r,
		Header: http.Header{"Retry-After": {fmt.Sprint(seconds)}, "Content-Type": {"application/json"}},
		Body:   io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body))}
}

// ofTheManager is a request that no decision waits for: the cache's, and an event.
func ofTheManager(r *http.Request) bool {
	q := r.URL.Query()
	return q.Get("watch") != "" || q.Has("resourceVersion") || strings.Contains(r.URL.Path, "/events")
}

// The manager works on as many autoscalers at the same time as Workers says. Nobody is written twice, and nobody is forgotten.
func TestEnvtestTheManagerDecidesForSeveralAtTheSameTime(t *testing.T) {
	const workers, n = 3, 6
	rate, api := newMeeting(workers), newMeeting(workers)
	var writes atomic.Int32
	m := startManaged(t, workers, n, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/scale") {
			writes.Add(1)
			api.arrive(t, "the write of the count")
		}
		return next.RoundTrip(r)
	}, func() {
		storeFor(t, func(string) float64 { return 50 }, func(string, *http.Request) { rate.arrive(t, "the rate") })
	})
	m.scaled(t, 30*time.Second)
	if all := make([]byte, 1<<22); strings.Contains(string(all[:runtime.Stack(all, true)]), "controller/priorityqueue") {
		t.Error("the manager works with the library's priority queue, which can hang at a stop (SetupWithManager)")
	}
	m.stop()
	if w := writes.Load(); w != n {
		t.Errorf("%d writes for %d autoscalers", w, n)
	}
}

// One request is refused and to be sent again after three seconds, and the body of another one's answer comes three seconds late.
// Both waits are inside the client library. They hold up those two autoscalers and nobody else.
func TestEnvtestAWaitInTheClientLibraryHoldsUpNobodyElse(t *testing.T) {
	var refused, late atomic.Bool
	m := startManaged(t, 4, 8, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		reads := r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/scale")
		if reads && strings.Contains(r.URL.Path, "/web/") && !refused.Swap(true) {
			return refusal(r, 3), nil
		}
		resp, err := next.RoundTrip(r)
		if err == nil && reads && strings.Contains(r.URL.Path, "/web-1/") && !late.Swap(true) {
			resp.Body = &lateBody{resp.Body, sync.OnceFunc(func() { time.Sleep(3 * time.Second) })}
		}
		return resp, err
	})
	after := m.scaled(t, 40*time.Second)
	for _, name := range m.names[2:] {
		if after[name] >= min(after["web"], after["web-1"]) {
			t.Errorf("%s waited for others: %v", name, after)
		}
	}
	if !refused.Load() || !late.Load() {
		t.Error("setup: no request was refused, or none late")
	}
}

type lateBody struct {
	io.ReadCloser
	wait func()
}

func (b *lateBody) Read(p []byte) (int, error) { b.wait(); return b.ReadCloser.Read(p) }

// A busy API server refuses the first try of every request of a decision and answers the second a second later. A decision then takes
// longer, and no deadline runs out while it waits for others.
func TestEnvtestABusyAPIServerThatAnswersTheSecondTry(t *testing.T) {
	var refused sync.Map
	m := startManaged(t, 8, 8, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		if until, has := r.Context().Deadline(); has && !ofTheManager(r) { // it is another one for each request, and stays for its tries
			if _, again := refused.LoadOrStore(fmt.Sprint(r.Method, r.URL, until.UnixNano()), true); !again {
				return refusal(r, 1), nil
			}
		}
		return next.RoundTrip(r)
	})
	t.Logf("scaled after %v", m.scaled(t, time.Minute))
}
