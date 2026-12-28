package controllers

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// movingDemand is the central forecast's harness with a store that answers the rate the test sets.
type movingDemand struct {
	*v2Fixture
	rpm atomic.Value // float64 (negative: no series)
}

func newMovingDemand(t *testing.T, cost int32, edit func(*autoscalerv1alpha1.PredictiveAutoscaler)) *movingDemand {
	m := &movingDemand{v2Fixture: centralHarness(t, autoscalerv1alpha1.ModeActive, "0", cost)}
	m.rpm.Store(0.0)
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		series := ""
		if rpm := m.rpm.Load().(float64); rpm >= 0 {
			series = fmt.Sprintf(`{"value":[1,"%v"]}`, rpm/60)
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, series)
	}))
	t.Cleanup(vm.Close)
	t.Setenv("VICTORIAMETRICS_URL", vm.URL)
	m.edit(t, edit)
	return m
}

func (m *movingDemand) count(t *testing.T) int32 { return *targetOf(t, m.v2Fixture).Spec.Replicas }

// next is the decision of this moment. It takes the events and empties the ledger, for a test of hours would wait for both.
func (m *movingDemand) next(t *testing.T) decisionRecord {
	d := m.reconcile(t)
	m.events()
	if err := os.Truncate(m.path, 0); err != nil {
		t.Fatal(err)
	}
	return d
}

// The evidence decides nothing as long as no forecast is used, and the headroom keeps every pod that no forecast has added. So a target is scaled as if
// spec.behavior.centralForecast were not there, minute by minute, whatever brings the pods: also those that the virtual fleet does not know. The operator may
// use forecasts or not. The demand needs 20.4 pods, and the headroom keeps 23.
func TestPodsThatNoForecastHasAddedStay(t *testing.T) {
	const pods, burst = 20.4, 26.5
	no := false
	for name, happens := range map[string]func(t *testing.T, m *movingDemand, minute int) (demand float64, lost int){
		"a burst": func(_ *testing.T, _ *movingDemand, minute int) (float64, int) {
			return map[bool]float64{false: pods, true: burst}[minute >= 12 && minute < 16], 0
		},
		"a burst while a third of the pods is out": func(_ *testing.T, _ *movingDemand, minute int) (float64, int) {
			if minute >= 12 && minute < 16 {
				return burst, 7
			}
			return pods, 0
		},
		"somebody scales it": func(t *testing.T, m *movingDemand, minute int) (float64, int) {
			if minute == 12 {
				setReplicas(t, m.r, m.req, 26)
			}
			return pods, 0
		},
		"it runs with more pods before the switch to Active": func(t *testing.T, m *movingDemand, minute int) (float64, int) {
			switch minute {
			case 0:
				setReplicas(t, m.r, m.req, 26)
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Mode = autoscalerv1alpha1.ModeRecommend })
			case 12:
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Mode = autoscalerv1alpha1.ModeActive })
			}
			return pods, 0
		},
		"a burst while forecasting is off": func(t *testing.T, m *movingDemand, minute int) (float64, int) {
			switch minute {
			case 12:
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.Enabled = &no })
			case 22:
				m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Prediction.Enabled = nil })
			}
			return map[bool]float64{false: pods, true: burst}[minute >= 14 && minute < 18], 0
		},
	} {
		counts := map[string][]int32{}
		for side, cost := range map[string]int32{"without the block": 0, "not released": 120, "released": 120} {
			m := newMovingDemand(t, cost, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas = 40 })
			serve := serveReplicaSetPods(t, m.v2Fixture)
			m.r.CentralForecastUse = side == "released"
			m.stub.set("shadow", 1) // a forecast that never asks for a pod
			for minute := range 45 {
				demand, lost := happens(t, m, minute)
				m.rpm.Store(600 * demand)
				serve(lostPods(lost)...)
				setReadyPods(t, m.r, m.req, int(m.count(t))-lost)
				m.at(10 + 60*minute)
				if d := m.next(t); d.V2 != nil && d.V2.Central != nil && d.V2.Central.Use {
					t.Fatalf("setup: %s: a forecast is in use in minute %d", name, minute)
				}
				counts[side] = append(counts[side], m.count(t))
			}
		}
		if want := counts["without the block"]; want[44] != 23 || !slices.Equal(counts["not released"], want) || !slices.Equal(counts["released"], want) {
			t.Errorf("%s: %v, want 23 pods at the end and three times the same", name, counts)
		}
	}
}

// No forecast comes at all, and the settings are the default ones. Six pods run and are needed. Then 4.1 are needed for a while, and one of the six is not
// Ready: that holds the target at six, while the virtual fleet goes down to five. When the pod is back, 4.6 are needed. The headroom keeps the sixth pod
// then, on an operator that may use forecasts as on one that may not.
func TestAPodThatReadinessHasKeptStays(t *testing.T) {
	for _, released := range []bool{false, true} {
		m := newMovingDemand(t, 120, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Behavior.ScaleDown, a.Spec.Prediction.MinLeadSeconds, a.Spec.Prediction.Families = nil, nil, []string{"seasonalNaive"}
		})
		m.r.CentralForecastUse = released
		m.stub.set("status:503", 0)
		scaleTo(t, m.v2Fixture, 6)
		for minute := range 60 {
			demand, ready := 6.0, 6
			if minute >= 32 {
				demand = 4.6
			} else if minute >= 12 {
				demand, ready = 4.1, 5
			}
			m.rpm.Store(600 * demand)
			setReadyPods(t, m.r, m.req, ready)
			m.at(10 + 60*minute)
			d := m.next(t)
			if held, below := minute >= 12 && minute < 32, minute >= 26; held != (d.Action == "hold_not_ready") || below != (d.V2.Central.VirtualReplicas == 5) {
				t.Fatalf("setup: minute %d: %+v, central %+v", minute, d, d.V2.Central)
			}
			if d.AppliedReplicas != 6 {
				t.Fatalf("may use forecasts %v, minute %d: %s, %d pods, and the virtual fleet has %d", released, minute, d.Action, d.AppliedReplicas,
					d.V2.Central.VirtualReplicas)
			}
		}
	}
}

// onScaleWrite lets a test answer the writes of the count. apply is what the API server would do.
func onScaleWrite(r *PredictiveAutoscalerReconciler, answer func(apply func() error) error) {
	wrapClient(r, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
		opts ...client.SubResourceUpdateOption) error {
		apply := func() error { return c.SubResource(sub).Update(ctx, obj, opts...) }
		if sub != "scale" {
			return apply()
		}
		return answer(apply)
	}})
}

// heldTarget is an Argo Rollout with the central forecast. A test decides how many of its pods are not Ready, whether its release takes a count, and what
// the API server answers to a write.
type heldTarget struct {
	*movingDemand
	api     *rolloutAPI
	unready int32 // of its pods
	lost    bool  // they were Ready before
	halted  bool
	answer  error // nil: the write is applied, and confirmed
	applied bool  // it is applied, whatever the answer is
}

func newHeldTarget(t *testing.T, replicas int32, edit func(*autoscalerv1alpha1.PredictiveAutoscaler)) *heldTarget {
	h := &heldTarget{movingDemand: newMovingDemand(t, 120, edit)}
	h.r.CentralForecastUse, h.api = true, onRollout(t, h.r, h.req)
	h.api.is(h.req, rolloutObj(canaryStrategy, "h1", "h1", int64(replicas), int64(replicas)))
	onScaleWrite(h.r, func(apply func() error) error {
		if h.answer != nil && !h.applied {
			return h.answer
		}
		if err := apply(); err != nil {
			return err
		}
		return h.answer
	})
	return h
}

func (h *heldTarget) count() int32 {
	n, _, _ := unstructured.NestedInt64(h.api.rollout.Object, "spec", "replicas")
	return int32(n)
}

func (h *heldTarget) scale(n int32) {
	h.api.rollout = with(h.api.rollout, int64(n), "spec", "replicas")
}

// restart is another process of the operator: it knows what is in the status.
func (m *movingDemand) restart() {
	mine := m.r.of(m.req.String())
	mine.central, mine.scale, m.r.process = nil, nil, ""
}

// minute is the reconcile of a minute in which so many pods are needed (negative: the rate is not known), and its decision (an empty one when it ends
// before that).
func (h *heldTarget) minute(t *testing.T, minute int, pods float64) (d decisionRecord) {
	t.Helper()
	h.rpm.Store(600 * pods)
	h.api.rollout = with(h.api.rollout, h.halted, "spec", "paused")
	h.api.sets, h.api.pods = []*appsv1.ReplicaSet{rolloutSet("h1", h.count()-h.unready)}, nil
	for i := range h.unready {
		if h.lost {
			h.api.pods = append(h.api.pods, rolloutPod(podSpec{name: fmt.Sprint("lost-", i), hash: "h1", createdAgo: time.Hour,
				readyAfter: time.Second, lostReadyAgo: time.Minute}))
		}
	}
	h.at(10 + 60*minute)
	reconcileOnce(t, h.r, h.req)
	h.events()
	if raw, err := os.ReadFile(h.path); err != nil {
		t.Fatal(err)
	} else if len(raw) > 0 {
		d = lastDecision(t, h.path)
	}
	if err := os.Truncate(h.path, 0); err != nil {
		t.Fatal(err)
	}
	return d
}

var (
	refusedWrite = apierrors.NewForbidden(schema.GroupResource{Group: "argoproj.io", Resource: "rollouts/scale"}, "web", nil)
	staleWrite   = apierrors.NewConflict(schema.GroupResource{Group: "argoproj.io", Resource: "rollouts/scale"}, "web", nil)
	lostAnswer   = context.DeadlineExceeded
)

// holds are what can keep a target from the count that the policy asks for, each of them from minute 10 to minute 19.
var holds = map[string]func(t *testing.T, h *heldTarget, minute int){
	"a pod that is not Ready": func(_ *testing.T, h *heldTarget, minute int) {
		h.unready = map[bool]int32{true: h.count() - 5}[minute >= 10 && minute < 20]
	},
	"a release": func(_ *testing.T, h *heldTarget, minute int) { h.halted = minute >= 10 && minute < 20 },
	"another writer": func(t *testing.T, h *heldTarget, minute int) {
		hpa, err := hpaObj("hpa", h.req.Namespace, "Rollout", "argoproj.io/v1alpha1", h.req.Name), error(nil)
		switch minute {
		case 10:
			err = h.r.Create(context.Background(), hpa)
		case 20:
			err = h.r.Delete(context.Background(), hpa)
		}
		if err != nil {
			t.Fatal(err)
		}
	},
	"the allowlist": func(t *testing.T, h *heldTarget, minute int) {
		if h.r.WriteAllowlist = nil; minute >= 10 && minute < 20 {
			h.r.WriteAllowlist, _ = ParseWriteAllowlist("another/target=uid")
		}
	},
	"writes that are refused":         func(_ *testing.T, h *heldTarget, minute int) { h.answers(minute, refusedWrite) },
	"writes that meet another change": func(_ *testing.T, h *heldTarget, minute int) { h.answers(minute, staleWrite) },
	"writes without an answer":        func(_ *testing.T, h *heldTarget, minute int) { h.answers(minute, lostAnswer) },
	"reconciles that end before their decision": func(t *testing.T, h *heldTarget, minute int) {
		h.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			if a.Spec.Metrics.Requests.Source = nil; minute >= 10 && minute < 20 {
				withoutForecast["the metric query is invalid"](&a.Spec)
			}
		})
	},
}

func (h *heldTarget) answers(minute int, answer error) {
	if h.answer = nil; minute >= 10 && minute < 20 {
		h.answer = answer
	}
}

// The same for everything that can hold a target, minute by minute the same count on both operators. Here 4.1 pods are needed while it does, and 4.6
// afterwards.
func TestAPodThatSomethingElseHasKeptStays(t *testing.T) {
	for name, hold := range holds {
		counts, virtual := map[bool][]int32{}, int32(0)
		for _, released := range []bool{false, true} {
			h := newHeldTarget(t, 6, func(*autoscalerv1alpha1.PredictiveAutoscaler) {})
			h.r.CentralForecastUse = released
			h.stub.set("status:503", 0)
			for minute := range 32 {
				demand := 6.0
				if minute >= 20 {
					demand = 4.6
				} else if minute >= 10 {
					demand = 4.1
				}
				hold(t, h, minute)
				if d := h.minute(t, minute, demand); d.V2 != nil {
					virtual = d.V2.Central.VirtualReplicas
				}
				counts[released] = append(counts[released], h.count())
			}
			if virtual != 5 && name != "reconciles that end before their decision" { // then the virtual fleet waits, too
				t.Fatalf("setup: %s: the virtual fleet has %d pods", name, virtual)
			}
		}
		if want := slices.Repeat([]int32{6}, 32); !slices.Equal(counts[false], want) || !slices.Equal(counts[true], want) {
			t.Errorf("%s: %v, want 6 all the time on both", name, counts)
		}
	}
}

// The forecasting service fails all the time, and a lot happens to the target, at random: every forty minutes the demand falls for a while and comes back
// in part, and meanwhile pods are not Ready, or a release takes no count, or writes fail in one of four ways, or no reconcile comes to a decision. Now and
// then there is no rate, somebody scales the target, the maximum is another one, and the operator restarts or is away. One that may use forecasts goes by
// the evidence against them, and one that may not does not: in every minute both have the same count.
func TestWithoutAForecastTheRuleChangesNothing(t *testing.T) {
	calculates(t)
	seen := map[string]int{}
	for seed := range int64(3) {
		counts := map[bool][]int32{}
		for _, released := range []bool{false, true} {
			rng := rand.New(rand.NewSource(seed)) // the same world for both: nothing that is drawn depends on the target
			one := func(n int) bool { return rng.Intn(n) == 0 }
			memory, maximum := []int32{0, 180, 600}[seed%3], 14+rng.Int31n(20)
			h := newHeldTarget(t, 6, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				a.Spec.MaxReplicas, a.Spec.Behavior.ScaleDown.DemandMemorySeconds = maximum, &memory
			})
			h.r.CentralForecastUse = released
			h.stub.set("status:503", 0)
			var level, low, back, share float64
			var fall, rise, from, until, kind, blind int
			for minute := 0; minute < 400; minute++ {
				if minute%40 == 0 {
					level = 3 + float64(maximum-4)*rng.Float64()
					low = level * (0.7 + 0.25*rng.Float64())
					back = low + (level-low)*rng.Float64()
					fall, rise = minute+8+rng.Intn(5), minute+22+rng.Intn(8)
					from, until, kind, share = fall-3+rng.Intn(6), rise-3+rng.Intn(6), rng.Intn(8), rng.Float64()
				}
				if one(150) {
					minute += 1 + rng.Intn(9) // the operator is away
				}
				demand := map[bool]float64{true: level, false: low}[minute < fall]
				if minute >= rise {
					demand = back
				}
				demand *= 1 + 0.01*rng.NormFloat64()
				if blind = max(0, blind-1); one(150) {
					blind = 1 + rng.Intn(7)
				}
				if blind > 0 {
					demand = -1
				}
				if one(200) {
					h.restart()
				}
				if n := 1 + rng.Int31n(maximum); one(150) {
					h.scale(n)
				}
				if one(200) {
					maximum = 14 + rng.Int31n(20)
				}
				during := minute >= from && minute < until
				if a := h.pa(t); a.Spec.MaxReplicas != maximum || (a.Spec.Metrics.Requests.Source != nil) != (during && kind == 6) {
					h.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
						if a.Spec.MaxReplicas, a.Spec.Metrics.Requests.Source = maximum, nil; during && kind == 6 {
							withoutForecast["the metric query is invalid"](&a.Spec)
						}
					})
				}
				if h.unready, h.lost, h.halted, h.answer, h.applied = 0, share < 0.5, during && kind == 1, nil, kind == 5; during {
					switch kind {
					case 0, 7:
						h.unready = int32(math.Ceil(share * float64(h.count())))
					case 2, 3, 4, 5:
						h.answer = []error{refusedWrite, staleWrite, lostAnswer, lostAnswer}[kind-2]
					}
				}
				d := h.minute(t, minute, demand)
				if d.ForecastStatus == "used" {
					t.Fatalf("setup: seed %d, minute %d: a forecast is in use", seed, minute)
				}
				if seen[d.Action]++; released && d.V2 != nil && d.V2.Central.VirtualReplicas < h.count() {
					seen["more pods than the virtual fleet"]++
				}
				counts[released] = append(counts[released], h.count())
			}
		}
		for i, want := range counts[false] {
			if got := counts[true][i]; got != want {
				t.Fatalf("seed %d, decision %d: %d pods, and %d on the operator that may use forecasts", seed, i, want, got)
			}
		}
	}
	for what, least := range map[string]int{"more pods than the virtual fleet": 200, "scale_down": 50, "hold_not_ready": 50, "hold_release": 50,
		"hold_headroom": 200, "scale_error": 10, "guard_abort": 5, "": 20} {
		if seen[what] < least {
			t.Errorf("setup: only %d times %q: %v", seen[what], what, seen)
		}
	}
}

// Five pods are needed, and the headroom keeps a sixth one if it is there. A forecast has asked for seven, until the evidence is against it in minute 10.
// When only the policy decides, both of its pods leave, also when they are not Ready for a while: the count without forecasts holds for such pods by itself.
// But when anything else has a say in the count before they have left, nobody can tell any more why they are there, and the headroom keeps the sixth pod
// like any other.
func TestAfterAHoldThePodsOfAForecastAreLikeAnyOther(t *testing.T) {
	events := map[string]func(t *testing.T, h *heldTarget, minute int){
		"nothing": func(*testing.T, *heldTarget, int) {},
		"somebody who scales it": func(_ *testing.T, h *heldTarget, minute int) {
			if minute == 12 {
				h.scale(8)
			}
		},
		"a restart": func(_ *testing.T, h *heldTarget, minute int) {
			if minute == 12 {
				h.restart()
			}
		},
		"a pause": func(_ *testing.T, h *heldTarget, minute int) {
			switch minute {
			case 12:
				h.scale(0)
			case 13:
				h.scale(7)
			}
		},
		"a minute in Recommend mode": func(t *testing.T, h *heldTarget, minute int) {
			h.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				if a.Spec.Mode = autoscalerv1alpha1.ModeActive; minute == 12 {
					a.Spec.Mode = autoscalerv1alpha1.ModeRecommend
				}
			})
		},
		"ten minutes without spec.behavior.centralForecast": func(t *testing.T, h *heldTarget, minute int) {
			h.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				if a.Spec.Behavior.CentralForecast = nil; minute < 12 || minute >= 22 {
					a.Spec.Behavior.CentralForecast = &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120}
				}
			})
		},
		"another query": func(t *testing.T, h *heldTarget, minute int) {
			if minute == 12 {
				h.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.Metrics.Requests.Source = ownQuery("up") })
			}
		},
	}
	for name, hold := range holds {
		events[name] = hold
	}
	for name, happens := range events {
		h, counts := newHeldTarget(t, 5, func(*autoscalerv1alpha1.PredictiveAutoscaler) {}), []int32{}
		for minute := range 45 {
			if h.stub.set("shadow", 87.5); minute >= 1 && minute < 10 { // 70 requests a second
				h.evidence(t).know(h.now, goodDays(h.now, 600, 60000))
			} else if minute == 10 {
				h.evidence(t).know(h.now, goodDays(h.now, 0, 60000))
			}
			happens(t, h, minute)
			if d := h.minute(t, minute, 5); minute > 1 && d.V2 != nil && d.V2.Central != nil && d.V2.Central.Use != (minute < 10) {
				t.Fatalf("setup: %s, minute %d: %+v", name, minute, d.V2)
			}
			counts = append(counts, h.count())
		}
		want := int32(6)
		if name == "nothing" || name == "a pod that is not Ready" {
			want = 5
		}
		if counts[9] != 7 || counts[44] != want {
			t.Errorf("%s: %v, want 7 pods in minute 9 and %d at the end", name, counts, want)
		}
	}
}

// Pods that are not Ready hold a scale-down, and the pods of a forecast leave all the same when they are Ready. Again five pods are needed, and the headroom
// would keep a sixth one. In minute 3 a forecast asks for more, once, and its pods take their time to start, however long. Or one is not Ready later: while
// the evidence is still for the forecast, when its pods are to leave, or when some of them have left.
func TestPodsThatAreNotReadyDoNotEndTheCount(t *testing.T) {
	four, hundred := int32(4), int32(100)
	for name, c := range map[string]struct {
		asked       int32 // the pods that the forecast asks for
		from, until int   // the pods above five are not Ready from one minute until another
		against     int   // from this minute on the evidence is against the forecast
		lowered     int   // from this minute on maxReplicas is 6
	}{
		"the new pods are Ready at once":           {7, 4, 4, 4, 99},
		"they start within two minutes":            {7, 4, 5, 4, 99},
		"they start within five minutes":           {7, 4, 8, 4, 99},
		"they need more than five minutes":         {7, 4, 9, 4, 99},
		"they need more than ten minutes":          {7, 4, 15, 4, 99},
		"the headroom keeps the sixth pod anyway":  {7, 20, 25, 30, 99},
		"the maximum is lowered":                   {7, 4, 12, 4, 5},
		"one is not Ready when it is to leave":     {6, 9, 10, 4, 99},
		"some are not Ready when others have left": {9, 14, 15, 4, 99},
	} {
		h, counts := newHeldTarget(t, 5, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: &four, MaxPercent: &hundred}
		}), []int32{}
		for minute := range 45 {
			if h.stub.set("shadow", 1); minute == 3 {
				h.stub.set("shadow", 12.5*float64(c.asked)) // ten requests a second for each pod
			}
			if minute > 0 {
				h.evidence(t).know(h.now, goodDays(h.now, map[bool]float64{true: 600}[minute < c.against], 60000))
			}
			if minute == c.lowered {
				h.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas = 6 })
			}
			out := minute >= c.from && minute < c.until
			if h.unready = 0; out {
				h.unready = h.count() - 5
			}
			if d := h.minute(t, minute, 5); (d.Action == "hold_not_ready") != (out && minute < c.lowered) {
				t.Fatalf("setup: %s, minute %d: %+v", name, minute, d)
			}
			counts = append(counts, h.count())
		}
		if counts[3] != c.asked || counts[44] != 5 {
			t.Errorf("%s: %v, want %d pods in minute 3 and 5 at the end", name, counts, c.asked)
		}
	}
}

// A write takes a second here, so the wait after it ends one decision later. In minute 2 a forecast asks for two pods more, once, and in minute 13 they
// have left. Right after that the demand falls for eight minutes, and comes back in part. The headroom then keeps as many pods as it does for a target that
// has never had a forecast: when a write of the target takes time, one without forecasts takes it, too.
func TestTheTimeOfAWriteIsNoForecasts(t *testing.T) {
	counts := map[bool][]int32{}
	for _, forecast := range []bool{false, true} {
		m := newMovingDemand(t, 120, func(*autoscalerv1alpha1.PredictiveAutoscaler) {})
		m.r.CentralForecastUse = true
		scaleTo(t, m.v2Fixture, 8)
		onScaleWrite(m.r, func(apply func() error) error {
			m.now = m.now.Add(time.Second)
			return apply()
		})
		for minute := range 40 {
			demand := 8.0
			if minute >= 23 {
				demand = 4.9
			} else if minute >= 15 {
				demand = 1
			}
			m.rpm.Store(600 * demand)
			if m.stub.set("shadow", 125); minute > 0 { // 100 requests a second
				m.evidence(t).know(m.now, goodDays(m.now, map[bool]float64{true: 600}[forecast && minute == 2], 60000))
			}
			m.at(10 + 60*minute)
			if d := m.next(t); d.V2.Central.Use != (forecast && minute == 2) {
				t.Fatalf("setup: minute %d: %+v", minute, d.V2.Central)
			}
			counts[forecast] = append(counts[forecast], m.count(t))
		}
	}
	if with, never := counts[true], counts[false]; with[2] != 10 || with[13] != 8 || with[22] != 6 || with[39] != 6 || !slices.Equal(with[13:], never[13:]) {
		t.Errorf("%v after a forecast, and %v without one", with, never)
	}
}

// What a forecast asks for keeps the target from going lower for five minutes, but not the count without it. Six pods run, and from minute 10 on 4.1 are
// needed. So one leaves in minute 15, and when the demand comes back in part, in minute 17, the headroom keeps the other five. A forecast that asks for
// seven in minute 14, once, changes nothing in that: afterwards the target has five, too.
func TestWhatAForecastHasAskedForHoldsNoPodWithoutIt(t *testing.T) {
	counts := map[bool][]int32{}
	for _, forecast := range []bool{false, true} {
		m := newMovingDemand(t, 120, func(*autoscalerv1alpha1.PredictiveAutoscaler) {})
		m.r.CentralForecastUse = true
		scaleTo(t, m.v2Fixture, 6)
		for minute := range 30 {
			demand := 5.5
			if minute >= 17 {
				demand = 4.6
			} else if minute >= 10 {
				demand = 4.1
			}
			m.rpm.Store(600 * demand)
			if m.stub.set("shadow", 87.5); minute > 0 { // 70 requests a second
				m.evidence(t).know(m.now, goodDays(m.now, map[bool]float64{true: 600}[forecast && minute == 14], 60000))
			}
			m.at(10 + 60*minute)
			if d := m.next(t); d.V2.Central.Use != (forecast && minute == 14) {
				t.Fatalf("setup: minute %d: %+v", minute, d.V2.Central)
			}
			counts[forecast] = append(counts[forecast], m.count(t))
		}
	}
	if with, never := counts[true], counts[false]; with[14] != 7 || never[14] != 6 || never[16] != 5 || with[29] != 5 || never[29] != 5 {
		t.Errorf("%v after a forecast, and %v without one", with, never)
	}
}

// A forecast can hide a hold. It asks for a seventh pod, say, and one of the seven is not Ready while 4.1 are needed. Six Ready ones are enough, so nothing
// is held. But without the forecast there are six pods, only five of them Ready, and the sixth one is kept. So it stays when the evidence turns against the
// forecast, as the demand comes back in part, and the forecast's own pods leave.
func TestAPodThatReadinessWouldHaveKeptStays(t *testing.T) {
	for name, c := range map[string]struct {
		without, with, unready int32
		lost                   bool
		from, until, back      int // the pods are not Ready from one minute until another; the demand falls in minute 10 and comes back
		high, low, some        float64
	}{
		"for as long as the demand is low": {6, 7, 1, false, 10, 30, 30, 5.5, 4.1, 4.6},
		"and the wait after it":            {6, 7, 1, false, 11, 15, 17, 5.5, 4.1, 4.6},
		"a quarter of the pods":            {10, 12, 3, true, 10, 30, 30, 9.2, 4.5, 8.9},
	} {
		for _, forecast := range []bool{false, true} {
			h, counts, held := newHeldTarget(t, c.without, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				a.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: int32Ptr(10), MaxPercent: int32Ptr(200)}
			}), []int32{}, 0
			for minute := range 50 {
				demand := c.high
				if minute >= c.back {
					demand = c.some
				} else if minute >= 10 {
					demand = c.low
				}
				if h.unready, h.lost = 0, c.lost; minute >= c.from && minute < c.until {
					h.unready = c.unready
				}
				if h.stub.set("shadow", 10*float64(c.with)/0.8); minute > 0 {
					h.evidence(t).know(h.now, goodDays(h.now, map[bool]float64{true: 6000}[forecast && minute < c.back], 60000))
				}
				if h.minute(t, minute, demand).Action == "hold_not_ready" {
					held++
				}
				counts = append(counts, h.count())
			}
			if forecast != (held == 0) || counts[c.back-1] != map[bool]int32{true: c.with, false: c.without}[forecast] || counts[49] != c.without {
				t.Errorf("%s, a forecast %v: %v, held %d times; want %d pods at the end", name, forecast, counts, held, c.without)
			}
		}
	}
}

// The same for a release, another writer and the allowlist, from minute 10 to minute 19. A forecast asks for seven then, and the target has them: it wants
// nothing that could be held. But without the forecast there are six pods, and the sixth one would leave in minute 15 if nothing held it. In minute 20 the
// evidence turns against the forecast, and the demand comes back in part. So the headroom keeps the sixth pod, as it does without a forecast.
func TestAPodThatSomethingElseWouldHaveKeptStays(t *testing.T) {
	for name, want := range map[string]int32{"nothing": 5, "a release": 6, "another writer": 6, "the allowlist": 6} {
		for _, forecast := range []bool{false, true} {
			h, counts := newHeldTarget(t, 6, func(*autoscalerv1alpha1.PredictiveAutoscaler) {}), []int32{}
			for minute := range 45 {
				demand := 5.5
				if minute >= 20 {
					demand = 4.6
				} else if minute >= 10 {
					demand = 4.1
				}
				if h.stub.set("shadow", 87.5); minute > 0 { // 70 requests a second
					h.evidence(t).know(h.now, goodDays(h.now, map[bool]float64{true: 6000}[forecast && minute < 20], 60000))
				}
				if hold := holds[name]; hold != nil {
					hold(t, h, minute)
				}
				if d := h.minute(t, minute, demand); forecast && minute > 0 && minute < 20 && d.DesiredReplicas != 7 {
					t.Fatalf("setup: %s, minute %d: %+v", name, minute, d)
				}
				counts = append(counts, h.count())
			}
			if forecast && counts[19] != 7 || counts[44] != want {
				t.Errorf("%s, a forecast %v: %v, want %d pods at the end", name, forecast, counts, want)
			}
		}
	}
}

// Forecasts are used, and nothing but the policy decides: all pods are Ready, and every write works. Then the target does at every decision what the
// virtual fleet with the forecast does under the same verdicts, which is the target in the report: the demand moves, falls for long, or is not known,
// forecasts come or not, and the evidence is for them or against them.
func TestTheTargetDoesWhatTheVirtualFleetWithTheForecastDoes(t *testing.T) {
	calculates(t)
	seen, hundred := map[string]int{}, int32(100)
	for seed := range int64(3) {
		rng := rand.New(rand.NewSource(seed))
		one := func(n int) bool { return rng.Intn(n) == 0 }
		p := policyParams{Min: 1 + rng.Int31n(3), Max: 60, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 4, MaxExtraPercent: 100,
			DemandMemorySeconds: []int32{0, 180, 600}[seed%3], DecisionIntervalSeconds: 60}
		extra := int32(p.MaxExtraReplicas)
		m := newMovingDemand(t, 120, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.MinReplicas, a.Spec.MaxReplicas, a.Spec.Behavior.ScaleDown.DemandMemorySeconds = p.Min, p.Max, &p.DemandMemorySeconds
			a.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: &extra, MaxPercent: &hundred}
		})
		m.r.CentralForecastUse = true
		scaleTo(t, m.v2Fixture, 10)
		var pair shadowPair
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return m.now }}
		need, goal, ratio, good, silent, blind := 10.0, 10.0, 1.0, true, 0, 0
		for minute := range 900 {
			if one(40) {
				goal = 2 + 45*rng.Float64()
			}
			if need += max(-2, min(2, goal-need)); one(8) {
				ratio = 0.7 + 0.7*rng.Float64()
			}
			if one(25) {
				good = !good
			}
			if silent = max(0, silent-1); one(60) {
				silent = 1 + rng.Intn(20)
			}
			if blind = max(0, blind-1); one(150) {
				blind = 1 + rng.Intn(8)
			}
			if m.rpm.Store(600 * need * (1 + 0.01*rng.NormFloat64())); blind > 0 {
				m.rpm.Store(-1.0)
			}
			if m.stub.set("shadow", 10*need*ratio/0.8); silent > 0 {
				m.stub.set("status:503", 0)
			}
			if minute > 0 {
				m.evidence(t).know(m.now, goodDays(m.now, map[bool]float64{true: 6000}[good], 60000))
			}
			m.at(10 + 60*minute)
			if minute == 0 {
				pair = shadowPair{without: newShadowFleet(m.now, 10), with: newShadowFleet(m.now, 10)}
			}
			d := m.next(t)

			var rate, forecast *float64
			if d.TelemetryStatus == "measured" {
				rate = &d.CurrentRPM
			}
			c := d.V2.Central
			if c.Use {
				forecast = d.V2.BaseWindowMaxRPS
			}
			unaware := pair.with.state
			unaware.demand.samples, unaware.asked = slices.Clone(unaware.demand.samples), slices.Clone(unaware.asked)
			if r.policyStep(&unaware, p, pair.with.count, rate, forecast, nil).Applied > d.AppliedReplicas {
				seen["scale-downs that take pods of a forecast"]++
			}
			pair.leave = c.Reason == "NoNetBenefit" || c.Reason == "EvidenceCollecting"
			if pair.decide(r, p, time.Minute, rate, forecast); d.AppliedReplicas != pair.with.count || c.VirtualReplicas != pair.without.count {
				t.Fatalf("seed %d, minute %d: %s from %d to %d (asked for %d, %s); the virtual fleet with the forecast has %d. Without: %d, and %d here",
					seed, minute, d.Action, d.CurrentReplicas, d.AppliedReplicas, d.DesiredReplicas, c.Reason, pair.with.count, c.VirtualReplicas,
					pair.without.count)
			}
			if n := m.counted(); n != nil && *n != pair.without.count {
				t.Fatalf("seed %d, minute %d: %d pods without forecasts, and the virtual fleet without them has %d", seed, minute, *n, pair.without.count)
			}
			if seen[c.Reason]++; pair.with.count > pair.without.count {
				seen["more pods with the forecast"]++
			}
			if m.now = m.now.Add(5 * time.Second); one(3) { // an event, such as that of the write: it is too early for the next decision, and nothing changes
				if _, err := m.r.Reconcile(context.Background(), m.req); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for what, least := range map[string]int{"scale-downs that take pods of a forecast": 10, "NetBenefit": 300, "NoNetBenefit": 300, "ForecastMissing": 50,
		"RateUnavailable": 5, "more pods with the forecast": 500} {
		if seen[what] < least {
			t.Errorf("setup: only %d times %q: %v", seen[what], what, seen)
		}
	}
}

// Hours of whole reconciles: a demand that moves, forecasts that come or not and may be used or not, times without a rate, somebody who scales the target,
// pods that are not Ready, writes that fail, restarts, other settings, forecasting that is switched off, and an operator that is away. Every decision is
// the one of policyStep. The count of the virtual fleet comes from a model, and so does the one that the target would have without forecasts: each time
// anew, from all its decisions since something else than the policy had a say. No pod is removed that the highest rate of the demand memory needs.
func TestReconcileIsThePolicyStepForHours(t *testing.T) {
	calculates(t)
	seen, no, hundred := map[string]int{}, false, int32(100)
	copied := func(s *scaleState) *scaleState {
		c := *s
		c.demand.samples, c.asked = slices.Clone(s.demand.samples), slices.Clone(s.asked)
		return &c
	}
	for seed := range int64(5) {
		rng := rand.New(rand.NewSource(seed))
		one := func(n int) bool { return rng.Intn(n) == 0 }
		interval, memory := []int32{60, 60, 120}[rng.Intn(3)], []int32{0, 180, 600, 600, 3600}[seed]
		p := policyParams{Min: int32(1 + rng.Intn(4)), Max: int32(12 + rng.Intn(30)), CapacityRPM: 600, HeadroomPercent: []int32{10, 20, 30}[rng.Intn(3)],
			MaxExtraReplicas: int64(1 + rng.Intn(5)), MaxExtraPercent: 100, DemandMemorySeconds: memory, DecisionIntervalSeconds: interval}
		extra := int32(p.MaxExtraReplicas)
		m := newMovingDemand(t, 120, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Prediction.SampleIntervalSeconds, a.Spec.Prediction.UpdateIntervalSeconds = &interval, interval
			a.Spec.MinReplicas, a.Spec.MaxReplicas = p.Min, p.Max
			a.Spec.Prediction.PredictiveExtra = &autoscalerv1alpha1.PredictiveExtra{MaxReplicas: &extra, MaxPercent: &hundred}
			a.Spec.Behavior.ScaleDown = &autoscalerv1alpha1.ScaleDownBehavior{HeadroomPercent: &p.HeadroomPercent, DemandMemorySeconds: &memory}
		})
		m.r.CentralForecastUse = seed != 3
		var answer error // to a write of the count
		onScaleWrite(m.r, func(apply func() error) error {
			if answer != nil {
				return answer
			}
			return apply()
		})

		// The model: the state of the target, and of the fleet of the policy without forecasts, which begins at the target's count (0: with the next decision).
		type decided struct {
			at                              time.Time
			p                               policyParams
			state                           *scaleState // of the target, before it
			before, unready, desired, alone int32       // the target's pods, those that are not Ready, what is asked for, and what the rate alone asks for
			rate                            *float64
		}
		now := time.Time{}
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		fresh := func() *scaleState { return &scaleState{lastScaleUp: m.now, lastScaleDown: m.now} }
		target, fleet, count, measured := fresh(), fresh(), int32(0), time.Time{}
		var past []decided // since something else than the policy had a say
		withoutForecasts := func() (n *int32) {
			var state *scaleState
			for _, d := range past {
				if n == nil && d.desired > d.alone { // the first forecast that asks for more
					n, state = &d.before, copied(d.state)
				}
				if n != nil {
					now = d.at
					step := r.policyStep(state, d.p, *n, d.rate, nil, nil)
					if d.unready > 0 && *n-d.unready <= step.Reactive && step.Desired < *n {
						step.Applied, state.belowCurrentSince = *n, time.Time{} // held for readiness
					}
					n = &step.Applied
				}
			}
			now = m.now
			return n
		}

		rates := map[time.Time]float64{}
		need, silent, blind, off, good, unready, failing := 3+10*rng.Float64(), 0, 0, 0, true, 0, 0
		for step := 0; step < 700; step++ {
			if one(120) {
				step += 1 + rng.Intn(12) // the operator is away
			}
			m.at(10 + int(interval)*step)
			now = m.now
			if one(60) {
				need = 1 + float64(p.Max)*0.9*rng.Float64()
			} else if one(12) {
				need = max(1, need*(0.8+0.4*rng.Float64()))
			}
			if one(25) {
				silent = 1 + rng.Intn(30)
			}
			if one(120) {
				blind = 1 + rng.Intn(8)
			}
			if off == 0 && one(150) {
				off = 1 + rng.Intn(30)
			}
			if one(20) {
				good = !good
			}
			if one(150) {
				unready = 1 + rng.Intn(10)
			}
			if one(60) {
				failing, answer = 1+rng.Intn(6), []error{refusedWrite, staleWrite, lostAnswer}[rng.Intn(3)]
			}
			if failing == 0 {
				answer = nil
			}
			if one(150) {
				m.restart()
				target, fleet, past = fresh(), fresh(), nil
				seen["restarts"]++
			}
			before := m.count(t)
			if one(130) {
				setReplicas(t, m.r, m.req, int32(1+rng.Intn(int(p.Max))))
				if n := m.count(t); n != before {
					before, past = n, nil
				}
			}
			if one(250) {
				p.Max, count = p.Max+int32(1+rng.Intn(4)), 0
			}
			ready := before
			if unready > 0 {
				ready -= 1 + (before-1)/3
			}
			setReadyPods(t, m.r, m.req, int(ready))
			m.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
				if a.Spec.MaxReplicas, a.Spec.Prediction.Enabled = p.Max, nil; off > 0 {
					a.Spec.Prediction.Enabled = &no
				}
			})
			if e := m.r.of(m.req.NamespacedName.String()).central; e != nil && one(3) {
				e.know(m.now, goodDays(m.now, map[bool]float64{true: 6000}[good], 60000))
			}
			if m.rpm.Store(600 * need * (1 + 0.01*rng.NormFloat64())); blind > 0 {
				m.rpm.Store(-1.0)
			}
			if m.stub.set("shadow", need*10*(0.9+0.4*rng.Float64())/0.8); silent > 0 {
				m.stub.set("status:503", 0)
			}
			m.r.of(m.req.NamespacedName.String()).v2LastOrigin = 0
			d := m.next(t)

			var rate, forecast *float64
			if d.TelemetryStatus == "measured" {
				rate, rates[m.now] = &d.CurrentRPM, d.CurrentRPM
			}
			if rate == nil != (blind > 0) || (d.V2 == nil) != (off > 0) {
				t.Fatalf("setup: seed %d, step %d: %+v", seed, step, d)
			}
			leave := false
			if off == 0 {
				if count == 0 {
					count, fleet = before, fresh()
				}
				known, outage := rate, m.pa(t).Status.CentralForecast.InOutage
				if outage {
					known = nil
				}
				if known != nil { // after five minutes without a rate that fleet waits a new window
					if m.now.Sub(measured) > centralMaxGap {
						fleet.belowCurrentSince = time.Time{}
					}
					measured = m.now
				}
				count = r.policyStep(fleet, p, count, known, nil, nil).Applied
				if d.V2.Central.VirtualReplicas != count {
					t.Fatalf("seed %d, step %d: the policy without forecasts has %d, the model %d", seed, step, d.V2.Central.VirtualReplicas, count)
				}
				if d.V2.Central.Use {
					forecast = d.V2.BaseWindowMaxRPS
				}
				leave = m.r.CentralForecastUse && !outage && (d.V2.Central.Reason == "NoNetBenefit" || d.V2.Central.Reason == "EvidenceCollecting")
			}
			free, alone := r.policyStep(copied(target), p, before, rate, forecast, nil), r.policyStep(copied(target), p, before, rate, nil, nil)
			past = append(past, decided{m.now, p, copied(target), before, before - ready, free.Desired, alone.Desired, rate})
			limit := withoutForecasts()
			if n := m.counted(); n != nil && (limit == nil || *n != *limit) {
				t.Fatalf("seed %d, step %d: %d pods without forecasts, which is not what the model has", seed, step, *n)
			}
			if !leave || rate == nil {
				limit = nil
			}
			after := copied(target)
			want := r.policyStep(after, p, before, rate, forecast, limit)
			switch held := ready < before && ready <= want.Reactive && want.Desired < before; {
			case held:
				if m.counted() != nil {
					seen["holds for readiness with a count"]++
				}
				after.lastScaleDown, after.belowCurrentSince = target.lastScaleDown, time.Time{}
				want.Applied = before
			case want.Applied != before && answer != nil:
				if answer != lostAnswer { // nothing was written, and no wait begins
					after.lastScaleUp, after.lastScaleDown, after.belowCurrentSince = target.lastScaleUp, target.lastScaleDown, target.belowCurrentSince
				}
				want.Applied, past = before, nil
				seen["writes that fail"]++
			}
			target = after
			if d.CurrentReplicas != before || d.DesiredReplicas != want.Desired || d.AppliedReplicas != want.Applied || m.count(t) != want.Applied {
				t.Fatalf("seed %d, step %d: %s from %d to %d (asked for %d), want %d (%d); without forecasts %d, limited %v, central %+v", seed, step, d.Action, before,
					d.AppliedReplicas, d.DesiredReplicas, want.Applied, want.Desired, count, limit != nil, d.V2)
			}
			if want.Applied < before {
				peak := *rate
				for at, rpm := range rates {
					if m.now.Sub(at) < time.Duration(memory)*time.Second {
						peak = math.Max(peak, rpm)
					}
				}
				if most := min(p.Max, int32(math.Ceil(peak/600))); want.Applied < min(before, most) {
					t.Fatalf("seed %d, step %d: from %d to %d, and the highest rate of the memory needs %d", seed, step, before, want.Applied, most)
				}
				seen["scale-downs"]++
			}
			if limit != nil && free.Applied != want.Applied {
				seen["pods of a forecast that leave"]++
			}
			if leave && rate != nil && before > count && limit == nil {
				seen["pods of somebody else that stay"]++
			}
			silent, blind, off, unready, failing = max(0, silent-1), max(0, blind-1), max(0, off-1), max(0, unready-1), max(0, failing-1)
		}
	}
	for what, least := range map[string]int{"pods of a forecast that leave": 5, "pods of somebody else that stay": 20, "scale-downs": 50, "restarts": 10,
		"holds for readiness with a count": 10, "writes that fail": 5} {
		if seen[what] < least {
			t.Errorf("setup: only %d times %s: %v", seen[what], what, seen)
		}
	}
}
