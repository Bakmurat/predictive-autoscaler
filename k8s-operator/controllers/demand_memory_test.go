package controllers

import (
	"context"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

func setDemandMemory(t *testing.T, f *v2Fixture, seconds int32) {
	t.Helper()
	a := f.pa(t)
	if a.Spec.Behavior == nil {
		a.Spec.Behavior = &autoscalerv1alpha1.BehaviorConfig{}
	}
	if a.Spec.Behavior.ScaleDown == nil {
		a.Spec.Behavior.ScaleDown = &autoscalerv1alpha1.ScaleDownBehavior{}
	}
	a.Spec.Behavior.ScaleDown.DemandMemorySeconds = &seconds
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
}

func TestDemandMemory(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	const w = 600 * time.Second
	var m demandMemory
	check := func(s int, rpm float64, complete bool) {
		t.Helper()
		if p, c := m.peak(at(s)); p != rpm || c != complete {
			t.Fatalf("at %d: peak %v complete %v, want %v %v", s, p, c, rpm, complete)
		}
	}
	check(0, 0, false)
	m.remember(at(0), 900, w)
	m.remember(at(60), 100, w)
	m.remember(at(120), 300, w)
	check(120, 900, false)
	m.remember(at(599), 50, w)
	check(599, 900, false)
	m.remember(at(600), 50, w) // the first sample is exactly one window old: gone
	check(600, 300, true)
	if len(m.samples) != 2 {
		t.Fatalf("dominated samples are kept: %+v", m.samples)
	}
	m.remember(at(660), 50, 2*w) // a longer window: rates before 60 s are gone already, so it is incomplete until 1260 s
	check(660, 300, false)
	m.remember(at(1259), 50, 2*w)
	check(1259, 300, false)
	m.remember(at(1260), 50, 2*w)
	check(1260, 300, true)
	m.remember(at(1300), 50, 0)
	if m.window != 0 || m.samples != nil || !m.since.IsZero() {
		t.Fatalf("switched off, the memory must be empty: %+v", m)
	}
}

func TestScaleDownFloor(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	mem := func(peak float64, complete bool) *demandMemory {
		since := now
		if complete {
			since = now.Add(-600 * time.Second)
		}
		return &demandMemory{samples: []demandSample{{now, peak}}, since: since, window: 600 * time.Second}
	}
	for name, tc := range map[string]struct {
		m                      *demandMemory
		headroom, current, max int32
		want                   int32
	}{
		"off: the headroom floor at the current rate": {&demandMemory{}, 10, 9, 12, 2},
		"off, no headroom: no floor":                  {&demandMemory{}, 0, 9, 12, 0},
		"peak with headroom":                          {mem(2700, true), 10, 9, 12, 5},
		"peak above a boundary with headroom":         {mem(2701, true), 10, 9, 12, 6},
		"peak without headroom":                       {mem(2701, true), 0, 9, 12, 5},
		"peak capped at the maximum":                  {mem(60000, true), 10, 9, 7, 7},
		"peak without headroom capped":                {mem(60000, true), 0, 9, 7, 7},
		"incomplete: the current count":               {mem(600, false), 10, 9, 12, 9},
		"incomplete: a lowered maximum still applies": {mem(600, false), 10, 9, 7, 7},
	} {
		if got := scaleDownFloor(tc.m, now, 1000, 600, tc.headroom, tc.current, tc.max); got != tc.want {
			t.Errorf("%s: floor %d, want %d", name, got, tc.want)
		}
	}
}

func TestDemandMemoryDefaultsToOff(t *testing.T) {
	var s autoscalerv1alpha1.PredictiveAutoscalerSpec
	if s.ScaleDownDemandMemorySeconds() != 0 {
		t.Fatal("the demand memory must be opt-in")
	}
	s.Behavior = &autoscalerv1alpha1.BehaviorConfig{ScaleDown: &autoscalerv1alpha1.ScaleDownBehavior{}}
	if s.ScaleDownDemandMemorySeconds() != 0 {
		t.Fatal("an absent field must be off")
	}
}

func TestAChangedQueryForgetsTheDemand(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "6000")
	setDemandMemory(t, f, 900)
	f.reconcile(t)
	key := f.req.NamespacedName.String()
	if p, _ := f.r.scaleStates[key].demand.peak(f.now); p != 6000 {
		t.Fatalf("remembered %v", p)
	}
	a := f.pa(t)
	a.Spec.Metrics.Requests.Source = &autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus,
		Query: `sum(rate(other_requests_total{app="{{ .Name }}"}[1m]))`}
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	vmServer(t, rateBody(t, "600"), 200)
	f.at(310)
	f.reconcile(t)
	m := &f.r.scaleStates[key].demand
	if p, complete := m.peak(f.now); p != 600 || complete || !m.since.Equal(f.now) {
		t.Fatalf("the previous query's rates are still remembered: %+v", m)
	}
}
