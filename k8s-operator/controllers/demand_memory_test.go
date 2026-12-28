package controllers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
	const iv = 300 * time.Second // the steps below are no gaps on a 300 s grid (TestAGapRestartsTheDemandMemory)
	check(0, 0, false)
	m.remember(at(0), 900, w, iv)
	m.remember(at(60), 100, w, iv)
	m.remember(at(120), 300, w, iv)
	check(120, 900, false)
	m.remember(at(599), 50, w, iv)
	check(599, 900, false)
	m.remember(at(600), 50, w, iv) // the first sample is exactly one window old: gone
	check(600, 300, true)
	if len(m.samples) != 2 {
		t.Fatalf("dominated samples are kept: %+v", m.samples)
	}
	m.remember(at(660), 50, 2*w, iv) // a longer window: rates before 60 s are gone already, so it is incomplete until 1260 s
	check(660, 300, false)
	m.remember(at(1259), 50, 2*w, iv)
	check(1259, 300, false)
	m.remember(at(1260), 50, 2*w, iv)
	check(1260, 300, true)
	m.remember(at(1300), 50, 0, iv)
	if m.window != 0 || m.samples != nil || !m.since.IsZero() {
		t.Fatalf("switched off, the memory must be empty: %+v", m)
	}
}

// What the rate was while it could not be measured is not known, so the memory covers its window only from the next
// measurement on. One missing measurement is no gap, whatever the grid and the time a decision takes; two in a row are.
func TestAGapRestartsTheDemandMemory(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	const window = time.Hour
	for _, tc := range []struct {
		interval, gap int
		restarts      bool
	}{
		{60, 60, false}, {60, 125, false}, {60, 150, false}, {60, 175, true},
		{120, 120, false}, {120, 250, false}, {120, 350, true},
		{300, 300, false}, {300, 610, false}, {300, 890, true}, {300, 7200, true},
	} {
		interval, gap := time.Duration(tc.interval)*time.Second, time.Duration(tc.gap)*time.Second
		var m demandMemory
		now := t0
		for ; now.Before(t0.Add(2 * window)); now = now.Add(interval) {
			m.remember(now, 900, window, interval)
		}
		now = now.Add(gap - interval)
		m.remember(now, 100, window, interval)
		peak, complete := m.peak(now)
		if complete == tc.restarts || m.since.Equal(now) != tc.restarts {
			t.Errorf("%d s after the last measurement on the %d s grid: complete %v, since %v", tc.gap, tc.interval, complete, m.since)
		}
		if want := map[bool]float64{true: 900, false: 100}[gap < window]; peak != want { // samples inside the window stay
			t.Errorf("%d s on the %d s grid: peak %v, want %v", tc.gap, tc.interval, peak, want)
		}
		if !tc.restarts {
			continue
		}
		for end := now.Add(window); now.Before(end); now = now.Add(interval) {
			m.remember(now, 100, window, interval)
			if _, complete := m.peak(now); complete {
				t.Fatalf("complete %v after the gap, before a whole window", now.Sub(end.Add(-window)))
			}
		}
		m.remember(now, 100, window, interval)
		if peak, complete := m.peak(now); !complete || peak != 100 {
			t.Errorf("a whole window after the gap: peak %v complete %v", peak, complete)
		}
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
	n := int32Ptr
	for name, tc := range map[string]struct {
		m                      *demandMemory
		headroom, current, max int32
		without                *int32 // the count of the policy without forecasts, in a decision that uses none
		want                   int32
	}{
		"off: the headroom floor at the current rate": {&demandMemory{}, 10, 9, 12, nil, 2},
		"off, no headroom: no floor":                  {&demandMemory{}, 0, 9, 12, nil, 0},
		"peak with headroom":                          {mem(2700, true), 10, 9, 12, nil, 5},
		"peak above a boundary with headroom":         {mem(2701, true), 10, 9, 12, nil, 6},
		"peak without headroom":                       {mem(2701, true), 0, 9, 12, nil, 5},
		"peak capped at the maximum":                  {mem(60000, true), 10, 9, 7, nil, 7},
		"peak without headroom capped":                {mem(60000, true), 0, 9, 7, nil, 7},
		"incomplete: the current count":               {mem(600, false), 10, 9, 12, nil, 9},
		"incomplete: a lowered maximum still applies": {mem(600, false), 10, 9, 7, nil, 7},

		"without forecasts there are fewer than the headroom asks for": {mem(2701, true), 10, 9, 12, n(5), 5},
		"there are as many": {mem(2701, true), 10, 9, 12, n(6), 6},
		"there are more":    {mem(2701, true), 10, 9, 12, n(8), 6},
		"there are fewer than the peak of the last minutes needs":          {mem(2701, true), 10, 9, 12, n(4), 5},
		"no headroom: the peak alone counts":                               {mem(2701, true), 0, 9, 12, n(4), 5},
		"above the maximum":                                                {mem(60000, true), 10, 9, 7, n(20), 7},
		"incomplete: what the others have does not matter":                 {mem(600, false), 10, 9, 12, n(2), 9},
		"off: fewer than the headroom at the current rate asks for":        {&demandMemory{}, 40, 9, 12, n(2), 2},
		"off: the need at the current rate is the decision's, not a floor": {&demandMemory{}, 10, 9, 12, n(1), 1},
	} {
		if got := scaleDownFloor(tc.m, now, 1000, 600, tc.headroom, tc.current, tc.max, tc.without); got != tc.want {
			t.Errorf("%s: floor %d, want %d", name, got, tc.want)
		}
	}
}

// Ten minutes when nothing is said, at whatever level it is not said; what is written wins, 0 too.
func TestTheDemandMemoryIsTenMinutesUnlessWritten(t *testing.T) {
	zero, five := int32(0), int32(300)
	for i, c := range []struct {
		behavior *autoscalerv1alpha1.BehaviorConfig
		want     int32
	}{
		{nil, 600}, {&autoscalerv1alpha1.BehaviorConfig{}, 600}, {&autoscalerv1alpha1.BehaviorConfig{ScaleDown: &autoscalerv1alpha1.ScaleDownBehavior{}}, 600},
		{&autoscalerv1alpha1.BehaviorConfig{ScaleDown: &autoscalerv1alpha1.ScaleDownBehavior{DemandMemorySeconds: &zero}}, 0},
		{&autoscalerv1alpha1.BehaviorConfig{ScaleDown: &autoscalerv1alpha1.ScaleDownBehavior{DemandMemorySeconds: &five}}, 300},
	} {
		if got := (autoscalerv1alpha1.PredictiveAutoscalerSpec{Behavior: c.behavior}).ScaleDownDemandMemorySeconds(); got != c.want {
			t.Errorf("%d: %d seconds, want %d", i, got, c.want)
		}
	}
}

// The same dip for an autoscaler that says nothing about the memory, for one that writes ten minutes, and for one that writes 0.
func TestAShortDipRemovesNoPodsUnlessTheMemoryIsOff(t *testing.T) {
	for name, c := range map[string]struct {
		written *int32
		want    []int32 // the count after each minute of low demand: the high rate is forgotten in the tenth, and five more have to pass
	}{
		"nothing is written": {nil, []int32{10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 8, 8}},
		"600 is written":     {int32Ptr(600), []int32{10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 8, 8}},
		"0 is written":       {int32Ptr(0), []int32{10, 10, 10, 10, 10, 8, 8, 6, 6, 4, 4, 2, 2, 2, 2, 2}},
	} {
		f := v2Harness(t, autoscalerv1alpha1.ModeActive, "6000")
		setCadence(t, f, 60, 60)
		a := f.pa(t)
		a.Spec.Behavior.ScaleDown = &autoscalerv1alpha1.ScaleDownBehavior{DemandMemorySeconds: c.written}
		if err := f.r.Update(context.Background(), a); err != nil {
			t.Fatal(err)
		}
		minute := 0
		run := func() int32 {
			f.at(10 + 60*minute)
			minute++
			return f.reconcile(t).AppliedReplicas
		}
		for minute < 20 { // the waits of a fresh start are over, and the memory spans its ten minutes
			if got := run(); got != 10 {
				t.Fatalf("%s: setup, minute %d: %d replicas", name, minute, got)
			}
		}
		vmServer(t, rateBody(t, "600"), 200)
		var got []int32
		for range c.want {
			got = append(got, run())
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: %v after each minute, want %v", name, got, c.want)
		}
	}
}

// What docs/upgrading.md says about pods that stay for longer than the ten minutes, and about a lower maximum meanwhile: a minute of
// low demand after the other, and the first one that removes pods.
func TestTheUpgradeGuideSaysHowLongPodsCanStay(t *testing.T) {
	calculates(t)
	said := strings.Join(strings.Fields(upgradeSection(t, "A scale-down remembers ten minutes (the CRD stays the same)")), " ")
	for _, want := range []string{"The ten minutes begin again when the operator restarts, and when two measurements in a row are missing",
		"A single missing measurement begins the last five minutes again", "no pod is removed for as long as it goes on",
		"A lower `maxReplicas` is not held back by missing measurements", "the first one five to ten minutes later",
		"an operator that restarts more often than that does not lower the count at all"} {
		if !strings.Contains(said, want) {
			t.Errorf("the guide does not say %q", want)
		}
	}
	const never = -1
	every := func(n int, minutes ...int) func(int) bool {
		return func(m int) bool { return slices.Contains(minutes, m%n) }
	}
	for name, c := range map[string]struct {
		missing, restart func(minute int) bool
		max              int32
		want             int
	}{
		"nothing happens":                                  {nil, nil, 12, 14}, // the tenth minute forgets the peak, and five more have to pass
		"one measurement is missing":                       {every(99, 5), nil, 12, 14},
		"two in a row are missing":                         {every(99, 5, 6), nil, 12, 7 + 15},
		"the operator restarts":                            {nil, every(99, 5), 12, 5 + 15},
		"two in a row are missing every eight minutes":     {every(8, 6, 7), nil, 12, never},
		"the operator restarts every nine minutes":         {nil, every(9, 8), 12, never},
		"a lower maximum":                                  {nil, nil, 6, 5},
		"a lower maximum, two missing every eight minutes": {every(8, 2, 3), nil, 6, 5},
		"a lower maximum, and a restart":                   {nil, every(99, 0), 6, 10},
		"a lower maximum, a restart every nine minutes":    {nil, every(9, 4), 6, never},
		"one measurement is missing every six minutes":     {every(6, 5), nil, 12, never},
	} {
		f := v2Harness(t, autoscalerv1alpha1.ModeActive, "6000")
		setCadence(t, f, 60, 60)
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) {
			a.Spec.Behavior.ScaleDown = nil
		})
		minute := 0
		run := func() int32 {
			f.at(10 + 60*minute)
			minute++
			return f.reconcile(t).AppliedReplicas
		}
		for minute < 12 {
			run()
		}
		f.edit(t, func(a *autoscalerv1alpha1.PredictiveAutoscaler) { a.Spec.MaxReplicas = c.max })
		got := never
		for m := 0; m < 30 && got == never; m++ {
			if c.restart != nil && c.restart(m) {
				f.r.memories = nil
			}
			if c.missing != nil && c.missing(m) {
				vmServer(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
			} else {
				vmServer(t, rateBody(t, "600"), 200)
			}
			if run() < 10 {
				got = m
			}
		}
		if got != c.want {
			t.Errorf("%s: the first pods go in minute %d, want %d", name, got, c.want)
		}
	}
}

func TestAChangedQueryForgetsTheDemand(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "6000")
	setDemandMemory(t, f, 900)
	f.reconcile(t)
	key := f.req.NamespacedName.String()
	if p, _ := f.r.of(key).scale.demand.peak(f.now); p != 6000 {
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
	m := &f.r.of(key).scale.demand
	if p, complete := m.peak(f.now); p != 600 || complete || !m.since.Equal(f.now) {
		t.Fatalf("the previous query's rates are still remembered: %+v", m)
	}
}

// Through Reconcile, with the decision interval each path really keeps: 60 s on the legacy path, the grid on the other.
// After an outage as long as the memory, the first low rate is all that is left in it: no scale-down for a whole window.
func TestAnOutageOfTheMetricsRestartsTheDemandMemory(t *testing.T) {
	const empty = `{"status":"success","data":{"resultType":"vector","result":[]}}`
	for _, tc := range []struct {
		engine           string
		interval, memory int
	}{{autoscalerv1alpha1.EngineLegacyLSTM, 60, 600}, {autoscalerv1alpha1.EngineStatistical, 300, 1500}} {
		t.Run(tc.engine, func(t *testing.T) {
			f := v2Harness(t, autoscalerv1alpha1.ModeActive, "6000")
			if tc.engine == autoscalerv1alpha1.EngineLegacyLSTM {
				ml := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
				t.Cleanup(ml.Close)
				t.Setenv("ML_API_URL", ml.URL)
			}
			a := f.pa(t)
			a.Spec.Prediction.Engine = tc.engine
			if err := f.r.Update(context.Background(), a); err != nil {
				t.Fatal(err)
			}
			setDemandMemory(t, f, int32(tc.memory))
			step := 0
			run := func(body string, n int) (d decisionRecord) {
				vmServer(t, body, 200)
				for ; n > 0; n-- {
					f.at(10 + step*tc.interval)
					step++
					d = f.reconcile(t)
				}
				return d
			}
			memory := func() *demandMemory { return &f.r.of(f.req.NamespacedName.String()).scale.demand }
			windows := tc.memory / tc.interval
			run(rateBody(t, "6000"), 2*windows)
			since := memory().since
			run(empty, 1)
			if run(rateBody(t, "6000"), 1); !memory().since.Equal(since) {
				t.Fatalf("one missing measurement is no gap: since %v, was %v", memory().since, since)
			}
			run(empty, windows)
			for i := 0; i < windows; i++ {
				if d := run(rateBody(t, "600"), 1); d.Action != "hold_headroom" || d.AppliedReplicas != 10 {
					t.Fatalf("measurement %d after the outage: %+v", i+1, d)
				}
			}
			run(rateBody(t, "600"), 300/tc.interval) // the memory spans its window: now the ordinary 5 minutes
			if d := run(rateBody(t, "600"), 1); d.Action != "scale_down" || d.AppliedReplicas != 8 {
				t.Fatalf("after the window and the stabilization: %+v", d)
			}
		})
	}
}

// The virtual fleets of the central forecast's evidence decide as often as the target does: decisions 300 s apart are no
// gap for them either, and an outage is one.
func TestTheVirtualFleetsMeasureGapsByTheTargetsInterval(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	a := f.pa(t)
	a.Spec.Behavior.CentralForecast = &autoscalerv1alpha1.CentralForecastBehavior{ShortageCost: 120}
	if err := f.r.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	setCadence(t, f, 120, 120)
	setDemandMemory(t, f, 900)
	since := func(at int, body string) []time.Time {
		vmServer(t, body, 200)
		f.at(at)
		f.reconcile(t)
		e := f.evidence(t)
		return []time.Time{f.r.of(f.req.NamespacedName.String()).scale.demand.since, e.fleets.without.state.demand.since,
			e.fleets.with.state.demand.since}
	}
	for _, at := range []int{10, 130, 250, 490, 610} { // the measurement at 370 s is missing: one missing is no gap
		for i, got := range since(at, rateBody(t, "3000")) {
			if want := v2Origin.Add(10 * time.Second); !got.Equal(want) {
				t.Fatalf("memory %d, %d s after the origin: measured since %v, want %v", i, at, got, want)
			}
		}
	}
	for at := 730; at <= 850; at += 120 {
		since(at, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
	}
	for i, got := range since(970, rateBody(t, "3000")) {
		if !got.Equal(f.now) {
			t.Fatalf("memory %d after an outage: measured since %v, want %v", i, got, f.now)
		}
	}
}

// An autoscaler that was deleted leaves nothing behind for one created again under its name: neither when a reconcile
// saw it missing nor when the new object is the first thing seen.
func TestARecreatedAutoscalerStartsWithAFreshScaleState(t *testing.T) {
	for _, seen := range []bool{true, false} {
		t.Run(fmt.Sprintf("the deletion was seen %v", seen), func(t *testing.T) {
			f := v2Harness(t, autoscalerv1alpha1.ModeActive, "6000")
			setDemandMemory(t, f, 900)
			key := f.req.NamespacedName.String()
			a := f.pa(t)
			a.UID = "first"
			if err := f.r.Update(context.Background(), a); err != nil {
				t.Fatal(err)
			}
			f.reconcile(t) // scales up to 10
			f.at(310)
			f.reconcile(t)
			f.r.of(key).retryAt = f.now.Add(failedWriteRetry)
			a = f.pa(t)
			if err := f.r.Delete(context.Background(), a); err != nil {
				t.Fatal(err)
			}
			if seen {
				if _, err := f.r.Reconcile(context.Background(), f.req); err != nil {
					t.Fatal(err)
				}
				for i, v := 0, reflect.ValueOf(f.r).Elem(); i < v.NumField(); i++ {
					if m := v.Field(i); m.Kind() == reflect.Map && m.Type().Key().Kind() == reflect.String && m.MapIndex(reflect.ValueOf(key)).IsValid() {
						t.Errorf("%s keeps something for a deleted autoscaler", v.Type().Field(i).Name)
					}
				}
			}
			f.r.of(key).retryAt = time.Time{}
			fresh := &autoscalerv1alpha1.PredictiveAutoscaler{ObjectMeta: metav1.ObjectMeta{Name: a.Name, Namespace: a.Namespace, UID: "second"}, Spec: a.Spec}
			if err := f.r.Create(context.Background(), fresh); err != nil {
				t.Fatal(err)
			}
			vmServer(t, rateBody(t, "600"), 200)
			f.at(610)
			if d := f.reconcile(t); d.AppliedReplicas != 10 {
				t.Fatalf("the first decision of the new autoscaler: %+v", d)
			}
			st := f.r.of(key).scale
			if peak, complete := st.demand.peak(f.now); peak != 600 || complete || !st.demand.since.Equal(f.now) {
				t.Fatalf("the predecessor's rates are still remembered: %+v", st.demand)
			}
			if !st.lastScaleUp.Equal(f.now) || !st.lastScaleDown.Equal(f.now) {
				t.Fatalf("the holds must start again: %+v", st)
			}
		})
	}
}
