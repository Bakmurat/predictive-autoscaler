package controllers

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Same-policy replay for forecast contract v2: replayV2 runs a recorded sequence through the very decision functions
// Reconcile uses (v2PredictiveReplicas, unifiedDesired, headroomFloor/headroomEventual, calculateScaleDownTarget, the
// fresh-Active restart hold), and TestV2ReplayMatchesReconcile proves that Reconcile, driven step by step with the same
// inputs, decides the same. An offline evaluation can therefore replay recorded inputs (REPLAY_V2_IN) and get the
// operator's policy, not an approximation of it.
//
// Input JSON: {"min":1,"max":12,"capacity_rpm":600,"headroom_percent":10,"max_extra_replicas":2,"max_extra_percent":50,
//              "steps":[{"t":"RFC3339","rpm":3000,"upper_rps":42.5}, ...]}
// rpm null = the rate could not be measured (hold); upper_rps null = no eligible forecast (reactive only).
// Optional: demand_memory_seconds, and with it decision_interval_seconds, the time between two decisions (default 60). In a
// step, without: with the central forecast, in a decision that does not use it, the virtual_replicas_without of the ledger.
// When every step's t is RFC3339 the scale-down holds (post-upscale stabilization, below-current window, cooldown) run
// exactly on those step times (the reconciler's injected clock, which Reconcile's holds read too); otherwise t is a
// label and the steps are instantaneous. ml-engine/forecasting/policy_sim.py replays the same policy in the
// statistical service and is held to these decisions by testdata/v2-policy-parity.json.
// Output JSON: {"decisions":[{"t":...,"current":N,"reactive":N,"predictive":N|null,"cap_binding":bool,"desired":N,
//               "applied":N}, ...]}

type replayV2Step struct {
	T        string   `json:"t"`
	RPM      *float64 `json:"rpm"`
	UpperRPS *float64 `json:"upper_rps"`
	Without  *int32   `json:"without,omitempty"`
}

type replayV2Input struct {
	Min, Max            int32
	CapacityRPM         float64 `json:"capacity_rpm"`
	HeadroomPercent     int32   `json:"headroom_percent"`
	MaxExtraReplicas    int64   `json:"max_extra_replicas"`
	MaxExtraPercent     int64   `json:"max_extra_percent"`
	DemandMemorySeconds int32   `json:"demand_memory_seconds,omitempty"`
	DecisionInterval    int32   `json:"decision_interval_seconds,omitempty"`
	Steps               []replayV2Step
}

type replayV2Decision struct {
	T          string `json:"t"`
	Current    int32  `json:"current"`
	Reactive   int32  `json:"reactive"`
	Predictive *int32 `json:"predictive"`
	CapBinding bool   `json:"cap_binding"`
	Desired    int32  `json:"desired"`
	Applied    int32  `json:"applied"`
}

// replayV2 replays an Active autoscaler from a fresh state (as after a start: the restart hold applies) at `current`.
func replayV2(in replayV2Input, current int32) []replayV2Decision {
	r := &PredictiveAutoscalerReconciler{scaleStates: map[string]*scaleState{}}
	times, timed := make([]time.Time, len(in.Steps)), len(in.Steps) > 0
	for i, s := range in.Steps {
		t, err := time.Parse(time.RFC3339, s.T)
		times[i], timed = t, timed && err == nil
	}
	clock := time.Now()
	if timed {
		clock = times[0]
		r.Clock = func() time.Time { return clock } // exact step times: no wall-clock jitter at hold boundaries
	}
	state := r.getOrCreateScaleState("replay/v2")
	now := r.now()
	state.lastScaleUp, state.lastScaleDown = now, now // a fresh Active state
	policy := policyParams{Min: in.Min, Max: in.Max, CapacityRPM: in.CapacityRPM, HeadroomPercent: in.HeadroomPercent,
		MaxExtraReplicas: in.MaxExtraReplicas, MaxExtraPercent: in.MaxExtraPercent, DemandMemorySeconds: in.DemandMemorySeconds,
		DecisionIntervalSeconds: in.DecisionInterval}
	var out []replayV2Decision
	for i, s := range in.Steps {
		if timed {
			clock = times[i]
		}
		p := r.policyStep(state, policy, current, s.RPM, s.UpperRPS, s.Without)
		d := replayV2Decision{T: s.T, Current: current, Reactive: p.Reactive, Predictive: p.Predictive, CapBinding: p.CapBinding,
			Desired: p.Desired, Applied: p.Applied}
		out = append(out, d)
		current = d.Applied
	}
	return out
}

func f64(v float64) *float64 { return &v }

// The same sequence through Reconcile (stub service, injected clock) and through replayV2.
func TestV2ReplayMatchesReconcile(t *testing.T) {
	in := replayV2Input{Min: 1, Max: 12, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 2, MaxExtraPercent: 50,
		Steps: []replayV2Step{
			{T: "a", RPM: f64(3000), UpperRPS: f64(40)},   // R 5, P 4: reactive scale-up to 5
			{T: "b", RPM: f64(3000), UpperRPS: f64(1000)}, // P capped at 7
			{T: "c", RPM: f64(6000), UpperRPS: nil},       // untrusted: R 10
			{T: "d", RPM: f64(1200), UpperRPS: f64(30)},   // below current: held (stabilization)
			{T: "e", RPM: nil, UpperRPS: f64(500)},        // telemetry missing: hold whatever the forecast
			{T: "f", RPM: f64(7000), UpperRPS: f64(80)},   // R 12, P 8: max 12
			{T: "g", RPM: f64(600), UpperRPS: f64(1000)},  // R 1, P = 1 + min(2, ceil(50%)) = 2
		}}
	want := replayV2(in, 1)

	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	f.r.scaleStates = map[string]*scaleState{}
	for i, s := range in.Steps {
		f.at(10 + 300*i)
		if s.RPM != nil {
			vmServer(t, rateBody(t, formatRPM(*s.RPM)), 200)
		} else {
			vmServer(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 200)
		}
		if s.UpperRPS != nil {
			f.stub.set("eligible", *s.UpperRPS)
		} else {
			f.stub.set("collecting", 0)
		}
		d := f.reconcile(t)
		w := want[i]
		var gotP *int32
		if d.V2 != nil && d.V2.Accepted {
			gotP = d.V2.CappedReplicas
		}
		if d.CurrentReplicas != w.Current || d.ReactiveReplicas != w.Reactive || d.DesiredReplicas != w.Desired ||
			d.AppliedReplicas != w.Applied || (gotP == nil) != (w.Predictive == nil) || (gotP != nil && *gotP != *w.Predictive) ||
			(d.V2 != nil && d.V2.CapBinding != w.CapBinding) {
			t.Fatalf("step %s: Reconcile current %d reactive %d predictive %v desired %d applied %d; replay %+v (predictive %v)",
				s.T, d.CurrentReplicas, d.ReactiveReplicas, gotP, d.DesiredReplicas, d.AppliedReplicas, w, w.Predictive)
		}
	}
	if want[1].Desired != 7 || !want[1].CapBinding || want[3].Applied != 10 || want[4].Applied != 10 || want[5].Desired != 12 {
		t.Fatalf("replay expectations: %+v", want)
	}
}

// The timed form: steps carry the very times Reconcile runs at (v2Origin + 10 s + 300 s x i), so the scale-down holds,
// the below-current window, the cooldown and the gradual reduction are compared step by step, not just labels.
func TestV2TimedReplayMatchesReconcile(t *testing.T) {
	for _, memory := range []int32{0, 900} {
		t.Run(fmt.Sprintf("demandMemory%d", memory), func(t *testing.T) { timedReplayMatchesReconcile(t, memory) })
	}
}

func timedReplayMatchesReconcile(t *testing.T, memory int32) {
	rates := []float64{3000, 6000, 6600, 6600, 1200, 1200, 1200, 1200, 1200, 600, 600, 600, 600, 600, 600}
	uppers := []float64{40, 120, 0, 110, 25, 0, 20, 20, 0, 12, 12, 0, 10, 10, 10}
	in := replayV2Input{Min: 1, Max: 12, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 2, MaxExtraPercent: 50,
		DemandMemorySeconds: memory, DecisionInterval: 300}
	for i := range rates {
		s := replayV2Step{T: v2Origin.Add(time.Duration(10+300*i) * time.Second).Format(time.RFC3339), RPM: f64(rates[i])}
		if uppers[i] > 0 {
			s.UpperRPS = f64(uppers[i])
		}
		in.Steps = append(in.Steps, s)
	}
	want := replayV2(in, 1)
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	f.r.scaleStates = map[string]*scaleState{}
	setDemandMemory(t, f, memory)
	downs := 0
	for i, s := range in.Steps {
		f.at(10 + 300*i)
		vmServer(t, rateBody(t, formatRPM(*s.RPM)), 200)
		if s.UpperRPS != nil {
			f.stub.set("eligible", *s.UpperRPS)
		} else {
			f.stub.set("collecting", 0)
		}
		d := f.reconcile(t)
		w := want[i]
		if d.CurrentReplicas != w.Current || d.DesiredReplicas != w.Desired || d.AppliedReplicas != w.Applied {
			t.Fatalf("step %d (%s): Reconcile current %d desired %d applied %d; timed replay %+v", i, s.T,
				d.CurrentReplicas, d.DesiredReplicas, d.AppliedReplicas, w)
		}
		if w.Applied < w.Current {
			downs++
		}
	}
	if downs < 2 {
		t.Fatalf("the sequence must exercise gradual scale-down after the holds: %+v", want)
	}
}

// Eight pods from a peak, and for minutes a forecast has asked for seven. On the very decision that may remove a pod the forecast
// is gone: seven stay until five minutes after its last use, in the replay and in Reconcile. The demand needs five, and with six the
// headroom is kept. So six stay when six ran before the forecast, for the policy without one would keep them, too. When five ran, the
// sixth goes with the forecast. The ledger names the check that held each time: in minutes 13 and 14 the cooldown is over, and only
// what was asked for holds.
func TestPodsThatOnlyAForecastAskedForStayFiveMinutes(t *testing.T) {
	for before, end := range map[int32]struct {
		count  int32
		action string
	}{6: {6, "hold_headroom"}, 5: {5, "at_target"}} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
		scaleTo(t, f, before)
		withEvidence(t, f)
		scaleTo(t, f, 8)
		actions := []string{}
		in := replayV2Input{Min: 1, Max: 12, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 2, MaxExtraPercent: 50, DecisionInterval: 60}
		applied := []int32{}
		for m := 2; m <= 17; m++ {
			s := replayV2Step{T: v2Origin.Add(time.Duration(10+60*m) * time.Second).Format(time.RFC3339), RPM: f64(3000), UpperRPS: f64(80)}
			if m >= 11 {
				f.stub.set("status:503", 0)
				s.UpperRPS = nil
			}
			_, d := f.decide(t, m)
			if want := map[bool]int32{true: 5, false: 7}[m >= 11]; d.DesiredReplicas != want {
				t.Fatalf("setup: minute %d: %d are asked for, want %d", m, d.DesiredReplicas, want)
			}
			if d.V2.Central.VirtualReplicas != before {
				t.Fatalf("setup: minute %d: without a forecast there are %d, want %d", m, d.V2.Central.VirtualReplicas, before)
			}
			if !d.V2.Central.Use {
				s.Without = &d.V2.Central.VirtualReplicas
			}
			in.Steps = append(in.Steps, s)
			applied, actions = append(applied, d.AppliedReplicas), append(actions, d.Action)
			wantOnly(t, fmt.Sprintf("minute %d", m), seriesOf(t, decisionActionGauge, f.req.Namespace, f.req.Name), "action="+d.Action, 1)
		}
		if want := append([]int32{8, 8, 8, 8, 8, 8, 8, 8, 8, 7, 7, 7, 7}, end.count, end.count, end.count); !reflect.DeepEqual(applied, want) {
			t.Fatalf("%d before, minutes 2 to 17: %v, want %v", before, applied, want)
		}
		want := append(slices.Repeat([]string{"hold_stabilizing"}, 9), "scale_down", "hold_cooldown", "hold_recent_decision", "hold_recent_decision",
			"scale_down", end.action, end.action)
		if !reflect.DeepEqual(actions, want) {
			t.Fatalf("%d before, minutes 2 to 17: %v, want %v", before, actions, want)
		}
		if setReadyPods(t, f.r, f.req, 4); before == 6 {
			if _, d := f.decide(t, 18); d.Action != "hold_not_ready" {
				t.Fatalf("with two pods out: %+v", d)
			}
		}
		for i, d := range replayV2(in, 8) { // a fresh state waits as after the scale-up of minute 1, one minute later
			if m := i + 2; (m >= 12 && m < 15 && d.Applied != 7) || (m >= 15 && d.Applied != end.count) || (m < 12 && d.Applied != 8) {
				t.Fatalf("%d before, the replay at minute %d: %+v", before, m, d)
			}
		}
	}
}

// Codex's probe: in the same example maxReplicas is lowered to six a minute after the step to seven. The seven that the forecast
// asked for are no longer allowed, so they are not kept either: six run after the cooldown, not after minute 14. The maximum may be
// raised again: what was asked for within it counts then.
func TestALoweredMaximumLimitsWhatWasAskedFor(t *testing.T) {
	for raised, want := range map[int][]int32{
		0:  {7, 6, 6, 6}, // minutes 12 to 15
		13: {7, 7, 7, 6},
	} {
		f := centralHarness(t, autoscalerv1alpha1.ModeActive, "3000", 120)
		withEvidence(t, f)
		scaleTo(t, f, 8)
		applied := []int32{}
		for m := 2; m <= 15; m++ {
			switch m {
			case 11:
				f.stub.set("status:503", 0)
			case 12:
				setBounds(t, f.r, f.req, 1, 6)
			case raised:
				setBounds(t, f.r, f.req, 1, 12)
			}
			_, d := f.decide(t, m)
			applied = append(applied, d.AppliedReplicas)
		}
		if got := applied[10:]; applied[9] != 7 || !reflect.DeepEqual(got, want) {
			t.Errorf("lowered in minute 12, raised in minute %d: %v from minute 12 on, want %v", raised, got, want)
		}
	}
}

// What was asked for holds pods, it adds none; it ends with the window, when the clock was set back, and with the override, and
// it is limited by the present maximum.
func TestWhatWasAskedForAddsNoPodsAndEnds(t *testing.T) {
	for _, c := range []struct {
		after              time.Duration
		current, max, want int32
		override           bool
	}{
		{0, 12, 12, 10, false}, {0, 10, 12, 9, false}, {0, 9, 12, 7, true},
		{0, 6, 12, 6, false}, // somebody else took pods away: six stay six
		{0, 10, 9, 9, false}, {0, 10, 7, 8, false}, {0, 8, 7, 7, false}, {0, 7, 7, 7, false}, {0, 7, 6, 6, false},
		{scaleDownStabilization - time.Second, 10, 12, 9, false}, {scaleDownStabilization, 10, 12, 8, false}, {-time.Minute, 10, 12, 8, false},
	} {
		now := v2Origin.Add(c.after)
		st := &scaleState{belowCurrentSince: v2Origin.Add(-time.Hour), overrideActive: c.override}
		st.ask(v2Origin, 9)
		st.ask(now, 5)
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
		got, held := r.calculateScaleDownTarget(logr.Discard(), st, c.current, 5, c.max)
		if want := map[bool]string{true: "recent_decision"}[c.want == c.current]; got != c.want || held != want {
			t.Errorf("%s later, at most %d, override %v: %d pods become %d (%q), want %d (%q)", c.after, c.max, c.override, c.current, got, held, c.want, want)
		}
	}
}

// The reason of a hold is the check that held, whatever else is true at that moment: every one of them once, and the ones that
// elapsed times alone do not tell apart. To ask changes nothing: the same question gets the same answer until a write.
func TestTheReasonOfAHoldIsTheCheckThatHeld(t *testing.T) {
	const minute, long = time.Minute, time.Hour
	for name, c := range map[string]struct {
		up, below, down, asked time.Duration // how long ago (0: never)
		override, windowDue    bool
		held                   string
	}{
		"after a scale-up":                                 {4 * minute, 0, long, 0, false, false, "stabilizing"},
		"the first decision below the count":               {long, 0, long, 0, false, false, "stabilizing"},
		"below it for four minutes":                        {long, 4 * minute, long, 0, false, false, "stabilizing"},
		"after a scale-down":                               {long, 5 * minute, minute, 0, false, false, "cooldown"},
		"after a scale-down, and asked for":                {long, 5 * minute, minute, 3 * minute, false, false, "cooldown"},
		"asked for":                                        {long, 5 * minute, 2 * minute, 3 * minute, false, false, "recent_decision"},
		"after a scale-down under the override":            {long, 0, minute, 3 * minute, true, false, "cooldown"},
		"under the override, the first after an outage":    {long, 0, minute, 3 * minute, true, true, "stabilizing"},
		"and once its window is over":                      {long, 5 * minute, long, 3 * minute, true, true, "recent_decision"},
		"nothing holds":                                    {long, 5 * minute, 2 * minute, 5 * minute, false, false, ""},
		"nothing holds under the override, though it asks": {minute, 0, 2 * minute, 3 * minute, true, false, ""},
	} {
		ago := func(d time.Duration) time.Time {
			if d == 0 {
				return time.Time{}
			}
			return v2Origin.Add(-d)
		}
		st := &scaleState{lastScaleUp: ago(c.up), belowCurrentSince: ago(c.below), lastScaleDown: ago(c.down), overrideActive: c.override, windowDue: c.windowDue}
		if c.asked > 0 {
			st.ask(ago(c.asked), 10)
		}
		st.ask(v2Origin, 5)
		r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return v2Origin }}
		for i := range 2 {
			if got, held := r.calculateScaleDownTarget(logr.Discard(), st, 10, 5, 12); held != c.held || got != map[bool]int32{true: 8, false: 10}[c.held == ""] {
				t.Errorf("%s, asked %d times: %d pods, held by %q, want %q", name, i+1, got, held, c.held)
			}
		}
		if st.wrote(10, 12, v2Origin); st.windowDue != c.windowDue || st.overrideActive != c.override {
			t.Errorf("%s: a scale-up ends neither the override nor the wait after an outage: %+v", name, st)
		}
		if st.wrote(12, 10, v2Origin); st.windowDue || st.overrideActive {
			t.Errorf("%s: a scale-down ends both: %+v", name, st)
		}
	}
}

// Whatever comes, a removal goes no lower than the highest count that a decision of the last five minutes asked for.
func TestNoRemovalBelowWhatWasAskedForInFiveMinutes(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	removals, kept := 0, 0
	for run := 0; run < 200; run++ {
		in := replayV2Input{Min: 1, Max: 20, CapacityRPM: 600, HeadroomPercent: 10, MaxExtraReplicas: 10, MaxExtraPercent: 300, DecisionInterval: 60}
		rate, upper, now := 3000.0, 0.0, v2Origin
		for range 120 {
			if rng.Intn(12) == 0 {
				rate = float64(600 * (1 + rng.Intn(12)))
			}
			if rng.Intn(6) == 0 {
				upper = float64(10 * rng.Intn(16))
			}
			s := replayV2Step{T: now.Format(time.RFC3339), RPM: f64(rate)}
			if upper > 0 && rng.Intn(5) > 0 {
				s.UpperRPS = f64(upper)
			}
			in.Steps, now = append(in.Steps, s), now.Add(time.Duration(30+rng.Intn(60))*time.Second)
		}
		var past []askedCount
		for _, d := range replayV2(in, 5) {
			at, _ := time.Parse(time.RFC3339, d.T)
			past = append(past, askedCount{at, d.Desired})
			if d.Applied >= d.Current {
				continue
			}
			removals++
			for _, a := range past {
				if at.Sub(a.at) < scaleDownStabilization && a.n > d.Applied {
					t.Fatalf("run %d: %d to %d at %s, %d were asked for at %s", run, d.Current, d.Applied, d.T, a.n, a.at)
				}
				if at.Sub(a.at) < scaleDownStabilization && a.n == d.Applied && a.n > d.Desired {
					kept++
				}
			}
		}
	}
	if removals < 1000 || kept < 100 {
		t.Fatalf("setup: %d removals, %d of them held by an earlier wish", removals, kept)
	}
}

func formatRPM(v float64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// TestReplayHarnessV2 is the offline entry point: REPLAY_V2_IN/REPLAY_V2_OUT (see the header), starting at min.
func TestReplayHarnessV2(t *testing.T) {
	inPath, outPath := os.Getenv("REPLAY_V2_IN"), os.Getenv("REPLAY_V2_OUT")
	if inPath == "" || outPath == "" {
		t.Skip("REPLAY_V2_IN/REPLAY_V2_OUT not set; this is a replay harness, not a unit test")
	}
	raw, err := os.ReadFile(inPath)
	if err != nil {
		t.Fatal(err)
	}
	var in replayV2Input
	if err := json.Unmarshal(raw, &in); err != nil {
		t.Fatal(err)
	}
	if !(in.CapacityRPM > 0) || in.Min < 1 || in.Max < in.Min || in.HeadroomPercent < 0 || in.HeadroomPercent > 99 {
		t.Fatalf("invalid replay input: capacity_rpm %v, min %d, max %d, headroom %d", in.CapacityRPM, in.Min, in.Max, in.HeadroomPercent)
	}
	blob, _ := json.MarshalIndent(map[string]interface{}{"decisions": replayV2(in, in.Min)}, "", "  ")
	if err := os.WriteFile(outPath, blob, 0o644); err != nil {
		t.Fatal(err)
	}
}
