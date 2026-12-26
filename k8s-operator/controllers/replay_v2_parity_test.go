package controllers

import (
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"reflect"
	"testing"
	"time"
)

// The Go/Python parity fixture of the v2 policy replay. The statistical service compares a challenger's policy cost with
// seasonal-naive's by replaying the operator's v2 decision rule over recorded steps (ml-engine/forecasting/policy_sim.py);
// it must decide exactly what replayV2 decides here, and replayV2 decides what Reconcile does
// (TestV2ReplayMatchesReconcile). This test generates seeded random cases (bounds, capacity, headroom, caps, missing
// rates, missing or capped forecasts, scale-ups and every scale-down hold on 60-second steps with gaps) and checks
// the committed testdata/v2-policy-parity.json against them; ml-engine/tests/test_policy_sim.py replays the same
// file in Python. Regenerate after a deliberate policy change with UPDATE_V2_POLICY_FIXTURES=1.

const v2PolicyParityFile = "testdata/v2-policy-parity.json"

type v2ParityCase struct {
	Input     replayV2Input      `json:"input"`
	Decisions []replayV2Decision `json:"decisions"`
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

func v2ParityCases() []v2ParityCase {
	rng := rand.New(rand.NewSource(2808))
	base := time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC)
	var cases []v2ParityCase
	for c := 0; c < 48; c++ {
		minR := int32(1 + rng.Intn(3))
		in := replayV2Input{Min: minR, Max: minR + int32(3+rng.Intn(12)), CapacityRPM: float64(300 + 60*rng.Intn(16)),
			HeadroomPercent: []int32{0, 0, 10, 25}[rng.Intn(4)], MaxExtraReplicas: int64(rng.Intn(4)),
			MaxExtraPercent: []int64{0, 25, 50, 100}[rng.Intn(4)]}
		t := base.Add(time.Duration(c) * time.Hour)
		rpm := in.CapacityRPM * float64(1+rng.Intn(int(in.Max)))
		for i, n := 0, 40+rng.Intn(80); i < n; i++ {
			step := 60 * time.Second
			if rng.Float64() < 0.05 {
				step = time.Duration(120+60*rng.Intn(8)) * time.Second // a missed decision or two
			}
			t = t.Add(step)
			rpm *= math.Exp(rng.NormFloat64() * 0.25)
			if rpm < 1 {
				rpm = 1
			}
			if rng.Float64() < 0.02 {
				rpm *= 3 // a sudden step
			}
			s := replayV2Step{T: t.Format(time.RFC3339)}
			if rng.Float64() >= 0.05 {
				v := round3(rpm)
				s.RPM = &v
			}
			if rng.Float64() >= 0.3 {
				u := round3(rpm / 60 * (0.6 + rng.Float64()*1.4))
				s.UpperRPS = &u
			}
			in.Steps = append(in.Steps, s)
		}
		cases = append(cases, v2ParityCase{Input: in, Decisions: replayV2(in, in.Min)})
	}
	// The first cases again with a demand memory (their own steps, so the cases above stay byte-identical).
	for c := 0; c < 24; c++ {
		in := cases[c].Input
		in.DemandMemorySeconds = []int32{60, 300, 600, 1800}[c%4]
		cases = append(cases, v2ParityCase{Input: in, Decisions: replayV2(in, in.Min)})
	}
	return append(cases, v2GapCases()...)
}

// v2GapDecisions are the decisions without a measurement in the middle of a gap case: one is no gap, two are, and the
// last case has no decision at all for longer than the memory.
var v2GapDecisions = []int{1, 2, 15}

// v2GapCases: a demand memory of ten decisions on the 60 s, 120 s and 300 s grids, high demand until it is complete, a
// time without measurements, then low demand until the count comes down. The first new measurement comes a third of an
// interval late after one missing decision and as much early after two, so that the limit in between is pinned too.
func v2GapCases() []v2ParityCase {
	var cases []v2ParityCase
	for g, interval := range []int32{60, 120, 300} {
		for _, missing := range v2GapDecisions {
			in := replayV2Input{Min: 1, Max: 12, CapacityRPM: 600, HeadroomPercent: []int32{10, 0, 25}[g], MaxExtraReplicas: 2,
				MaxExtraPercent: 50, DemandMemorySeconds: 10 * interval, DecisionInterval: interval}
			t, step := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC), time.Duration(interval)*time.Second
			for i := 0; i < 12+missing+20; i++ {
				at := time.Duration(i) * step
				if i == 12+missing {
					at += map[int]time.Duration{1: step / 3, 2: -step / 3}[missing]
				}
				s := replayV2Step{T: t.Add(at).Format(time.RFC3339)}
				switch {
				case i < 12:
					s.RPM = f64(5000)
				case i >= 12+missing:
					s.RPM = f64(600)
				case missing > 10:
					continue
				}
				in.Steps = append(in.Steps, s)
			}
			cases = append(cases, v2ParityCase{Input: in, Decisions: replayV2(in, in.Min)})
		}
	}
	return cases
}

// firstDownAfterGap is the number of decisions from the first low rate of a gap case to its first scale-down.
func firstDownAfterGap(t *testing.T, c v2ParityCase) int {
	t.Helper()
	resumed := -1
	for i, s := range c.Input.Steps {
		if resumed < 0 && s.RPM != nil && *s.RPM == 600 {
			resumed = i
		}
		if resumed >= 0 && c.Decisions[i].Applied < c.Decisions[i].Current {
			return i - resumed
		}
	}
	t.Fatalf("no scale-down after the gap: %+v", c.Input)
	return 0
}

func TestV2PolicyParityFixtures(t *testing.T) {
	got := v2ParityCases()
	blob, err := json.Marshal(map[string]interface{}{ // compact: generated data, about half the indented size
		"generated_by":  "k8s-operator/controllers/replay_v2_parity_test.go (replayV2, seed 2808)",
		"policy_schema": v2PolicySchema, "cases": got})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(v2PolicyParityFile)
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		PolicySchema string         `json:"policy_schema"`
		Cases        []v2ParityCase `json:"cases"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("UPDATE_V2_POLICY_FIXTURES") == "1" {
		for i, c := range file.Cases[:min(len(file.Cases), len(got))] {
			if file.PolicySchema == v2PolicySchema && reflect.DeepEqual(c.Input, got[i].Input) && !reflect.DeepEqual(c.Decisions, got[i].Decisions) {
				t.Fatalf("case %d is decided otherwise than before: another rule needs another name first (v2PolicySchema, and POLICY_SCHEMA in "+
					"policy_sim.py), or evidence of the old rule goes on under the new one", i)
			}
		}
		if err := os.WriteFile(v2PolicyParityFile, append(blob, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	if file.PolicySchema != v2PolicySchema || !reflect.DeepEqual(file.Cases, got) {
		t.Fatalf("%s is stale: the v2 policy changed; review the change, then regenerate with "+
			"UPDATE_V2_POLICY_FIXTURES=1 so the Python replay is held to it", v2PolicyParityFile)
	}
	holds, ups, downs := 0, 0, 0
	for _, c := range got {
		for _, d := range c.Decisions {
			switch {
			case d.Applied > d.Current:
				ups++
			case d.Applied < d.Current:
				downs++
			case d.Desired < d.Current:
				holds++
			}
		}
	}
	if ups < 50 || downs < 50 || holds < 100 {
		t.Fatalf("the fixture does not exercise the policy: %d scale-ups, %d scale-downs, %d holds", ups, downs, holds)
	}
	// The gap cases tell the rule from its absence. The memory is ten decisions long and the ordinary stabilization
	// takes 5, 3 or 1 of them (300 s): without a gap the count comes down when the last high rate has left the window,
	// after a gap only a whole window after the first new measurement.
	for i, c := range got[len(got)-3*len(v2GapDecisions):] {
		missing := v2GapDecisions[i%len(v2GapDecisions)]
		want := 10 + []int{5, 3, 1}[i/len(v2GapDecisions)]
		if missing == 1 {
			want -= missing + 1
		}
		if n := firstDownAfterGap(t, c); n != want {
			t.Errorf("%d s grid, %d decisions without a rate: first scale-down after %d decisions, want %d", c.Input.DecisionInterval,
				missing, n, want)
		}
	}
}
