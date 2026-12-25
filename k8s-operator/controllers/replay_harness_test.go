package controllers

// Differential replay harness (Codex C-52).
//
// The offline evaluation replays the controller's decisions in Python. A Python
// approximation is not evidence about the controller, so this harness executes the REAL
// decision functions -- adjustForOverestimation and calculateScaleDownTarget, against the
// real scaleState -- over a recorded input sequence, and writes the decisions out. The
// Python replay is then validated against this file rather than trusted.
//
// Run:
//
//	REPLAY_IN=in.json REPLAY_OUT=out.json go test ./controllers -run TestReplayHarness
//
// Input JSON:  {"min":1,"max":12,"headroom_percent":10,"per_pod_rpm":600,"steps":[{"t":"RFC3339","reactive":3,"predicted":5,
//               "current_rpm":1234.5,"predictions":[...]}, ...]}
// A keep_current step represents a missing current request rate (a failed, partial, empty or non-finite metrics
// answer): its reactive count and RPM must be empty; a forecast may be present but cannot move the decision, because
// without a measurement the controller holds the current replica count (unifiedDesired).
// API/cache/deployment failures and the live reconciliation cadence are not simulated.
// Output JSON: {"decisions":[{"t":...,"current":N,"desired":N,"applied":N,
//               "override_active":bool,"streak":N}, ...]}

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

type replayStep struct {
	T           string    `json:"t"`
	Reactive    int32     `json:"reactive"`
	Predicted   int32     `json:"predicted"`
	CurrentRPM  float64   `json:"current_rpm"`
	Predictions []float64 `json:"predictions"`
	KeepCurrent bool      `json:"keep_current,omitempty"`
}

type replayInput struct {
	Min   int32        `json:"min"`
	Max   int32        `json:"max"`
	Steps []replayStep `json:"steps"`
	// Scale-down headroom policy (spec.behavior.scaleDown.headroomPercent). Absent or 0 replays without it, which is
	// how every controller before it behaved (the campaign's image included); per_pod_rpm is the resolved
	// per-replica capacity (capacityPerReplica or targetRPS) x 60.
	HeadroomPercent int32   `json:"headroom_percent,omitempty"`
	PerPodRPM       float64 `json:"per_pod_rpm,omitempty"`
}

type replayDecision struct {
	T              string `json:"t"`
	Current        int32  `json:"current"`
	Desired        int32  `json:"desired"`
	Applied        int32  `json:"applied"`
	OverrideActive bool   `json:"override_active"`
	Streak         int    `json:"streak"`
}

type replayOutput struct {
	Decisions []replayDecision `json:"decisions"`
}

// TestReplayHarness is a harness, not an assertion: it runs only when REPLAY_IN is set.
func TestReplayHarness(t *testing.T) {
	inPath := os.Getenv("REPLAY_IN")
	outPath := os.Getenv("REPLAY_OUT")
	if inPath == "" || outPath == "" {
		t.Skip("REPLAY_IN/REPLAY_OUT not set; this is a differential harness, not a unit test")
	}

	raw, err := os.ReadFile(inPath)
	if err != nil {
		t.Fatalf("read %s: %v", inPath, err)
	}
	var in replayInput
	if err := json.Unmarshal(raw, &in); err != nil {
		t.Fatalf("parse %s: %v", inPath, err)
	}

	if in.HeadroomPercent < 0 || in.HeadroomPercent > 99 {
		t.Fatalf("headroom_percent %d outside 0-99", in.HeadroomPercent)
	}
	if in.HeadroomPercent > 0 && !(in.PerPodRPM > 0 && !math.IsInf(in.PerPodRPM, 0)) {
		t.Fatalf("headroom_percent %d needs a finite positive per_pod_rpm, got %v", in.HeadroomPercent, in.PerPodRPM)
	}
	r := &PredictiveAutoscalerReconciler{scaleStates: map[string]*scaleState{}}
	state := r.getOrCreateScaleState("replay/app")
	log := logr.Discard()

	current := in.Min
	out := replayOutput{}

	for _, s := range in.Steps {
		if s.KeepCurrent && (s.Reactive != 0 || s.CurrentRPM != 0) {
			t.Fatal("keep_current requires missing telemetry (reactive and current_rpm empty)")
		}
		ts, err := time.Parse(time.RFC3339, s.T)
		if err != nil {
			t.Fatalf("bad timestamp %q: %v", s.T, err)
		}
		// The real functions read time.Now(); the recorded sequence is replayed at its own
		// cadence by advancing the state's timestamps relative to this step instead.
		shiftState(state, ts)

		predicted := adjustForOverestimation(log, s.Predicted, s.Reactive, state,
			s.CurrentRPM, s.Predictions, "replay", "replay")
		// Reconcile records this after adjustment for the next ramp-up check.
		state.lastRPM = s.CurrentRPM

		// The live rule itself: a recorded predicted count of 0 means no forecast participated.
		desired, _ := unifiedDesired(predicted, s.Reactive, in.Min, in.Max, current, true, !s.KeepCurrent)

		applied := current
		switch {
		case desired > current:
			applied = desired
			state.lastScaleUp = time.Now()
			state.belowCurrentSince = time.Time{}
		case desired < current:
			floor := int32(0)
			if !s.KeepCurrent {
				floor = headroomFloor(s.CurrentRPM, in.PerPodRPM, in.HeadroomPercent, in.Max)
			}
			eventual, hold := headroomEventual(state, current, desired, floor)
			if !hold {
				applied, _ = r.calculateScaleDownTarget(log, state, current, eventual, in.Max)
			}
			if applied < current {
				state.lastScaleDown = time.Now()
				state.overrideActive = false
			}
		default:
			state.belowCurrentSince = time.Time{}
		}

		out.Decisions = append(out.Decisions, replayDecision{
			T: s.T, Current: current, Desired: desired, Applied: applied,
			OverrideActive: state.overrideActive, Streak: state.overestimateStreak,
		})
		current = applied
	}

	blob, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(outPath, blob, 0o644); err != nil {
		t.Fatalf("write %s: %v", outPath, err)
	}
	t.Logf("replayed %d steps -> %s", len(out.Decisions), outPath)
}

// shiftState rebases the state's wall-clock timestamps so that a recorded sequence replays
// at its own cadence against functions that call time.Now().
func shiftState(state *scaleState, stepTime time.Time) {
	if state.replayAnchor.IsZero() {
		state.replayAnchor = stepTime
		state.replayWall = time.Now()
		return
	}
	elapsed := stepTime.Sub(state.replayAnchor)
	target := state.replayWall.Add(elapsed)
	delta := time.Now().Sub(target)
	if !state.lastScaleUp.IsZero() {
		state.lastScaleUp = state.lastScaleUp.Add(delta)
	}
	if !state.lastScaleDown.IsZero() {
		state.lastScaleDown = state.lastScaleDown.Add(delta)
	}
	if !state.belowCurrentSince.IsZero() {
		state.belowCurrentSince = state.belowCurrentSince.Add(delta)
	}
	state.replayAnchor = stepTime
	state.replayWall = time.Now()
}
