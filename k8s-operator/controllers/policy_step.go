package controllers

import (
	"math"
	"time"

	"github.com/go-logr/logr"
)

// v2PolicySchema names the decision rule of policyStep. What a forecast cost under one rule says nothing about another, so a
// change of the rule needs a new name: the central forecast's evidence then starts again (centralBasis). POLICY_SCHEMA in
// ml-engine/forecasting/policy_sim.py is the same name for the same rule; the parity fixture holds the two together.
const v2PolicySchema = "v2-policy/2" // 2: no removal below what a decision of the last five minutes asked for

// policyParams is the operator's v2 decision policy for one autoscaler, as a pure step needs it.
type policyParams struct {
	Min, Max            int32
	CapacityRPM         float64
	HeadroomPercent     int32
	MaxExtraReplicas    int64
	MaxExtraPercent     int64
	DemandMemorySeconds int32
	// DecisionIntervalSeconds is the time between two decisions (0: defaultReconcileSeconds).
	DecisionIntervalSeconds int32 `json:",omitempty"`
}

func (p policyParams) decisionInterval() time.Duration {
	if p.DecisionIntervalSeconds == 0 {
		return defaultReconcileSeconds * time.Second
	}
	return time.Duration(p.DecisionIntervalSeconds) * time.Second
}

type policyDecision struct {
	Reactive   int32
	Predictive *int32 // the capped predictive term, nil without a forecast
	CapBinding bool
	Desired    int32
	Applied    int32
}

// policyStep is one Active decision on a virtual target: the functions Reconcile uses, in its order, on `state` and the
// count `current`, without a cluster. rpm nil: the rate could not be measured; upperRPS nil: no forecast is used. The
// replay harness (replayV2) and the central forecast's evidence both decide through it, and
// TestV2ReplayMatchesReconcile and TestV2TimedReplayMatchesReconcile hold it to Reconcile. One rule of Reconcile has no
// counterpart here: a virtual fleet has no pods that lose readiness, so the readiness hold (readinessFloor) is not modelled.
// The evidence leaves the time of such an outage out instead (centralEvidence.look).
//
// without is for a decision in which the pods of a forecast are to leave: the count of the same policy that never uses one
// (scaleDownFloor; nil: they are not to). The report of the central forecast has it from its other virtual fleet (shadowPair), and
// the target from tell. policy_sim.py, which compares forecasts of the bound, has no such count.
func (r *PredictiveAutoscalerReconciler) policyStep(state *scaleState, p policyParams, current int32, rpm, upperRPS *float64, without *int32) policyDecision {
	d := policyDecision{}
	measured := rpm != nil
	if measured {
		d.Reactive = boundedReplicas(math.Ceil(*rpm / p.CapacityRPM))
		state.demand.remember(r.now(), *rpm, time.Duration(p.DemandMemorySeconds)*time.Second, p.decisionInterval())
	}
	predicted, used := int32(0), false
	if upperRPS != nil {
		v := v2PredictiveReplicas(*upperRPS, p.CapacityRPM, d.Reactive, p.Min, p.MaxExtraReplicas, p.MaxExtraPercent)
		predicted, used, d.CapBinding = v.Capped, true, v.Binding
		d.Predictive = &v.Capped
	}
	d.Desired, _ = unifiedDesired(predicted, d.Reactive, p.Min, p.Max, current, used, measured)
	state.ask(r.now(), d.Desired)
	d.Applied = current
	switch {
	case d.Desired > current:
		d.Applied = d.Desired
		state.lastScaleUp, state.belowCurrentSince = r.now(), time.Time{}
	case d.Desired < current:
		floor := int32(0)
		if measured {
			floor = scaleDownFloor(&state.demand, r.now(), *rpm, p.CapacityRPM, p.HeadroomPercent, current, p.Max, without)
		}
		if eventual, hold := headroomEventual(state, current, d.Desired, floor); !hold {
			d.Applied, _ = r.calculateScaleDownTarget(logr.Discard(), state, current, eventual, p.Max)
		}
		if d.Applied < current {
			state.lastScaleDown = r.now()
		}
	default:
		state.belowCurrentSince = time.Time{}
	}
	return d
}
