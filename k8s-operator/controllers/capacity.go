package controllers

import (
	"fmt"
	"math"
	"strconv"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The per-replica capacity contract (item 1, gap G1): one resolver turns spec.metrics.requests into the request rate one
// ready replica serves within its SLO, and the reactive rule, the forecast rule and the scale-down headroom floor all
// use it. There is no default: without a configured capacity the operator computes no replica count and holds the
// current one (the hidden 20,000 and 30,000 requests-per-minute fallbacks, which disagreed with each other, are gone).

const (
	// capacitySourcePerReplica: spec.metrics.requests.capacityPerReplica (requests per second, decimals allowed).
	capacitySourcePerReplica = "capacityPerReplica"
	// capacitySourceTargetRPS: the deprecated integer spec.metrics.requests.targetRPS.
	capacitySourceTargetRPS = "targetRPS"
	// capacitySourceMissing is recorded in the decision ledger when no capacity resolves.
	capacitySourceMissing = "missing"

	// maxCapacityPerReplicaRPS is the CRD's upper bound on capacityPerReplica (requests per second).
	maxCapacityPerReplicaRPS = 1e6
)

// perReplicaCapacityRPM resolves the per-replica capacity in requests per minute (the operator's internal unit) and
// names the field it came from. ok is false when none resolves: neither field is set, both are, or capacityPerReplica
// is outside (0, 1e6] requests per second. The API server rejects the last two; they are refused here too, so an
// object that bypassed validation is never scaled on a guessed capacity.
func perReplicaCapacityRPM(spec autoscalerv1alpha1.PredictiveAutoscalerSpec) (rpm float64, source string, ok bool) {
	req := spec.Metrics.Requests
	if req == nil {
		return 0, "", false
	}
	if q := req.CapacityPerReplica; q != nil {
		rps := q.AsApproximateFloat64()
		if req.TargetRPS != 0 || math.IsNaN(rps) || rps <= 0 || rps > maxCapacityPerReplicaRPS {
			return 0, "", false
		}
		if hasCPU(req.Source) {
			return rps * 60, capacitySourceCPU, true
		}
		return rps * 60, capacitySourcePerReplica, true
	}
	if req.TargetRPS > 0 {
		return float64(req.TargetRPS) * 60, capacitySourceTargetRPS, true
	}
	return 0, "", false
}

// asWritten is a capacity per minute as it stands in the spec, and not what is left of it after times 60 and by 60 (0.17500000000000002 for 175m).
func asWritten(rpm float64) string {
	rps, _ := strconv.ParseFloat(strconv.FormatFloat(rpm/60, 'g', 12, 64), 64)
	return strconv.FormatFloat(rps, 'f', -1, 64)
}

// capacityCondition is the CapacityConfigured condition for a spec: its status, reason and message. lacksCPU is what byCPU has said.
func capacityCondition(spec autoscalerv1alpha1.PredictiveAutoscalerSpec, lacksCPU string) (ok bool, reason, msg string) {
	if rpm, source, ok := perReplicaCapacityRPM(spec); ok {
		if source == capacitySourceCPU {
			return true, "CPUTarget", fmt.Sprintf("%s CPU cores per replica: %d %% of the CPU that a pod asks for (spec.metrics.cpu.targetPercent)", asWritten(rpm), spec.Metrics.CPU.TargetPercent)
		}
		each := asWritten(rpm) + unitOf(spec.Metrics.Requests.Source) + " per replica from spec.metrics.requests."
		if source == capacitySourceTargetRPS {
			return true, "DeprecatedTargetRPS", each + "targetRPS (deprecated: set capacityPerReplica instead)"
		}
		return true, "CapacityPerReplica", each + "capacityPerReplica"
	}
	if lacksCPU != "" {
		return false, "CPURequestUnknown", "spec.metrics.cpu.targetPercent is a part of the CPU that a pod asks for, and that is not known: " + lacksCPU +
			". No replica count is calculated: the current count is held"
	}
	req := spec.Metrics.Requests
	if req != nil && req.CapacityPerReplica != nil {
		if req.TargetRPS != 0 {
			return false, "CapacityInvalid", "spec.metrics.requests sets both capacityPerReplica and the deprecated targetRPS; keep only capacityPerReplica. " +
				"No replica count is calculated: the current count is held"
		}
		return false, "CapacityInvalid", fmt.Sprintf("spec.metrics.requests.capacityPerReplica %q is not greater than 0 and at most %g requests per second. "+
			"No replica count is calculated: the current count is held", req.CapacityPerReplica.String(), float64(maxCapacityPerReplicaRPS))
	}
	instead := "set spec.metrics.cpu in place of spec.metrics.requests, to go by the CPU as an HPA does"
	if cpu := spec.Metrics.CPU; cpu != nil && cpu.Enabled { // it is there, and nothing goes by it
		if instead = "take spec.metrics.requests out, because beside it spec.metrics.cpu changes nothing"; spec.ForecastEngine() != autoscalerv1alpha1.EngineStatistical {
			instead = "take the engine statistical, because with " + spec.ForecastEngine() + " spec.metrics.cpu changes nothing"
		}
	}
	return false, "CapacityMissing", "no per-replica capacity is configured: set spec.metrics.requests.capacityPerReplica (requests per second one " +
		"ready replica serves within its SLO, measured with a load test), or " + instead + " (docs/cpu.md). No replica count is calculated: the current count is held"
}
