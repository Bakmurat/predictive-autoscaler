package controllers

import (
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// decisionRecord is the companion line appended to FORECAST_LOG on EVERY reconcile (Codex D-140).
// It records how the predictive component participated in the decision -- the raw lead-window
// replicas, the confidence-adjusted value, each safeguard that changed it, the reactive floor, and
// the action actually applied -- so a scorer can measure participation instead of inferring it.
// It is observation only: nothing here feeds back into the decision. Lines carry "event":"decision",
// so readers that treat event lines as non-issuance records keep working.
type decisionRecord struct {
	ForecastLookup *forecastLookup `json:"forecast_lookup,omitempty"`
	// The autoscaler the decision belongs to (for its metrics; the record itself names the target).
	autoscalerNamespace, autoscalerName string
	Event                               string   `json:"event"`
	At                                  string   `json:"at"`
	Application                         string   `json:"application"`
	Namespace                           string   `json:"namespace"`
	Forecasting                         bool     `json:"forecasting"`
	ForecastStatus                      string   `json:"forecast_status"` // used|unavailable|horizon_elapsed|sanity_rejected|disabled|unauthorized|forbidden|auth_unavailable|auth_misconfigured|capacity_missing; v2 also not_eligible|rejected|lead_insufficient|settings_invalid
	ForecastIssuedAt                    *string  `json:"forecast_issued_at"`
	ArtifactSHA256                      *string  `json:"artifact_sha256"`
	ModelVersion                        *string  `json:"model_version"`
	LeadWindowPeak                      *float64 `json:"lead_window_peak_rpm"`
	Confidence                          *float64 `json:"confidence"`
	RawPredicted                        *int32   `json:"raw_predicted_replicas"`
	ConfidenceAdj                       *int32   `json:"confidence_adjusted_replicas"`
	PredictedClamped                    *int32   `json:"predicted_after_clamp"`
	// PredictedReplicas is the value that entered max(predicted, reactive, min): after the sanity
	// and overestimate safeguards; 0 when no usable forecast participated.
	PredictedReplicas int32    `json:"predicted_replicas"`
	Safeguards        []string `json:"safeguards"`
	ReactiveReplicas  int32    `json:"reactive_replicas"`
	CurrentRPM        float64  `json:"current_rpm"`
	// CapacitySource is the field the per-replica capacity came from: capacityPerReplica, targetRPS (deprecated) or
	// missing. With missing, CapacityRPM is absent, no replica count was calculated (reactive_replicas and
	// predicted_replicas are 0 placeholders) and the decision holds the current count.
	CapacitySource string   `json:"capacity_source"`
	CapacityRPM    *float64 `json:"capacity_rpm_per_replica,omitempty"`
	// TelemetryStatus says whether current_rpm/reactive_replicas are a measurement ("measured") or not
	// ("unavailable": both are then 0 placeholders, never zero traffic; TelemetryError says why).
	TelemetryStatus string  `json:"telemetry_status"`
	TelemetryError  *string `json:"telemetry_error,omitempty"`
	// Other replica writers on the target (coexistence check, run before every write) and its failure, if any.
	Conflicts          []string `json:"conflicts,omitempty"`
	ConflictCheckError *string  `json:"conflict_check_error,omitempty"`
	MinReplicas        int32    `json:"min_replicas"`
	MaxReplicas        int32    `json:"max_replicas"`
	DesiredReplicas    int32    `json:"desired_replicas"`
	DesiredSource      string   `json:"desired_source"` // prediction|reactive|tie|min_replicas|max_replicas|keep_current|paused
	CurrentReplicas    int32    `json:"current_replicas"`
	AppliedReplicas    int32    `json:"applied_replicas"`
	Action             string   `json:"action"` // scale_up|scale_down|hold_stabilizing|hold_cooldown|hold_recent_decision|hold_headroom|hold_not_ready|at_target|keep_current|scale_error|recommend|conflict_hold|target_not_allowed|hold_release|guard_abort|paused
	// ScaleDownHeadroomFloor is the smallest count that keeps spec.behavior.scaleDown.headroomPercent of spare capacity at
	// the measured rate (Active scale-down decisions only; absent otherwise). While the evidence keeps the central forecast out, it keeps
	// no pod that only a forecast has added: it is no more than the policy without forecasts has (v2.central.virtual_replicas_without), or
	// what the highest rate of the demand memory needs.
	ScaleDownHeadroomFloor *int32 `json:"scale_down_headroom_floor,omitempty"`
	// ScaleDownDemandPeakRPM is the highest rate in the demand memory the floor was taken at (only with
	// spec.behavior.scaleDown.demandMemorySeconds above 0).
	ScaleDownDemandPeakRPM *float64 `json:"scale_down_demand_peak_rpm,omitempty"`
	// ReadyReplicas is the target's Ready pods (Active scale-down decisions only). The scale-down is held (hold_not_ready)
	// when some pods are not Ready and the Ready ones are no more than reactive_replicas, or when a quarter lost readiness.
	ReadyReplicas *int32 `json:"ready_replicas,omitempty"`
	// ForecastContract is window-max-rps/v1 on the forecast v2 path (engine statistical), absent on the v1 path; V2
	// links the forecast by issuance ID and records its acceptance or rejection and the capped predictive term.
	ForecastContract string            `json:"forecast_contract,omitempty"`
	V2               *v2DecisionDetail `json:"v2,omitempty"`
}

func newDecisionRecord(a *autoscalerv1alpha1.PredictiveAutoscaler, forecasting bool, current int32) *decisionRecord {
	target := targetRef(a)
	d := &decisionRecord{
		Event: "decision", Application: target.Name, Namespace: target.Namespace,
		Forecasting: forecasting, ForecastStatus: "unavailable", Safeguards: []string{},
		MinReplicas: a.Spec.MinReplicas, MaxReplicas: a.Spec.MaxReplicas, CurrentReplicas: current,
	}
	if d.Namespace == "" {
		d.Namespace = a.Namespace
	}
	d.autoscalerNamespace, d.autoscalerName = a.Namespace, a.Name
	if !forecasting {
		d.ForecastStatus = "disabled"
	}
	return d
}

// setCapacity records the resolved per-replica capacity (perReplicaCapacityRPM).
func (d *decisionRecord) setCapacity(rpm float64, source string, ok bool) {
	if !ok {
		d.CapacitySource, d.CapacityRPM = capacitySourceMissing, nil
		return
	}
	d.CapacitySource, d.CapacityRPM = source, &rpm
}

// setForecast records the forecast that was evaluated this reconcile and its intermediate values.
func (d *decisionRecord) setForecast(p *MLPredictionResponse, det predictedDetail, usable bool) {
	if p == nil {
		return
	}
	if !p.issuedAt.IsZero() {
		s := p.issuedAt.UTC().Format(time.RFC3339)
		d.ForecastIssuedAt = &s
	}
	if p.ArtifactSHA256 != "" {
		s := p.ArtifactSHA256
		d.ArtifactSHA256 = &s
	}
	if p.ModelVersion != "" {
		s := p.ModelVersion
		d.ModelVersion = &s
	}
	c := det.Confidence
	d.Confidence = &c
	if !usable {
		d.ForecastStatus = "horizon_elapsed"
		return
	}
	d.ForecastStatus = "used"
	peak, raw, adj, clamped := det.PeakRPM, det.Raw, det.Damped, det.Clamped
	d.LeadWindowPeak, d.RawPredicted, d.ConfidenceAdj, d.PredictedClamped = &peak, &raw, &adj, &clamped
	d.Safeguards = append(d.Safeguards, det.Safeguards...)
}

// setDecision records the unified decision and which component set it. The prediction "sets" the
// decision only when a USED forecast's value strictly exceeds the reactive floor and minReplicas and
// was not cut to maxReplicas; equality with the reactive value is a tie, never a prediction win.
// A hold (keepCurrent) is keep_current only when the held count is the current one: when the bounds moved it, the
// bound set the decision (min_replicas or max_replicas, with the safeguard bounds_enforced), and the action says
// what became of the write (scale_up, scale_down, a hold_* before a scale-down, scale_error, guard_abort,
// conflict_hold, target_not_allowed, hold_release or recommend).
func (d *decisionRecord) setDecision(predicted, desired int32, keepCurrent bool) {
	d.PredictedReplicas, d.DesiredReplicas = predicted, desired
	used := d.ForecastStatus == "used"
	p := int32(0)
	if used {
		p = predicted
	}
	top := p
	if d.ReactiveReplicas > top {
		top = d.ReactiveReplicas
	}
	switch {
	case keepCurrent && desired > d.CurrentReplicas:
		d.DesiredSource = "min_replicas"
	case keepCurrent && desired < d.CurrentReplicas:
		d.DesiredSource = "max_replicas"
	case keepCurrent:
		d.DesiredSource = "keep_current"
	case top > d.MaxReplicas, used && p > d.ReactiveReplicas && p == d.MaxReplicas && d.hasSafeguard("max_clamp"):
		d.DesiredSource = "max_replicas"
	case top < d.MinReplicas || top == 0:
		d.DesiredSource = "min_replicas"
	case used && p > d.ReactiveReplicas && p > d.MinReplicas:
		d.DesiredSource = "prediction"
	case used && p > d.ReactiveReplicas: // p == minReplicas: the floor, not the forecast, set it
		d.DesiredSource = "min_replicas"
	case used && p == d.ReactiveReplicas:
		d.DesiredSource = "tie"
	default:
		d.DesiredSource = "reactive"
	}
}

// need is the replica count the decision asks for before the bounds: the larger of the reactive count and the used
// forecast's. The v1 path clamps its forecast to maxReplicas first; its count before that clamp is confidence_adjusted.
func (d *decisionRecord) need() int32 {
	if d.ForecastStatus != "used" {
		return d.ReactiveReplicas
	}
	forecast := d.PredictedReplicas
	if forecast == d.MaxReplicas && d.hasSafeguard("max_clamp") && d.ConfidenceAdj != nil {
		forecast = *d.ConfidenceAdj
	}
	return max(d.ReactiveReplicas, forecast)
}

func (d *decisionRecord) hasSafeguard(name string) bool {
	for _, s := range d.Safeguards {
		if s == name {
			return true
		}
	}
	return false
}

// recordDecision stamps the applied action and appends the record (no-op when FORECAST_LOG is unset).
func (r *PredictiveAutoscalerReconciler) recordDecision(d *decisionRecord, action string, applied int32) {
	if d == nil {
		return
	}
	d.At = time.Now().UTC().Format(time.RFC3339)
	d.Action, d.AppliedReplicas = action, applied
	if d.autoscalerName != "" {
		recordDecisionAction(d.autoscalerNamespace, d.autoscalerName, action)
	}
	r.appendForecastLog(d)
}
