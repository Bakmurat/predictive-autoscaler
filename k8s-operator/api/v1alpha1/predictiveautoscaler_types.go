package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PredictiveAutoscalerSpec defines the desired state of PredictiveAutoscaler
// +kubebuilder:validation:XValidation:rule="has(self.scaleTargetRef) != has(self.targetDeployment)",message="name the target in scaleTargetRef or in targetDeployment, in exactly one of them"
// +kubebuilder:validation:XValidation:rule="self.minReplicas <= self.maxReplicas",message="minReplicas must not exceed maxReplicas"
// +kubebuilder:validation:XValidation:rule="!has(self.behavior) || !has(self.behavior.centralForecast) || !has(self.prediction) || !has(self.prediction.engine) || self.prediction.engine == 'statistical'",message="behavior.centralForecast needs prediction.engine statistical (the default)"
// +kubebuilder:validation:XValidation:rule="!has(self.behavior) || !has(self.behavior.centralForecast) || !has(self.prediction) || ((!has(self.prediction.sampleIntervalSeconds) || self.prediction.sampleIntervalSeconds <= 120) && (!has(self.prediction.updateIntervalSeconds) || self.prediction.updateIntervalSeconds <= 120))",message="behavior.centralForecast needs prediction.sampleIntervalSeconds 60 or 120 and prediction.updateIntervalSeconds at most 120 (60 is the default of both, but an autoscaler from before CRD revision 11 has updateIntervalSeconds 300 stored: write 60)"
type PredictiveAutoscalerSpec struct {
	// ScaleTargetRef names the workload to scale, as a HorizontalPodAutoscaler does: a Deployment (apiVersion apps/v1) or an Argo
	// Rollout (apiVersion argoproj.io/v1alpha1) in the autoscaler's own namespace. Set it or targetDeployment, not both.
	// +optional
	ScaleTargetRef *ScaleTargetRef `json:"scaleTargetRef,omitempty"`

	// TargetDeployment names the Deployment to scale. It means the same as a scaleTargetRef to that Deployment.
	// +optional
	TargetDeployment TargetDeployment `json:"targetDeployment,omitzero"`

	// MinReplicas is the minimum number of replicas
	// +kubebuilder:validation:Minimum=1
	MinReplicas int32 `json:"minReplicas"`

	// MaxReplicas is the maximum number of replicas
	// +kubebuilder:validation:Minimum=1
	MaxReplicas int32 `json:"maxReplicas"`

	// Metrics configuration for predictions
	Metrics MetricsConfig `json:"metrics,omitempty"`

	// Prediction configuration
	Prediction PredictionConfig `json:"prediction,omitempty"`

	// Resources configuration for replica calculation
	Resources ResourcesConfig `json:"resources,omitempty"`

	// Mode selects what the operator does with its decision. Recommend (the default, also when the field is absent)
	// computes and publishes the recommended replica count in status, metrics and the decision ledger and writes nothing
	// to the target. Active scales the target. Only an explicit Active authorizes writes.
	// +kubebuilder:validation:Enum=Recommend;Active
	// +kubebuilder:default=Recommend
	// +optional
	Mode string `json:"mode,omitempty"`

	// Behavior tunes how Active mode applies its decisions.
	// +optional
	Behavior *BehaviorConfig `json:"behavior,omitempty"`
}

// BehaviorConfig tunes how decisions are applied.
type BehaviorConfig struct {
	// ScaleDown tunes scale-down.
	// +optional
	ScaleDown *ScaleDownBehavior `json:"scaleDown,omitempty"`

	// Startup sets the scale-out-to-Ready budget the predictive lead is chosen from (engine statistical).
	// +optional
	Startup *StartupBehavior `json:"startup,omitempty"`

	// CentralForecast lets the forecast's central value (the window's point peak) raise the decision instead of the
	// calibrated upper bound, on days for which a replay of the recorded demand says that it pays. The defaults of spec.prediction
	// fit it. It is refused with prediction.engine legacyLstm, and with a prediction.sampleIntervalSeconds or
	// prediction.updateIntervalSeconds above 120: the evidence compares decisions at most 150 seconds apart. Absent: the
	// upper bound and its coverage trust decide.
	// +optional
	CentralForecast *CentralForecastBehavior `json:"centralForecast,omitempty"`
}

// CentralForecastBehavior judges the central forecast by its replayed effect. The operator runs two virtual fleets on
// the measured demand through its own policy, with and without the central forecast, and compares them per UTC day.
type CentralForecastBehavior struct {
	// ShortageCost is the price of being short: how many replica-minutes of idle capacity one replica-minute of
	// shortage (demand above ready capacity) is worth. The central forecast is used on a day only when three days of the
	// week before it are evidence (measured for 90 %, with a forecast for half of the day), when shortageCost x (shortage
	// saved) exceeds the replica-time it added, over these days and every other one on which it lost, and when yesterday was
	// measured for 90 % and alone did not lose more than 1 % of the replica-time, nor in the operator's own comparison of that
	// day. And it is out while it has cost more than it saved since midnight UTC, by more than 5 % of yesterday's replica-time.
	// 120 means that being one replica short for a minute is as bad as keeping one spare replica for two hours.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100000
	ShortageCost int32 `json:"shortageCost"`
}

// CentralForecastStatus is the evidence for the central forecast (absent unless spec.behavior.centralForecast is set).
type CentralForecastStatus struct {
	// InUse: the central forecast was the predictive term of the last decision (in Recommend mode nothing is written).
	InUse bool `json:"inUse"`
	// Reason is NetBenefit when in use, or why it is not: EvidenceCollecting, NoNetBenefit, NotReleased,
	// ForecastMissing, RateUnavailable, DeadlinePassed (the forecast expired before the write), CadenceTooSlow (decisions
	// are too far apart to be judged) or NotEvaluated (the target is paused, not there or in another namespace, there is no lead, the
	// configuration is incomplete, the query is invalid, or forecasting is switched off). The last two keep the evidence.
	Reason string `json:"reason"`
	// +optional
	Message string `json:"message,omitempty"`
	// Basis fingerprints what the evidence is about (target, query, forecast settings, startup configuration, policy, and the
	// operator's own scale-down rule). After a change the recorded demand is replayed anew, with the first forecast; a longer lead
	// changes nothing. Empty before the first usable lead: nothing is replayed yet.
	Basis string `json:"basis"`
	// Days are the complete UTC days of the week before the last replay, oldest first, as that replay of the recorded demand shows
	// them. The verdict is formed from them. Days and history are missing while the operator asks for the recording, for some
	// seconds a day.
	// +optional
	// +listType=map
	// +listMapKey=date
	// +kubebuilder:validation:MaxItems=7
	Days []CentralForecastDay `json:"days,omitempty"`
	// Live are the present UTC day and the one before it as the operator compared them itself, decision by decision, with the
	// forecasts that came. What it missed is missing here, and after a longer interruption older dates stay until it compares
	// again. They let no forecast in. But after a day that the operator saw for at least 90 %, and on which the forecast lost more
	// than 1 % of the replica-time, the forecast stays out for a day, and today it is out while it has lost more than 5 % of
	// yesterday's. After a jump of the operator's clock (clockJumped) it begins anew.
	// +optional
	// +listType=map
	// +listMapKey=date
	// +kubebuilder:validation:MaxItems=2
	Live []CentralForecastDay `json:"live,omitempty"`
	// ClockJumped is when the operator's clock last jumped by more than three minutes, as it showed right after that: somebody has
	// set it, its machine was asleep, or the operator began on a node whose clock was so far behind lastLook. The operator does not
	// know then what the forecast has cost today and yesterday. So live begins anew, and the forecast stays out until live has at
	// least 90 % of yesterday. Then this field goes.
	// +optional
	ClockJumped *metav1.Time `json:"clockJumped,omitempty"`
	// LastLook is when the operator last looked at the target, by its own clock. After a restart it goes on from here.
	// +optional
	LastLook *metav1.Time `json:"lastLook,omitempty"`
	// PublishedBy is the operator process that has written this last: an id that each process makes for itself when it starts. What a
	// process remembers beyond this status counts only while this is its own id. Otherwise it goes on from the status.
	// +optional
	PublishedBy string `json:"publishedBy,omitempty"`
	// Outages are the times in which the operator saw the target in an outage: from the look before a quarter of its pods or more
	// had stopped serving or were gone, to the look that found fewer than that missing. A target at 0 replicas is in one, and one
	// that is gone. They are written down also while there is no lead yet, the query is invalid or forecasting is switched
	// off, and they stay when the basis changes. The rate that is recorded in them is no measure of the demand. So the recorded demand is
	// replayed without and with them, and the smaller saving and the larger cost count: what is recorded in an outage can only keep
	// the forecast out. At most 50; of more the oldest is dropped when it ended more than nine days ago, and otherwise the two oldest
	// become one, with the time between them.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=50
	Outages []CentralForecastSpan `json:"outages,omitempty"`
	// InOutage: the last look found an outage, and the last of them goes on.
	// +optional
	InOutage bool `json:"inOutage,omitempty"`
	// ServedReplicas is how many pods would be Ready at the last look if none had gone: the most that were Ready at a look, but no more
	// than the target's count at that look or any since. When fewer are Ready by a quarter of the count, that is an outage. After a
	// restart it goes on from here.
	// +optional
	ServedReplicas int32 `json:"servedReplicas,omitempty"`
	// VirtualReplicas is the pod count that the policy without a forecast has reached in the operator's own comparison (live). After a
	// restart it goes on from there.
	// +optional
	VirtualReplicas int32 `json:"virtualReplicas,omitempty"`
	// VirtualReplicasWithForecast is the same for the policy that always uses the forecast.
	// +optional
	VirtualReplicasWithForecast int32 `json:"virtualReplicasWithForecast,omitempty"`
	// History is the report of the last replay: what the forecast would have done on the recorded days, used only on those that the
	// verdict allows, and there only while it has not cost too much. Absent until the first replay, and while the operator asks for
	// the recording.
	// +optional
	History *CentralForecastHistory `json:"history,omitempty"`
}

// CentralForecastHistory replays the recorded demand of the last spec.prediction.historyDays days, from the first UTC midnight in them
// on, as if the operator had run then: per UTC day, the policy without a forecast beside the policy that uses the central forecast
// only on the days the evidence before them allows, and on these not while it has cost too much since midnight.
// The replay applies today's capacity, bounds and startup delay to every day, to settled samples of the served traffic
// the query selects, and knows no failed or late forecast. A shortageCost chosen after reading it is fitted to its days.
type CentralForecastHistory struct {
	// From is the time of the first recorded request rate.
	From metav1.Time `json:"from"`
	// To is the end of the replay. It is refreshed at the start of every UTC day, for another shortageCost, and after the operator's
	// clock went back.
	To metav1.Time `json:"to"`
	// ShortageCost is the price the days were judged at.
	ShortageCost int32 `json:"shortageCost"`
	// StartupDelaySeconds is the time a virtual pod took to become ready.
	StartupDelaySeconds int32 `json:"startupDelaySeconds"`
	// Summary adds up the complete days that were judged: on how many the forecast would have been allowed, the shortage
	// without and with it, the replica-time it would have added, and the shortageCost from which the forecast, used on
	// every one of them, would have paid.
	Summary string `json:"summary"`
	// Days holds the replayed UTC days, oldest first, up to the current one.
	// +optional
	// +listType=map
	// +listMapKey=date
	// +kubebuilder:validation:MaxItems=28
	Days []CentralForecastHistoryDay `json:"days,omitempty"`
}

// CentralForecastHistoryDay is one replayed UTC day. Shortage is demand above ready capacity.
type CentralForecastHistoryDay struct {
	Date string `json:"date"`
	// Reason is the verdict for the day, taken from the week before it: NetBenefit (the forecast was allowed), NoNetBenefit,
	// or EvidenceCollecting (fewer than three days of that week are evidence, or the day before was not measured for 90 %).
	Reason string `json:"reason"`
	// MeasuredSeconds is the compared time: a request rate is recorded, and the operator saw no outage.
	MeasuredSeconds int64 `json:"measuredSeconds"`
	// ForecastUsedSeconds is the part of it in which there was a forecast and it was used.
	ForecastUsedSeconds int64 `json:"forecastUsedSeconds"`
	// ShortageSeconds is the shortage without a forecast, in replica-seconds.
	ShortageSeconds int64 `json:"shortageSeconds"`
	// ShortageWithForecastSeconds is the shortage with the forecast used where it was allowed.
	ShortageWithForecastSeconds int64 `json:"shortageWithForecastSeconds"`
	// ReplicaSeconds is the replica-time without a forecast.
	ReplicaSeconds int64 `json:"replicaSeconds"`
	// ReplicaWithForecastSeconds is the replica-time with the forecast used where it was allowed.
	ReplicaWithForecastSeconds int64 `json:"replicaWithForecastSeconds"`
}

// CentralForecastSpan is a time from one look of the operator to another.
type CentralForecastSpan struct {
	From  metav1.Time `json:"from"`
	Until metav1.Time `json:"until"`
}

// CentralForecastDay is one UTC day of the comparison of the policy with the forecast and the one without it, in replica-seconds. A complete
// day is evidence when it was measured for at least 90 % of its 86400 seconds and had a forecast for at least half of them. Of every other one
// only a loss of the forecast counts.
type CentralForecastDay struct {
	Date string `json:"date"`
	// ShortageSavedSeconds is the shortage without the forecast minus the shortage with it (negative: it did worse).
	ShortageSavedSeconds int64 `json:"shortageSavedSeconds"`
	// ExtraReplicaSeconds is the replica-time with the forecast minus the replica-time without it.
	ExtraReplicaSeconds int64 `json:"extraReplicaSeconds"`
	// MeasuredSeconds is the compared time: there is a request rate, and the operator did not see the target in an outage. The last
	// minute before midnight is left out, because its rate is measured on the next day.
	MeasuredSeconds int64 `json:"measuredSeconds"`
	// ForecastSeconds is the part of it that had a usable forecast.
	ForecastSeconds int64 `json:"forecastSeconds"`
	// ReplicaSeconds is the replica-time without the forecast.
	ReplicaSeconds int64 `json:"replicaSeconds"`
}

// ScaleDownBehavior tunes scale-down.
type ScaleDownBehavior struct {
	// HeadroomPercent is the spare request capacity a scale-down must leave in the resulting fleet: Active mode
	// scales down to n replicas only while the measured request rate is at most n x capacity x (1 - headroom/100),
	// where capacity is the per-replica capacity (spec.metrics.requests.capacityPerReplica or targetRPS), so the
	// smallest count it scales down to is ceil(rate / (capacity x (1 - headroom/100))). It prevents
	// oscillation at a replica boundary (a scale-down that the next small rise undoes). Scale-up is unaffected.
	// With spec.behavior.centralForecast, it keeps, as a rule, no replica that only a forecast has added while the evidence
	// keeps the forecast out.
	// 0 disables it. Default 10.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=99
	// +kubebuilder:default=10
	// +optional
	HeadroomPercent *int32 `json:"headroomPercent,omitempty"`

	// DemandMemorySeconds makes a scale-down respect the highest request rate measured in the last this many seconds,
	// not only the current one: the smallest count it scales down to is the one that would serve that peak (with
	// headroomPercent of spare capacity). It keeps capacity through short dips of a bursty workload, at the cost of
	// more replica-time. Scale-up and the forecast's cap are unaffected. The memory is in the operator's process: after
	// a start, a leader change, a changed query or a gap in the measurements, nothing is scaled down until it spans the
	// whole time again.
	// 0 disables it. Default 600.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +optional
	DemandMemorySeconds *int32 `json:"demandMemorySeconds,omitempty"`
}

const (
	// DefaultScaleDownHeadroomPercent applies when spec.behavior.scaleDown.headroomPercent is absent.
	DefaultScaleDownHeadroomPercent int32 = 10
	// DefaultScaleDownDemandMemorySeconds applies when spec.behavior.scaleDown.demandMemorySeconds is absent.
	DefaultScaleDownDemandMemorySeconds int32 = 600
)

// ScaleDownHeadroomPercent is the effective scale-down headroom (the default when the field or a parent is absent).
func (s PredictiveAutoscalerSpec) ScaleDownHeadroomPercent() int32 {
	if s.Behavior == nil || s.Behavior.ScaleDown == nil || s.Behavior.ScaleDown.HeadroomPercent == nil {
		return DefaultScaleDownHeadroomPercent
	}
	return *s.Behavior.ScaleDown.HeadroomPercent
}

// CentralForecast is spec.behavior.centralForecast, nil when absent.
func (s PredictiveAutoscalerSpec) CentralForecast() *CentralForecastBehavior {
	if s.Behavior == nil {
		return nil
	}
	return s.Behavior.CentralForecast
}

// ScaleDownDemandMemorySeconds is the effective demand memory (the default when the field or a parent is absent).
func (s PredictiveAutoscalerSpec) ScaleDownDemandMemorySeconds() int32 {
	if s.Behavior == nil || s.Behavior.ScaleDown == nil || s.Behavior.ScaleDown.DemandMemorySeconds == nil {
		return DefaultScaleDownDemandMemorySeconds
	}
	return *s.Behavior.ScaleDown.DemandMemorySeconds
}

const (
	// ModeRecommend computes and publishes decisions without writing to the target.
	ModeRecommend = "Recommend"
	// ModeActive scales the target.
	ModeActive = "Active"

	// PresetIstio measures the target's requests with Istio's destination-reported istio_requests_total (the default).
	PresetIstio = "istio"
	// PresetPrometheus measures the target's requests with the user's PromQL template (source.query).
	PresetPrometheus = "prometheus"
)

// EffectiveMode is the mode the operator applies: Active only when explicitly set, Recommend otherwise.
func (s PredictiveAutoscalerSpec) EffectiveMode() string {
	if s.Mode == ModeActive {
		return ModeActive
	}
	return ModeRecommend
}

// ScaleTargetRef names the target of an autoscaler in the autoscaler's own namespace.
// +kubebuilder:validation:XValidation:rule="(self.apiVersion == 'apps/v1' && self.kind == 'Deployment') || (self.apiVersion == 'argoproj.io/v1alpha1' && self.kind == 'Rollout')",message="the target is a Deployment (apiVersion apps/v1) or an Argo Rollout (apiVersion argoproj.io/v1alpha1, kind Rollout)"
type ScaleTargetRef struct {
	// APIVersion of the target: apps/v1 for a Deployment, argoproj.io/v1alpha1 for a Rollout.
	APIVersion string `json:"apiVersion"`

	// Kind of the target: Deployment or Rollout.
	Kind string `json:"kind"`

	// Name of the target.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// TargetDeployment specifies the target deployment
type TargetDeployment struct {
	// Name of the deployment
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// Namespace of the deployment; must equal the PredictiveAutoscaler's namespace
	Namespace string `json:"namespace"`

	// Container name (optional, defaults to first container)
	Container string `json:"container,omitempty"`
}

// MetricsConfig defines metrics to monitor
type MetricsConfig struct {
	// CPU has the autoscaler go by the CPU that the pods use, as an HPA does: the demand is the CPU of all pods, and one pod
	// is to use targetPercent of the CPU that it asks for. It needs no query and no capacity. It changes nothing when requests
	// has one of them, and with engine legacyLstm.
	CPU *CPUMetric `json:"cpu,omitempty"`

	// Memory is ignored.
	Memory *MemoryMetric `json:"memory,omitempty"`

	// Request rate metrics configuration
	Requests *RequestsMetric `json:"requests,omitempty"`
}

// CPUMetric is the CPU of the pods as the demand.
type CPUMetric struct {
	// Enabled false: the field changes nothing.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// TargetPercent is the part of its CPU request that a pod is to use, in percent, like averageUtilization of an HPA. It can be
	// more than 100 when the CPU limit is higher than the request.
	// +kubebuilder:default=70
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	TargetPercent int32 `json:"targetPercent,omitempty"`
}

// MemoryMetric is accepted and ignored.
type MemoryMetric struct {
	// Enabled is ignored
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// TargetPercent is ignored
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	TargetPercent int32 `json:"targetPercent,omitempty"`
}

// RequestsMetric defines request rate metric configuration. The per-replica capacity is capacityPerReplica (or the
// deprecated targetRPS); with neither, the operator computes no replica count and holds the current one.
// +kubebuilder:validation:XValidation:rule="!(has(self.capacityPerReplica) && has(self.targetRPS))",message="set capacityPerReplica or the deprecated targetRPS, not both"
// +kubebuilder:validation:XValidation:rule="!has(self.capacityPerReplica) || (isQuantity(string(self.capacityPerReplica)) && quantity(string(self.capacityPerReplica)).isGreaterThan(quantity('0')) && quantity(string(self.capacityPerReplica)).compareTo(quantity('1000000')) <= 0)",message="capacityPerReplica must be greater than 0 and at most 1000000 requests per second"
type RequestsMetric struct {
	// Enabled lets engine legacyLstm forecast the request rate; without true it makes no forecast. Only that engine reads it.
	// The request rate is measured and scales in any case.
	// +optional
	Enabled bool `json:"enabled"`

	// CapacityPerReplica is the request rate, in requests per second, that one ready replica serves within its SLO
	// (for example its p99 latency target) under the real request mix. Decimals are allowed ("12.5"). Measure it with a
	// load test of one replica; the operator never assumes a default. Greater than 0 and at most 1000000.
	// +optional
	CapacityPerReplica *resource.Quantity `json:"capacityPerReplica,omitempty"`

	// TargetRPS is the integer requests per second one replica serves. Deprecated: use capacityPerReplica, which means
	// the same and allows decimals. Setting both is rejected.
	// +kubebuilder:validation:Minimum=1
	// +optional
	TargetRPS int32 `json:"targetRPS,omitempty"`

	// Source names the request-rate signal of the target (default: the istio preset).
	// +optional
	Source *MetricSource `json:"source,omitempty"`
}

// MetricSource is the PromQL that measures the target's requests per second: an instant expression returning exactly
// one series. A template may use only {{ .Namespace }} and {{ .Name }} (the target), which are escaped as PromQL string
// content.
// +kubebuilder:validation:XValidation:rule="self.preset == 'prometheus' ? (has(self.query) && size(self.query) > 0) : !has(self.query)",message="query is required with preset prometheus and not allowed otherwise"
type MetricSource struct {
	// +kubebuilder:validation:Enum=istio;prometheus
	// +kubebuilder:default=istio
	Preset string `json:"preset,omitempty"`
	// +kubebuilder:validation:MaxLength=8192
	// +optional
	Query string `json:"query,omitempty"`
}

// ReplicaWriter identifies another object that writes the target's replica count.
type ReplicaWriter struct {
	// Group is the writer's API group (empty for the core group).
	// +optional
	Group string `json:"group,omitempty"`
	Kind  string `json:"kind"`
	// Namespace is the writer's own namespace (a legacy-group autoscaler may live in another namespace than the target).
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// Reason says why the object counts as a writer when its kind alone does not: PausedReplicas (a paused KEDA
	// ScaledObject holding a fixed count) or LegacyAPIGroup (any autoscaler of the legacy group, whatever its spec).
	// +optional
	Reason string `json:"reason,omitempty"`
}

const (
	// WriterReasonPausedReplicas marks a KEDA ScaledObject paused with a fixed replica count.
	WriterReasonPausedReplicas = "PausedReplicas"
	// WriterReasonLegacyAPIGroup marks a PredictiveAutoscaler of the legacy API group.
	WriterReasonLegacyAPIGroup = "LegacyAPIGroup"
)

// String is the writer as conditions, events and the decision ledger name it.
func (w ReplicaWriter) String() string {
	switch w.Reason {
	case WriterReasonLegacyAPIGroup:
		return w.Kind + "." + w.Group + "/" + w.Namespace + "/" + w.Name
	case WriterReasonPausedReplicas:
		return w.Kind + "/" + w.Name + " (paused-replicas)"
	}
	return w.Kind + "/" + w.Name
}

// MetricSourceStatus is the compiled request-rate query the forecasting service and the trainer use: they accept it
// only when ObservedGeneration equals the object's generation, TargetUID the target's UID and SHA256 the query's hash.
type MetricSourceStatus struct {
	Query              string `json:"query,omitempty"`
	SHA256             string `json:"sha256,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	TargetUID          string `json:"targetUID,omitempty"`
	Contract           string `json:"contract,omitempty"`
}

// PredictionConfig defines prediction settings
// +kubebuilder:validation:XValidation:rule="(has(self.engine) && self.engine != 'statistical') || !has(self.historyDays) || self.historyDays >= 2",message="historyDays must be at least 2 with engine statistical (the calibration scale is fitted from residuals one day apart)"
type PredictionConfig struct {
	// Enabled turns the forecasting component on or off. When false the operator scales the target from
	// the reactive request-rate rule only, which makes it a matched reactive-only control for benchmarks.
	// Defaults to true.
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`

	// HorizonMinutes is how far ahead to predict (in minutes), at most 60 with engine statistical
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=5
	HorizonMinutes int32 `json:"horizonMinutes,omitempty"`

	// LeadTimeMinutes is how early to scale before predicted load with engine legacyLstm. Engine statistical does not use it:
	// it chooses its lead from spec.behavior.startup and minLeadSeconds.
	// +kubebuilder:default=15
	// +kubebuilder:validation:Minimum=1
	LeadTimeMinutes int32 `json:"leadTimeMinutes,omitempty"`

	// UpdateIntervalSeconds is how often the operator decides, the reactive part included. With engine statistical it is
	// rounded up to the forecast grid (sampleIntervalSeconds).
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=60
	UpdateIntervalSeconds int32 `json:"updateIntervalSeconds,omitempty"`

	// The forecast contract v2 settings (forecast_v2_types.go); used only with engine statistical.
	ForecastV2Settings `json:",inline"`
}

// ResourcesConfig defines resource configuration for calculations
type ResourcesConfig struct {
	// CPURequestMillicores is the CPU request per pod in millicores
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=1
	CPURequestMillicores int32 `json:"cpuRequestMillicores,omitempty"`

	// MemoryRequestMB is the memory request per pod in MB
	// +kubebuilder:default=128
	// +kubebuilder:validation:Minimum=1
	MemoryRequestMB int32 `json:"memoryRequestMB,omitempty"`

	// BaselineRPM is the baseline requests per minute
	// +kubebuilder:default=10000
	// +kubebuilder:validation:Minimum=1
	BaselineRPM int32 `json:"baselineRPM,omitempty"`
}

// PredictiveAutoscalerStatus defines the observed state of PredictiveAutoscaler
type PredictiveAutoscalerStatus struct {
	// CurrentReplicas is the target's desired replica count observed in the last reconcile. A zero is reported, not
	// left out: it is what a paused target shows.
	// +optional
	CurrentReplicas int32 `json:"currentReplicas"`

	// PredictedReplicas is the last calculated (desired) replica count. Deprecated: kept with its historical meaning
	// for compatibility until the API-group migration; use calculatedReplicas and forecastReplicas.
	PredictedReplicas int32 `json:"predictedReplicas,omitempty"`

	// ObservedGeneration is the spec generation the status describes.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Mode is the mode applied in the last reconcile (Recommend or Active).
	Mode string `json:"mode,omitempty"`

	// ForecastReplicas is the replica count derived from the forecast alone (absent when no forecast was used).
	ForecastReplicas int32 `json:"forecastReplicas,omitempty"`

	// CalculatedReplicas is the decision rule's result: clamp(max(forecast, reactive), min, max), or the held count
	// when the current request rate is unavailable (the nearest bound when that count is outside minReplicas and
	// maxReplicas). Absent while no per-replica capacity is configured: the recommendation is then incomplete
	// (CapacityConfigured=False) and the decision holds the current count. Absent too while the target is paused
	// (0 desired replicas): nothing is wanted of it.
	CalculatedReplicas int32 `json:"calculatedReplicas,omitempty"`

	// StabilizedReplicas is what Active mode applies after the scale-down stabilization and cooldown (Active only:
	// Recommend mode keeps no hypothetical scale history, so it is absent there).
	StabilizedReplicas int32 `json:"stabilizedReplicas,omitempty"`

	// AppliedReplicas is the replica count of the last successful write to the target (Active only).
	AppliedReplicas int32 `json:"appliedReplicas,omitempty"`

	// ReadyReplicas is the target's ready replica count observed in the last reconcile (a zero is reported).
	// +optional
	ReadyReplicas int32 `json:"readyReplicas"`

	// TargetKind is the kind of the target the status describes: Deployment or Rollout.
	TargetKind string `json:"targetKind,omitempty"`

	// TargetName is its name.
	TargetName string `json:"targetName,omitempty"`

	// TargetUID is the UID of the target the status describes. When the target is replaced or retargeted,
	// the target-specific history (appliedReplicas, lastScaleTime) is cleared.
	TargetUID string `json:"targetUID,omitempty"`

	// Conflicts lists the other replica writers the last coexistence check found on the target. With a failed check
	// (ConflictDetected=Unknown) it holds those found before the failure.
	// +optional
	// +listType=atomic
	Conflicts []ReplicaWriter `json:"conflicts,omitempty"`

	// MetricSource is the compiled request-rate query (absent while the configuration is invalid).
	MetricSource *MetricSourceStatus `json:"metricSource,omitempty"`

	// CentralForecast is the evidence for the central forecast (absent unless spec.behavior.centralForecast is set).
	// +optional
	CentralForecast *CentralForecastStatus `json:"centralForecast,omitempty"`

	// Prediction is the forecast contract v2 state (engine statistical only): the published lead the forecasting
	// service reads, the startup measurement, and the last forecast with the operator's own verdict on it.
	// +optional
	Prediction *PredictionStatus `json:"prediction,omitempty"`

	// LastPrediction is the timestamp of the last prediction
	LastPrediction *metav1.Time `json:"lastPrediction,omitempty"`

	// LastScaleTime is the timestamp of the last scaling action
	LastScaleTime *metav1.Time `json:"lastScaleTime,omitempty"`

	// Conditions represent the latest available observations: Ready, CapacityConfigured, TelemetryAvailable,
	// ForecastAvailable, ScalingActive, ScalingLimited, ConflictDetected, VPAInterference, ScaleOutBlocked,
	// ScaleDownHeadroom, ScaleDownReadiness and, with engine statistical, PredictionReady. ScalingActive is True with reason Active; when False its reason
	// names why scaling on demand is off: RecommendMode, TargetPaused (the target has 0 desired
	// replicas: nothing is written in any mode until its count is positive again; the operator never writes 0),
	// TargetNotAllowed (the operator's write allowlist does not name the target at its current UID), Conflict,
	// CheckFailed, GuardAborted, CapacityMissing or TelemetryHold (the current count is held), ReleaseHold (an Argo Rollout
	// whose release is halted, or was given up and still gets requests: a new count would keep its controller from ending it),
	// BoundsEnforced (no need could be computed and the count was outside minReplicas and maxReplicas: it is brought
	// inside them, and the message says whether that was written), or the failure reason of Ready.
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:resource:shortName=pa
//+kubebuilder:metadata:labels="autoscaling.devkuban.com/crd-revision=12"
//+kubebuilder:metadata:annotations="argocd.argoproj.io/sync-options=Prune=false,Delete=false,ServerSideApply=true"
//+kubebuilder:metadata:annotations="argocd.argoproj.io/sync-wave=-1"
//+kubebuilder:printcolumn:name="Target",type="string",JSONPath=".spec['scaleTargetRef','targetDeployment'].name"
//+kubebuilder:printcolumn:name="Min",type="integer",JSONPath=".spec.minReplicas"
//+kubebuilder:printcolumn:name="Max",type="integer",JSONPath=".spec.maxReplicas"
//+kubebuilder:printcolumn:name="Mode",type="string",JSONPath=".status.mode"
//+kubebuilder:printcolumn:name="Current",type="integer",JSONPath=".status.currentReplicas"
//+kubebuilder:printcolumn:name="Calculated",type="integer",JSONPath=".status.calculatedReplicas"
//+kubebuilder:printcolumn:name="Applied",type="integer",JSONPath=".status.appliedReplicas"
//+kubebuilder:printcolumn:name="Ready",type="integer",JSONPath=".status.readyReplicas"
//+kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// PredictiveAutoscaler is the Schema for the predictiveautoscalers API
type PredictiveAutoscaler struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec   PredictiveAutoscalerSpec   `json:"spec"`
	Status PredictiveAutoscalerStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// PredictiveAutoscalerList contains a list of PredictiveAutoscaler
type PredictiveAutoscalerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PredictiveAutoscaler `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PredictiveAutoscaler{}, &PredictiveAutoscalerList{})
}
