package controllers

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Scaling configuration constants
const (
	predictionCacheTTL      = 5 * time.Minute        // How often to refresh ML API predictions
	predictionStaleMax      = 2 * predictionCacheTTL // Oldest cached forecast still usable while the ML API is unreachable
	scaleDownStabilization  = 5 * time.Minute        // Wait after scale-up before any scale-down
	scaleDownCooldown       = 2 * time.Minute        // Minimum time between scale-down operations
	scaleDownMaxPercent     = 10                     // Max % of pods to remove per scale-down
	scaleDownMinPods        = 2                      // Min pods to remove per scale-down (whichever is greater)
	defaultLeadTimeMinutes  = 20                     // Default prediction lead time
	defaultHorizonMinutes   = 60                     // Default prediction horizon
	defaultReconcileSeconds = 60                     // Default reconcile interval (fast for reactive)
	minReconcileSeconds     = 30                     // Minimum reconcile interval
	vmQueryTimeout          = 10 * time.Second       // The metrics client's own limit; each query is bounded below it (forecast_wait.go)
	mlAPITimeout            = 30 * time.Second       // The HTTP client's own limit; each request is bounded far below it (forecast_wait.go)
)

// cachedPrediction stores ML API predictions with a TTL to avoid
// hammering the ML API on every 60s reconcile cycle.
type cachedPrediction struct {
	response  *MLPredictionResponse
	fetchedAt time.Time
	binding   string // the PA, target and compiled query the forecast belongs to (forecastBinding)
}

// forecastBinding identifies what a cached forecast is valid for: the PA object, the target object and the compiled
// query with its contract. A change of any of them invalidates the cache.
func forecastBinding(a *autoscalerv1alpha1.PredictiveAutoscaler) string {
	ms := a.Status.MetricSource
	if ms == nil {
		return string(a.UID) + "|-"
	}
	return string(a.UID) + "|" + ms.TargetUID + "|" + ms.SHA256 + "|" + ms.Contract
}

// scaleState tracks scaling history per deployment for stabilization.
type scaleState struct {
	lastScaleUp        time.Time // When we last scaled up (blocks scale-down for stabilization window)
	lastScaleDown      time.Time // When we last scaled down (enforces cooldown between scale-downs)
	belowCurrentSince  time.Time // When desired first dropped below current (zero = not below)
	overestimateStreak int       // Consecutive reconciles where predicted/reactive > threshold
	lastRPM            float64   // Previous reconcile's current RPM (for ramp-up detection)
	reEvalCounter      int       // Counts reconciles since last periodic re-evaluation (OPER-01)
	overrideActive     bool      // True when overestimate cap fired; bypasses stabilization (OPER-03)
	windowDue          bool      // True after the target could not serve, or may not have: the next scale-down waits the window, override or not
	demand             demandMemory
	asked              []askedCount   // what the decisions of the last scaleDownStabilization asked for
	left               int32          // the count that the last decision left, when the policy alone made it and it took effect (0: something else had a say)
	without            *targetWithout // the target as it would be now without forecasts (nil: as it is, for none of its pods is a forecast's; tell)
	// The state belongs to one mode and one target object: it is reset when either changes, so hypothetical
	// (Recommend-mode) history never carries into Active mode and a re-created target starts clean. Its
	// signal-dependent part also belongs to one compiled query (signal = its hash) and restarts when that changes.
	mode      string
	signal    string
	targetUID types.UID
	// autoscalerUID: an autoscaler deleted and created again under its name starts clean too, also when no reconcile
	// saw it missing.
	autoscalerUID types.UID
	// paused: the target had 0 desired replicas at the last reconcile. A resume (back to a positive count) resets the
	// state like a mode change.
	paused bool
	// Replay-only (Codex C-52): the differential harness rebases wall-clock timestamps so a
	// recorded sequence can be replayed at its own cadence through the real decision
	// functions. Unused in production -- nothing outside replay_harness_test.go sets these.
	replayAnchor time.Time
	replayWall   time.Time
}

// askedCount is the count that the decision at a time asked for (within the bounds of that time, before the scale-down holds).
type askedCount struct {
	at time.Time
	n  int32
}

// ask keeps a decision's count for scaleDownStabilization. A time after now is from before the clock was set back.
func (s *scaleState) ask(now time.Time, n int32) {
	s.asked = append(slices.DeleteFunc(s.asked, func(a askedCount) bool {
		return a.at.After(now) || now.Sub(a.at) >= scaleDownStabilization
	}), askedCount{now, n})
}

// targetWithout is the target as it would be now if no forecast had asked for more pods.
type targetWithout struct {
	state         scaleState
	count, before int32     // after the last decision, and before it
	at            time.Time // the last decision
	apart         time.Time // the last decision at which the two had different counts, or a forecast asked for more pods than the rate
}

// tell says how many pods the target would have now without forecasts (nil: as many as it has). What it has more is a forecast's, and nothing else is.
//
// It counts them beside the target, from the first decision on in which a forecast asks for more pods than the rate: the same policy goes on without
// forecasts, from the same count, with the same waits and on the same rates. (The virtual fleet of the evidence cannot say it. It knows nothing of what
// holds the target alone, and may have fewer pods after that without any forecast.)
//
// The count ends as soon as anything but the policy has a say in the target's (left): somebody who sets it, a release, another writer, the allowlist, a
// write that fails or may have failed, a query that is invalid or another one, a target that cannot be read or is another one, a pause, Recommend mode, a
// time without spec.behavior.centralForecast, a restart. Any of the pods may be there for that reason then. So none of them is a forecast's until one asks
// for more again: when in doubt the headroom keeps them. Pods that are not Ready do not end it: this count holds for them by itself.
//
// So it is not always the count that the target would have. It takes the pods of a forecast that still start for its own, holds for them and begins its wait
// anew. It goes down some minutes later then, or not at all when the headroom holds again before that. More rarely it goes down sooner: when pods that the rate
// has asked for would still start, when crashed pods leave with a scale-down of the target alone, or by one decision when only this count changes (wrote).
//
// It also ends when the two have been alike for a quarter of an hour. The policy waits for ten minutes at the most, five after a scale-up and then five
// below the count. So nothing that a forecast has done tells them apart any more.
func (r *PredictiveAutoscalerReconciler) tell(s *scaleState, p policyParams, pods podCount, desired int32, rpm *float64) *int32 {
	now, w, left := r.now(), s.without, s.left
	s.without, s.left = nil, 0 // until this decision has taken effect
	alike := w != nil && w.count == pods.current && w.at.Sub(w.apart) >= 3*scaleDownStabilization
	if w == nil || left != pods.current || alike {
		w = &targetWithout{state: *s, count: pods.current}
		w.state.demand.samples, w.state.asked = slices.Clone(s.demand.samples), slices.Clone(s.asked)
	}
	d := r.policyStep(&w.state, p, w.count, rpm, nil, nil)
	// A smaller fleet is held sooner when some pods are not Ready. Nobody knows which pods a forecast has added, so this count takes all pods that are
	// not Ready as its own.
	if floor := readinessFloor(w.count-pods.current+pods.ready, pods.lost, d.Reactive, w.count, p.Max); d.Desired < w.count && floor >= d.Applied {
		d.Applied, w.state.belowCurrentSince = floor, time.Time{}
	}
	if desired > d.Desired || pods.current != w.count {
		w.apart = now
	}
	if w.apart.IsZero() { // no forecast has asked for more
		return nil
	}
	w.count, w.before, w.at, s.without = d.Applied, w.count, now, w
	return &w.count
}

// wrote starts the timers of a write from one count to another at now: after it was applied, and also when its outcome is not
// known (writeUnknown). It may have been applied then, and the next decision, seconds later, must not remove more pods as if
// nothing had happened. A write takes time, and a wait can end one decision later for it. So the target without forecasts, if this decision changes
// its count as well, has written in the same moment. (When this decision writes nothing, its waits begin with the decision.)
func (s *scaleState) wrote(from, to int32, now time.Time) {
	if to > from {
		s.lastScaleUp, s.belowCurrentSince = now, time.Time{}
	} else {
		s.lastScaleDown, s.overrideActive, s.windowDue = now, false, false // the override ends with a scale-down (per D-12)
	}
	if w := s.without; w != nil && w.count != w.before {
		w.state.wrote(w.before, w.count, now)
	}
}

// PredictiveAutoscalerReconciler reconciles a PredictiveAutoscaler object.
// It is the SINGLE SOURCE OF TRUTH for deployment replicas, combining:
//   - Predictive baseline: ML predictions within lead-time window
//   - Reactive floor: current RPM from VictoriaMetrics
//   - Formula: desired = max(predicted, reactive, minReplicas)
type PredictiveAutoscalerReconciler struct {
	client.Client
	Log            logr.Logger
	Scheme         *runtime.Scheme
	forecastLedger forecastLedgerState
	// Recorder emits Kubernetes events on condition transitions and scaling actions (nil-safe).
	Recorder events.EventRecorder
	// APIReader reads straight from the API server (no cache): the autoscaler before a decision with a central forecast
	// (stored), the coexistence check and the write guard. nil falls back to the client (tests).
	APIReader client.Reader
	// Discovery is an uncached discovery client: optional APIs (KEDA, VPA) count as absent only when a fresh discovery
	// shows they are not served. nil (tests) treats them as served.
	Discovery APIDiscovery
	// MLAPI reaches the forecasting service (token, TLS, no redirects); nil builds one from the environment on first use.
	MLAPI     *mlAPIClient
	mlAPIOnce sync.Once
	// MetricsStore reads the metrics store (credentials, CA, plain headers); nil builds one from the environment on first use.
	MetricsStore     *metricsStoreClient
	metricsStoreOnce sync.Once
	// Clock is the time source of the forecast v2 path and the startup measurement (nil: time.Now); tests inject one.
	Clock func() time.Time
	// forecastWait, metricsWait and historyWait account what reconciles wait for the forecasting service, the metrics
	// backend and the recorded demand (central_history.go), cumulatively across autoscalers (forecast_wait.go).
	forecastWait, metricsWait, historyWait waitAllowance
	// WriteAllowlist, when set, limits every replica write to the listed Deployments at their reviewed UIDs
	// (write_allowlist.go); nil restricts nothing.
	WriteAllowlist *WriteAllowlist
	// CentralForecastUse releases central forecasts for decisions (CENTRAL_FORECAST_USE); false collects and publishes
	// their evidence only.
	CentralForecastUse bool

	// Workers is how many autoscalers are decided at the same time (0: one).
	Workers int
	busy    running

	mu       sync.Mutex
	memories map[string]*memory // by autoscaler: use of()
	process  string             // use processID()
}

// stuckAfter is far more than the deadlines of all requests of one reconcile together.
var stuckAfter = 5 * time.Minute

// Alive is the check behind /healthz. It fails when a reconcile does not end: each request in one has a deadline, so some
// library hangs, and that worker decides for no autoscaler any more. The Lease is still renewed then, so no other pod takes over
// either. The kubelet restarts the container.
func (r *PredictiveAutoscalerReconciler) Alive(*http.Request) error {
	if r.busy.longerThan(stuckAfter) {
		return fmt.Errorf("a reconcile has not ended for more than %s", stuckAfter)
	}
	return nil
}

func (r *PredictiveAutoscalerReconciler) mlAPI() *mlAPIClient {
	r.mlAPIOnce.Do(func() {
		if r.MLAPI == nil {
			r.MLAPI = newMLAPIClientFromEnv(mlAPITimeout)
		}
	})
	return r.MLAPI
}

func (r *PredictiveAutoscalerReconciler) metricsStore() *metricsStoreClient {
	r.metricsStoreOnce.Do(func() {
		if r.MetricsStore == nil {
			r.MetricsStore = newMetricsStoreClientFromEnv(vmQueryTimeout)
		}
	})
	return r.MetricsStore
}

func (r *PredictiveAutoscalerReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// stored is the autoscaler as the API server has it. It is read into an empty one: a client leaves in the object what the answer does not name.
func (r *PredictiveAutoscalerReconciler) stored(ctx context.Context, key client.ObjectKey) (a autoscalerv1alpha1.PredictiveAutoscaler, err error) {
	ctx, cancel := context.WithTimeout(ctx, identityGuardTimeout)
	defer cancel()
	err = r.reader().Get(ctx, key, &a)
	return a, err
}

// identityGuard re-reads, uncached, the target and the autoscaler immediately before a write: the write is refused when the
// target was replaced or takes no count any more (workload.Hold), when the autoscaler was deleted or changed (UID, generation,
// mode no longer Active), or when the published evidence for the central forecast is not the one that this decision has read.
// The autoscaler comes last: it holds the right to write, and the write itself notices whatever happens to the target (its
// Scale's resourceVersion).
func (r *PredictiveAutoscalerReconciler) identityGuard(ctx context.Context, pa *autoscalerv1alpha1.PredictiveAutoscaler, target *workload) string {
	ctx, cancel := context.WithTimeout(ctx, identityGuardTimeout)
	defer cancel()
	again, err := readWorkload(ctx, r.reader(), target.Kind, types.NamespacedName{Namespace: target.Namespace, Name: target.Name})
	if err != nil {
		return "target re-read failed: " + err.Error()
	}
	if again.UID != target.UID {
		return "the target " + target.Kind + " was replaced during the reconcile"
	}
	if again.Hold != "" {
		return "the target " + target.Kind + " changed during the reconcile: " + again.Hold
	}
	var fresh autoscalerv1alpha1.PredictiveAutoscaler
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: pa.Namespace, Name: pa.Name}, &fresh); err != nil {
		return "autoscaler re-read failed: " + err.Error()
	}
	if fresh.UID != pa.UID || fresh.Generation != pa.Generation || fresh.Spec.EffectiveMode() != autoscalerv1alpha1.ModeActive {
		return "the autoscaler changed during the reconcile"
	}
	if pa.Spec.CentralForecast() != nil && !apiequality.Semantic.DeepEqual(fresh.Status.CentralForecast, pa.Status.CentralForecast) {
		return "the evidence in the status changed during the reconcile"
	}
	return ""
}

// MLPredictionRequest represents the request to ML API
type MLPredictionRequest struct {
	Application    string `json:"application"`
	Namespace      string `json:"namespace"`
	MetricType     string `json:"metric_type"`
	HorizonMinutes int32  `json:"horizon_minutes"`
	// The PredictiveAutoscaler whose compiled query (status.metricSource) the service resolves and checks; the query
	// itself is never sent.
	AutoscalerName       string `json:"autoscaler_name,omitempty"`
	AutoscalerNamespace  string `json:"autoscaler_namespace,omitempty"`
	AutoscalerUID        string `json:"autoscaler_uid,omitempty"`
	AutoscalerGeneration int64  `json:"autoscaler_generation,omitempty"`
	TargetUID            string `json:"target_uid,omitempty"`
	MetricQuerySHA256    string `json:"metric_query_sha256,omitempty"`
	Contract             string `json:"contract,omitempty"`
}

// MLPredictionResponse represents the response from ML API
type MLPredictionResponse struct {
	Predictions    []float64 `json:"predictions"`
	Confidence     float64   `json:"confidence"`
	ModelName      string    `json:"model_name"`
	ModelVersion   string    `json:"model_version"`
	ModelTrainedAt string    `json:"model_trained_at"`
	// The signal the forecast was computed on; a forecast is used only when both equal the compiled query's.
	MetricQuerySHA256 string `json:"metric_query_sha256"`
	Contract          string `json:"contract"`
	// Provenance from the trainer's sidecar, passed through by the API (empty when unknown).
	TrainingCutoff    string `json:"training_cutoff"`
	ArtifactSHA256    string `json:"artifact_sha256"`
	InferenceInputEnd string `json:"inference_input_end"`
	SequenceLength    int32  `json:"sequence_length"`
	HorizonMinutes    int32  `json:"horizon_minutes"`
	Timestamp         string `json:"timestamp"`
	// Set by the operator at fetch time (not part of the API payload): when the forecast was
	// issued and the time its horizon steps are anchored on (inference_input_end when the API
	// reports it, otherwise the issuance time). Used to exclude elapsed steps on cached reuse.
	issuedAt time.Time
	anchorAt time.Time
	// C-85: the API's error figure travels with its provenance. A null/absent mape with
	// MAPEMeasured=false means NOTHING WAS SCORED -- it is not a perfect score. Go's json
	// decoder leaves a float64 at 0 for null, which is exactly the ambiguity these two fields
	// resolve; consult them before reading MAPE.
	MAPE         float64 `json:"mape"`
	MAPEMeasured bool    `json:"mape_measured"`
	MAPEScored   int     `json:"mape_scored"`
	// Optional diagnostics never participate in the core prediction decode or scaling policy.
	components                                     *forecastComponents
	operatorRunID, lookupID, attemptID, issuanceID string
}

// predictionEnabled reports whether the forecasting component is on for this autoscaler
// (spec.prediction.enabled; nil means true).
func predictionEnabled(a *autoscalerv1alpha1.PredictiveAutoscaler) bool {
	return a.Spec.Prediction.Enabled == nil || *a.Spec.Prediction.Enabled
}

// VMInstantQueryResponse represents the VictoriaMetrics instant query response
type VMInstantQueryResponse struct {
	Status    string `json:"status"`
	IsPartial bool   `json:"isPartial"` // VictoriaMetrics: some storage nodes did not answer
	Data      struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Value [2]interface{} `json:"value"` // [timestamp, "value_string"]
		} `json:"result"`
	} `json:"data"`
}

//+kubebuilder:rbac:groups=autoscaling.devkuban.com,resources=predictiveautoscalers,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=autoscaling.devkuban.com,resources=predictiveautoscalers/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=autoscaling.devkuban.com,resources=predictiveautoscalers/finalizers,verbs=update
//+kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch
//+kubebuilder:rbac:groups=apps,resources=deployments/scale,verbs=get;update
//+kubebuilder:rbac:groups=argoproj.io,resources=rollouts,verbs=get
//+kubebuilder:rbac:groups=argoproj.io,resources=rollouts/scale,verbs=get;update
//+kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
//+kubebuilder:rbac:groups=apps,resources=replicasets,verbs=get;list
//+kubebuilder:rbac:groups="",resources=events,verbs=create;patch
//+kubebuilder:rbac:groups=autoscaling,resources=horizontalpodautoscalers,verbs=get;list;watch
//+kubebuilder:rbac:groups=keda.sh,resources=scaledobjects,verbs=get;list;watch
//+kubebuilder:rbac:groups=autoscaling.k8s.io,resources=verticalpodautoscalers,verbs=get;list;watch
//+kubebuilder:rbac:groups=autoscaler.example.com,resources=predictiveautoscalers,verbs=get;list;watch
//+kubebuilder:rbac:groups=apiextensions.k8s.io,resources=customresourcedefinitions,resourceNames=predictiveautoscalers.autoscaling.devkuban.com,verbs=get

// Reconcile is the unified scaling loop. On every cycle (default 60s):
// 1. Get ML predictions (cached 5 min) → predicted replicas within lead-time window
// 2. Query VictoriaMetrics for current RPM → reactive replicas
// 3. desired = max(predicted, reactive, minReplicas)
// 4. Scale up immediately, scale down with stabilization
func (r *PredictiveAutoscalerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := r.Log.WithValues("predictiveautoscaler", req.NamespacedName)
	defer r.busy.begin(req.String())()

	// Fetch the PredictiveAutoscaler instance
	var autoscaler autoscalerv1alpha1.PredictiveAutoscaler
	if err := r.Get(ctx, req.NamespacedName, &autoscaler); err != nil {
		if errors.IsNotFound(err) {
			log.Info("PredictiveAutoscaler resource not found, ignoring")
			forgetConditionMetrics(req.Namespace, req.Name)
			r.forget(req.NamespacedName.String())
			return ctrl.Result{}, nil
		}
		log.Error(err, "Failed to get PredictiveAutoscaler")
		return ctrl.Result{}, err
	}

	key := req.NamespacedName.String()
	mine := r.ofObject(key, &autoscaler)
	// A retry comes first, after a failed /scale write or a missing rate: nothing runs before it is due, also not the reconcile that
	// the failure's own status update triggers, and it does not wait for the next interval or grid origin.
	retry := !mine.retryAt.IsZero()
	again := false // this is the second decision of its interval, for want of the rate
	if retry {
		if wait := mine.retryAt.Sub(r.now()); wait > 0 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
		if rest := mine.usualAt.Sub(r.now()); mine.askAgain != "" && rest >= missingRateRest { // also a look that comes late
			if again = r.answersAgain(ctx, key, mine.askAgain, rest); !again && rest-missingRateLook >= missingRateRest {
				mine.retryAt = r.now().Add(missingRateLook)
				return ctrl.Result{RequeueAfter: missingRateLook}, nil
			}
		}
	}
	// The evidence for the central forecast goes on from the status (knowsEvidence), so nothing is decided by a cache that is behind.
	if autoscaler.Spec.CentralForecast() != nil {
		var err error
		if autoscaler, err = r.stored(ctx, req.NamespacedName); errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		} else if err != nil { // the queue's own back-off would grow for as long as this fails, and hold the decisions for as long after it
			log.Error(err, "Failed to read the autoscaler past the cache; nothing is decided before that")
			return ctrl.Result{RequeueAfter: staleDecisionRetry}, nil
		} else if autoscaler.UID != mine.uid { // created again under its name, and the cache still shows the former one: with that, each look would forget what the last one did
			return ctrl.Result{RequeueAfter: staleDecisionRetry}, nil
		}
	}

	if retry {
		again = again && mine.usualAt.Sub(r.now()) >= missingRateRest // the look and the read take time, too
		if again || mine.askAgain == "" {                             // otherwise the next one is at its usual time
			mine.lastReconcile = time.Time{}
		}
		mine.retryAt, mine.askAgain = time.Time{}, ""
	}

	// Throttle reconciliation to prevent tight loops from status updates
	// The same value the forecast settings bind (v2Settings.UpdateIntervalSeconds): one definition of the cadence.
	reconcileInterval := time.Duration(v2EffectiveUpdateInterval(autoscaler.Spec.Prediction.UpdateIntervalSeconds)) * time.Second
	// Forecast v2 decisions are anchored to grid origins, the multiples of the decision interval C (the reconcile interval
	// rounded up to the grid): at most one decision per interval, started one second after its origin, whatever triggers the
	// reconcile (a status update, a watch event) and however long the previous one took. Only the first decision may start
	// in the middle of one. Forgetting the last reconcile (a fast retry) releases it.
	// A last origin in the future is no reason to wait: the clock was corrected, and what it was ahead can be hours.
	v2Origin, v2C, v2Scheduled := v2ScheduleOf(&autoscaler, reconcileInterval, r.now())
	if v2Scheduled {
		if last := mine.v2LastOrigin; last != 0 && v2Origin >= last && v2Origin < last+v2C && !mine.lastReconcile.IsZero() {
			return ctrl.Result{RequeueAfter: v2Wait(r.now(), last+v2C, v2C)}, nil
		}
		mine.v2LastOrigin = v2Origin
	} else if !mine.lastReconcile.IsZero() {
		if elapsed := time.Since(mine.lastReconcile); elapsed < reconcileInterval {
			return ctrl.Result{RequeueAfter: reconcileInterval - elapsed}, nil
		}
	}
	mine.lastReconcile = time.Now()
	kind, ref := targetKind(&autoscaler), targetRef(&autoscaler)
	recordTarget(autoscaler.Namespace, autoscaler.Name, kind, ref.Namespace+"/"+ref.Name)
	if autoscaler.Spec.CentralForecast() == nil {
		mine.central = nil // the status drops it too, also when this reconcile fails
	}
	// The stage metrics describe a completed reconcile: one that ends before it has decided removes them. Nor does anybody know
	// then whether the need stayed below the count and the target could serve: the next scale-down waits its window from the start.
	stagesPublished := false
	defer func() {
		if !stagesPublished {
			clearReconcileStages(autoscaler.Namespace, autoscaler.Name)
			if st := mine.scale; st != nil {
				st.belowCurrentSince, st.windowDue, st.left = time.Time{}, true, 0
			}
			if e := mine.central; e != nil { // the virtual fleets are to do what the target would
				e.fleets.without.state.belowCurrentSince, e.fleets.with.state.belowCurrentSince = time.Time{}, time.Time{}
			}
		}
	}()

	log.Info("Reconciling PredictiveAutoscaler",
		"kind", kind,
		"target", ref.Name,
		"namespace", ref.Namespace)

	if why := foreignTarget(&autoscaler); why != "" {
		recordIdentity(autoscaler.Namespace, autoscaler.Name, string(autoscaler.UID), "")
		return r.updateStatusWithError(ctx, &autoscaler, "CrossNamespaceTarget", why,
			r.skipCentral(key, &autoscaler, "NotEvaluated", "the target is in another namespace", podCount{absent: true}))
	}

	// Get the target. From here on it is a workload, whatever its kind.
	workload, err := r.readTarget(ctx, kind, ref)
	if err != nil {
		reason, message, absent := targetFailure(kind, ref.Name, err)
		log.Error(err, "Failed to get the target", "kind", kind, "reason", reason)
		recordIdentity(autoscaler.Namespace, autoscaler.Name, string(autoscaler.UID), "")
		if !absent || autoscaler.Spec.CentralForecast() == nil {
			mine.lastReconcile = time.Time{} // Allow fast retry on error
		} // Otherwise the time of this look is in the status: without the throttle the event of its write would bring the next one.
		// A Deployment comes from the cache, which fails for a moment at most: the status goes on saying what the last decision found (nil).
		var central *centralOutcome
		if absent || kind != deploymentKind {
			why := map[bool]string{true: "is not there", false: "could not be read"}[absent]
			central = r.skipCentral(key, &autoscaler, "NotEvaluated", "the target "+kind+" "+why, podCount{absent: absent, unknown: !absent})
		}
		return r.updateStatusWithError(ctx, &autoscaler, reason, message, central)
	}
	recordIdentity(autoscaler.Namespace, autoscaler.Name, string(autoscaler.UID), string(workload.UID))
	currentReplicas := workload.Replicas
	// A target with 0 desired replicas is paused by whoever set it (kubectl scale --replicas=0, a maintenance job):
	// the decision is still computed and recorded, but nothing is written in any mode until the count is positive
	// again (the HorizontalPodAutoscaler treats a target at 0 the same way). The operator never writes 0 itself:
	// minReplicas is at least 1. This is not scale-to-zero support.
	paused := currentReplicas == 0
	mode := autoscaler.Spec.EffectiveMode()
	st := r.getOrCreateScaleState(key)
	if st.targetUID != "" && st.targetUID != workload.UID { // the target was deleted and created again under its name
		forgetTargetMetrics(autoscaler.Namespace, autoscaler.Name)
	}
	if st.mode != mode || st.targetUID != workload.UID || st.autoscalerUID != autoscaler.UID || st.paused != paused {
		*st = scaleState{mode: mode, targetUID: workload.UID, autoscalerUID: autoscaler.UID, paused: paused}
		// A fresh Active state (operator restart, leader change, switch to Active, re-created target, a target resumed
		// from 0 replicas) has no write history, and the persisted status can lag the last write (a failed status
		// update after a successful scale).
		// It is treated as if a write had just happened (hold bookkeeping only: nothing is written and
		// status.lastScaleTime is unchanged): the scale-up hold, then the below-current timer, block
		// scale-down for both windows, and the cooldown (which also applies under the overestimate override) starts
		// now, independent of the persisted status. Scale-up is not affected. Forecast-dependent state (cache,
		// overestimate tracking, ramp reference) also starts again, so forecast decisions may still differ.
		if mode == autoscalerv1alpha1.ModeActive && !paused {
			now := r.now()
			st.lastScaleUp, st.lastScaleDown = now, now
		}
	}

	// --- STARTUP DELAY AND BLOCKED SCALE-OUTS (startup.go; every engine) ---
	// Before the query, which ends the reconcile when it is invalid: pods start, and stop serving, all the same.
	now := r.now()
	startup := r.observePods(ctx, key, workload, autoscaler.Status.Prediction, now)
	if startup.PendingEvidence == pendingUncertain {
		log.Info("A pod that is not Ready does not show whether it was Ready before; counting it as a pending start",
			"pod", startup.PendingPod, "pendingSeconds", *startup.Pending)
	}
	pods := podCount{ready: startup.Ready, lost: startup.Lost, current: currentReplicas}
	lacksCPU, usualCPU := "", int64(0)
	if goesByCPU(&autoscaler.Spec) {
		asked := podCPU{Lacks: startup.AskNothing}
		if startup.Asks != nil {
			asked = *startup.Asks
		} else if startup.ReadError != "" && !startup.Unresolved { // the template would lack what is put into the pods
			asked.Lacks = "the pods could not be read"
		} else if asked.Lacks == "" { // no pods
			read, done := context.WithTimeout(ctx, startupListTimeout) // only the template of a Rollout with a workloadRef is asked of the API server
			asked = templateAsks(workload.podTemplate(read, r.reader()))
			done()
		}
		lacksCPU, usualCPU = byCPU(&autoscaler, asked), asked.Usual
	}
	var central *centralOutcome // nil without spec.behavior.centralForecast

	// --- METRIC SOURCE ---
	// Compiled every reconcile and published in status before any consumer (the forecasting service, the trainer)
	// resolves it; an invalid configuration withdraws the previous compiled query and the cached forecast.
	compiled, err := compileMetricQuery(requestsSource(&autoscaler), workload.Namespace, workload.Name)
	if err == nil && hasCPU(requestsSource(&autoscaler)) { // of a blue-green Rollout a decision asks for each version by itself (measureCPU)
		_, err = cpuQuery(workload.Namespace, workload.Name, workload.Serving)
	}
	if err != nil {
		autoscaler.Status.MetricSource = nil
		mine.prediction = nil
		central = r.skipCentral(key, &autoscaler, "NotEvaluated", "the metric query is invalid", pods)
		return r.updateStatusWithError(ctx, &autoscaler, "InvalidMetricQuery", err.Error(), central)
	}
	if st := r.getOrCreateScaleState(key); st.signal != compiled.SHA256 {
		// Overestimate tracking, the override, the ramp reference and the scale-down timer describe the previous
		// signal; the real write timestamps (lastScaleUp/lastScaleDown) stay, so cooldowns still apply.
		st.overestimateStreak, st.overrideActive, st.lastRPM, st.reEvalCounter = 0, false, 0, 0
		st.belowCurrentSince = time.Time{}
		st.demand, st.left = demandMemory{}, 0 // rates of the previous query say nothing about this one
		st.signal = compiled.SHA256
	}
	wantSource := &autoscalerv1alpha1.MetricSourceStatus{Query: compiled.Query, SHA256: compiled.SHA256,
		ObservedGeneration: autoscaler.Generation, TargetUID: string(workload.UID), Contract: metricContract}
	if old := autoscaler.Status.MetricSource; old == nil || *old != *wantSource {
		autoscaler.Status.MetricSource = wantSource
		if err := r.writeStatus(ctx, &autoscaler); err != nil {
			log.Error(err, "Failed to publish the compiled metric query; not forecasting before it is published")
			mine.lastReconcile = time.Time{}
			return ctrl.Result{}, err
		}
	}

	// --- PER-REPLICA CAPACITY ---
	// One resolved capacity for the reactive rule, the forecast rule and the headroom floor (capacity.go). Without one
	// no replica count is computed: the decision holds the current count and no forecast is requested.
	capacityRPM, capacitySource, capacityOK := perReplicaCapacityRPM(autoscaler.Spec)

	// --- FORECAST CONTRACT V2 (engine statistical; forecast_v2.go, v2_reconcile.go) ---
	// The settings, the startup budget and the lead are resolved, and the lead is published in status.prediction before
	// the forecasting service is asked (it reads the lead from the live object). The v1 path below is not used.
	useV2 := v2Selected(&autoscaler)
	var v2out *v2Outcome
	if useV2 {
		var err error
		if v2out, err = r.prepareV2(ctx, &autoscaler, startup, reconcileInterval); err != nil {
			log.Error(err, "Failed to publish the forecast lead; not forecasting before it is published")
			mine.lastReconcile = time.Time{}
			return ctrl.Result{}, err
		}
	} else {
		mine.v2 = nil
	}

	// --- PREDICTIVE COMPONENT ---
	// Get ML prediction (cached, refresh every 5 min)
	var prediction *MLPredictionResponse
	var predErr error
	var lookup *forecastLookup
	forecasting := predictionEnabled(&autoscaler)
	if forecasting && capacityOK && !useV2 {
		prediction, predErr, lookup = r.getCachedPredictionObserved(ctx, &autoscaler, key)
	}
	predictedReplicas := int32(0)
	// Codex D-140: one decision record per reconcile (observation only; no decision changes).
	dec := newDecisionRecord(&autoscaler, forecasting, currentReplicas)
	dec.setCapacity(capacityRPM, capacitySource, capacityOK)
	dec.ForecastLookup = lookup
	if !forecasting {
		log.V(1).Info("Forecasting disabled for this autoscaler; reactive rule only")
	} else if !capacityOK {
		dec.ForecastStatus = "capacity_missing"
		log.Info("No per-replica capacity; not forecasting and holding the current replica count", "reason", cmp.Or(lacksCPU, "none is configured"))
	} else if useV2 {
		// Verified on the operator's side: a forecast that is not eligible now leaves the decision reactive.
		r.runV2(ctx, key, &autoscaler, workload, v2out, now)
		dec.ForecastStatus = v2out.forecastStatus()
	} else if predErr != nil {
		dec.ForecastStatus = forecastFailureStatus(predErr)
		log.Info("Prediction unavailable, using reactive only", "error", predErr.Error(), "status", dec.ForecastStatus)
	} else if prediction != nil {
		var usable bool
		var det predictedDetail
		predictedReplicas, usable, det = r.calculatePredictedReplicasDetail(&autoscaler, prediction)
		dec.setForecast(prediction, det, usable)
		if !usable {
			// The cached forecast's remaining horizon no longer covers the lead time (its steps have
			// elapsed): it must not drive the decision. Treat as unavailable → reactive only.
			log.Info("Prediction unavailable, using reactive only", "error", errForecastHorizonElapsed.Error())
			predErr = errForecastHorizonElapsed
			prediction = nil
			predictedReplicas = 0
		}
	}

	// --- REACTIVE COMPONENT ---
	// Query VictoriaMetrics for current RPM
	var currentRPM float64
	var vmErr error
	if !hasCPU(requestsSource(&autoscaler)) {
		currentRPM, vmErr = r.measureRPM(ctx, key, compiled.Query, again)
	} else {
		currentRPM, vmErr = r.measureCPU(ctx, key, workload, startup.Versions, again, func(rpm float64) bool { return replicasFor(rpm, capacityRPM) > currentReplicas })
	}
	if stderrors.Is(vmErr, errNoSeries) {
		vmErr = fmt.Errorf("%w: %s", vmErr, noSeriesHint(requestsSource(&autoscaler)))
	}
	reactiveReplicas := int32(0)
	if vmErr != nil {
		log.Info("Current request rate unavailable; the decision will hold the current replica count", "error", vmErr.Error())
	} else if capacityOK {
		reactiveReplicas = replicasFor(currentRPM, capacityRPM)
	}
	// needMeasured: the measured rate converts to a replica need only with a capacity; otherwise the decision holds.
	needMeasured := vmErr == nil && capacityOK
	decisionInterval := reconcileInterval
	if v2Scheduled {
		decisionInterval = time.Duration(v2C) * time.Second
	}
	policy := policyParams{Min: autoscaler.Spec.MinReplicas, Max: autoscaler.Spec.MaxReplicas, CapacityRPM: capacityRPM,
		HeadroomPercent: autoscaler.Spec.ScaleDownHeadroomPercent(), DemandMemorySeconds: autoscaler.Spec.ScaleDownDemandMemorySeconds(),
		DecisionIntervalSeconds: int32(decisionInterval / time.Second)}
	var rate *float64
	if needMeasured {
		rate = &currentRPM
	}
	if vmErr == nil { // also while nobody knows what one pod can take: the rate is known all the same, and a gap would hold every removal until the memory spans its whole time again
		s := r.getOrCreateScaleState(key)
		all := []*scaleState{s}
		if !capacityOK { // the other counts remember it when they decide (policyStep), which they do not now: the one without forecasts (tell), and the two of the evidence
			if s.without != nil {
				all = append(all, &s.without.state)
			}
			if e := mine.central; e != nil {
				all = append(all, &e.fleets.without.state, &e.fleets.with.state)
			}
		}
		for _, one := range all {
			one.demand.remember(r.now(), currentRPM, time.Duration(policy.DemandMemorySeconds)*time.Second, decisionInterval)
		}
	}

	// The v2 predictive term: ceil(U / capacity), capped at the predictive extra above the reactive need. No confidence
	// damping, overestimate cap or divergence check runs on it (prediction stays nil on this path).
	// With spec.behavior.centralForecast the central value takes the bound's place, on its own evidence.
	var v2pol *v2Policy
	var v2PeakRPS float64 // the forecast peak the predictive term was formed from
	centralSet := useV2 && autoscaler.Spec.CentralForecast() != nil
	if centralSet {
		if reason, detail := centralGap(v2out, capacityOK && autoscaler.Status.MetricSource != nil, paused); reason != "" {
			v2out.central = r.skipCentral(key, &autoscaler, reason, detail, pods)
		} else {
			policy.MaxExtraReplicas, policy.MaxExtraPercent = v2out.Settings.ExtraMaxReplicas, v2out.Settings.ExtraMaxPercent
			lasting := policy
			if usualCPU > 0 { // while a release changes what a pod asks for, the evidence does not begin anew with every pod
				a := autoscaler.DeepCopy()
				byCPU(a, podCPU{Mean: usualCPU})
				lasting.CapacityRPM, _, _ = perReplicaCapacityRPM(a.Spec)
			}
			v2out.central = r.runCentral(key, &autoscaler, v2out, string(workload.UID), lasting, pods, rate)
		}
		if central = v2out.central; central.Use {
			dec.ForecastStatus = "used"
		} else if dec.ForecastStatus == "used" {
			dec.ForecastStatus = "not_eligible" // the eligible bound is not what this autoscaler asked for
		}
	} else {
		central = r.skipCentral(key, &autoscaler, "NotEvaluated", "forecasting is switched off", pods)
	}
	if useV2 && capacityOK && dec.ForecastStatus != "used" {
		_, reason, detail := v2out.readiness(capacityOK, mode)
		log.Info("Forecast v2 not used, reactive only", "reason", reason, "detail", detail)
	}
	if useV2 && dec.ForecastStatus == "used" {
		if centralSet {
			v2PeakRPS = *v2out.central.BaseRPS
		} else {
			v2PeakRPS = *v2out.Response.UpperWindowMaxRPS
		}
		pol := v2PredictiveReplicas(v2PeakRPS, capacityRPM, reactiveReplicas,
			autoscaler.Spec.MinReplicas, v2out.Settings.ExtraMaxReplicas, v2out.Settings.ExtraMaxPercent)
		v2pol, predictedReplicas = &pol, pol.Capped
		if pol.Binding {
			dec.Safeguards = append(dec.Safeguards, "predictive_extra_cap")
		}
	}
	dec.ReactiveReplicas, dec.CurrentRPM = reactiveReplicas, currentRPM
	dec.TelemetryStatus = "measured"
	if vmErr != nil {
		msg := vmErr.Error()
		dec.TelemetryStatus, dec.TelemetryError = "unavailable", &msg
	}

	// --- PREDICTION SANITY CHECK ---
	// Guard against diverging LSTM predictions (exponential blowup).
	// If any lead-time prediction exceeds 10x current RPM, discard predictions
	// entirely and fall back to reactive scaling.
	if prediction != nil && predErr == nil && currentRPM > 0 && len(prediction.Predictions) > 0 {
		maxSaneRPM := currentRPM * 10
		if prediction.Predictions[0] > maxSaneRPM {
			log.Info("Prediction sanity check failed: values diverged, falling back to reactive",
				"nearPredictionRPM", fmt.Sprintf("%.0f", prediction.Predictions[0]),
				"currentRPM", fmt.Sprintf("%.4g", currentRPM),
				"maxSaneRPM", fmt.Sprintf("%.0f", maxSaneRPM))
			// Mark the recorded issuance as rejected so a scorer never scores it, and clear any
			// overestimate override left by earlier reconciles: a discarded forecast must not keep
			// bypassing the scale-down holds (observed in the 2026-09-20 functional test).
			r.recordSanityRejection(&autoscaler, key, prediction.Predictions[0], currentRPM, maxSaneRPM)
			r.clearForecastOverride(log, r.getOrCreateScaleState(key), workload.Name, workload.Namespace, autoscaler.Name, "sanity_rejected")
			predictedReplicas = reactiveReplicas
			prediction = nil // Clear so overestimate check doesn't use garbage
			dec.ForecastStatus = "sanity_rejected"
			dec.Safeguards = append(dec.Safeguards, "sanity_rejected")
		}
	}

	// --- OVERESTIMATE DETECTION ---
	// Ratio-based: if predicted/reactive > 1.2 for 3+ consecutive reconciles,
	// cap predicted to reactive * 1.1 to allow scale-down.
	state := r.getOrCreateScaleState(key)
	ready := startup.Ready
	readyFloor := readinessFloor(ready, startup.Lost, reactiveReplicas, currentReplicas, autoscaler.Spec.MaxReplicas)
	if readyFloor > 0 {
		state.windowDue = true // also when a forecast or a missing measurement keeps the count and no scale-down is held
	}
	appName, appNS := workload.Name, workload.Namespace
	if prediction != nil && predErr == nil {
		before := predictedReplicas
		predictedReplicas = adjustForOverestimation(
			log, predictedReplicas, reactiveReplicas, state, currentRPM, prediction.Predictions, appName, appNS, autoscaler.Name)
		if predictedReplicas != before {
			dec.Safeguards = append(dec.Safeguards, "overestimate_cap")
		}
	} else {
		// No usable forecast participates in this reconcile (forecasting disabled, ML API
		// unavailable with the cache expired, refusal, elapsed horizon, or a discarded forecast):
		// any overestimate override left by earlier reconciles must not keep bypassing the
		// scale-down holds. Cooldown and stabilization timestamps are preserved.
		reason := "prediction_unavailable"
		if !forecasting {
			reason = "forecasting_disabled"
		} else if !capacityOK {
			reason = "capacity_missing"
		} else if useV2 {
			reason = "forecast_contract_v2"
		}
		r.clearForecastOverride(log, state, appName, appNS, autoscaler.Name, reason)
	}
	// Track RPM for next reconcile's ramp-up detection
	state.lastRPM = currentRPM

	// --- UNIFIED DECISION ---
	desiredReplicas, keepCurrent := unifiedDesired(predictedReplicas, reactiveReplicas,
		autoscaler.Spec.MinReplicas, autoscaler.Spec.MaxReplicas, currentReplicas,
		dec.ForecastStatus == "used", needMeasured)
	// boundsEnforced: no need could be computed (keepCurrent), and the count that would be held lies outside
	// [minReplicas, maxReplicas]. The clamp then moves it (up at once, down through the scale-down holds): that is the
	// documented enforcement of the bounds, and it is recorded as that, never as a hold.
	boundsEnforced := keepCurrent && desiredReplicas != currentReplicas && !paused
	switch {
	case paused:
		// Nothing is wanted of a paused target: the rule's result (at least minReplicas) is not acted on or published.
		desiredReplicas, keepCurrent = 0, false
		dec.Safeguards = append(dec.Safeguards, "target_paused")
	case boundsEnforced:
		log.Info("No measured need: only the replica bounds are enforced", "current", currentReplicas, "desired", desiredReplicas,
			"minReplicas", autoscaler.Spec.MinReplicas, "maxReplicas", autoscaler.Spec.MaxReplicas)
		dec.Safeguards = append(dec.Safeguards, "bounds_enforced")
	default:
		if keepCurrent && !capacityOK {
			log.Info("No per-replica capacity: holding the current replica count", "current", currentReplicas, "desired", desiredReplicas)
			dec.Safeguards = append(dec.Safeguards, "capacity_missing_hold")
		}
		if keepCurrent && vmErr != nil {
			log.Info("Current request rate unavailable: holding the current replica count",
				"current", currentReplicas, "desired", desiredReplicas, "error", vmErr.Error())
			// A forecast may be available but does not take part in a hold.
			dec.Safeguards = append(dec.Safeguards, "telemetry_unavailable_hold")
		}
	}
	dec.setDecision(predictedReplicas, desiredReplicas, keepCurrent)
	if paused {
		dec.DesiredSource = "paused"
	}
	if useV2 {
		dec.ForecastContract = forecastContractV2
		dec.V2 = v2out.ledger(v2pol, capacityRPM, capacityOK, mode)
	}
	recordV2Metrics(autoscaler.Namespace, autoscaler.Name, v2out, v2pol, reactiveReplicas)

	// --- ACCURACY METRICS ---
	// The actual need and the prediction error come from a measured rate and a configured capacity only: without both
	// they would be invented (minReplicas, 100 % error), so their series are removed instead. Without a capacity no
	// replica count was calculated at all, so the predicted and desired series go too.
	actualNeeded := reactiveReplicas
	if actualNeeded < autoscaler.Spec.MinReplicas {
		actualNeeded = autoscaler.Spec.MinReplicas
	}

	errorPct := float64(0)
	if actualNeeded > 0 {
		errorPct = math.Abs(float64(predictedReplicas-actualNeeded)) / float64(actualNeeded) * 100
	}

	if capacityOK {
		predictedReplicasGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(float64(predictedReplicas))
		desiredReplicasGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(float64(desiredReplicas))
	} else {
		predictedReplicasGauge.DeleteLabelValues(appName, appNS, autoscaler.Name)
		desiredReplicasGauge.DeleteLabelValues(appName, appNS, autoscaler.Name)
	}
	if needMeasured {
		actualNeededReplicasGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(float64(actualNeeded))
		predictionErrorPercentGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(errorPct)
	} else {
		actualNeededReplicasGauge.DeleteLabelValues(appName, appNS, autoscaler.Name)
		predictionErrorPercentGauge.DeleteLabelValues(appName, appNS, autoscaler.Name)
	}

	// RPM gauges (D-08, D-09) — update every reconcile cycle
	if dec.ForecastStatus == "used" && dec.LeadWindowPeak != nil && prediction != nil && len(prediction.Predictions) > 0 {
		// Reuse the exact window selected for this decision, including on cached reuse.
		// Recalculating here could select a different window at a target-time boundary.
		predictedRpmGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(*dec.LeadWindowPeak)
	} else if v2pol != nil {
		// v2: the window peak the decision used, the verified upper bound or the central forecast (requests per minute).
		predictedRpmGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(v2PeakRPS * 60)
	} else {
		// Absence distinguishes an unused/empty forecast from a usable forecast of zero RPM.
		predictedRpmGauge.DeleteLabelValues(appName, appNS, autoscaler.Name)
	}
	if vmErr == nil {
		currentRpmGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(currentRPM) // a measured zero is published as zero
	} else {
		currentRpmGauge.DeleteLabelValues(appName, appNS, autoscaler.Name) // never leave the previous measurement standing
	}

	log.Info("Unified scaling decision",
		"predictedReplicas", predictedReplicas,
		"reactiveReplicas", reactiveReplicas,
		"actualNeededReplicas", actualNeeded,
		"predictionErrorPercent", fmt.Sprintf("%.1f", errorPct),
		"desiredReplicas", desiredReplicas,
		"currentReplicas", currentReplicas,
		"currentRPM", fmt.Sprintf("%.4g", currentRPM))

	// --- COEXISTENCE CHECK AND WRITE GUARD (uncached, after the slow forecast work, immediately before any write) ---
	checkCtx, cancelCheck := context.WithTimeout(ctx, coexistenceTimeout)
	check, checkErr := otherReplicaWriters(checkCtx, r.reader(), r.Discovery, &autoscaler, workload)
	cancelCheck()
	dec.Conflicts = check.Conflicts
	checkMsg := ""
	if checkErr != nil {
		checkMsg = checkErr.Error()
		dec.ConflictCheckError = &checkMsg
	}
	blocked := mode == autoscalerv1alpha1.ModeActive && (checkErr != nil || len(check.Conflicts) > 0)
	// The write allowlist is decided on the object this reconcile read; the write itself checks the fresh Scale again.
	notAllowed := ""
	if mode == autoscalerv1alpha1.ModeActive {
		notAllowed = r.WriteAllowlist.refusal(workload.Kind, workload.Namespace, workload.Name, workload.UID)
	}
	// write re-reads the autoscaler and the target immediately before the write; guard holds the reason when it
	// aborted the write (the object changed during the reconcile).
	// The write itself goes through /scale and applies only if the replica count is still the one decided from; a
	// change or a write conflict aborts it (never retried with the old decision) and the next reconcile, with fresh
	// checks, follows soon.
	guard, retrySoon := "", false
	// requested is the count the write path intended: a write attempt's target, whatever became of the attempt (a
	// final guard may have prevented its submission). Every attempt's outcome is counted.
	var requested *int32
	attempt := func(result string, to int32) {
		recordWrite(autoscaler.Namespace, autoscaler.Name, result, to, float64(r.now().UnixMilli())/1000)
	}
	// Order (Codex r07): read the fresh Scale first, then the final authorization (identity guard), then the update, all
	// within scaleWriteTimeout, so a slow read cannot leave the authorization old when the write begins.
	write := func(to int32) (bool, error) {
		wctx, cancel := context.WithTimeout(ctx, scaleWriteTimeout)
		defer cancel()
		requested = &to
		stale := func(err error) (bool, error) {
			attempt(writeStale, to)
			guard, retrySoon = "the target changed since the decision: "+err.Error(), true
			log.Info("Not scaling: the decision is stale", "guard", guard)
			r.recordDecision(dec, "guard_abort", currentReplicas)
			return false, nil
		}
		scale, err := r.readScale(wctx, workload)
		if ctx.Err() != nil {
			return true, errStopped
		}
		if stderrors.Is(err, errStaleDecision) {
			return stale(err)
		}
		if err != nil {
			attempt(writeReadFailed, to)
			return true, err
		}
		guard = r.identityGuard(wctx, &autoscaler, workload)
		if ctx.Err() != nil {
			return true, errStopped
		}
		if guard != "" {
			retrySoon = true
			attempt(writeGuardAbort, to)
			log.Info("Not scaling: the autoscaler or its target changed during the reconcile", "guard", guard)
			r.recordDecision(dec, "guard_abort", currentReplicas)
			return false, nil
		}
		// A decision that used a v2 forecast is written only while that forecast would still be let in, checked on the clock
		// now, after the slow reads (lapsed): an expired one never authorizes a write, nor does one for a time that has not
		// come. The next reconcile, in seconds, decides anew. Nothing that is published says then that it was used; the
		// ledger keeps how the decision was formed.
		lapsed := ""
		if v2pol != nil {
			lapsed = v2out.lapsed(r.now())
		}
		if lapsed != "" {
			guard, retrySoon = lapsed, true
			v2out.Verdict, v2pol = v2Verdict{Reason: "DeadlinePassed", Detail: guard}, nil
			recordV2Metrics(autoscaler.Namespace, autoscaler.Name, v2out, v2pol, reactiveReplicas)
			predictedRpmGauge.DeleteLabelValues(appName, appNS, autoscaler.Name)
			predictedReplicasGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(0)
			if needMeasured {
				predictionErrorPercentGauge.WithLabelValues(appName, appNS, autoscaler.Name).Set(100) // as without a forecast
			}
			dec.ForecastStatus = "not_eligible"
			dec.V2.Accepted, dec.V2.Verdict, dec.V2.VerdictDetail = false, "DeadlinePassed", guard
			if c := v2out.central; c != nil {
				c.Use, c.Reason, c.Detail = false, "DeadlinePassed", guard
				dec.V2.Central.Use, dec.V2.Central.Reason = false, "DeadlinePassed"
			}
			attempt(writeGuardAbort, to)
			log.Info("Not scaling: the forecast does not stand any more", "guard", guard)
			r.recordDecision(dec, "guard_abort", currentReplicas)
			return false, nil
		}
		if err := r.writeReplicas(wctx, autoscaler.Name, workload, scale, to); err != nil {
			if errors.IsConflict(err) {
				return stale(err)
			}
			failure := writeFailure(err)
			attempt(failure, to)
			if failure == writeUnknown {
				state.wrote(currentReplicas, to, r.now())
			}
			return true, err
		}
		attempt(writeApplied, to)
		state.wrote(currentReplicas, to, r.now())
		return true, nil
	}

	// The replica count at each stage, the capacity and the forecast in view, published once per reconcile after the
	// apply step, also when a failed write ends it early. The forecast counts as used only if it is still accepted
	// then: a forecast that expired before the write was rejected by the final check.
	publishStages := func() {
		stagesPublished = true
		ns, name := autoscaler.Namespace, autoscaler.Name
		lastDecisionGauge.WithLabelValues(ns, name).Set(float64(r.now().UnixMilli()) / 1000)
		recordStages(ns, name, stageReplicas{calculated: desiredReplicas, target: currentReplicas,
			ready: ready, requested: requested, kind: kind, of: ref.Name})
		recordCapacity(ns, name, capacityRPM, capacitySource, capacityOK)
		if v2out != nil {
			recordPredictionWindow(ns, name, v2out.Response, dec.V2 != nil && dec.V2.Accepted)
		} else {
			forgetPredictionWindow(ns, name)
		}
		if central != nil {
			recordCentral(ns, name, central.Use, mine.central, autoscaler.Spec.CentralForecast().ShortageCost)
		} else {
			forgetCentral(ns, name)
		}
	}

	// failed ends the reconcile when write gives an error.
	failed := func(err error) (ctrl.Result, error) {
		if err == errStopped {
			return ctrl.Result{}, ctx.Err()
		}
		log.Error(err, "Failed to scale", "from", currentReplicas, "to", *requested)
		publishStages()
		r.recordDecision(dec, "scale_error", currentReplicas)
		return r.retryFailedWrite(ctx, key, &autoscaler, err, v2out, central)
	}

	var without *int32 // nil: the headroom keeps what it keeps for any other pod
	if central == nil {
		state.without = nil
	} else if n := r.tell(state, policy, pods, desiredReplicas, rate); central.leave {
		without = n
	}
	state.ask(r.now(), desiredReplicas)

	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err // the operator stops: what it could not read any more is no decision
	}

	// --- APPLY SCALING ---
	// Recommend mode: the decision is complete and recorded, nothing is written and no scale history is advanced.
	stabilized, applied := int32(0), int32(0)
	readinessHold, headroomHold, headroomPct := false, false, autoscaler.Spec.ScaleDownHeadroomPercent()
	if paused {
		// Before the mode: a paused target is not written in Active mode and gets no recommendation in Recommend mode.
		log.Info("Target paused (0 desired replicas): not scaling", "mode", mode)
		r.recordDecision(dec, "paused", currentReplicas)
	} else if mode != autoscalerv1alpha1.ModeActive {
		log.Info("Recommend mode: not scaling", "calculated", desiredReplicas, "current", currentReplicas)
		r.recordDecision(dec, "recommend", currentReplicas)
	} else if notAllowed != "" {
		// Not a reviewed target (or a replacement of one): no write of any kind, reactive ones included, and no
		// scale-down timer keeps running.
		log.Info("Not scaling: the target is not in the write allowlist", "reason", notAllowed)
		r.recordDecision(dec, "target_not_allowed", currentReplicas)
		state.belowCurrentSince = time.Time{}
	} else if blocked {
		// Another writer owns the count (or ownership is unknown): no write, and no scale-down timer keeps running.
		log.Info("Not scaling: another replica writer or a failed coexistence check",
			"conflicts", check.Conflicts, "checkError", checkMsg)
		r.recordDecision(dec, "conflict_hold", currentReplicas)
		state.belowCurrentSince = time.Time{}
	} else if workload.Hold != "" {
		log.Info("Not scaling: the release of the target takes no new count now", "reason", workload.Hold, "calculated", desiredReplicas, "current", currentReplicas)
		r.recordDecision(dec, "hold_release", currentReplicas)
		state.belowCurrentSince = time.Time{}
		stabilized = currentReplicas
	} else if desiredReplicas > currentReplicas {
		// SCALE UP: immediate — no delay for predicted or reactive
		log.Info("Scaling UP",
			"from", currentReplicas, "to", desiredReplicas,
			"predictedComponent", predictedReplicas,
			"reactiveComponent", reactiveReplicas)
		wrote, err := write(desiredReplicas)
		if err != nil {
			return failed(err)
		}
		if wrote {
			r.recordDecision(dec, "scale_up", desiredReplicas)
			stabilized, applied = desiredReplicas, desiredReplicas
			r.event(&autoscaler, "Normal", "ScaledUp", fmt.Sprintf("Scaled %s from %d to %d: %s", workload.Name, currentReplicas, desiredReplicas,
				whyUp(desiredReplicas, predictedReplicas, reactiveReplicas, dec.ForecastStatus == "used", needMeasured)))
			log.Info("Scaled deployment", "from", currentReplicas, "to", desiredReplicas)
		}

	} else if desiredReplicas < currentReplicas {
		// SCALE DOWN: no lower than the headroom floor (spare capacity in the resulting fleet at the measured rate) and
		// the readiness floor (a target that cannot serve), then with the stabilization window, cooldown and gradual
		// reduction. The floors are checked before those holds, so neither the overestimate override nor the restart
		// floor bypasses them; they are capped at maxReplicas, so a lowered maximum still takes effect.
		headroomPct = autoscaler.Spec.ScaleDownHeadroomPercent()
		floor := int32(0)
		if needMeasured { // an unmeasured rate or a missing capacity gives no floor and records none
			floor = scaleDownFloor(&state.demand, r.now(), currentRPM, capacityRPM, headroomPct, currentReplicas,
				autoscaler.Spec.MaxReplicas, without)
			dec.ScaleDownHeadroomFloor = &floor
			if peak, _ := state.demand.peak(r.now()); state.demand.window > 0 {
				dec.ScaleDownDemandPeakRPM = &peak
			}
		}
		dec.ReadyReplicas = &ready
		eventual, hold := headroomEventual(state, currentReplicas, desiredReplicas, max(floor, readyFloor))
		// Readiness is named before headroom: the headroom floor is taken at the very rate that readiness questions.
		readinessHold = hold && readyFloor >= currentReplicas
		headroomHold = hold && !readinessHold
		target, held := currentReplicas, ""
		if !hold {
			target, held = r.calculateScaleDownTarget(log, state, currentReplicas, eventual, autoscaler.Spec.MaxReplicas)
			if startup.AskedBefore && hasCPU(requestsSource(&autoscaler)) && target < currentReplicas { // what the pods ask for is known from a look before this one alone. The next one that can read them removes them
				target, held = currentReplicas, heldStabilizing
			}
		}
		if readinessHold {
			log.Info("Scale-down held: the target is not ready", "desired", desiredReplicas, "ready", ready, "lostReadiness", startup.Lost,
				"reactive", reactiveReplicas, "current", currentReplicas, "currentRPM", fmt.Sprintf("%.4g", currentRPM))
			r.recordDecision(dec, "hold_not_ready", currentReplicas)
			stabilized = currentReplicas
		} else if headroomHold {
			log.Info("Scale-down held for headroom", "desired", desiredReplicas, "headroomFloor", floor,
				"headroomPercent", headroomPct, "current", currentReplicas, "currentRPM", fmt.Sprintf("%.4g", currentRPM))
			r.recordDecision(dec, "hold_headroom", currentReplicas)
			stabilized = currentReplicas
		} else if target < currentReplicas {
			log.Info("Scaling DOWN",
				"from", currentReplicas, "to", target, "eventualTarget", eventual)
			wrote, err := write(target)
			if err != nil {
				return failed(err)
			}
			if wrote {
				r.recordDecision(dec, "scale_down", target)
				stabilized, applied = target, target
				r.event(&autoscaler, "Normal", "ScaledDown", fmt.Sprintf("Scaled %s from %d to %d (calculated %d)", workload.Name, currentReplicas, target, desiredReplicas))
				log.Info("Scaled deployment", "from", currentReplicas, "to", target)
			}
		} else {
			log.Info("Scale-down pending ("+held+")",
				"desired", desiredReplicas, "current", currentReplicas)
			r.recordDecision(dec, "hold_"+held, currentReplicas)
			stabilized = currentReplicas
		}

	} else {
		// AT TARGET: reset scale-down timer
		state.belowCurrentSince = time.Time{}
		log.Info("At target replicas", "replicas", currentReplicas)
		action := "at_target"
		if keepCurrent {
			action = "keep_current"
		}
		r.recordDecision(dec, action, currentReplicas)
		stabilized = currentReplicas
	}
	// The next decision goes on from this one, if nothing has had a say in it that tell does not know. stabilized is 0 when nothing was decided for this
	// target, and when its write was aborted.
	if workload.Hold == "" {
		state.left = stabilized
	}

	// Update status
	forecastReplicas := int32(0)
	if dec.ForecastStatus == "used" {
		forecastReplicas = predictedReplicas
	}
	// A hold in Active mode intends the current count; a write attempt intended its target, whatever became of it.
	if requested == nil && stabilized > 0 {
		requested = &stabilized
	}
	publishStages()
	if err := r.updateStatus(ctx, &autoscaler, statusInputs{
		mode: mode, calculated: desiredReplicas, forecast: forecastReplicas, stabilized: stabilized, applied: applied,
		current: currentReplicas, ready: ready, keepCurrent: keepCurrent,
		telemetry: dec.TelemetryStatus, telemetryError: dec.TelemetryError, forecastStatus: dec.ForecastStatus,
		forecastError: predErr, forecastIssuedAt: dec.ForecastIssuedAt, target: workload,
		headroomHold: headroomHold, headroomPercent: headroomPct, capacityOK: capacityOK, lacksCPU: lacksCPU, startup: startup,
		readinessHold: readinessHold, reactive: reactiveReplicas, need: dec.need(),
		paused: paused, boundsEnforced: boundsEnforced, telemetryOK: vmErr == nil,
		v2: v2out, v2Policy: v2pol, central: central,
		conflicts: check.Conflicts, writers: check.Writers, warnings: check.Warnings, vpaChecked: check.VPAChecked, checkError: checkMsg, guard: guard,
		notAllowed: notAllowed,
	}); err != nil {
		log.Error(err, "Failed to update status")
	} else if err := r.seedCentral(ctx, key, &autoscaler, v2out); err != nil {
		log.Error(err, "Failed to publish the evidence for the central forecast; the next decision comes soon and publishes it")
		retrySoon = true
	}

	if retrySoon {
		mine.lastReconcile = time.Time{}
		return ctrl.Result{RequeueAfter: staleDecisionRetry}, nil
	}
	next := reconcileInterval
	if v2Scheduled {
		// The next decision: one decision interval after this decision's origin, net of the time this one took.
		next = v2Wait(r.now(), v2Origin+v2C, v2C)
	}
	if keepCurrent && capacityOK && vmErr != nil && !stderrors.As(vmErr, new(settledError)) && !again && next >= missingRateLook+missingRateRest {
		mine.askAgain, mine.usualAt, mine.retryAt, next = compiled.Query, r.now().Add(next), r.now().Add(missingRateLook), missingRateLook
	}
	return ctrl.Result{RequeueAfter: next}, nil
}

// predictedDetail carries every intermediate value of the predictive component for the
// per-reconcile decision record (Codex D-140). It changes no decision.
type predictedDetail struct {
	PeakRPM    float64
	Confidence float64
	Raw        int32 // ceil(peak / targetRPM), before confidence damping
	Damped     int32 // after confidence damping (== Raw when damping did not apply)
	Clamped    int32 // after the min/max clamp
	Safeguards []string
}

// calculatePredictedReplicas computes replica count from ML predictions
// using only the lead-time window (e.g., first 20 min of a 60-min horizon).
func (r *PredictiveAutoscalerReconciler) calculatePredictedReplicas(
	autoscaler *autoscalerv1alpha1.PredictiveAutoscaler,
	prediction *MLPredictionResponse,
) (int32, bool) {
	n, ok, _ := r.calculatePredictedReplicasDetail(autoscaler, prediction)
	return n, ok
}

// calculatePredictedReplicasDetail is calculatePredictedReplicas plus its intermediate values.
func (r *PredictiveAutoscalerReconciler) calculatePredictedReplicasDetail(
	autoscaler *autoscalerv1alpha1.PredictiveAutoscaler,
	prediction *MLPredictionResponse,
) (int32, bool, predictedDetail) {
	log := r.Log.WithValues("predictiveautoscaler", autoscaler.Name)
	det := predictedDetail{Confidence: prediction.Confidence}

	if len(prediction.Predictions) == 0 {
		log.Info("No predictions available, using minReplicas")
		det.Raw, det.Damped, det.Clamped = autoscaler.Spec.MinReplicas, autoscaler.Spec.MinReplicas, autoscaler.Spec.MinReplicas
		return autoscaler.Spec.MinReplicas, true, det
	}

	// Determine lead time and step size
	horizonMinutes := autoscaler.Spec.Prediction.HorizonMinutes
	if horizonMinutes == 0 {
		horizonMinutes = defaultHorizonMinutes
	}
	leadTimeMinutes := autoscaler.Spec.Prediction.LeadTimeMinutes
	if leadTimeMinutes == 0 {
		leadTimeMinutes = defaultLeadTimeMinutes
	}

	// Select the steps whose target times fall inside the lead-time window measured from NOW,
	// not from the issuance: on cached reuse the first steps may already have elapsed. A forecast
	// whose remaining horizon does not reach now+leadTime is not usable (caller falls back).
	anchor := prediction.anchorAt
	if anchor.IsZero() {
		anchor = time.Now()
	}
	window, ok := selectLeadTimeWindow(prediction.Predictions, anchor, time.Now(), horizonMinutes, leadTimeMinutes)
	if !ok {
		log.Info("Forecast horizon no longer covers the lead time; not usable",
			"anchor", anchor.UTC().Format(time.RFC3339), "leadTimeMinutes", leadTimeMinutes, "steps", len(prediction.Predictions))
		return 0, false, det
	}
	leadTimeSteps := len(window)

	// Peak RPM within lead-time window
	peakRPM := window[0]
	for i := 1; i < len(window); i++ {
		if window[i] > peakRPM {
			peakRPM = window[i]
		}
	}

	// Calculate replicas from RPM with the same per-replica capacity as the reactive rule. Reconcile requests no
	// forecast without one; a forecast is never converted on a guessed capacity.
	capacityRPM, capacitySource, ok := perReplicaCapacityRPM(autoscaler.Spec)
	if !ok {
		log.Info("No per-replica capacity configured; the forecast is not converted to replicas")
		return 0, false, det
	}

	desiredReplicas := replicasFor(peakRPM, capacityRPM)
	det.PeakRPM, det.Raw = peakRPM, desiredReplicas

	log.Info("Predicted replicas (lead-time window)",
		"leadTimeMinutes", leadTimeMinutes,
		"leadTimeSteps", leadTimeSteps,
		"peakRPM", fmt.Sprintf("%.0f", peakRPM),
		"capacityRPS", capacityRPM/60,
		"capacitySource", capacitySource,
		"replicas", desiredReplicas,
		"allPredictions", prediction.Predictions)

	// Confidence-based dampening: if model is unsure, scale less aggressively
	if prediction.Confidence < 0.7 && prediction.Confidence > 0 {
		dampened := float64(autoscaler.Spec.MinReplicas) +
			prediction.Confidence*float64(desiredReplicas-autoscaler.Spec.MinReplicas)
		desiredReplicas = boundedReplicas(math.Ceil(dampened))
		log.Info("Low confidence dampening",
			"confidence", prediction.Confidence, "dampened", desiredReplicas)
		if desiredReplicas != det.Raw {
			det.Safeguards = append(det.Safeguards, "confidence_damping")
		}
	}
	det.Damped = desiredReplicas

	// Apply min/max constraints
	if desiredReplicas < autoscaler.Spec.MinReplicas {
		desiredReplicas = autoscaler.Spec.MinReplicas
		det.Safeguards = append(det.Safeguards, "min_clamp")
	}
	if desiredReplicas > autoscaler.Spec.MaxReplicas {
		desiredReplicas = autoscaler.Spec.MaxReplicas
		det.Safeguards = append(det.Safeguards, "max_clamp")
	}
	det.Clamped = desiredReplicas

	return desiredReplicas, true, det
}

// queryCurrentRPM runs the compiled request-rate query (requests per second, contract requests-per-second/v1) as an
// instant query and returns requests per minute. This is the REACTIVE signal.
func (r *PredictiveAutoscalerReconciler) queryCurrentRPM(ctx context.Context, query string) (float64, error) {
	rps, err := r.metricsStore().instant(ctx, query, nil, nil)
	if err != nil {
		return 0, err
	}
	return perMinute(rps)
}

// perMinute is the one RPS → RPM conversion in the operator (contract requests-per-second/v1).
func perMinute(rps float64) (float64, error) {
	rpm := rps * 60
	if math.IsInf(rpm, 0) {
		return 0, settledError{fmt.Errorf("%w: the value overflows when converted to requests per minute", errMetricsUnavailable)}
	}
	return rpm, nil
}

// storeLatency: VictoriaMetrics answers a question about now for 30 seconds ago, unless it is set otherwise (-search.latencyOffset), so that a delay on the way into the store does not show. In a
// rise these are 30 seconds in which nobody asks for pods. Samples need one or two seconds on the way as a rule, so the operator asks for five seconds ago, whatever the store is set to. Its
// versions before v1.85.2 do not know the parameter and go on answering as they are set, and no other store knows it.
const storeLatency = "5s"

// instant is the one finite, non-negative number that a query gives now. The check alone has more parameters for the store, and wants the labels of the answer.
func (c *metricsStoreClient) instant(ctx context.Context, query string, more url.Values, labels *map[string]string) (float64, error) {
	endpoint := strings.TrimRight(prometheusURL(), "/") + "/api/v1/query" // Prometheus redirects a path with a doubled slash
	params := url.Values{}
	maps.Copy(params, more)
	params.Set("query", query)
	params.Set("deny_partial_response", "1") // VictoriaMetrics cluster: fail rather than answer partially (also checked below)
	params.Set("partial_response", "false")  // the same for Thanos Query, where a partial answer differs only by its warnings
	params.Set("latency_offset", storeLatency)

	resp, err := c.get(ctx, fmt.Sprintf("%s?%s", endpoint, params.Encode()))
	if err != nil {
		return 0, fmt.Errorf("VM query failed: %w", err)
	}
	if c.most > 0 {
		resp.Body = http.MaxBytesReader(nil, resp.Body, c.most)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, c.statusError(resp)
	}

	// No error from here on quotes the answer, nor what the JSON parser or the transport says of it: it may give back the
	// request's credentials (metrics_store.go).
	var vmResp VMInstantQueryResponse
	var otherShape *json.UnmarshalTypeError
	var body io.Reader = resp.Body
	var answer bytes.Buffer // only for the check, which reads no more than a limit
	if labels != nil {
		body = io.TeeReader(body, &answer)
	}
	err = json.NewDecoder(body).Decode(&vmResp)
	switch data := vmResp.Data; {
	case err == nil:
	case timeoutError(err):
		return 0, fmt.Errorf("the VM response did not end in time: %w", context.DeadlineExceeded)
	case stderrors.As(err, &otherShape) && vmResp.Status == "success" && data.ResultType != "" && data.ResultType != "vector":
		// a whole answer: the one number of a query with scalar(), or a text. It is refused below for its result type
	default:
		return 0, stderrors.New("failed to decode VM response: it was cut off or is not the JSON of a query answer (check prometheus.url)")
	}

	// Only a complete, successful answer with exactly one finite, non-negative sample is a measurement. Anything else
	// is "unavailable", never zero traffic: reading it as 0 req/min used to scale a workload down to minReplicas during a
	// metrics outage. A workload whose request counter exists but sees no traffic returns one series with value 0 (a real
	// zero); when scraping stops, rate(...[1m]) returns no series, which is unavailable.
	if vmResp.Status != "success" {
		return 0, fmt.Errorf("%w: the status is not success", errMetricsUnavailable)
	}
	if vmResp.IsPartial {
		return 0, fmt.Errorf("%w: partial response", errMetricsUnavailable)
	}
	value, err := valueIn(&vmResp)
	if err != nil {
		return 0, settledError{err}
	}
	if labels != nil {
		var same struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.NewDecoder(&answer).Decode(&same); err != nil {
			return 0, settledError{fmt.Errorf("%w: the labels of the answer cannot be read", errMetricsUnavailable)}
		}
		*labels = same.Data.Result[0].Metric
	}
	return value, nil
}

// valueIn is the measurement in a whole answer.
func valueIn(vmResp *VMInstantQueryResponse) (float64, error) {
	if vmResp.Data.ResultType != "vector" {
		return 0, fmt.Errorf("%w: the answer is not a vector (a query with scalar() gives none)", errMetricsUnavailable)
	}
	if n := len(vmResp.Data.Result); n == 0 {
		return 0, errNoSeries
	} else if n != 1 {
		return 0, severalSeries(n)
	}
	if _, ok := vmResp.Data.Result[0].Value[0].(float64); !ok {
		return 0, fmt.Errorf("%w: malformed sample timestamp", errMetricsUnavailable)
	}

	valueStr, ok := vmResp.Data.Result[0].Value[1].(string)
	if !ok {
		return 0, fmt.Errorf("%w: unexpected value type in VM response", errMetricsUnavailable)
	}

	value, err := strconv.ParseFloat(valueStr, 64)
	if stderrors.Is(err, strconv.ErrSyntax) {
		return 0, fmt.Errorf("%w: the value is not a number", errMetricsUnavailable)
	}
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, wrongWith(value) // out of range: ParseFloat gives an infinity with its error
	}
	return value, nil
}

// headroomFloor is the smallest replica count that leaves headroomPercent of spare request capacity at the measured rate:
// ceil(rpm / (perPodRPM x (1 - headroomPercent/100))), capped at maxReplicas. 0 when the headroom is off, the capacity is
// unknown or the rate is not a finite non-negative measurement (the caller then applies no floor).
func headroomFloor(rpm, perPodRPM float64, headroomPercent, maxReplicas int32) int32 {
	if headroomPercent <= 0 || headroomPercent >= 100 || !(perPodRPM > 0) || math.IsNaN(rpm) || math.IsInf(rpm, 0) || rpm < 0 {
		return 0
	}
	f := replicasFor(rpm, perPodRPM*(1-float64(headroomPercent)/100))
	if f > maxReplicas {
		f = maxReplicas
	}
	return f
}

// headroomEventual is a scale-down's eventual count: the larger of the decision and the headroom floor. When that is
// not below the current count, the floor holds it (hold = true) and the below-current window restarts, so a later
// scale-down waits a full window again. Shared with the replay harness, so the two cannot diverge.
func headroomEventual(state *scaleState, current, desired, floor int32) (eventual int32, hold bool) {
	eventual = desired
	if floor > eventual {
		eventual = floor
	}
	if eventual >= current {
		state.belowCurrentSince = time.Time{}
		return current, true
	}
	return eventual, false
}

// replicasFor is how many pods a request rate needs, for the measured rate as for a forecast.
func replicasFor(rpm, perPodRPM float64) int32 { return boundedReplicas(math.Ceil(rpm / perPodRPM)) }

// boundedReplicas converts a computed replica count to int32 without wrapping: NaN and non-positive values are 0, values
// beyond int32 saturate (the caller clamps to maxReplicas).
func boundedReplicas(x float64) int32 {
	switch {
	case math.IsNaN(x) || x <= 0:
		return 0
	case x >= math.MaxInt32:
		return math.MaxInt32
	}
	return int32(x)
}

// prometheusURL is the Prometheus-compatible query endpoint: PROMETHEUS_URL, or the deprecated VICTORIAMETRICS_URL.
func prometheusURL() string {
	if u := os.Getenv("PROMETHEUS_URL"); u != "" {
		return u
	}
	if u := os.Getenv("VICTORIAMETRICS_URL"); u != "" {
		warnDeprecatedMetricsURL.Do(func() {
			ctrl.Log.WithName("setup").Info("VICTORIAMETRICS_URL is deprecated; set PROMETHEUS_URL")
		})
		return u
	}
	return "http://vmselect-vmst.monitoring.svc.cluster.local:8481/select/0/prometheus"
}

var warnDeprecatedMetricsURL sync.Once

func requestsSource(a *autoscalerv1alpha1.PredictiveAutoscaler) *autoscalerv1alpha1.MetricSource {
	if a.Spec.Metrics.Requests == nil {
		return nil
	}
	return a.Spec.Metrics.Requests.Source
}

// errMetricsUnavailable marks every metrics answer that is not a usable measurement of the current request rate.
var errMetricsUnavailable = stderrors.New("current request rate unavailable")

// errNoSeries is the complete, successful answer of a query that matched nothing (Reconcile adds noSeriesHint).
var errNoSeries = fmt.Errorf("%w: 0 series, want exactly one", errMetricsUnavailable)

// severalSeries is the answer of a query that gave so many series.
type severalSeries int

func (n severalSeries) Error() string {
	return fmt.Sprintf("%v: %d series, want exactly one", errMetricsUnavailable, int(n))
}
func (severalSeries) Unwrap() error { return errMetricsUnavailable }

// notARate is the answer of a query whose one value is no rate, and says what is wrong with it. The value itself is never shown: it is what the store has sent.
type notARate string

func wrongWith(value float64) notARate {
	switch {
	case math.IsNaN(value):
		return "not a number (NaN)"
	case math.IsInf(value, 0):
		return "infinite"
	}
	return "below 0"
}

func (what notARate) Error() string {
	return fmt.Sprintf("%v: the value is not a finite, non-negative rate: it is %s", errMetricsUnavailable, string(what))
}
func (notARate) Unwrap() error { return errMetricsUnavailable }

// unifiedDesired is the one decision rule, shared by Reconcile and the replay harness.
//
//	telemetry measured: desired = clamp(max(forecast replicas if a forecast is used, reactive replicas), min, max)
//	telemetry missing:  hold the current count (clamped to the bounds) — never scale on a forecast alone, never
//	                    read "no data" as zero traffic (user decision 2026-10-09: missing metrics → HOLD).
//
// The clamp also applies to a hold: a held count outside [min, max] comes back as the nearest bound, and Reconcile
// records that as bounds enforcement (boundsEnforced), not as a hold. A target at 0 replicas is paused and never
// reaches a write (Reconcile), whatever this returns.
func unifiedDesired(predicted, reactive, minReplicas, maxReplicas, current int32, forecastUsed, telemetryOK bool) (int32, bool) {
	clamp := func(v int32) int32 {
		if v < minReplicas {
			v = minReplicas
		}
		if v > maxReplicas {
			v = maxReplicas
		}
		return v
	}
	if !telemetryOK {
		return clamp(current), true
	}
	desired := int32(0)
	if forecastUsed {
		desired = predicted
	}
	if reactive > desired {
		desired = reactive
	}
	return clamp(desired), false
}

// whyUp says what asks for a higher count, for its event: an owner wants to see when it was the forecast. known: the measured
// rate gave a need.
func whyUp(desired, forecast, measured int32, forecastUsed, known bool) string {
	switch {
	case !known:
		return "the need is not known, and minReplicas is " + strconv.Itoa(int(desired))
	case forecastUsed && forecast > measured && forecast >= desired:
		return fmt.Sprintf("the forecast asks for %d, the measured rate for %d", forecast, measured)
	case measured < desired:
		return "minReplicas is " + strconv.Itoa(int(desired))
	}
	return "the measured rate asks for " + strconv.Itoa(int(measured))
}

// getCachedPrediction returns ML predictions, using a 5-min cache to avoid
// calling the ML API on every 60s reconcile cycle. Falls back to stale cache on error.
func (r *PredictiveAutoscalerReconciler) getCachedPrediction(
	ctx context.Context,
	autoscaler *autoscalerv1alpha1.PredictiveAutoscaler,
	key string,
) (*MLPredictionResponse, error) {
	prediction, err, _ := r.getCachedPredictionObserved(ctx, autoscaler, key)
	return prediction, err
}

func (r *PredictiveAutoscalerReconciler) getCachedPredictionObserved(
	ctx context.Context, autoscaler *autoscalerv1alpha1.PredictiveAutoscaler, key string,
) (*MLPredictionResponse, error, *forecastLookup) {
	lookup := r.newForecastLookup(autoscaler)
	defer r.recordForecastCompletion(lookup)
	binding, mine := forecastBinding(autoscaler), r.of(key)
	if cached := mine.prediction; cached != nil && cached.binding != binding {
		mine.prediction = nil // built for another object, target or signal
	}
	// Check cache
	if cached := mine.prediction; cached != nil {
		age := time.Since(cached.fetchedAt)
		seconds := age.Seconds()
		lookup.CacheAgeSeconds = &seconds
		if cached.response != nil {
			lookup.PriorIssuanceID = cached.response.issuanceID
		}
		if age < predictionCacheTTL {
			lookup.returned(cached.response, "cache_hit", "keep")
			return cached.response, nil, lookup
		}
	}

	// Fetch fresh prediction from ML API
	prediction, err := r.getPredictionObserved(ctx, autoscaler, lookup)
	if err != nil {
		var cfg *mlAPIConfigError
		if isForecastRefusal(err) || stderrors.As(err, &cfg) {
			// The API refused the request (invalid input, for example its freshness guard, or an authentication
			// refusal), or the client could not send it (missing token or CA). That is not a transport failure: a
			// cached forecast must not stand in for it. Drop the cache → reactive only.
			mine.prediction = nil
			lookup.returned(nil, "unavailable", "delete")
			r.Log.Info("ML API refused the forecast request; not reusing the cache", "error", err.Error())
			return nil, err, lookup
		}
		// On a transport-class error, reuse the cached forecast only while it is younger than predictionStaleMax.
		// Beyond that the forecast no longer describes the horizon it was issued for, so the
		// caller falls back to the reactive rule ("Prediction unavailable, using reactive only").
		// Serving a stale forecast indefinitely was observed in the 2026-09-20 functional test.
		if cached := mine.prediction; cached != nil {
			age := time.Since(cached.fetchedAt)
			seconds := age.Seconds()
			lookup.CacheAgeSeconds = &seconds
			if age < predictionStaleMax {
				r.Log.Info("Using stale prediction cache due to ML API error",
					"cacheAge", age.Round(time.Second),
					"staleMax", predictionStaleMax,
					"error", err.Error())
				lookup.returned(cached.response, "stale_after_error", "keep")
				return cached.response, nil, lookup
			}
			mine.prediction = nil
			lookup.returned(nil, "unavailable", "delete")
			return nil, fmt.Errorf("ML API unreachable and cached forecast too old (%s > %s): %w",
				age.Round(time.Second), predictionStaleMax, err), lookup
		}
		return nil, err, lookup
	}

	// Update cache and record the forecast at issuance (before any outcome exists)
	now := time.Now()
	if lookup.InstrumentationStatus == "enabled" && len(prediction.Predictions) != 0 {
		prediction.operatorRunID, prediction.lookupID = lookup.OperatorRunID, lookup.LookupID
		prediction.attemptID, prediction.issuanceID = lookup.FreshAttemptID, lookup.FreshAttemptID+":issuance"
	}
	prediction.issuedAt = now
	prediction.anchorAt = now
	if t, err := time.Parse(time.RFC3339, normalizeRFC3339(prediction.InferenceInputEnd)); err == nil && !t.IsZero() {
		prediction.anchorAt = t
	}
	mine.prediction = &cachedPrediction{
		response:  prediction,
		fetchedAt: now,
		binding:   binding,
	}
	r.recordForecast(autoscaler, prediction, now)
	lookup.returned(prediction, "fresh_response", "replace")
	return prediction, nil, lookup
}

// forecastRecord is one JSON line in the append-only forecast log (FORECAST_LOG).
type forecastRecord struct {
	OperatorRunID  string  `json:"operator_run_id,omitempty"`
	LookupID       string  `json:"lookup_id,omitempty"`
	AttemptID      string  `json:"attempt_id,omitempty"`
	IssuanceID     string  `json:"issuance_id,omitempty"`
	IssuedAt       string  `json:"issued_at"`
	Application    string  `json:"application"`
	Namespace      string  `json:"namespace"`
	HorizonMinutes int32   `json:"horizon_minutes"`
	StepMinutes    float64 `json:"step_minutes"`
	ModelName      string  `json:"model_name"`
	ModelVersion   string  `json:"model_version"`
	ModelTrainedAt string  `json:"model_trained_at"`
	// TrainingCutoff is the last observation timestamp the model was trained on; every target_at
	// below is later than it, which is what makes the record forward-looking.
	TrainingCutoff    string              `json:"training_cutoff"`
	ArtifactSHA256    string              `json:"artifact_sha256"`
	InferenceInputEnd string              `json:"inference_input_end"`
	SequenceLength    int32               `json:"sequence_length"`
	TargetAnchor      string              `json:"target_anchor"` // "inference_input_end" or "issued_at"
	Confidence        float64             `json:"confidence"`
	Components        *forecastComponents `json:"components"`
	Forecasts         []struct {
		Step     int     `json:"step"`
		TargetAt string  `json:"target_at"`
		RPM      float64 `json:"rpm"`
	} `json:"forecasts"`
}

// recordForecast exposes every horizon step of a freshly issued forecast as Prometheus series
// (value, target time, issuance time, model identity) and appends one line to the JSONL log.
// Both are written before the forecast horizon elapses, so a scorer can join each step with the
// observation at its target time.
func (r *PredictiveAutoscalerReconciler) recordForecast(
	autoscaler *autoscalerv1alpha1.PredictiveAutoscaler,
	prediction *MLPredictionResponse,
	issuedAt time.Time,
) {
	if prediction == nil || len(prediction.Predictions) == 0 {
		return
	}
	target := targetRef(autoscaler)
	app, ns := target.Name, target.Namespace
	horizon := autoscaler.Spec.Prediction.HorizonMinutes
	if horizon == 0 {
		horizon = defaultHorizonMinutes
	}
	stepMin := float64(horizon) / float64(len(prediction.Predictions))
	rec := forecastRecord{
		OperatorRunID: prediction.operatorRunID, LookupID: prediction.lookupID,
		AttemptID: prediction.attemptID, IssuanceID: prediction.issuanceID,
		IssuedAt: issuedAt.UTC().Format(time.RFC3339), Application: app, Namespace: ns,
		HorizonMinutes: horizon, StepMinutes: stepMin, ModelName: prediction.ModelName,
		ModelVersion: prediction.ModelVersion, ModelTrainedAt: prediction.ModelTrainedAt,
		TrainingCutoff: prediction.TrainingCutoff, ArtifactSHA256: prediction.ArtifactSHA256,
		InferenceInputEnd: prediction.InferenceInputEnd, SequenceLength: prediction.SequenceLength,
		Confidence: prediction.Confidence,
	}
	forecastIssuedTsGauge.WithLabelValues(app, ns, autoscaler.Name).Set(float64(issuedAt.Unix()))
	forecastStepMinutesGauge.WithLabelValues(app, ns, autoscaler.Name).Set(stepMin)
	trainedTs := float64(-1)
	if t, err := time.Parse(time.RFC3339, prediction.ModelTrainedAt); err == nil {
		trainedTs = float64(t.Unix())
	}
	modelTrainedTsGauge.WithLabelValues(app, ns, autoscaler.Name).Set(trainedTs)
	cutoffTs := float64(-1)
	if t, err := time.Parse(time.RFC3339, prediction.TrainingCutoff); err == nil {
		cutoffTs = float64(t.Unix())
	}
	modelTrainingCutoffTsGauge.WithLabelValues(app, ns, autoscaler.Name).Set(cutoffTs)
	modelInfoGauge.DeletePartialMatch(prometheus.Labels{"namespace": ns, "autoscaler": autoscaler.Name})
	modelInfoGauge.WithLabelValues(app, ns, autoscaler.Name, prediction.ModelName, prediction.ModelVersion).Set(1)
	// Horizon steps are anchored on the last observation the forecast was computed from
	// (inference_input_end, on the ten-minute grid) when the API reports it; otherwise on the
	// issuance time. The anchor is recorded so the scorer can see which one applied.
	anchor := issuedAt
	rec.TargetAnchor = "issued_at"
	if t, err := time.Parse(time.RFC3339, normalizeRFC3339(prediction.InferenceInputEnd)); err == nil && !t.IsZero() {
		anchor = t
		rec.TargetAnchor = "inference_input_end"
	}
	for i, v := range prediction.Predictions {
		step := i + 1
		target := anchor.Add(time.Duration(float64(step) * stepMin * float64(time.Minute)))
		forecastRpmGauge.WithLabelValues(app, ns, autoscaler.Name, strconv.Itoa(step)).Set(v)
		forecastTargetTsGauge.WithLabelValues(app, ns, autoscaler.Name, strconv.Itoa(step)).Set(float64(target.Unix()))
		rec.Forecasts = append(rec.Forecasts, struct {
			Step     int     `json:"step"`
			TargetAt string  `json:"target_at"`
			RPM      float64 `json:"rpm"`
		}{Step: step, TargetAt: target.UTC().Format(time.RFC3339), RPM: v})
	}
	targets := make([]string, len(rec.Forecasts))
	for i, forecast := range rec.Forecasts {
		targets[i] = forecast.TargetAt
	}
	rec.Components = prediction.components.forTargets(prediction.Predictions, targets, horizon)
	r.appendForecastLog(rec)
}

// appendForecastLog appends one JSON line to FORECAST_LOG (no-op when unset).
func (r *PredictiveAutoscalerReconciler) appendForecastLog(v interface{}) {
	r.forecastLedger.mu.Lock()
	defer r.forecastLedger.mu.Unlock()
	r.appendForecastLogLocked(v)
}

// sanityRejectionEvent is the JSON line written when a recorded forecast is discarded by the
// divergence check. `issued_at` equals the `issued_at` of the forecast record it refers to, so a
// scorer can exclude that issuance ("event":"sanity_rejected").
type sanityRejectionEvent struct {
	Event            string  `json:"event"`
	IssuedAt         string  `json:"issued_at"`
	Application      string  `json:"application"`
	Namespace        string  `json:"namespace"`
	RejectedAt       string  `json:"rejected_at"`
	NearPredictionRP float64 `json:"near_prediction_rpm"`
	CurrentRPM       float64 `json:"current_rpm"`
	MaxSaneRPM       float64 `json:"max_sane_rpm"`
}

// recordSanityRejection writes the rejection event for the cached forecast of `key`.
func (r *PredictiveAutoscalerReconciler) recordSanityRejection(
	autoscaler *autoscalerv1alpha1.PredictiveAutoscaler, key string, near, current, maxSane float64,
) {
	issued := time.Now()
	if c := r.of(key).prediction; c != nil {
		issued = c.fetchedAt
	}
	target := targetRef(autoscaler)
	ev := sanityRejectionEvent{
		Event: "sanity_rejected", IssuedAt: issued.UTC().Format(time.RFC3339),
		Application: target.Name, Namespace: target.Namespace,
		RejectedAt: time.Now().UTC().Format(time.RFC3339), NearPredictionRP: near, CurrentRPM: current, MaxSaneRPM: maxSane,
	}
	sanityRejectionsTotal.WithLabelValues(ev.Application, ev.Namespace, autoscaler.Name).Inc()
	r.appendForecastLog(ev)
}

// What can hold a scale-down here; the decision record's action is hold_ and this.
const (
	heldStabilizing    = "stabilizing"
	heldCooldown       = "cooldown"
	heldRecentDecision = "recent_decision"
)

// calculateScaleDownTarget applies stabilization and gradual reduction to scale-down.
// Returns the target replica count and, when it is the current one because scale-down is blocked, the rule that blocked it.
//
// Scale-down rules:
// 1. Block for scaleDownStabilization (5 min) after any scale-up
// 2. Wait for scaleDownStabilization since desired first dropped below current
// 3. Enforce scaleDownCooldown (2 min) between scale-down operations
// 4. Go no lower than what a decision of the last scaleDownStabilization asked for, within the present maxReplicas: pods that
// only a forecast wanted do not go with the first decision without one
// 5. Remove at most max(scaleDownMinPods, current*scaleDownMaxPercent%) per cycle
//
// An overestimate override skips 1, 2 and 4, but not for the first scale-down after the target could not serve (windowDue).
func (r *PredictiveAutoscalerReconciler) calculateScaleDownTarget(
	log logr.Logger,
	state *scaleState,
	current, desired, maxReplicas int32,
) (target int32, held string) {
	now := r.now() // the wall clock in production; an injected clock in replay and tests

	windows := !state.overrideActive || state.windowDue
	if windows {
		// Rule 1: Block scale-down within stabilization window of a scale-up
		if !state.lastScaleUp.IsZero() && now.Sub(state.lastScaleUp) < scaleDownStabilization {
			return current, heldStabilizing
		}

		// Rule 2: Track how long desired has been below current
		if state.belowCurrentSince.IsZero() {
			state.belowCurrentSince = now
			return current, heldStabilizing // First detection — start the timer, don't scale yet
		}
		if now.Sub(state.belowCurrentSince) < scaleDownStabilization {
			return current, heldStabilizing
		}
	}

	// Rule 3: Enforce cooldown between scale-down operations (D-11: always applies)
	if !state.lastScaleDown.IsZero() && now.Sub(state.lastScaleDown) < scaleDownCooldown {
		return current, heldCooldown
	}

	// Rule 4: What was asked for a moment ago
	if windows {
		for _, a := range state.asked {
			desired = max(desired, min(a.n, maxReplicas))
		}
		if desired >= current {
			return current, heldRecentDecision
		}
	}

	// Rule 5: Gradual reduction
	maxRemove := int32(math.Ceil(float64(current) * float64(scaleDownMaxPercent) / 100.0))
	if maxRemove < int32(scaleDownMinPods) {
		maxRemove = int32(scaleDownMinPods)
	}

	target = current - maxRemove
	if target < desired {
		target = desired
	}
	if target < 1 {
		target = 1
	}

	return target, ""
}

// getOrCreateScaleState returns the scale state for a given key, creating it if needed.
func (r *PredictiveAutoscalerReconciler) getOrCreateScaleState(key string) *scaleState {
	mine := r.of(key)
	if mine.scale == nil {
		mine.scale = &scaleState{}
	}
	return mine.scale
}

// getPrediction calls the ML API to get predictions
func (r *PredictiveAutoscalerReconciler) getPrediction(
	ctx context.Context,
	autoscaler *autoscalerv1alpha1.PredictiveAutoscaler,
) (*MLPredictionResponse, error) {
	return r.getPredictionObserved(ctx, autoscaler, nil)
}

func (r *PredictiveAutoscalerReconciler) getPredictionObserved(
	ctx context.Context, autoscaler *autoscalerv1alpha1.PredictiveAutoscaler, lookup *forecastLookup,
) (*MLPredictionResponse, error) {
	mlAPIURL := os.Getenv("ML_API_URL")
	if mlAPIURL == "" {
		mlAPIURL = "http://ml-api-service.ml-engine.svc.cluster.local:8000"
	}

	// Identical wire defaults, shared with the observation identity.
	reqBody := predictionRequest(autoscaler)

	jsonData, err := json.Marshal(reqBody)
	if err != nil {
		if lookup != nil {
			lookup.Resolution = "local_error"
		}
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	// Call ML API (bounded by the forecast wait allowance, forecast_wait.go; authenticated and over TLS when configured,
	// see mlapi_client.go)
	completion, started := r.beginForecastAttempt(lookup, jsonData)
	ctx, answered, notAsked := r.forecastContext(ctx, autoscaler.Namespace+"/"+autoscaler.Name)
	// The closure's normal return is the one completion boundary. Panic/termination
	// leaves only the start; no deferred success is fabricated.
	prediction, callErr := func() (*MLPredictionResponse, error) {
		if notAsked != nil {
			// Nothing was sent, so the service issued nothing for this attempt. A transport-class failure for the
			// cache: a recent cached forecast may stand in.
			completion.failure("not_sent", "wait_allowance", "request", notAsked)
			return nil, notAsked
		}
		resp, err := r.mlAPI().post(ctx, fmt.Sprintf("%s/predict", mlAPIURL), jsonData)
		if err != nil {
			var cfg *mlAPIConfigError
			if stderrors.As(err, &cfg) {
				completion.failure("auth_misconfigured", "configuration", "request", err)
				return nil, err
			}
			completion.failure("transport_error", "transport", "request", err)
			return nil, fmt.Errorf("failed to call ML API: %w", err)
		}
		if completion != nil {
			completion.HTTPStatus = &resp.StatusCode
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, bodyErr := io.ReadAll(resp.Body)
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				kind := "http_refusal"
				if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
					kind = "auth_refused"
				}
				completion.failure(kind, "http_status", "response_body", bodyErr)
				return nil, refusedBy(autoscalerv1alpha1.EngineLegacyLSTM, resp.StatusCode, string(body))
			}
			kind := "http_error"
			if resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(body), "AuthUnavailable") {
				kind = "auth_unavailable"
			}
			completion.failure(kind, "http_status", "response_body", bodyErr)
			return nil, &forecastServerError{status: resp.StatusCode, body: string(body)}
		}

		var prediction MLPredictionResponse
		var captured bytes.Buffer
		if err := json.NewDecoder(io.TeeReader(resp.Body, &captured)).Decode(&prediction); err != nil {
			completion.classifyServed(captured.Bytes())
			completion.failure("decode_error", "decode", "decode", err)
			return nil, fmt.Errorf("failed to decode response: %w", err)
		}
		prediction.components = decodeForecastComponents(captured.Bytes())
		if completion != nil {
			completion.Outcome = "decoded_response"
		}
		completion.classifyServed(captured.Bytes())
		// Only a forecast computed on the compiled query (same hash and contract) may be used or cached; an older
		// service that does not report them is refused too (the reactive rule applies).
		if ms := autoscaler.Status.MetricSource; ms == nil || ms.SHA256 == "" ||
			prediction.MetricQuerySHA256 != ms.SHA256 || prediction.Contract != ms.Contract {
			completion.failure("query_mismatch", "provenance", "response_body", nil)
			return nil, &forecastRefusedError{status: resp.StatusCode, body: fmt.Sprintf(
				"forecast for metric query %q (contract %q) does not match the compiled query", prediction.MetricQuerySHA256, prediction.Contract)}
		}

		return &prediction, nil
	}()
	if answered != nil {
		complete := callErr == nil
		if callErr = answered(callErr); complete && callErr != nil {
			// A complete, valid answer, but after the deadline (forecast_wait.go): not received in time. The attempt is a
			// timeout, not a decoded_response; the status and the served values stay as read. Nothing of it is returned,
			// so it is neither cached nor used.
			completion.failure("timeout", "timeout", "decode", callErr)
			prediction = nil
		}
	}
	if completion != nil {
		completion.At = time.Now().UTC().Format(time.RFC3339Nano)
		completion.ElapsedSeconds = time.Since(started).Seconds()
		lookup.completion = completion
	}
	return prediction, callErr
}

// errStaleDecision: the target is no longer the object, or no longer at the replica count, the decision was computed
// from.
var errStaleDecision = stderrors.New("stale decision")

// staleDecisionRetry is how soon a reconcile follows a write aborted by a stale decision, a replay that was not published, or an
// autoscaler that could not be read past the cache.
const staleDecisionRetry = 5 * time.Second

// failedWriteRetry is the time between a failed /scale write and the reconcile that decides again and may write: soon,
// because demand may be waiting for the pods, and never sooner, whatever triggers a reconcile.
const failedWriteRetry = 15 * time.Second

// A decision that holds the count because the store did not say the rate is followed by a complete new one as soon as the store answers again
// and the wait allowance bears it (answersAgain, looked at every missingRateLook). So a store that stands still costs these seconds and not the
// whole interval. The second one is not repeated itself, and none begins in the last missingRateRest of the interval: the usual next decision
// shall not have to wait. A store in trouble gets one query more in missingRateLook, however many autoscalers wait for it.
const (
	missingRateLook = 5 * time.Second
	missingRateRest = 15 * time.Second
)

// errStopped: the operator was told to stop before it sent the count. That is no decision.
var errStopped = stderrors.New("the operator stops")

// errWriteNotAllowed marks a write refused by the write allowlist at the write itself.
var errWriteNotAllowed = stderrors.New("write not allowed")

// scaleWriteTimeout bounds the fresh Scale read, the final authorization and the /scale update together, and every status write:
// there are only a few workers for all autoscalers.
var scaleWriteTimeout = 10 * time.Second

// writeStatus publishes the status, within scaleWriteTimeout.
func (r *PredictiveAutoscalerReconciler) writeStatus(ctx context.Context, a *autoscalerv1alpha1.PredictiveAutoscaler) error {
	ctx, cancel := context.WithTimeout(ctx, scaleWriteTimeout)
	defer cancel()
	if req := a.Spec.Metrics.Requests; req != nil && hasCPU(req.Source) { // the operator's own words are not sent, and the answer has the spec as it is stored
		a.Spec.Metrics.Requests = nil
		defer func() { a.Spec.Metrics.Requests = req }()
	}
	return r.Status().Update(ctx, a)
}

// readScale reads the target's /scale subresource and accepts it only for the same object (UID) at the replica count the
// decision was computed from, with a resourceVersion to make the update conditional.
func (r *PredictiveAutoscalerReconciler) readScale(ctx context.Context, target *workload) (*autoscalingv1.Scale, error) {
	scale, err := target.getScale(ctx, r.SubResource("scale"))
	if err != nil {
		return nil, fmt.Errorf("read the scale subresource: %w", err)
	}
	switch {
	case scale.UID == "" || target.UID == "" || scale.UID != target.UID:
		return nil, fmt.Errorf("%w: the target %s was replaced (UID %q, decided for %q)", errStaleDecision, target.Kind, scale.UID, target.UID)
	case scale.ResourceVersion == "":
		return nil, fmt.Errorf("%w: the Scale has no resourceVersion", errStaleDecision)
	case scale.Spec.Replicas != target.Replicas:
		return nil, fmt.Errorf("%w: replica count decided from %d, now %d", errStaleDecision, target.Replicas, scale.Spec.Replicas)
	}
	return scale, nil
}

// writeReplicas writes the replica count through /scale (never a full-object update, so no other field is touched). The
// body keeps the Scale's UID and resourceVersion: the API server rejects it (Conflict) if the target was replaced
// or changed after the read. It is not retried here. With a write allowlist, the UID in that body must be the reviewed
// one: this is the only place a replica count is written, so no path reaches the API server around the check.
func (r *PredictiveAutoscalerReconciler) writeReplicas(ctx context.Context, autoscaler string, target *workload, scale *autoscalingv1.Scale, replicas int32) error {
	from := scale.Spec.Replicas
	if replicas == from {
		return nil // already at target
	}
	if why := r.WriteAllowlist.refusal(target.Kind, target.Namespace, target.Name, scale.UID); why != "" {
		return fmt.Errorf("%w: %s", errWriteNotAllowed, why)
	}
	direction := "up"
	if replicas < from {
		direction = "down"
	}
	scale.Spec.Replicas = replicas
	if err := r.SubResource("scale").Update(ctx, target.objectCopy(), client.WithSubResourceBody(scale)); err != nil {
		return err
	}
	scaleEventsTotal.WithLabelValues(target.Name, target.Namespace, autoscaler, direction).Inc()
	return nil
}

// statusInputs carries one reconcile's results into the status.
type statusInputs struct {
	mode                                                      string
	calculated, forecast, stabilized, applied, current, ready int32
	reactive, need                                            int32 // what the measured rate needs; the decision before the bounds (need)
	keepCurrent                                               bool
	telemetry, forecastStatus                                 string
	telemetryError, forecastIssuedAt                          *string
	forecastError                                             error // why the v1 forecast is missing (nil on the v2 path)
	target                                                    *workload
	conflicts, warnings                                       []string
	writers                                                   []autoscalerv1alpha1.ReplicaWriter
	vpaChecked                                                bool
	checkError, guard                                         string
	headroomHold                                              bool
	headroomPercent                                           int32
	readinessHold                                             bool   // a scale-down is held: the target cannot serve (readinessFloor)
	capacityOK                                                bool   // a per-replica capacity resolved (capacity.go)
	lacksCPU                                                  string // why spec.metrics.cpu gives none (byCPU)
	paused                                                    bool   // the target has 0 desired replicas: nothing is written
	boundsEnforced                                            bool   // a hold whose count was outside [minReplicas, maxReplicas]
	telemetryOK                                               bool   // the current request rate was measured
	startup                                                   startupObservation
	v2                                                        *v2Outcome // nil unless engine statistical
	v2Policy                                                  *v2Policy
	central                                                   *centralOutcome // nil without spec.behavior.centralForecast
	notAllowed                                                string          // why the write allowlist refuses the target ("": it does not)
}

var forecastReasons = map[string]string{"disabled": "Disabled", "unavailable": "Unavailable",
	"horizon_elapsed": "HorizonElapsed", "sanity_rejected": "SanityRejected",
	"unauthorized": "Unauthorized", "forbidden": "Forbidden", "auth_unavailable": "AuthUnavailable",
	"auth_misconfigured": "AuthMisconfigured", "capacity_missing": "CapacityMissing",
	"not_eligible": "NotTrusted", "rejected": "Rejected", "lead_insufficient": "LeadInsufficient",
	"settings_invalid": "SettingsInvalid"}

// updateStatus writes the status when it changed: replica counts, mode, observedGeneration and the conditions Ready,
// CapacityConfigured, TelemetryAvailable, ForecastAvailable and ScalingActive (transition times preserved). Events are
// emitted on condition transitions only.
func (r *PredictiveAutoscalerReconciler) updateStatus(ctx context.Context, autoscaler *autoscalerv1alpha1.PredictiveAutoscaler, in statusInputs) error {
	before := autoscaler.Status.DeepCopy()
	st := &autoscaler.Status
	st.ObservedGeneration = autoscaler.Generation
	st.Mode = in.mode
	st.TargetKind, st.TargetName = in.target.Kind, in.target.Name
	if uid := string(in.target.UID); st.TargetUID != uid { // a replaced target or another one: its predecessor's history does not apply
		st.TargetUID, st.AppliedReplicas, st.LastScaleTime = uid, 0, nil
	}
	st.PredictedReplicas = in.calculated // deprecated field, historical meaning (the calculated count)
	st.CalculatedReplicas, st.ForecastReplicas, st.StabilizedReplicas = in.calculated, in.forecast, in.stabilized
	if !in.capacityOK { // no capacity, no calculation: the recommendation is incomplete, never a number
		st.PredictedReplicas, st.CalculatedReplicas = 0, 0
	}
	st.CurrentReplicas, st.ReadyReplicas = in.current, in.ready
	st.Conflicts = in.writers
	if in.mode != autoscalerv1alpha1.ModeActive {
		st.StabilizedReplicas = 0
	}
	if in.applied > 0 {
		st.AppliedReplicas = in.applied
		now := metav1.Now()
		st.LastScaleTime = &now
	}
	if in.v2 != nil && in.forecastStatus == "used" && in.v2.Response != nil {
		mt := metav1.NewTime(time.UnixMilli(in.v2.Response.IssuedAtMs).UTC().Truncate(time.Second))
		st.LastPrediction = &mt
	}
	if in.forecastIssuedAt != nil {
		if t, err := time.Parse(time.RFC3339, normalizeRFC3339(*in.forecastIssuedAt)); err == nil {
			mt := metav1.NewTime(t)
			st.LastPrediction = &mt
		}
	}
	gen := autoscaler.Generation
	set := func(t string, ok bool, reason, msg string) {
		status := metav1.ConditionFalse
		if ok {
			status = metav1.ConditionTrue
		}
		meta.SetStatusCondition(&st.Conditions, metav1.Condition{Type: t, Status: status, Reason: reason, Message: conditionMessage(msg), ObservedGeneration: gen})
	}
	setStatus := func(t string, status metav1.ConditionStatus, reason, msg string) {
		meta.SetStatusCondition(&st.Conditions, metav1.Condition{Type: t, Status: status, Reason: reason, Message: conditionMessage(msg), ObservedGeneration: gen})
	}
	calculated := strconv.Itoa(int(in.calculated))
	if !in.capacityOK {
		calculated = "incomplete"
	}
	if in.paused {
		calculated = "paused"
	}
	set("Ready", true, "ReconcileCompleted", fmt.Sprintf("calculated=%s current=%d mode=%s", calculated, in.current, in.mode))
	capOK, capReason, capMsg := capacityCondition(autoscaler.Spec, in.lacksCPU)
	set("CapacityConfigured", capOK, capReason, capMsg)
	if in.telemetry == "measured" {
		set("TelemetryAvailable", true, "Measured", "the current request rate was measured")
	} else {
		msg := "the current request rate is unavailable"
		if in.telemetryError != nil {
			msg = *in.telemetryError
		}
		set("TelemetryAvailable", false, "MetricsUnavailable", msg)
	}
	if in.forecastStatus == "used" {
		set("ForecastAvailable", true, "Used", forecastUsed)
	} else {
		reason, msg := forecastReasons[in.forecastStatus], "forecast status: "+in.forecastStatus
		if reason == "" {
			reason = "Unavailable"
		}
		switch {
		case in.v2 != nil && in.v2.central != nil && in.forecastStatus == "not_eligible":
			reason, msg = in.v2.central.Reason, in.v2.central.Detail // the bound's trust is not what this autoscaler waits for
		case in.v2 != nil:
			_, _, why := in.v2.readiness(in.capacityOK, in.mode)
			msg += ": " + why
		case in.forecastError != nil:
			msg += ": " + in.forecastError.Error()
		}
		set("ForecastAvailable", false, reason, msg)
	}
	switch {
	case in.checkError != "":
		setStatus("ConflictDetected", metav1.ConditionUnknown, "CheckFailed", in.checkError)
	case len(in.conflicts) > 0:
		msg := "other replica writers on the target: " + strings.Join(in.conflicts, ", ")
		if in.mode != autoscalerv1alpha1.ModeActive {
			msg += "; they may stay, for Recommend mode writes nothing"
		}
		setStatus("ConflictDetected", metav1.ConditionTrue, "ReplicaWriter", msg)
	default:
		setStatus("ConflictDetected", metav1.ConditionFalse, "NoConflict", "no other replica writer targets the "+in.target.Kind)
	}
	switch {
	case !in.vpaChecked:
		setStatus("VPAInterference", metav1.ConditionUnknown, "CheckFailed", "the VerticalPodAutoscaler check did not complete")
	case len(in.warnings) > 0:
		setStatus("VPAInterference", metav1.ConditionTrue, "VPAUpdatesPods", "changes the pods' resource requests: "+strings.Join(in.warnings, ", "))
	default:
		setStatus("VPAInterference", metav1.ConditionFalse, "None", "no VerticalPodAutoscaler (other than Off) targets the "+in.target.Kind)
	}
	noCapacity := "no per-replica capacity is configured"
	if in.lacksCPU != "" { // spec.metrics.cpu gives one again as soon as that is known
		noCapacity = "it is not known what one replica can take (see CapacityConfigured)"
	}
	switch {
	case in.paused:
		set("ScalingActive", false, "TargetPaused", "the target "+in.target.Kind+" has 0 desired replicas: scaling is paused and "+
			"nothing is written in any mode until its replica count is set above 0")
	case in.mode != autoscalerv1alpha1.ModeActive:
		set("ScalingActive", false, "RecommendMode", "Recommend mode: the operator computes and publishes decisions and writes nothing")
	case in.notAllowed != "":
		set("ScalingActive", false, "TargetNotAllowed", "nothing is written: "+in.notAllowed)
	case in.checkError != "":
		set("ScalingActive", false, "CheckFailed", "the coexistence check failed, so nothing is written: "+in.checkError)
	case len(in.conflicts) > 0:
		set("ScalingActive", false, "Conflict", "another replica writer targets the "+in.target.Kind+": "+strings.Join(in.conflicts, ", "))
	case in.target.Hold != "":
		set("ScalingActive", false, "ReleaseHold", "nothing is written for now: "+in.target.Hold)
	case in.guard != "":
		set("ScalingActive", false, "GuardAborted", in.guard)
	case in.boundsEnforced:
		// Not a hold: the count was outside the bounds and is moved (or about to be). Demand is still not followed.
		why := noCapacity
		if in.capacityOK && !in.telemetryOK {
			why = "the current request rate is unavailable"
		}
		spec := autoscaler.Spec
		did := fmt.Sprintf("the replica count was set from %d to %d", in.current, in.applied)
		if in.applied == 0 {
			did = fmt.Sprintf("the replica count %d is above maxReplicas %d and is lowered after the scale-down holds; "+
				"nothing was written this time", in.current, spec.MaxReplicas)
		}
		set("ScalingActive", false, "BoundsEnforced", fmt.Sprintf("%s, so demand is not followed and only the bounds [%d, %d] "+
			"are enforced: %s", why, spec.MinReplicas, spec.MaxReplicas, did))
	case !in.capacityOK:
		set("ScalingActive", false, "CapacityMissing", "holding the current replica count: "+noCapacity)
	case in.keepCurrent:
		set("ScalingActive", false, "TelemetryHold", "holding the current replica count: the current request rate is unavailable")
	default:
		set("ScalingActive", true, "Active", "the operator scales the target")
	}
	// Informational: a scale-down held for headroom is normal operation, so it never affects Ready or ScalingActive.
	switch {
	case in.startup.Blocked != "":
		setStatus("ScaleOutBlocked", metav1.ConditionTrue, in.startup.Blocked, in.startup.BlockedMsg)
	case in.startup.Releasing:
		setStatus("ScaleOutBlocked", metav1.ConditionFalse, "ReleaseUnfinished", "no unschedulable pod and no failed pod creation. The "+in.target.Kind+"'s present pod "+
			"template is not the stable one (a release is under way, paused or aborted): no pod start is measured, and the configured startup budget applies")
	case in.startup.Unresolved:
		setStatus("ScaleOutBlocked", metav1.ConditionUnknown, "OwnershipUnresolved", in.startup.ReadError)
	case !in.startup.Observable:
		setStatus("ScaleOutBlocked", metav1.ConditionUnknown, "PodsUnreadable", "the target's pods could not be read: "+in.startup.ReadError)
	default:
		setStatus("ScaleOutBlocked", metav1.ConditionFalse, "None", "no unschedulable pod and no failed pod creation")
	}
	st.CentralForecast = in.central.status()
	if in.v2 != nil {
		st.Prediction = in.v2.predictionStatus(in.v2Policy, in.capacityOK, in.mode)
		ok, reason, msg := in.v2.readiness(in.capacityOK, in.mode)
		if in.v2.Err != nil && in.telemetry != "measured" { // the service waits for the same store, and says of itself that it is busy
			msg += ". The current request rate was not measured either (TelemetryAvailable): look at the metrics store first, the forecasting service reads from it too"
		}
		set("PredictionReady", ok, reason, msg)
	} else {
		st.Prediction = nil
		meta.RemoveStatusCondition(&st.Conditions, "PredictionReady")
	}
	switch {
	case in.mode != autoscalerv1alpha1.ModeActive:
		setStatus("ScaleDownHeadroom", metav1.ConditionFalse, "RecommendMode", "Recommend mode applies no scale-down")
	case in.headroomHold:
		setStatus("ScaleDownHeadroom", metav1.ConditionTrue, "Holding", fmt.Sprintf(
			"a lower count would leave less than %d%% spare request capacity at %s; holding %d", in.headroomPercent,
			headroomRate(autoscaler.Spec.ScaleDownDemandMemorySeconds()), in.current))
	default:
		setStatus("ScaleDownHeadroom", metav1.ConditionFalse, "NotHolding", fmt.Sprintf(
			"headroom %d%% is not blocking a scale-down", in.headroomPercent))
	}
	switch {
	case in.mode != autoscalerv1alpha1.ModeActive:
		setStatus("ScaleDownReadiness", metav1.ConditionFalse, "RecommendMode", "Recommend mode applies no scale-down")
	case in.readinessHold && inOutage(in.ready, in.startup.Lost, in.current):
		setStatus("ScaleDownReadiness", metav1.ConditionTrue, "TargetNotReady", fmt.Sprintf(
			"%d of %d pods were Ready and are not now: during such an outage the measured rate does not show that demand fell; "+
				"holding %d for as long as a quarter of the pods or more are out", in.startup.Lost, in.current, in.current))
	case in.readinessHold:
		setStatus("ScaleDownReadiness", metav1.ConditionTrue, "TargetNotReady", fmt.Sprintf(
			"%d of %d pods are Ready and the measured rate needs %d: what the ready pods serve does not show that demand fell; "+
				"holding %d", in.ready, in.current, in.reactive, in.current))
	default:
		setStatus("ScaleDownReadiness", metav1.ConditionFalse, "NotHolding", "the target's readiness is not blocking a scale-down")
	}
	switch maxReplicas := autoscaler.Spec.MaxReplicas; {
	case !in.capacityOK || !in.telemetryOK:
		set("ScalingLimited", false, "NotMeasured", "the need is not known without a measured request rate and a per-replica capacity")
	case in.need > maxReplicas && !in.paused: // nothing is wanted of a paused target
		set("ScalingLimited", true, "TooManyReplicas", fmt.Sprintf("the decision needs %d replicas and maxReplicas is %d", in.need, maxReplicas))
	default:
		set("ScalingLimited", false, "DesiredWithinRange", fmt.Sprintf("maxReplicas %d does not limit the decision", maxReplicas))
	}
	if statusEqual(before, st) {
		recordConditionMetrics(autoscaler.Namespace, autoscaler.Name, autoscaler.Spec.EffectiveMode(), predictionEnabled(autoscaler), st.Conditions)
		return nil
	}
	if err := r.writeStatus(ctx, autoscaler); err != nil {
		return err
	}
	recordConditionMetrics(autoscaler.Namespace, autoscaler.Name, autoscaler.Spec.EffectiveMode(), predictionEnabled(autoscaler), st.Conditions) // the persisted conditions only
	r.transitionEvents(autoscaler, before.Conditions, st.Conditions)                                                                             // only after the status is persisted
	return nil
}

// statusEqual compares two statuses including condition contents (transition times are preserved by SetStatusCondition).
func statusEqual(a, b *autoscalerv1alpha1.PredictiveAutoscalerStatus) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return bytes.Equal(ja, jb)
}

// expectedReasons are configured or normal states, not faults: a condition that is False for one of them emits a Normal
// event of that name. NotTrusted is the state of every autoscaler of the statistical engine that is not allowed to use a forecast
// (spec.behavior.centralForecast).
var expectedReasons = []string{"RecommendMode", "Disabled", "TargetPaused", "NotTrusted",
	"EvidenceCollecting", "NoNetBenefit", "NotReleased", "NotEvaluated", "CadenceTooSlow"}

// limitedEventEvery is the least time between two ScalingLimited events of one autoscaler: demand around maxReplicas turns
// the condition True every few minutes, for as long as it lasts.
const limitedEventEvery = time.Hour

// transitionEvents emits one event per condition whose status changed (or that first appears unhealthy).
func (r *PredictiveAutoscalerReconciler) transitionEvents(a *autoscalerv1alpha1.PredictiveAutoscaler, old, cur []metav1.Condition) {
	names := map[string][2]string{ // type → {event when it turns False, event when it turns True}
		"TelemetryAvailable": {"TelemetryUnavailable", "TelemetryRestored"},
		"ForecastAvailable":  {"ForecastUnavailable", "ForecastRestored"},
		"ScalingActive":      {"ScalingInactive", "ScalingActive"},
		"CapacityConfigured": {"CapacityNotConfigured", "CapacityConfigured"},
		"Ready":              {"ReconcileFailed", "ReconcileRecovered"},
	}
	problems := map[string][2]string{ // True is the problem: type → {event when it turns True, event when it ends (if any)}
		"ScaleOutBlocked":    {"ScaleOutBlocked", "ScaleOutUnblocked"},
		"ScaleDownReadiness": {"ScaleDownHeld", "ScaleDownHoldEnded"},
		"ScalingLimited":     {"ScalingLimited", ""},
	}
	for _, c := range cur {
		if c.Type == "PredictionReady" {
			r.predictionReadyEvent(a, meta.FindStatusCondition(old, c.Type), c)
			continue
		}
		if n, ok := problems[c.Type]; ok {
			prev := meta.FindStatusCondition(old, c.Type)
			if prev != nil && prev.Status == c.Status && prev.Reason == c.Reason {
				continue
			}
			if c.Status == metav1.ConditionTrue {
				if c.Type == "ScalingLimited" {
					mine := r.of(a.Namespace + "/" + a.Name)
					if last := mine.limitedEventAt; !last.IsZero() && r.now().Sub(last) < limitedEventEvery {
						continue
					}
					mine.limitedEventAt = r.now()
				}
				r.event(a, "Warning", n[0], c.Reason+": "+c.Message)
			} else if c.Status == metav1.ConditionFalse && prev != nil && prev.Status == metav1.ConditionTrue && n[1] != "" {
				r.event(a, "Normal", n[1], c.Message)
			}
			continue
		}
		if c.Type == "ConflictDetected" || c.Type == "VPAInterference" { // True is the problem for these two
			prev := meta.FindStatusCondition(old, c.Type)
			if prev != nil && prev.Status == c.Status && prev.Reason == c.Reason {
				continue
			}
			switch {
			case c.Status == metav1.ConditionTrue && c.Type == "ConflictDetected" && a.Spec.EffectiveMode() != autoscalerv1alpha1.ModeActive:
				r.event(a, "Normal", c.Type, c.Message) // it may stay
			case c.Status == metav1.ConditionTrue:
				r.event(a, "Warning", c.Type, c.Message)
			case c.Status == metav1.ConditionUnknown:
				if c.Type == "ConflictDetected" { // an incomplete VPA check is covered by this event
					r.event(a, "Warning", "ConflictCheckFailed", c.Message)
				}
			case c.Type == "ConflictDetected" && prev != nil && prev.Status != metav1.ConditionFalse:
				r.event(a, "Normal", "ConflictResolved", c.Message)
			case c.Type == "VPAInterference" && prev != nil && prev.Status == metav1.ConditionTrue:
				r.event(a, "Normal", "VPAInterferenceCleared", c.Message) // only a completed check clears it
			}
			continue
		}
		n, ok := names[c.Type]
		if !ok {
			continue
		}
		prev := meta.FindStatusCondition(old, c.Type)
		if prev != nil && prev.Status == c.Status && prev.Reason == c.Reason {
			continue
		}
		if prev == nil && c.Status == metav1.ConditionTrue {
			continue // a healthy first observation is not news
		}
		switch {
		case c.Status == metav1.ConditionTrue:
			r.event(a, "Normal", n[1], c.Message)
		case v2In(c.Reason, expectedReasons):
			r.event(a, "Normal", c.Reason, c.Message)
		default:
			r.event(a, "Warning", n[0], c.Reason+": "+c.Message)
		}
	}
}

func (r *PredictiveAutoscalerReconciler) event(a *autoscalerv1alpha1.PredictiveAutoscaler, typ, reason, msg string) {
	if r.Recorder != nil {
		action := "Reconcile"
		if reason == "ScaledUp" || reason == "ScaledDown" {
			action = "Scale"
		}
		r.Recorder.Eventf(a, nil, typ, reason, action, "%s", shorten(msg, maxEventNote))
	}
}

const (
	// maxConditionMessage is metav1.Condition's schema limit on message (bytes); a longer message would make the API
	// server reject the whole status update.
	maxConditionMessage = 32768
	// maxEventNote is the events API's limit on note (bytes); the API server rejects a longer event, and it is lost.
	maxEventNote = 1024
)

// conditionMessage keeps a condition message within the schema limit.
func conditionMessage(msg string) string { return shorten(msg, maxConditionMessage) }

// shorten keeps a text within limit bytes, cut at a UTF-8 boundary with a marker.
func shorten(msg string, limit int) string {
	if len(msg) <= limit {
		return msg
	}
	const marker = " …(truncated)"
	cut := limit - len(marker)
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut] + marker
}

const forecastUsed = "a forecast was used in the decision" // of ForecastAvailable

// updateStatusWithError records a failed reconcile (Ready=False, transition time preserved). When it got as far as the evidence of
// the central forecast (central), that is published too: only the status survives a restart. What is said about the forecast elsewhere
// says the same then, and no longer what the decision before found.
func (r *PredictiveAutoscalerReconciler) updateStatusWithError(
	ctx context.Context,
	autoscaler *autoscalerv1alpha1.PredictiveAutoscaler,
	reason string,
	message string,
	central *centralOutcome,
) (ctrl.Result, error) {
	before := autoscaler.Status.DeepCopy()
	autoscaler.Status.ObservedGeneration = autoscaler.Generation
	autoscaler.Status.Mode = autoscaler.Spec.EffectiveMode()
	if st := &autoscaler.Status; !describesTarget(autoscaler) { // these numbers are the former target's
		st.TargetKind, st.TargetName, st.TargetUID, st.Conflicts = "", "", "", nil
		st.CurrentReplicas, st.ReadyReplicas, st.PredictedReplicas, st.CalculatedReplicas = 0, 0, 0, 0
		st.ForecastReplicas, st.StabilizedReplicas, st.AppliedReplicas, st.LastScaleTime = 0, 0, 0, nil
	}
	set := func(t string, ok bool, reason, msg string) {
		meta.SetStatusCondition(&autoscaler.Status.Conditions, metav1.Condition{Type: t, Reason: reason, Message: conditionMessage(msg),
			Status:             map[bool]metav1.ConditionStatus{false: metav1.ConditionFalse, true: metav1.ConditionTrue}[ok],
			ObservedGeneration: autoscaler.Generation})
	}
	set("Ready", false, reason, message)
	set("ScalingActive", false, reason, message)
	if central != nil || autoscaler.Spec.CentralForecast() == nil {
		autoscaler.Status.CentralForecast = central.status()
	}
	if p := autoscaler.Status.Prediction; p != nil && central != nil {
		ready, why, detail := central.readiness(autoscaler.Spec.EffectiveMode())
		p.Eligible, p.Reason = ready, why
		if set("PredictionReady", ready, why, detail); ready {
			why, detail = "Used", forecastUsed
		}
		set("ForecastAvailable", ready, why, detail)
	}
	if !statusEqual(before, &autoscaler.Status) {
		if err := r.writeStatus(ctx, autoscaler); err != nil {
			return ctrl.Result{}, err
		}
		r.transitionEvents(autoscaler, before.Conditions, autoscaler.Status.Conditions)
	}
	recordConditionMetrics(autoscaler.Namespace, autoscaler.Name, autoscaler.Spec.EffectiveMode(), predictionEnabled(autoscaler), autoscaler.Status.Conditions)
	return ctrl.Result{RequeueAfter: 1 * time.Minute}, nil
}

// retryFailedWrite ends a reconcile whose /scale write failed: the status says so, the recorded demand is asked for as after any
// decision, and after failedWriteRetry a complete new reconcile reads and decides again. The failed decision is never replayed.
func (r *PredictiveAutoscalerReconciler) retryFailedWrite(ctx context.Context, key string, a *autoscalerv1alpha1.PredictiveAutoscaler,
	writeErr error, v2 *v2Outcome, central *centralOutcome) (ctrl.Result, error) {
	at := r.now().Add(failedWriteRetry)
	r.of(key).retryAt = at
	res, err := r.updateStatusWithError(ctx, a, "ScalingError", writeErr.Error(), central)
	if err == nil {
		err = r.seedCentral(ctx, key, a, v2)
	}
	if err == nil {
		res.RequeueAfter = max(time.Millisecond, at.Sub(r.now())) // the status can take seconds: they are part of the wait
	}
	return res, err
}

// SetupWithManager sets up the controller with the Manager
func (r *PredictiveAutoscalerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&autoscalerv1alpha1.PredictiveAutoscaler{}).
		Owns(&appsv1.Deployment{}).
		// Stated here so that no manager-wide default can change it. What the reconciles share, and what they do not: memory.go.
		// What they wait for the forecasting service and the metrics backend is bounded cumulatively (forecast_wait.go).
		// Not the library's priority queue: in controller-runtime 0.23.3 a stop can hang in it when several workers run. It hands
		// out an item with its locks held, and nobody takes the item when the waiting workers have ended (priorityqueue.go,
		// handleReadyItems; corrected in 0.25.0). The operator then ends only after the manager's grace period of 30 seconds.
		WithOptions(controller.Options{MaxConcurrentReconciles: max(1, r.Workers), UsePriorityQueue: new(bool)}).
		Complete(r)
}

// normalizeRFC3339 accepts the API's ISO-8601 variants (with or without a trailing Z / offset,
// with fractional seconds) and returns an RFC3339 string; unknown input is returned unchanged.
func normalizeRFC3339(v string) string {
	if v == "" {
		return v
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05.999999", "2006-01-02T15:04:05", "2006-01-02T15:04:05.999999Z07:00"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t.UTC().Format(time.RFC3339)
		}
	}
	return v
}

// errForecastHorizonElapsed marks a cached forecast whose remaining steps no longer cover the
// lead time; the reconcile treats it exactly like an unavailable prediction.
var errForecastHorizonElapsed = stderrors.New("cached forecast horizon no longer covers the lead time")

// forecastRefusedError is returned when the ML API rejects the request as invalid input (HTTP 4xx,
// e.g. 422 from its freshness guard). Unlike a transport failure, it must not fall back to a
// cached forecast: the API is saying that no valid forecast can be issued right now.
type forecastRefusedError struct {
	status int
	body   string
}

func (e *forecastRefusedError) Error() string {
	return fmt.Sprintf("ML API refused the request (status %d): %s", e.status, e.body)
}

// refusedBy is the refusal of a request that the forecasting service of engine serves. Each engine's service has its own
// path and answers 404 for no other reason, so a 404 means that the installed one runs the other engine.
func refusedBy(engine string, status int, body string) *forecastRefusedError {
	if status == http.StatusNotFound {
		installed := autoscalerv1alpha1.EngineStatistical
		if engine == installed {
			installed = autoscalerv1alpha1.EngineLegacyLSTM
		}
		body = fmt.Sprintf("the installed forecasting service runs engine %s and this autoscaler needs %s: install the chart with "+
			"forecaster.engine: %s, or set spec.prediction.engine: %s (the answer was %s)", installed, engine, engine, installed, body)
	}
	return &forecastRefusedError{status: status, body: body}
}

// isForecastRefusal reports whether err is (or wraps) a forecastRefusedError.
func isForecastRefusal(err error) bool {
	var fr *forecastRefusedError
	return stderrors.As(err, &fr)
}

// selectLeadTimeWindow returns the forecast values whose target times lie in (now, now+lead],
// excluding steps whose targets have already elapsed (relevant when a cached forecast is reused).
// If no step lies inside the lead-time window but future steps exist, the first future step is
// used (a lead time shorter than one step). ok is false when no future step remains or when the
// forecast's furthest remaining target does not reach now+lead (insufficient coverage).
func selectLeadTimeWindow(predictions []float64, anchor, now time.Time, horizonMinutes, leadTimeMinutes int32) ([]float64, bool) {
	if len(predictions) == 0 {
		return nil, false
	}
	stepMin := float64(horizonMinutes) / float64(len(predictions))
	leadEnd := now.Add(time.Duration(leadTimeMinutes) * time.Minute)
	var window []float64
	var firstFuture *float64
	var lastTarget time.Time
	for i, v := range predictions {
		target := anchor.Add(time.Duration(float64(i+1) * stepMin * float64(time.Minute)))
		if !target.After(now) {
			continue // elapsed
		}
		if firstFuture == nil {
			vv := v
			firstFuture = &vv
		}
		if !target.After(leadEnd) {
			window = append(window, v)
		}
		if target.After(lastTarget) {
			lastTarget = target
		}
	}
	if firstFuture == nil {
		return nil, false
	}
	if lastTarget.Before(leadEnd) {
		return nil, false
	}
	if len(window) == 0 {
		window = []float64{*firstFuture}
	}
	return window, true
}

// clearForecastOverride drops the forecast-dependent overestimate state (override, streak,
// re-evaluation counter) when no usable forecast participates in a reconcile. The scale-down
// holds (lastScaleUp, belowCurrentSince) and the cooldown (lastScaleDown) are untouched, so a
// scale-down decided without a forecast goes through the normal stabilization rules.
func (r *PredictiveAutoscalerReconciler) clearForecastOverride(log logr.Logger, state *scaleState, appName, appNS, autoscaler, reason string) {
	if state == nil || (!state.overrideActive && state.overestimateStreak == 0 && state.reEvalCounter == 0) {
		return
	}
	log.Info("Clearing overestimate override: no usable forecast in this reconcile",
		"reason", reason, "hadOverride", state.overrideActive, "streak", state.overestimateStreak)
	state.overrideActive = false
	state.overestimateStreak = 0
	state.reEvalCounter = 0
	overestimateStreakGauge.WithLabelValues(appName, appNS, autoscaler).Set(0)
}

// predictionReadyEvent reports PredictionReady transitions. Collecting evidence is normal operation, not a fault: only
// a forecast the operator rejected, a refused request, invalid settings or the service's registration limit (which
// lasts while every registration is in use) are warnings.
func (r *PredictiveAutoscalerReconciler) predictionReadyEvent(a *autoscalerv1alpha1.PredictiveAutoscaler, prev *metav1.Condition, c metav1.Condition) {
	if prev != nil && prev.Status == c.Status && prev.Reason == c.Reason {
		return
	}
	switch {
	case c.Status == metav1.ConditionTrue:
		r.event(a, "Normal", "PredictionReady", c.Message)
	case c.Reason == "ForecastRejected" || c.Reason == "RequestRefused" || c.Reason == "SettingsInvalid" ||
		c.Reason == v2AutoscalerLimitReached:
		r.event(a, "Warning", "PredictionNotReady", c.Reason+": "+c.Message)
	default:
		r.event(a, "Normal", "PredictionNotReady", c.Reason+": "+c.Message)
	}
}
