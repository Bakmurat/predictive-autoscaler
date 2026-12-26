# Configuration reference

`PredictiveAutoscaler` (`autoscaling.devkuban.com/v1alpha1`, short name `pa`, namespaced). The group replaced the
placeholder `autoscaler.example.com` before v0.1.0 (a breaking change, decided 2026-10-09); objects of the old group are
moved with the procedure in [upgrading.md](upgrading.md). The CRD is generated from the API types (`make manifests`).

**Defaults depend on whether the parent object is present.** The API server fills in a field's CRD default only inside
an object that exists: with `prediction: {}` an omitted `leadTimeMinutes` becomes 15 and `updateIntervalSeconds` 300 (the
CRD defaults), but with `prediction` omitted entirely nothing is filled in and the operator uses its own constants, shown in
brackets (20 and 60). The same applies to `metrics.requests`. Set these fields explicitly.

## spec
| Field | Type | Required | Effective default | Read by the operator | Notes |
|---|---|---|---|---|---|
| `mode` | `Recommend` \| `Active` | no | **Recommend** (also when absent) | yes | `Recommend` computes and publishes the decision (status, metrics, ledger) and writes nothing; only `Active` scales the target. Existing objects without `mode` stop scaling after an upgrade until they set `Active`. |
| `targetDeployment.name` | string (non-empty) | yes | — | yes | The Deployment to scale. |
| `targetDeployment.namespace` | string | yes | — | yes | Must equal the CR's namespace; any other value is rejected (`Ready=False`, reason `CrossNamespaceTarget`) and nothing is written. |
| `targetDeployment.container` | string | no | — | **no** | Accepted, ignored. |
| `minReplicas` | int ≥ 1 | yes | — | yes | The API server rejects `minReplicas > maxReplicas`. |
| `maxReplicas` | int ≥ 1 | yes | — | yes | |
| `metrics.requests.enabled` | bool | no | **false** (when `requests` is present) | yes (engine `legacyLstm`) | Must be `true` for forecasting with the default engine: with `false` the operator asks the forecaster for a CPU forecast, which it rejects, so every decision falls back to the reactive rule. The statistical engine ignores it. |
| `metrics.requests.capacityPerReplica` | quantity, > 0 and ≤ 1,000,000 | no, but nothing is scaled without it | **none** | yes | Requests per second **one ready replica** serves within its SLO (for example its p99 latency target) under the real request mix. Decimals are allowed (`"12.5"`, or `12500m`). The reactive rule, the forecast rule and the scale-down headroom floor all divide by this one value. There is no default: without a capacity the operator calculates no replica count and holds the current one (see [the decision rule](#decision-rule)). Measure it with a load test ([below](#measuring-capacityperreplica)). |
| `metrics.requests.targetRPS` | int ≥ 1 | no | — | yes | **Deprecated:** the integer form of `capacityPerReplica`, with the same meaning. Still honoured (`CapacityConfigured` reason `DeprecatedTargetRPS`); move to `capacityPerReplica`. The API server rejects an object that sets both. |
| `metrics.requests.source.preset` | `istio` \| `prometheus` | no | `istio` | yes | Where the request rate comes from. `istio` uses `sum(rate(istio_requests_total{reporter="destination",destination_workload="<name>",destination_workload_namespace="<namespace>"}[1m]))`; `prometheus` uses `source.query`. The range of a rate should be at least four times the scrape interval, so `istio` needs a scrape every 15 s or faster. With slower scrapes, and with VictoriaMetrics, use `prometheus` with the same counter: [the request-rate query](#the-request-rate-query). |
| `metrics.requests.source.query` | string ≤ 2 KiB | with `prometheus` only | — | yes | An instant PromQL expression returning **exactly one series, in requests per second**, for the target. It may use only `{{ .Namespace }}` and `{{ .Name }}` (the target Deployment), escaped as PromQL string content. No other template features are allowed: no functions, conditions or variables. An invalid query sets `Ready=False` (reason `InvalidMetricQuery`), and nothing is written. An equality matcher without a value (`service=""`) is invalid too: it selects the series that lack the label, not this workload's (where that is meant, write `=~""`). **In a Helm chart, Helm itself fills in the two placeholders, with nothing:** write the plain names there, or `{{ "{{ .Namespace }}" }}` and `{{ "{{ .Name }}" }}`. The forms for each metrics store, and an example for ingress-nginx: [the request-rate query](#the-request-rate-query). Make the range at least four times the scrape interval (`[1m]` for 15 s, `[5m]` for 60 s): with fewer than two samples in it `rate` returns no series, and the count is held. `{{ .Name }}` is the Deployment's name: if the Service is named differently, write the Service's name into the query. Check which namespace label your scrape keeps (`namespace` or `exported_namespace`), and that the series counts this Deployment's traffic only. |
| `metrics.cpu.*`, `metrics.memory.*` | — | no | enabled, 70 / 60 % | **no** | Accepted, ignored: only the request rate is used. |
| `prediction.enabled` | bool | no | true | yes | `false` = reactive-only. |
| `prediction.horizonMinutes` | int ≥ 5 | no | 60 [60] | yes | How far ahead the forecaster predicts. |
| `prediction.leadTimeMinutes` | int ≥ 1 | no | **15** [20] | yes (engine `legacyLstm`) | The operator sizes for the highest forecast in the next `leadTimeMinutes` (see the decision rule). Set it explicitly; the quickstart uses 15. The statistical engine ignores it: there the operator chooses the lead, and `minLeadSeconds` sets its minimum. |
| `prediction.updateIntervalSeconds` | int ≥ 60 | no | **300** [60] | yes | Reconcile period. Examples set 60. With engine `statistical` it decides how often a bound is issued, so it is part of the settings fingerprint and of the evidence epoch: changing it starts the evidence (calibration, shadow period, trust) again. |
| `prediction.engine` | `statistical` \| `legacyLstm` | no | — (the v1 path) | yes | `statistical` selects forecast contract v2 ([below](#forecast-contract-v2-engine-statistical-preview)); absent or `legacyLstm` keeps the v1 path unchanged. |
| `prediction.sampleIntervalSeconds`, `seasonality`, `historyDays`, `settlementSeconds`, `outcomeGraceSeconds`, `risk.miscoverageBps`, `calibration.*`, `trust.*` | see the CRD | no | the forecasting service's defaults (300 s grid, daily, 14 days, 120 s, 600 s, 1000 bps, ...) | yes (engine `statistical`) | The v2 forecast settings. The forecasting service derives them from the live object and the operator hashes them the same way (the settings fingerprint both sides check). Cross-field limits (for example a horizon that is a multiple of the grid, at most 60 minutes and 60 steps) make the settings invalid: `PredictionReady=False`, reason `SettingsInvalid`, and decisions stay reactive. |
| `prediction.minLeadSeconds` | int 0–3600 | no | 0 | yes (engine `statistical`) | The shortest lead the operator selects, rounded up to the grid; the lead is the larger of this and what startup, decision interval and actuation need. Part of the settings fingerprint and of the evidence epoch. The forecast covers the window from the next grid step to the lead; a longer lead does not mean scaling exactly that long before a rise. Predictive eligibility needs a validated configuration (60 s grid, `updateIntervalSeconds: 60`, 600 s lead, 1000 bps, `families: [seasonalNaive]`, default calibration and trust settings); anything else stays reactive with `ConfigurationNotValidated`. |
| `prediction.predictiveExtra.maxReplicas`, `maxPercent` | int 0–1000 | no | 2, 50 | yes (engine `statistical`) | The most replicas a verified forecast may add above the reactive need: `min(maxReplicas, ceil(maxPercent × max(reactive, minReplicas) / 100))`. `0` in either disables predictive excess. |
| `behavior.startup.fallbackDelaySeconds` | int 1–3600 | no | **none** | yes (engine `statistical`) | Scale-out-to-Ready budget used until enough starts are measured (20 completed starts of the current pod template in 7 days). Without it, and without measurements, no predictive lead is chosen and decisions stay reactive (`LeadInsufficient`). |
| `behavior.startup.minimumDelaySeconds` | int 0–3600 | no | 0 | yes | A floor for the budget, kept even when measurements are lower. |
| `behavior.startup.actuationAllowanceSeconds` | int 0–300 | no | 15 | yes | Time for the forecast request and the `/scale` write. |
| `behavior.centralForecast.shortageCost` | int 1–100000 | yes, when `centralForecast` is set | none | evidence only, unless the operator releases it | Preview. Uses the forecast's central value instead of its upper bound, on days it paid for itself ([below](#central-forecast-preview)). Replica-minutes of idle capacity that one replica-minute of shortage is worth. The API server accepts `centralForecast` only with `prediction.engine: statistical`, `sampleIntervalSeconds` 60 or 120 and `updateIntervalSeconds` at most 120. |
| `behavior.scaleDown.headroomPercent` | int 0–99 | no | 10 | yes | Spare request capacity a scale-down must leave in the resulting fleet at the measured rate (see the decision rule). `0` disables it. |
| `behavior.scaleDown.demandMemorySeconds` | int 0–3600 | no | 0 (off) | yes | A scale-down respects the highest rate measured in the last this many seconds instead of the current one. Keeps capacity through short dips of bursty traffic for more replica-time. |
| `resources.*` | — | no | 100 m / 128 MB / 10,000 rpm | **no** | Accepted, ignored. |

## status
| Field | Meaning |
|---|---|
| `mode` | The mode applied in the last reconcile. |
| `observedGeneration` | The spec generation the status describes. |
| `currentReplicas` / `readyReplicas` | The Deployment's replicas and ready replicas (a zero is reported). |
| `forecastReplicas` | Replicas from the forecast alone; absent when no forecast was used. |
| `calculatedReplicas` | The decision rule's result, or the held count when the request rate is unavailable (the nearest bound when that count is outside `[minReplicas, maxReplicas]`). **Absent while no per-replica capacity is configured** (`CapacityConfigured=False`): the recommendation is incomplete, and no number stands in for it. Absent too while the target is [paused](#pausing-a-target). |
| `stabilizedReplicas` | Active only: what is applied after scale-down stabilization and cooldown. Absent in Recommend mode, which keeps no hypothetical scale history. |
| `appliedReplicas`, `lastScaleTime` | Active only: the last successful write. Cleared when the target Deployment is replaced (`targetUID` changes). |
| `targetUID` | UID of the target Deployment the status describes. |
| `conflicts` | The other replica writers the last coexistence check found on the target, each as `{group, kind, namespace, name, reason}`. `reason` is set only where the kind alone does not explain it: `PausedReplicas` (a paused KEDA ScaledObject holding a fixed count) or `LegacyAPIGroup` (an autoscaler of the legacy group). Empty when there are none. After a failed check (`ConflictDetected=Unknown`) it lists those found before the failure. Conditions, events and the decision ledger show the same writers as text (`Kind/name`). |
| `metricSource` | The compiled request-rate query: `query`, `sha256` (of the exact query text), `observedGeneration`, `targetUID`, `contract` (`requests-per-second/v1`). It is published before the forecasting service is asked. The service uses a forecast only when it was computed for this query, generation and target; any other forecast is refused, and the reactive rule applies. It is absent while the configuration is invalid. |
| `prediction` | Engine `statistical` only: `engine`, `settingsSHA256`, the published `lead` (`seconds`, `startupDelaySeconds`, `actuationAllowanceSeconds`, `method` `configured`/`measured`, `sampleCount`, `observedGeneration`; the forecasting service reads it), `leadBasis` and `frozenLeadSeconds`, `startup` (`delaySeconds`, `method`, `sampleCount`, `measuredP90Seconds`, `pendingSeconds` with `pendingEvidence` `neverReady`/`uncertain`, `observable`), and the last forecast: `phase`, `reason`, `model`, `issuanceID`, `decisionOrigin`, `validUntil`, `baseWindowMaxRPS`, `upperWindowMaxRPS`, `calibrationWindows`, `prospectiveWindows`, `gateCoverageBps`, the operator's `eligible` verdict, and `predictiveReplicas` / `cappedReplicas` / `capBinding`. |
| `predictedReplicas` | Deprecated: the calculated count (historical meaning). Use `calculatedReplicas` and `forecastReplicas`. |
| `lastPrediction` | Issue time of the last forecast used. |
| `conditions` | `Ready` (the reconcile completed: `ReconcileCompleted`; when False the reason names the failure: `CrossNamespaceTarget`, `DeploymentNotFound`, `InvalidMetricQuery` or `ScalingError`, and `ScalingActive` gets the same reason), `CapacityConfigured` (`CapacityPerReplica`, or `DeprecatedTargetRPS` while the capacity comes from `targetRPS`; False with `CapacityMissing` when neither is set, or `CapacityInvalid` for a value the API server would reject; the message names the resolved requests per second), `TelemetryAvailable` (`Measured` / `MetricsUnavailable`), `ForecastAvailable` (`Used`, `Disabled`, `Unavailable`, `HorizonElapsed`, `SanityRejected`, `CapacityMissing` (no forecast is requested without a capacity), on the v2 path `NotTrusted`, `Rejected`, `LeadInsufficient` and `SettingsInvalid`, with `behavior.centralForecast` that forecast's own reason instead of `NotTrusted` (`EvidenceCollecting`, `NoNetBenefit`, `NotReleased`, `NotEvaluated`, `CadenceTooSlow`, `ForecastMissing` or `RateUnavailable`, [below](#central-forecast-preview)), and for the operator-to-forecaster authentication `Unauthorized` (401), `Forbidden` (403), `AuthUnavailable` (TokenReview could not judge) and `AuthMisconfigured` (the operator's token or CA file is missing, empty or invalid, or a token is set with a non-https URL)); a cached forecast used during a forecaster outage counts as `Used`, and when the condition is False its message holds the error text, `PredictionReady` (engine `statistical` only; True `Ready` when the operator verified a forecast as usable now, which is readiness to activate, not authorization: Recommend still writes nothing; False with the forecasting service's reason, `HistoryInsufficient`, `CalibrationInsufficient`, `ShadowInsufficient`, `CoverageLow`, `DataUnavailable`, `IdentityMismatch`, `StateUnavailable`, `ConfigurationNotValidated`, `LeadInsufficient` or `ReplayGateMissing`, or the operator's own: `SettingsInvalid`, `CapacityMissing`, `RequestRefused`, `AutoscalerLimitReached` (the service already serves as many autoscalers as it is configured for, see helm.md), `ForecastRejected`, `NotEligible`, `EvidenceInsufficient`, `EvidenceStale`, `IssuedInFuture`, `DeadlinePassed`; with `behavior.centralForecast` that forecast's reasons, and True is `NetBenefit`), `ScaleOutBlocked` (True `Unschedulable`, `QuotaExceeded` or `FailedCreate` while a scale-out cannot complete; False `None`; `Unknown`/`PodsUnreadable` when the target's ReplicaSets or pods could not be read, `Unknown`/`OwnershipUnresolved` when its current ReplicaSet could not be identified with certainty), `ScalingActive` (`Active`, `RecommendMode`, `TargetPaused` (the target has 0 desired replicas: nothing is written in any mode), `CapacityMissing`, `TelemetryHold`, `BoundsEnforced` (no need could be computed and the count was outside `[minReplicas, maxReplicas]`; the message says whether it was written), `TargetNotAllowed` (the operator's write allowlist does not name the target at its current UID, see helm.md), `Conflict`, `CheckFailed`, `GuardAborted`, or the failure reason), `ConflictDetected` (`NoConflict`; `ReplicaWriter` when an HPA, an unpaused KEDA ScaledObject or another Active PredictiveAutoscaler targets the Deployment; `Unknown`/`CheckFailed` when the check failed), `VPAInterference` (`None`; `VPAUpdatesPods` for a VPA in any mode except `Off`; `Unknown`/`CheckFailed` when the check did not complete), `ScaleDownHeadroom` (`Holding` while a scale-down is held for headroom; `NotHolding` when headroom is not currently blocking a scale-down, which says nothing about how much spare capacity exists; `RecommendMode`; informational: it never affects `Ready` or `ScalingActive`), `ScaleDownReadiness` (True `TargetNotReady` while a scale-down is held because the target cannot serve: a quarter of its pods or more were Ready and are not now, or some pods are not Ready and the Ready ones are no more than the measured rate needs; `NotHolding`; `RecommendMode`; informational too), `ScalingLimited` (True `TooManyReplicas` when the decision needs more than `maxReplicas`, with both numbers in the message; False `DesiredWithinRange`, or `NotMeasured` without a measured rate or a capacity; in both modes). See coexistence.md. |

Events are emitted when a condition changes (and on `ScaledUp` / `ScaledDown`), never on every reconcile. The
transition events are `TelemetryUnavailable` / `TelemetryRestored`, `ForecastUnavailable` / `ForecastRestored`,
`ScalingInactive` / `ScalingActive`, `CapacityNotConfigured` / `CapacityConfigured`, `ScaleOutBlocked` (Warning) /
`ScaleOutUnblocked`, `ScaleDownHeld` (Warning: the target is not ready) / `ScaleDownHoldEnded`, `ScalingLimited`
(Warning, when it turns True only, and at most once an hour: demand around `maxReplicas` turns it on and off all the
time), `PredictionReady` / `PredictionNotReady` (Normal, except Warning for `ForecastRejected`,
`RequestRefused` and `SettingsInvalid`) and `ReconcileFailed` /
`ReconcileRecovered` (Warning when the condition turns
False, Normal when it turns True; a first healthy observation emits nothing); a change to a configured or normal state
(`RecommendMode`, `Disabled`, `TargetPaused`, and the central forecast's `EvidenceCollecting`, `NoNetBenefit`,
`NotReleased`, `NotEvaluated` and `CadenceTooSlow`) is a Normal event of that name. The
coexistence events are `ConflictDetected`, `ConflictResolved`, `ConflictCheckFailed`, `VPAInterference` and
`VPAInterferenceCleared`; `kubectl
describe pa <name>` shows them. `kubectl get pa` shows Target, Min, Max, Mode, Current, Calculated, Applied, Ready, Age; Mode is `status.mode`, Applied
is `status.appliedReplicas` (the last successful write, kept after a switch to Recommend), and Ready is the Deployment's
ready replicas (`status.readyReplicas`), not the `Ready` condition.

## Decision rule
```
reactive  = ceil(current request rate / capacity per replica)            # 0 when the rate is 0
forecast  = ceil(peak forecast in the lead window / capacity per replica) # when a usable forecast exists
            if confidence < 0.7: forecast = ceil(minReplicas + confidence × (forecast − minReplicas))
desired   = clamp(max(forecast, reactive), minReplicas, maxReplicas)
```
Safeguards on the forecast: it is discarded when its **first step** exceeds 10× the current rate (checked only when the
current rate is positive); an overestimate cap limits its influence after consecutive forecasts well above the reactive
need.
Scale-up is applied at once. Scale-down never goes below the **headroom floor**: the smallest count that leaves
`behavior.scaleDown.headroomPercent` (default 10 %) of spare capacity at the measured rate,
`ceil(rate / (capacity per replica × (1 − headroom/100)))`, capped at `maxReplicas`. For example, at 798 rpm and 2 requests/s per pod
(120 rpm) seven pods would run at 95 % of capacity, so eight are kept; seven are allowed from 756 rpm down. While the
floor holds the count (ledger action `hold_headroom`, condition `ScaleDownHeadroom=True`), the scale-down window starts
again. With `behavior.scaleDown.demandMemorySeconds` above 0 the floor is taken at the highest rate measured in that time
(also with headroom 0; the ledger shows it as `scale_down_demand_peak_rpm`). The memory is in the operator's process:
after a start, a leader change or a changed metric query nothing is scaled down below `maxReplicas` until it spans the
whole time again. The same applies after a gap in the measurements of more than two and a half decision intervals (150
seconds when decisions are one minute apart, 750 when they are five), because the rate inside it is not known; a peak
inside a shorter gap is not remembered.
The floor uses the measured rate only, never the forecast. It is applied after the forecast adjustments (the
sanity check and the overestimate cap) and before the scale-down holds, so neither the overestimate override nor the
restart floor bypasses it; a forecast-derived count above the floor still bounds the scale-down. Scale-down then needs
desired below current **continuously for 5 minutes** and no scale-up in the last 5 minutes (stabilization), at least 2
minutes since the previous scale-down (cooldown), and then removes at most `max(ceil(10 % × current), 2)` pods per step,
never below the highest count that a decision of the last 5 minutes asked for within the present `maxReplicas`. So when a
forecast ends or is missing, the pods it wanted stay for another 5 minutes. After that they go step by step, like all
others, so a wrong forecast can cost more than these 5 minutes. The ledger's action names the check that held:
`hold_stabilizing`, `hold_cooldown`, or `hold_recent_decision` for what was asked for. When the overestimate cap is active,
the first and the last of them are skipped but the cooldown still applies; the first scale-down after the target could not
serve (below) waits for all three. So does the next one after a reconcile that ended before its decision (an invalid query,
no such Deployment): it knows neither the need nor the pods, and the 5 minutes start again. This state is kept in memory. A
fresh Active state (an operator restart, a leadership change, a switch to Active, a re-created target or autoscaler) is
treated as if a scale write had just happened. This is internal hold bookkeeping only: nothing is written and
`status.lastScaleTime` does not change. Scale-down then waits **at least 10 minutes** (5 minutes after the assumed write,
then the 5-minute continuously-lower window; longer with a slow reconcile period), and under the overestimate cap at least
the 2-minute cooldown. This does not depend on the persisted status. Scale-up is not delayed. A restart also clears the
forecast cache and the overestimate and ramp tracking; a switch to Active resets the tracking but keeps the cache, and a
re-created target invalidates both. Forecast decisions may therefore differ after a restart.

**While the target cannot serve, nothing is scaled down.** A rate counted at the pods collapses when they lose readiness
(a failed dependency, a crash loop), and would otherwise look like low demand. A scale-down is held in two cases:

- **An outage:** a quarter of the current count or more were Ready and are not now. The rate does not matter then: the
  pods that are left often serve less than usual, and that would look like spare capacity.
- Some pods are not Ready, for whatever reason, and the Ready ones are no more than `reactive`. This includes no Ready pod
  and a rate of 0.

The hold is ledger action `hold_not_ready` (with `ready_replicas`) and condition `ScaleDownReadiness=True`, whose message
gives the numbers. It has no time limit. It ends when enough pods are Ready again, or when the failed ones are deleted: a
replacement has never been Ready, so it counts as a pending pod. The hold starts the scale-down window again, so the
ordinary 5 minutes pass after the recovery. A lowered `maxReplicas` is still applied.

In every other case the scale-down proceeds: pods that are pending or stuck in a rollout hide no demand, and one
crash-looping pod in a large fleet blocks nothing. Readiness is the only sign used. When the pods stay Ready, or only a
few lose readiness, and a slow dependency or a failure in front of them cuts the rate, it still looks like low demand.
Lost pods count whatever ReplicaSet they belong to, so a rollout in the middle of an outage does not end the hold. When the
operator cannot read the pods for a moment, what it saw last counts for five minutes. Where it may not read them at all,
only the second case holds.

**A write that fails is decided again after 15 seconds**, and every 15 seconds while it keeps failing (`scale_error`,
`Ready=False` with reason `ScalingError`). It does not wait for the next reconcile period or grid origin, and it is a new
decision on fresh measurements, never a repeat of the old one. After a timeout, a broken connection or an error of the
server (5xx) nobody knows whether the write was applied. The waits of an applied one hold then too: the next scale-down
waits for the cooldown, and pods that may have been added stay for the stabilization window.

**When the current request rate cannot be measured, the replica count is held.** Only a complete, successful answer with
exactly one finite, non-negative sample counts as a measurement; a failed or partial query, an empty result (no series),
several series or a non-finite value is "unavailable" — never zero traffic. The operator and the forecasting service ask
the store to fail rather than answer partially (`deny_partial_response=1` for VictoriaMetrics, `partial_response=false` for
Thanos Query; Prometheus ignores both). Without a measurement the operator holds the
current replica count, whether or not a forecast exists: it neither scales down on
missing data nor scales on a forecast alone. The decision ledger records `telemetry_status: unavailable` with the reason and
the safeguard `telemetry_unavailable_hold`, and the measurement gauges (current RPM, actual need, prediction error) are
removed instead of showing stale or invented values.

**The bounds are enforced also when nothing can be measured.** A hold keeps a count that lies inside
`[minReplicas, maxReplicas]`. A positive count outside them is not held: below `minReplicas` it is raised to `minReplicas`
at once, above `maxReplicas` it is lowered to `maxReplicas` through the usual scale-down holds (stabilization, cooldown,
at most `max(ceil(10 %), 2)` pods per step), without any measurement. This applies to both holds (no measured rate, no
capacity) and is recorded as what it is, never as a hold: the ledger shows `desired_source: min_replicas` or
`max_replicas` with the safeguard `bounds_enforced` (not `keep_current` and not a `*_hold` safeguard), and its `action`
says what became of the write: `scale_up` or `scale_down` (written), `hold_stabilizing` or `hold_cooldown` (a scale-down
that is not due yet), `scale_error` (the write failed), `guard_abort`, `conflict_hold` or `target_not_allowed` (refused), `recommend`
(Recommend mode: nothing is written). In Active mode `ScalingActive` is False with reason `BoundsEnforced` (unless a
conflict, a guard abort or a failed write is the reason), and its message names the cause and says "was set from N to M"
or "nothing was written this time". A count of 0 is different: see [Pausing a target](#pausing-a-target).

**Without a per-replica capacity, the replica count is held too.** The capacity is `capacityPerReplica`, or the
deprecated `targetRPS`; one value serves the reactive rule, the forecast rule and the headroom floor. When neither is set
the operator does not guess one (earlier versions silently assumed 20,000 requests per minute per pod for the reactive
part and 30,000 for the forecast part). It holds the current count (a count outside `[minReplicas, maxReplicas]` is
brought inside them, as above),
requests no forecast, leaves `calculatedReplicas` absent, sets `CapacityConfigured=False` (reason `CapacityMissing`) with
a Warning event `CapacityNotConfigured`, and in Active mode `ScalingActive=False` (reason `CapacityMissing`). The measured
rate is still published (`predictive_autoscaler_current_rpm`); the replica gauges (desired, predicted, actual need,
prediction error) are removed. The ledger records `capacity_source: missing` and the safeguard `capacity_missing_hold`;
with a capacity it records `capacity_source` (`capacityPerReplica` or `targetRPS`) and `capacity_rpm_per_replica`.
Recommend mode still writes nothing. Creating or updating an object without a capacity is still accepted, so existing
objects keep working while they are migrated; a later release will require a capacity for Active mode.

### Pausing a target
A target Deployment whose desired replica count (`spec.replicas`) is **0 is paused**: the operator writes nothing to it,
in Active and in Recommend mode, with or without telemetry, a capacity or a forecast, and it does not raise it to
`minReplicas`. Scale a Deployment to 0 for maintenance (`kubectl scale --replicas=0`, a GitOps change, a job) and it
stays at 0 until you set a positive count again; the HorizontalPodAutoscaler treats a target at 0 the same way. While
paused:

- `ScalingActive` is False with reason `TargetPaused` (a Normal event `TargetPaused`, not a warning), `Ready` stays True
  with `calculated=paused`, `calculatedReplicas` is absent, and `currentReplicas: 0` is published (a known zero is
  written out, not left out of the status);
- the ledger records `action: paused`, `desired_source: paused`, `desired_replicas: 0`, `applied_replicas: 0` and the
  safeguard `target_paused`; the measured rate, the reactive need and the forecast are still recorded as they were;
- the metric source, the conflict checks and the forecast requests continue, so nothing has to be rebuilt afterwards.

**To resume**, set a positive replica count. The next reconcile decides normally from that count: a scale-up is applied
at once, and a scale-down waits as after any fresh start (a resume is treated like a switch to Active: at least 10
minutes before the first scale-down). This is not scale-to-zero: the operator itself never writes 0 (`minReplicas` is at
least 1), and it does not start a paused target when traffic returns.

### Waiting for the forecasting service and the metrics backend
The forecast and the current request rate are requested inside the reconcile, before the decision, and one worker
reconciles every autoscaler in turn, so whatever one request waits is added to the decisions queued behind it. The
operator therefore accounts these waits **cumulatively, per service**: every request draws its deadline from an
allowance, and the time it really waited is charged back, whatever came of it: an answer, an error status, a refusal
or a timeout. A slow success costs what a timeout costs.

| | value | meaning |
|---|---|---|
| request deadline | 5 s | the longest one request to the forecasting service, or one metrics query, waits (connect, headers and body) |
| fleet allowance | 5 s, refilled completely in 30 s | what all requests of all autoscalers to that service may wait together |
| autoscaler allowance | 5 s, refilled completely in 60 s | what one autoscaler's requests to that service may wait |
| reserve | 1 s of the fleet allowance | what an autoscaler leaves to the others after a request that ran out of its deadline, until one of its requests ends in time (not for the recorded demand) |
| minimum | 0.25 s | with less than this left in either allowance, the request is not sent |

A request's deadline is the smaller of the two allowances. All requests to one service together therefore wait, in any
window of `W` seconds, at most `5 s + W/6`: 10 s in a 30-second round that starts with a full allowance, and 5 s per 30
seconds for as long as the service stays slow or silent (plus at most one request's overrun past its deadline, which is
charged and repaid before the next request is sent). This holds for any number of autoscalers and any mix of slow
answers, slow error statuses and requests that never answer; the forecasting service and the metrics backend each have
their own allowance, and requests for the [recorded demand](#evidence-from-the-recorded-demand) have a third, so together
they are bounded by three times that. The autoscaler's own allowance and the reserve keep an autoscaler whose requests hang
from taking the fleet allowance in every round: it can take all of it once, and then leaves a part to the others. A
request that hung and now needs at most 4 s comes back by itself. One that needs longer may not: make a slow query
cheaper, for example with a recording rule. Otherwise recovery needs nothing special: quick answers cost little, the
allowances refill with time, and the next request has a full deadline again.

When a request is **not sent** or **runs out of its deadline** (it is then cancelled), the decision is made without
it, as after any failed request. The deadline decides, not the result: a complete answer that arrives after the
deadline is a timeout too (legacy attempt record `outcome: timeout`, statistical ledger `v2.request: timeout`), and
it is neither cached nor used.

- **Forecast:** on the legacy engine a cached forecast less than ten minutes old may stand in, otherwise the decision
  is reactive; on the statistical engine the decision of that origin is reactive. Nothing is fetched in the background.
  `ForecastAvailable` is then False (`Unavailable`) unless a cached forecast was used; on the statistical engine
  `PredictionReady` is False (`DataUnavailable`, "did not answer within …" or "was not asked …").
- **Request rate:** it is unavailable, never zero, and the count is held (`TelemetryAvailable=False`,
  `MetricsUnavailable`, with the same two messages), exactly as for any other unusable metrics answer. After "did not
  answer within …" the message also names two mistakes that look like a slow store: a wrong port in `prometheus.url`, and
  a NetworkPolicy that does not allow the store (chart value `networkPolicy.prometheus`: the store's pods and their own
  port, which can differ from the Service's).

**What these figures are, and are not.** They are a declared policy, fixed in this version. They are sized for about
20 autoscalers on one operator (20 answers of 0.25 s are one round's refill); that is a sizing assumption, not a
supported limit and not a cadence guarantee. With more autoscalers, or with answers slower than that, some requests of
a round are not sent: the bound is kept at the price of forecasts (reactive decisions) or measurements (holds) for
those autoscalers in that round. The bound covers these two services only. A reconcile also waits for the Kubernetes
API, bounded per reconcile and not across the fleet: reading the target's ReplicaSets and pods (3 s each), the
coexistence check (10 s), the identity guard before a write (5 s), the scale write (10 s) and the status update after a
failed one (10 s), besides the other status updates. A slow API server therefore still delays a round by up to those
figures per autoscaler.

**Compatibility.** The 5-second request deadline replaces a 120-second client timeout for the forecasting service
(both engines) and a 10-second one for the metrics query. A forecast, also a valid one, that takes longer than its
deadline is not received: the legacy engine then falls back to its cached forecast or to the reactive rule as above.
This version states nothing about how long the forecasting service takes; if yours regularly needs more than 4 s, its
forecasts may not be used.

**Issued, received, used.** These are three different things and the records keep them apart. The forecasting service
*issues* (and journals) an answer when it has computed one, also when the operator has already given up; a request the
operator cancelled may therefore have left an issuance on the service, which is never evidence that the operator
received or used it. The operator *received* an answer when it read a complete, verified one before the deadline:
legacy attempt `outcome: decoded_response`; statistical ledger `v2.request: answered` (with `v2.issuance_id`). The
operator *used* it when `forecast_status` is `used` (`v2.accepted: true`). A request that ran out of its deadline is
`outcome: timeout` / `v2.request: timeout`; one that was not sent is `not_sent` (the legacy attempt record then has
`error_class: wait_allowance`); `v2.request` is `cached` when the verified answer of the same origin was reused
without a request, and `failed` for any other error.

### The request-rate query
[Step by step](predictive-scaling.md#the-query) shows how to choose the two times in it and how to check it. This is the
reference. `x` stands for the counter with its labels, and the times are for a scrape every 15 seconds.

| Metrics store | Query |
|---|---|
| Prometheus, Thanos, Mimir and others with Prometheus' engine | `sum(rate(x[2m])) and count(last_over_time(x[30s]))` |
| VictoriaMetrics | `sum(rate(x[2m]) * clamp_max(lifetime(x[2m]) / 105, 1)) and count(last_over_time(x[30s]))` |

**The first part.** The two engines compute `rate` differently for a pod that starts or ends inside the range.
Prometheus counts it for the part of the range that it covers. VictoriaMetrics divides by the time between the pod's own
samples and so counts it in full: after a replacement the old and the new pod both count until the range has passed. A
rollout then reads as up to twice the traffic and a scale-up as somewhat more. The operator adds pods for it, and the
next day's forecast sees the same peak again. The second form counts each pod for the part of the range that its samples
cover. `lifetime`, a function that only VictoriaMetrics has, is the time from the first to the last of them, in seconds.
For a pod that was there all the time that is at least the range less one scrape interval, 120 - 15 = 105, and it counts
in full. So while no pod starts or ends, the number is the one of `sum(rate(x[2m]))`. While pods come and go it is less
than a tenth off; with a range of only four scrape intervals, up to a quarter.

**The guard**, `and count(last_over_time(x[30s]))`, makes the query answer nothing when the newest sample of the counter
is older than two scrape intervals: the store is down or behind, nobody scrapes, or the counter has disappeared. Then
the count is held, and `PredictiveAutoscalerTelemetryUnavailable` fires after ten minutes. Without the guard, a store
that is behind shows too little traffic for as long as that lasts, and pods are removed. What the guard cannot notice is
a shorter delay, and scrapes that fail for many pods over a long time: the rate then reads too low.

For ingress-nginx, whose metrics endpoint serves the counter for all its Services:

```yaml
source:
  preset: prometheus
  query: >-
    sum(rate(nginx_ingress_controller_requests{namespace="{{ .Namespace }}",service="{{ .Name }}"}[2m]))
    and count(last_over_time(nginx_ingress_controller_requests{namespace="{{ .Namespace }}",service="{{ .Name }}"}[30s]))
```

#### Istio with VictoriaMetrics
The `istio` preset is the same plain `sum(rate(...[1m]))` for every store. With VictoriaMetrics it therefore reads too
high during every rollout and for a minute after it, and it has no guard. Use the same counter in the second form:

```yaml
source:
  preset: prometheus
  query: >-
    sum(rate(istio_requests_total{reporter="destination",destination_workload="{{ .Name }}",destination_workload_namespace="{{ .Namespace }}"}[2m])
    * clamp_max(lifetime(istio_requests_total{reporter="destination",destination_workload="{{ .Name }}",destination_workload_namespace="{{ .Namespace }}"}[2m]) / 105, 1))
    and count(last_over_time(istio_requests_total{reporter="destination",destination_workload="{{ .Name }}",destination_workload_namespace="{{ .Namespace }}"}[30s]))
```

#### A store that is always behind
A store that gets its samples by remote write can be some seconds behind all the time. `time() - max(timestamp(x))` is
the age of the newest sample; the smallest of a few answers is the delay. Prometheus' engine then computes the rate from
an incomplete range, and it reads too low by about the delay divided by the range. Up to half a scrape interval hardly
matters. From two scrape intervals on, the guard holds the count for good. For a longer delay, 30 seconds here, there
are two ways:

| | Query | What it costs |
|---|---|---|
| Ask for the time before the delay | `sum(rate(x[2m] offset 30s)) and count(last_over_time(x[30s] offset 30s))` | A change is seen 30 seconds later. The operator cannot [replay](#evidence-from-the-recorded-demand) recorded days with `offset`, so a forecast needs three live days of evidence first. |
| Take a long range | `sum(rate(x[5m])) and count(last_over_time(x[1m]))`: the range at least ten times the delay, the guard's time the delay plus two scrape intervals | A rise is seen in full only after the whole range, and the rate stays up to a tenth too low. |

VictoriaMetrics answers for 30 seconds ago by itself (`-search.latencyOffset`). There only the delay beyond 30 seconds
counts.

#### A real zero
An application that creates its counter with the first request has no counter after a restart at a quiet time. The query
then answers nothing until somebody calls: the count is held, the alert fires, and the time does not count as measured.
If this lasts for hours, let the query answer 0 for pods that are scraped and have had no counter for an hour:

```promql
sum(rate(http_requests_total{namespace="shop",service="web"}[2m]))
  and count(last_over_time(http_requests_total{namespace="shop",service="web"}[30s]))
  or (0 * sum(up{namespace="shop",service="web"} == 1) unless count(last_over_time(http_requests_total{namespace="shop",service="web"}[1h])))
```

`up` is 1 for every pod whose last scrape worked, under the labels of that scrape. **The price:** a counter that
disappears for another reason, because a release renamed it or a rule drops it, also counts as "no traffic" after this
hour, and the operator removes pods down to `minReplicas` under full load. During the hour the count is held and the
alert has fired, so act on it. Use this form only for a counter that your pods export themselves, never for one from an
ingress controller or a mesh: there `up` says nothing about it. With VictoriaMetrics, write the second form before the
`or`.

### Measuring capacityPerReplica
`capacityPerReplica` is the rate one replica sustains **while meeting its SLO**, not the most it completes while requests
time out. Measure it on one replica with the production resources (CPU and memory requests and limits, concurrency
settings) and a representative request mix:

1. Run the Deployment at one replica in a test environment, with nothing else scaling it.
2. Drive it with an open-loop load generator (one that keeps sending at the set rate when responses slow down, such as
   k6's `constant-arrival-rate` executor) at increasing steps, for example 5, 10, 20, 40 requests/s, several minutes each.
3. At each step record the latency percentile your SLO uses (say p99) and the error rate.
4. Take the highest step that still meets the SLO with no errors, and set `capacityPerReplica` a margin below it (for
   example 80 % of it). If one replica met p99 at 50 requests/s but not at 60, `capacityPerReplica: "40"` is a reasonable
   start.
5. Measure in the same unit as the query: the metric source counts requests per second **arriving at the target** (offered
   load), so a capacity measured from completed requests only understates what the replica was asked to handle.

Measure again when the per-replica capacity can change: new CPU or memory requests (a VPA in any mode except `Off` does
this continuously), a different concurrency limit, new hardware or a changed request mix. Do not run a load test against
a production service without its owner's approval. Recommend mode shows what a capacity would recommend without writing
anything, so a new value can be checked against observed traffic before `Active`.

`predictive_autoscaler_prediction_error_percent` is `|forecast-side replicas − actual need| / actual need × 100` for the
same decision, where the actual need is the reactive count for the current measured rate (at least `minReplicas`) and
the forecast-side count is the forecast's replicas after confidence dampening and the overestimate cap. It compares two
replica counts, not the accuracy of a forecast against the traffic that followed. It is 100 whenever the rate is
measured and the forecast-side count is 0 (for example when no forecast is used or forecasting is disabled); after a
sanity rejection the reactive count stands in for the forecast, so it can be 0; without a measurement the series is
removed. A workload whose request counter exists but sees no traffic is
measured as a real zero and scales normally.

## Forecast contract v2 (engine statistical, preview)

The walkthrough with a complete example is [predictive-scaling.md](predictive-scaling.md); this section is the reference.

With `spec.prediction.engine: statistical` the operator uses the statistical forecasting service's contract v2
(`POST /v2/predict`, `window-max-rps/v1`) instead of the v1 forecast. The service forecasts the **peak request rate
over a fixed future window** `W = {t+Δ, ..., t+L}` (Δ the grid, `t` the current grid origin, `L` the lead) and, once it
has the evidence, a calibrated **upper bound** `U` of that peak, in requests per second. The operator:

1. **Chooses the lead.** Startup budget `D`: the 90th percentile of measured starts plus 25 % once 20 completed starts
   exist in the last 7 days, otherwise `behavior.startup.fallbackDelaySeconds`; at least `minimumDelaySeconds`; and a
   start still pending for longer than the budget becomes the budget. A measured start is **pod creation to Ready** of a
   pod of the target's current ReplicaSet (controlled by the Deployment, at its revision, with its pod template) that
   never restarted **and that the operator watched start**: it saw the pod while it had not been Ready yet, and then
   Ready. A pod that is already Ready when the operator first sees it (after an operator restart or a leadership
   change, or a pod that started between two reconciles) gives no sample, and neither does a pod that lost readiness
   and recovered: a pod's `Ready` condition keeps only its latest transition, which says nothing reliable about the
   first. So samples accumulate more slowly than pods start, slow starts are more likely to be watched than fast
   ones, and until 20 watched starts exist the configured fallback applies. The samples are **observed starts only**
   (pods the operator watched from never Ready to Ready), not an unbiased sample of the startup distribution: they
   skew towards slow starts, so the measured budget tends to be longer than the typical start, never a fair estimate
   of it. Only Ready pods count as serving, and
   pods of other owners or older ReplicaSets that share the selector are ignored. It does not include the time from the scale request to the pod's creation, which the actuation
   allowance `A` covers (`status.prediction.startup.measures: podCreationToReady`); the configured fallback should cover
   the whole scale request to Ready. When the current ReplicaSet cannot be identified with certainty, nothing is
   measured and the fallback applies. A new current ReplicaSet (a rollout) discards the samples.

   **A pending start is a pod that has never been Ready** (`status.prediction.startup.pendingSeconds`, its age since
   creation). A pod that was Ready and is not Ready now (a failed readiness probe, a restarted container) is a
   readiness loss, not a start; a terminal pod (`Failed` or `Succeeded`, for example an evicted pod that stays listed
   until pod garbage collection) and a terminating pod are not starts either. None of them changes the budget or the
   lead. The operator decides this per pod from what it saw itself and, after an operator restart, from the pod's
   status. That status is **not a readiness history**: it holds one transition time per condition. The operator makes
   a conservative inference from how the kubelet writes it (it stamps `status.startTime` and the first `Ready=False` at
   its first report, and moves the `Ready` condition's `lastTransitionTime` only when the status changes):
   `Ready=False` with a transition time at `status.startTime` is taken as never Ready, and a later transition as a pod
   that was Ready before. A restart count is no evidence either way. When the status allows no inference (no
   transition time, no start time, or conditions that contradict each other), the pod counts as a pending start and
   `pendingEvidence` is `uncertain` instead of `neverReady`: that can lengthen the lead but never shorten it. The
   inference is used only for pods that are not Ready now; it is never used to date the first readiness of a Ready
   pod.

   `L = max(ceil((D + C + A + Δ) / Δ), ceil(M / Δ)) × Δ`, with `C` the decision interval (the reconcile interval
   rounded up to the grid, plus 5 s for the start offset and queueing jitter) and `M` the configured minimum lead
   `prediction.minLeadSeconds` (default 0). The minimum only lengthens the forecast window; the startup budget `D` in
   `status.prediction.lead.startupDelaySeconds` stays what was measured or configured. A minimum beyond the horizon
   is refused with the settings. A lead longer than the horizon, or no budget at all, means no
   lead (`LeadInsufficient`) and reactive decisions. A pending start is never cut to fit the horizon: while a pod has
   been starting for longer than the horizon allows, no forecast is requested and the reactive rule carries on
   (`PredictionReady=False`, reason `LeadInsufficient`, with the pending time in the message). The lead is published in
   `status.prediction.lead` before any request.

   **With `behavior.centralForecast` the lead follows the budget both ways:** a slow start makes it longer, and it comes
   back when that start is over. Another lead does not start the evidence for a
   [central forecast](#central-forecast-preview) again.

   **Without it the lead never shrinks automatically** (`frozenLeadSeconds`): not when the slow pod is gone, not after a
   rollout, not after an operator restart, and not with time. It grows at once when a slower start needs it, and every
   new lead starts a new evidence epoch on the service (calibration and the shadow period start again). A shorter lead
   needs a new **lead basis** (`status.prediction.leadBasis`), which is a fingerprint of: the forecast settings
   (`settingsSHA256`: `prediction.horizonMinutes`, `engine` and the statistical engine's settings after it),
   `behavior.startup.fallbackDelaySeconds`, `minimumDelaySeconds` and `actuationAllowanceSeconds`, and the decision
   interval (`prediction.updateIntervalSeconds` on the sample grid). Changing one of them starts a new basis, and the
   lead is then chosen from the current budget;
   so after a one-off slow start has raised the lead, a deliberate change of the startup configuration (for example
   `minimumDelaySeconds`) brings it back. There is no other reset: other spec changes keep the frozen lead. Leaving
   the statistical engine removes `status.prediction`, and the frozen lead with it.
2. **Asks for the current origin** and checks the answer itself: every field present and nothing else, the identity
   echo (autoscaler and target UIDs, generation, query hash, settings fingerprint, origin, lead), the evidence epoch,
   the window and its targets, `valid_until`, finite non-negative rates in requests per second. A cached answer is reused
   only for the same request and only while its own window is still actionable (`now + A` before the first target and
   before `valid_until`); it is never moved to a later window. The request is bounded by the wait allowance
   ([Waiting for the forecasting service and the metrics backend](#waiting-for-the-forecasting-service-and-the-metrics-backend));
   without an answer in time, or when it is not sent, the decision of that origin is reactive.
3. **Decides eligibility independently** of the service's flag: trust state `Trusted` and reason `Ready`, an upper bound,
   at least `calibration.minWindows` calibration and `trust.minProspectiveWindows` prospective windows, a recent evidence
   cutoff, an issue time not ahead of its clock, and the remaining window.
4. **Forms the decision** with the shared capacity `c` (`capacityPerReplica`):

   ```
   R = ceil(rate / c)                                           # reactive
   P = min(ceil(U / c), R + min(maxReplicas, ceil(maxPercent × max(R, minReplicas) / 100)))   # eligible forecasts only
   desired = clamp(max(R, P, minReplicas), minReplicas, maxReplicas)
   ```

   The schedule floor is 0 (schedules are not implemented yet). Without an eligible forecast `P` is absent and the decision is reactive; without a
   measured rate the count is held, as on the v1 path. Confidence damping, the overestimate cap and the divergence check
   do not run on v2. The headroom floor, the scale-down stabilization, the restart holds, the coexistence check and the
   `/scale` write guards apply unchanged; Recommend mode writes nothing in any state.
5. **Rechecks the window immediately before the write**, on its clock, after the fresh scale read and the identity
   check: a decision that used a forecast whose window is no longer actionable is not written (`guard_abort`, verdict
   `DeadlinePassed`), and the next reconcile, seconds later, decides again without it. The verdict in step 3 also uses
   the time after the request, not the reconcile's start.

The decision ledger records `forecast_contract: window-max-rps/v1` and a `v2` block per decision: `issuance_id`,
`decision_origin`, `valid_until`, `cached`, the service's `trust_state`, `service_reason` and `service_eligible`, the
operator's `accepted` and `verdict`, `base_window_max_rps`, `upper_window_max_rps`, `capacity_rpm_per_replica`,
`predictive_replicas_uncapped`, `predictive_extra_allowance`, `predictive_replicas` and `predictive_cap_binding`,
`request` (`answered`, `cached`, `timeout`, `not_sent`, `failed` or `none`: what became of this decision's request), the
lead and the startup budget. The capped value is a budget, not the quantile: both are kept. Metrics:
`predictive_autoscaler_predictive_extra_replicas`, `predictive_autoscaler_predictive_capped` and
`predictive_autoscaler_prediction_gate{phase}`; `predictive_autoscaler_predicted_rpm` shows `U` (in requests per
minute) when a v2 forecast was used.

**Scheduling.** v2 decisions are anchored to the grid origins that are multiples of the decision interval `C`: one per
interval, starting one second after its origin, however long the one before took. Only an operator process's first
decision for an autoscaler can start in the middle of an interval. With `C` = 120 on the 60-second grid that may be an
odd minute; all later decisions are in even ones. A reconcile triggered in between (a status update, a watch event)
decides nothing and keeps that start. Only a write that failed, or that a last check stopped, is decided again sooner.
When the operator's clock is set back, the next reconcile decides at once: it does not wait until the old time is
reached again.

Reading the target's ReplicaSets and pods needs `get`/`list` on `replicasets` and `pods` where the operator scales (the
chart grants them with the write bindings). Where it may not read them, `ScaleOutBlocked` is `Unknown`
(`PodsUnreadable`); where the current ReplicaSet is uncertain, `Unknown` (`OwnershipUnresolved`); in both cases no start
is measured and only the configured budget applies.

### Central forecast (preview)

With `spec.behavior.centralForecast` the predictive term is the forecast's **central** value (`base_window_max_rps`)
instead of its upper bound `U`, under the same predictive-extra cap. It needs `prediction.engine: statistical`,
`prediction.sampleIntervalSeconds` 60 or 120 and `prediction.updateIntervalSeconds` at most 120. Set both intervals: they
are 300 when absent, and the API server refuses that. The bound's coverage trust does not apply to the central value. It
has evidence of its own:

- The operator runs two **virtual fleets** on the measured rate through its own decision rule: one never uses a forecast,
  the other always uses the central one. A virtual pod becomes ready the lead's startup delay after its scale-up. The
  virtual fleets write nothing.
- Per UTC day it adds up the **shortage saved** (demand above ready capacity, in replica-seconds) and the **extra
  replica-time**. Time without a measured rate, without a lead, with an invalid query or forecasting switched off, with
  the target paused or in an outage (a quarter of its pods or more lost readiness), over a restart of the operator, or
  more than 150 seconds between two decisions is not compared. Neither is the time from the last decision of a day to
  midnight, because its rate is measured on the next day. So a day is final with its last decision.
- A complete day is **evidence** when it was measured for at least 90 % and had a forecast for at least half of that time.
  The first day of a new workload is none: there is no day before it to forecast from.
- On a day the central forecast may be used only if at least three of the seven days before it are evidence, the week
  satisfies `shortageCost × shortage saved > extra replica-time`, and yesterday alone did not lose more than 1 % of the
  replica-time without the forecast. In the week, what the forecast saved counts only on a day that is evidence, and
  what it lost on every day ([below](#evidence-from-the-recorded-demand)). A week holds one of every weekday, so a quiet
  weekend, for which yesterday's demand is the wrong forecast, does not keep the forecast out on Tuesday. A day that
  lost more than 1 % keeps it out of the next one, whatever the week says. So does a day of which nobody knows whether
  it lost: it was measured for less than 90 %, or an outage hides it.
- `status.centralForecast` shows the days, whether it is in use and why (`EvidenceCollecting`, `NoNetBenefit`,
  `NotReleased`, `ForecastMissing`, `RateUnavailable`, `DeadlinePassed`, `NotEvaluated` (paused, no lead, an incomplete
  configuration, an invalid query, or forecasting is switched off), `CadenceTooSlow` (decisions more than 150 seconds
  apart), `NetBenefit`); the ledger has `v2.central`. While evidence is collected, the message lists how much of each of
  the last three days was measured and which of them lacked forecasts; with `NoNetBenefit` it says when it was yesterday
  alone that lost, and with `EvidenceCollecting` when only yesterday is not known, and what it lacks.
- The days survive an operator restart, a pause of the target, a time without a lead, an invalid query and
  `prediction.enabled: false`. They are forgotten when `behavior.centralForecast` is removed. The days are judged by the
  whole numbers in the status, which are rounded against the forecast, and the virtual pod counts go on from the status
  too. So a restart costs the comparison a minute, and the verdict on the days is the same after it. The evidence is
  that of one object: an autoscaler that is deleted and created again under its name begins without it, unless its old
  status is restored with it. A change of the target, the query, the forecast settings, `behavior.startup`, the decision
  interval or any policy field starts the days again, and so does an operator version that scales down by another rule.
  A lead that grows with a slow start and comes back does not, and neither does a change of `shortageCost`. While there
  is no lead after a change, the status still shows the former days and report, and whoever takes the change back has
  lost nothing.
- **The measured start times do not survive a restart.** A new operator process, and a new pod template, use
  `behavior.startup.fallbackDelaySeconds` until 20 starts were measured, for the lead and for the virtual pods of the
  days that are compared or replayed meanwhile. So keep it close to what your pods take. The longer the virtual pods
  take, the more the forecast seems to save: with a fallback that is far too high, a forecast that does not pay may be
  let in. Without a fallback there is no lead until then, and nothing is compared.
- No time is compared twice when the operator's clock is set back: the evidence waits until the clock is where it was.
  When that is more than an hour away, one of the two clocks is wrong, and the operator waits an hour to see which. A
  clock that still says the same then is right: the later days go, and the present one starts again. An outage is
  written down whatever the clock says. One that was seen on a later day stays, as an outage of the present day.
- **No decision uses it by default**: the operator needs `CENTRAL_FORECAST_USE=enabled` (chart:
  `operator.useCentralForecast: true`). Without it the evidence is only collected, every message says so, and the reason is
  `NotReleased` once the evidence is positive.

This limits what a bad forecast can cost; it does not prove a forecast right, and shortage is a capacity proxy, not
latency. `shortageCost` is a business decision: 120 says that being one replica short for a minute is as bad as keeping
one spare replica for two hours.

#### Evidence from the recorded demand

These days need not pass first. When the metrics store already holds the workload's demand, the operator replays it.
The forecasting service returns the recorded rates and, for every past grid step, the central forecast it would have
issued then (`POST /v2/history`). The operator runs both through the same two virtual fleets and the same rule, with
decisions in the same minutes as live. A replayed day counts like a measured one. No past forecast reads a later sample,
and time without a recorded rate is not compared.

Four complete UTC days before today are enough, recorded or live: three days of evidence and the day before them, because
the first day has no yesterday to forecast from and is no evidence itself. With eight or more the whole week counts. The
evidence is there one decision after the first forecast arrived.

**What the operator saw itself comes first.** The recording does not know that the target was paused, that its pods were
out, or that the forecast lost. So a replay never replaces a day on which the operator was deciding, not even when most
of the day is missing. It fills a day on which the operator was away all day. And it fills the time from midnight to the
first decision of the day on which the evidence began, or on which the operator came back, if the forecasting service
answers then. From there on such a day is live. With an invalid query or `prediction.enabled: false` the operator is
away in this sense. When it was away all day yesterday, the forecast stays out until that day is replayed: usually for
one decision, longer while the forecasting service fails. When it was there for a part of yesterday and more than a
tenth is missing, no replay fills the rest, and the forecast stays out today. So it does when yesterday was not recorded
either, or cannot be replayed.

**A loss counts, whoever saw it.** What the forecast lost counts in the week, however little of its day is known. What
it saved counts only on a day that is evidence. Beside a day that the operator watched itself stands, from the next day
on, what the replay of that whole day shows (`recorded`). When more than 864 seconds (1 %) of it are missing in what the
operator measured, and the forecast did worse in it, it is judged instead. So an outage, a pause, an invalid query or an
operator that was away can hide what the forecast saved, but they do not let it in. A day that the operator watched
whole is judged by what it saw: a replay takes the startup delay of the minute in which it is made for all of the day.
Until the replay comes, a few minutes after midnight, and where nothing can be replayed, the operator has only what it
measured.

The recording of an outage can also show a loss that nobody had: it has the low rate of that time, in which the operator
really held its pods. So after an outage of more than 864 seconds, a forecast that only just pays may stay out for up to
a week.

**An outage hides a day.** With the first lead, and when the settings change, the evidence starts again, and the replay
fills all its days. But the recording does not know that the pods were out: its rate is then what the pods that were left
could serve. So a day on which the operator had seen an outage of more than 864 seconds (1 %) keeps its `outageSeconds`,
and the replay of it is no evidence. What the forecast seems to have saved on it does not count. What it seems to have lost
does, together with the days that are evidence. And nobody can say whether it really lost, so it stays out on the day after
it, whatever the other days say. Outages are written down from the first decision with `behavior.centralForecast` on, also
while there is no lead, with an invalid query and with `prediction.enabled: false`. A day that is missing for one of the
last two reasons is judged in the same way. Outages stay for their week, whatever the target or the query becomes: the
operator does not find out which of them are in the new recording, and they can only keep the forecast out.

**When it asks.** After a decision was applied and published, or its write has failed, so that decision never waits for it,
and within a [wait allowance](#waiting-for-the-forecasting-service-and-the-metrics-backend) of its own, so it uses up no
time that forecasts need. It asks at first, when a change has started the evidence again, once every UTC day (from 00:05 on,
later with a longer `prediction.settlementSeconds`) and for a new `shortageCost`. After a failure it asks again ten minutes
later, after further failures 20, 40 and 80 minutes later, and then every two hours. It waits while a pod has been starting
for longer than the startup budget: the lead then plans with the age of that pod, which says nothing about the past days.
While new evidence waits for its replay, the message of `EvidenceCollecting` says when it comes. The metrics store does not
notice a replay: the service has these days
[in memory](#what-the-statistical-service-reads-from-the-metrics-store) for its forecasts.

**What it needs.**

- A first forecast, and so a startup budget: `behavior.startup.fallbackDelaySeconds` until enough starts are measured.
- A decision at least every 150 seconds, as for live evidence.
- `prediction.families: [seasonalNaive]`: only this forecast can be recomputed for past days.
- `prediction.historyDays` of 5 or more. The replay reads the days a forecast reads; the default of 14 gives a report of
  nine or ten judged days.
- A query that gives for a past time what it gave then. Aggregations, arithmetic and functions over a fixed window do,
  for example `sum(rate(x[2m])) and count(last_over_time(x[30s]))`. `offset`, `@`, `smoothed`, MetricsQL's `range_*` and
  `running_*` functions, and a window that depends on how the query is asked (`rate(x)`, `rate(x[5i])`) do not. Neither
  do `delta` and `idelta`: next to a gap in the samples VictoriaMetrics answers them differently for a past day. A function
  or keyword the operator does not know is refused as well.

Without a replay the live days are collected as before. The message of `EvidenceCollecting` says why, and after a failed
request when the next one is due:

| `no replay of the recorded demand: ...` | What to do |
|---|---|
| `only the seasonal-naive forecast can be replayed` | Set `prediction.families: [seasonalNaive]`. |
| `spec.prediction.historyDays is N and a replay needs at least 5` | Remove the field or raise it. |
| `the query uses "..."` | Rewrite that part of the query, or wait for four complete live days. |
| `the forecasting service is older than the operator` | Upgrade the forecasting service. |
| `the forecasting service did not answer in time`, `the time a decision may wait for the forecasting service was used up` | Nothing if it passes. Otherwise the query is slow in your store, or the service has too little CPU: [expensive queries](#what-the-statistical-service-reads-from-the-metrics-store). |
| `DataUnavailable`, `StateUnavailable`, `IdentityMismatch`, `LeadInsufficient`, `RequestRefused`, `ForecastRejected`, `AutoscalerLimitReached` | The same failures as for a forecast; the operator's log has the detail. |

**The report.** `status.centralForecast.history` says what the forecast would have done on the recorded days. It is there
in Recommend mode too, and on an operator that does not release central forecasts. `summary` is one sentence, for
example (invented numbers):

```
9 judged days up to 2026-12-24: the forecast would have been allowed on 7; shortage 1204 -> 311 replica-minutes, replica-time +2.9 %; used on every judged day it would have paid from a shortageCost of 14 on
```

- A **judged day** is a complete UTC day with at least three days of evidence in the week before it and the day before it
  recorded for at least 90 %. Each day is judged on those days alone, as live, so the report has no hindsight.
- The shortage is given without the forecast and with it. The forecast counts only on the days it was allowed.
- The last part is the break-even price: from this `shortageCost` on, the forecast would have saved more than it cost,
  had it been used on every judged day. It is left out when it saved nothing.
- `too little recorded traffic: ...` says how many complete days there are and what a judged day needs.
- `days[]` has one entry per UTC day, the current one included: `reason` (the verdict for the day), `measuredSeconds`,
  `forecastUsedSeconds`, and `shortageSeconds` and `replicaSeconds`, each without the forecast and `...WithForecastSeconds`.
- `from` is the first recorded rate and `to` the end of the replay; `shortageCost` and `startupDelaySeconds` are what it
  was judged with.

In `status.centralForecast.days`, `replicaSeconds` is the replica-time without the forecast, and `historySeconds` the
replayed part of `measuredSeconds`; a day the operator measured itself has none. `observedSeconds` is the time between
two decisions of the same operator process with forecasting switched on, compared or not. A replay does not replace a
day that has it. With the first lead and with changed settings the days start again without it, and the replay fills
them. One with more than 864 seconds of outage then counts only when the forecast lost on it. `outageSeconds` is the
time in which the operator saw an outage. Before the first usable lead the days have only these two, and `basis` is
empty. `recorded` has three of these numbers again, for the whole day as the store recorded it; a day without it was
replayed whole, is not over yet, or cannot be replayed. Beside the days, `observedFrom` is the first decision for this
configuration and `observedUntil` the operator's last look at the target, also with an invalid query or forecasting
switched off. `virtualReplicas` and `virtualReplicasWithForecast` are the two pod counts that are compared, as they are
now: after a restart both go on from there.

**What a replay assumes.** It applies today's capacity, bounds, caps and startup delay to every past day. It reads
settled samples, also those that were stored late, while a live decision reads the rate seconds after it was scraped, and
it knows no failed or late forecast. The recorded demand is traffic that was served, so a past overload shows only what got
through, and the low rate of an outage that the operator did not see (it was away, or the Deployment did not exist)
counts as low demand: the store does not say how many pods were Ready. The report shows every recorded day like that, also
one with an outage that the operator saw. The demand is selected by the query, so an earlier Deployment of the same name
counts too. And a `shortageCost` chosen after reading the report is fitted to its days: decide first what a shortage costs
you.

## Operator environment
| Variable | Default | Purpose |
|---|---|---|
| `ML_API_URL` | `http://ml-api-service.ml-engine.svc.cluster.local:8000` | Forecasting service. |
| `PROMETHEUS_URL` | `http://vmselect-vmst.monitoring.svc.cluster.local:8481/select/0/prometheus` | Prometheus-compatible query endpoint (any Prometheus API works); slashes at its end are ignored. `VICTORIAMETRICS_URL` is still read as a deprecated fallback. |
| `FORECAST_LOG` | unset | Path of the append-only forecast/decision ledger (JSONL). |
| `WATCH_NAMESPACES` | all | Comma-separated namespaces to watch. |
| `ML_API_TOKEN_FILE` | unset | A projected service account token for the forecasting service's audience, read on every request and sent as `Authorization: Bearer`. With it set, `ML_API_URL` must be https, and a missing or empty file sends nothing (forecast status `auth_misconfigured`, reactive rule). |
| `ML_API_CA_FILE` | unset | The forecasting service's CA bundle. It is reloaded when it changes (checked at most every 60 s); a configured file that is missing or invalid sends nothing. Redirects are never followed. |
| `PROMETHEUS_AUTH_DIR` | unset | A mounted Secret with the key `token` (sent as `Authorization: Bearer`), or the keys `username` and `password` (basic authentication). Read for every query. Anything but one usable credential sends nothing: the rate is unavailable and the count is held. |
| `PROMETHEUS_CA_FILE` | unset | The private CA of an https metrics store, read for every query; the system roots are then not trusted. A missing or invalid file, or an http `PROMETHEUS_URL`, sends nothing. |
| `PROMETHEUS_HEADERS` | unset | A JSON object of plain request headers for the metrics store, such as `{"X-Scope-OrgID": "team-a"}`. |

The chart sets the `PROMETHEUS_*` variables alike for the operator, the forecasting service and the trainer
(`prometheus.*`, see [helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca)).
With `PROMETHEUS_AUTH_DIR` or `PROMETHEUS_HEADERS` set, the operator follows no redirect from the metrics store, and none of
its errors quotes anything that came back, because that may repeat the request. The forecasting service and the trainer
never do either. All three refuse user information in `PROMETHEUS_URL` (`user:password@`), and all three speak HTTP/1.1
to the store.

## Forecasting service
| Variable | Default | Purpose |
|---|---|---|
| `PROMETHEUS_URL` | the in-cluster VictoriaMetrics address | Prometheus-compatible query endpoint for the history; slashes at its end are ignored. `VICTORIA_METRICS_URL` is still read as a deprecated fallback. |
| `PROMETHEUS_AUTH_DIR` / `PROMETHEUS_CA_FILE` / `PROMETHEUS_HEADERS` | unset | Access to the metrics store, with the same rules and messages as for the operator above; also for the trainer. Redirects are never followed. |
| `MODEL_DIR` | `/app/models/trained` | Model store (artifacts `lstm_<key>.pkl` + `.meta.json`). |
| `COLD_START_CRONJOB` | unset | Without any compatible model at startup, create one Job from this CronJob. Unset = never (a local run or a test cannot create Jobs). |
| `FORECAST_ADMISSION` / `FORECAST_INFERENCE_SLOTS` | `4` / `2` | Concurrent forecast jobs / concurrent inferences; beyond that the service answers 503. |
| `FORECASTER_AUTH` | `off` | `tokenreview`: every path except `/health`, `/ready` and open `/metrics` needs exactly one `Authorization: Bearer` token that TokenReview authenticates for `FORECASTER_AUTH_AUDIENCE` (default `predictive-autoscaler-forecaster`) and whose user is in `FORECASTER_AUTH_SUBJECTS` (comma-separated `system:serviceaccount:<ns>:<sa>`; required). This includes API docs, path variants and future endpoints. The token is checked before the body is read; the body is capped at 1 MiB. Answers: 401 Unauthenticated, 403 Forbidden, 503 AuthUnavailable (TokenReview cannot judge: never an open door), 500 TLSRequired (the request did not arrive over TLS). Positive results are cached for at most 60 s and never past the token's expiry, so a revocation takes effect within 60 s. The service needs `create` on `tokenreviews`. Unsafe settings stop the service at startup. |
| `FORECASTER_TLS_CERT` / `FORECASTER_TLS_KEY` | unset | Serve HTTPS (port 8443, `FORECASTER_PORT`). Required with `FORECASTER_AUTH=tokenreview`. When the files change (a renewal), the service restarts itself to load them (checked every 60 s). |
| `FORECASTER_AUTH_METRICS` / `FORECASTER_AUTH_METRICS_SUBJECTS` | `false` / unset | Protect `/metrics` too, for the scraper subjects only (the Helm chart does not offer it yet). Otherwise `/metrics` and `/health` are open; keep them behind network policies. |
| `ALLOW_BENCHMARK_EXPERIMENTS` | unset | Benchmark experiment arms (`SEASONAL_EXPERIMENT`, `ENSEMBLE_EXPERIMENT`) refuse to start without it; their answers never carry the product attestation. |

The service never accepts a query or a history from a request. It reads the PredictiveAutoscaler named in the request
and its target Deployment from the Kubernetes API, checks the generation, the UIDs, the query hash and the contract,
and only then reads the history (168 h, 10-minute grid) with the compiled query. A refusal is 422 (provenance, no
compatible model, an answer that is not one valid series, an incomplete input window); an outage is 503 (Kubernetes or
metrics unreachable, at capacity). Models are keyed by namespace and name and carry their query hash, contract and
autoscaler/target UIDs. **Models trained before this version are not loaded: retrain** (the training job must run
once with the current version). `POST /train` is disabled (410): models come only from the training job.

Trainings of one autoscaler are serialized with an exclusive `flock` on `lstm_<key>.lock` in the model store, held from
the candidate's creation to the sidecar's publication (`TRAINING_LOCK_WAIT_S`, default 1800 s). The model filesystem
must therefore support cross-process `flock`. The base manifests use a ReadWriteOnce volume with the trainer placed on
the API's node; check `flock` on your storage class before relying on it (same-node placement alone is not that check).

### What the statistical service reads from the metrics store

With engine `statistical` the service needs the last `prediction.historyDays` of your query (14 days by default), one
point per `prediction.sampleIntervalSeconds` (the step). It keeps them in memory, less than 1 MiB for one autoscaler, and
asks only for what is new, always in range queries at that step:

| When | What it asks for | With 14 days and a 60-second step |
|---|---|---|
| The first request of an autoscaler. Again after a restart of the service, after a day without a request, and after a change of the query, the step, `historyDays` or `settlementSeconds` | Every UTC day, each in one query, the newest day first | 15 queries, 20,160 points together |
| Every later request | The new points, in one query. It begins the lead plus `outcomeGraceSeconds` earlier, for samples that came late. After a pause of almost a day that is more than a day of points, and they come in two queries | 1 query of 21 points (600-second lead) |
| A day that was read in full 24 hours ago, or one hour ago while points are missing in it | That day again, in one query. One day after the other, and at most one for each request | About 15 queries in 24 hours, up to 1,440 points each. 24 for each day with a gap or without any data |

With one decision a minute that is about 51,000 points a day for one autoscaler without gaps. A later correction or
backfill shows when its day is read again. On the day of the first recorded point, the time before it is not a gap.

No decision waits for a day that is read again. If the store does not give that day, it stays in use as it was read
before, until its next turn. The service's log names the day and the reason.

**There is no forecast until every day was read once.** Decisions are reactive meanwhile, and `PredictionReady=False`
(`DataUnavailable`) says how far it is: "the history is being loaded from the metrics store: 6 of 15 days so far". The
operator gets this answer after half a second. The service goes on reading for up to 20 seconds, and the next request
goes on with the missing days. It loads four histories at a time; for the others the message says that theirs is loaded
after those. If the number does not grow, the message says why the last attempt failed. After an attempt that got not one
day the store has 15 times as long to rest: five minutes after 20 seconds, and also after a query that it refused.

**Expensive queries.** The store evaluates the query once for every step, so a day at a 60-second step costs 1,440
evaluations. Two limits follow:

- Prometheus refuses a query that needs more than 50 million samples in memory (`--query.max-samples`), and
  `sum(rate(...))` needs one per series and step. A day at a 60-second step fits up to about 34,000 series.
- The service waits at most 20 seconds for one day.

While a single day is beyond one of them, the history cannot be loaded: `PredictionReady` stays False, and its message has
the reason, for example "metrics backend refused the query: HTTP 422". A workload that grows beyond a limit later keeps its
forecasts, because the service has the days in memory. It loses them with the next restart of the service, until every
such day is older than `historyDays`.

For both, let the store compute the rate once, in a recording rule:

```yaml
groups:
  - name: request-rates
    interval: 30s                      # at least once per step
    rules:
      - record: namespace_service:http_requests:rate2m
        expr: sum by (namespace, service) (rate(http_requests_total[2m]))
```

The query is then `namespace_service:http_requests:rate2m{namespace="{{ .Namespace }}",service="{{ .Name }}"}`. A new
rule has no past. `promtool tsdb create-blocks-from rules` computes it for Prometheus; without it the history starts
now. Do this before you change the query: the service looks at a day without any data again only after an hour, or after
its restart. A changed query also starts the evidence for forecasts again.

## Operator flags
| Flag | Default | Purpose |
|---|---|---|
| `--leader-elect` | `true` | Only the instance holding the Lease `predictive-autoscaler.autoscaling.devkuban.com` reconciles (the legacy operator's Lease was `predictive-autoscaler-leader`, so the two do not block each other during a migration). Installations whose watched namespaces overlap must share the Lease namespace. Set `false` only for a single local run. |
| `--leader-election-namespace` | the pod's namespace | Namespace of the Lease; required when running outside a cluster with leader election on. |
| `--metrics-bind-address` | `:8080` | Prometheus metrics (plain HTTP). |
| `--health-probe-bind-address` | `:8081` | `/healthz` and `/readyz`. `/healthz` fails when one decision has not ended for five minutes, and the kubelet restarts the container; every request in a decision has a deadline of seconds, so that is a fault. |
