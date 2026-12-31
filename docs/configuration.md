# Configuration reference

`PredictiveAutoscaler` (`autoscaling.devkuban.com/v1alpha1`, short name `pa`, namespaced). The group replaced the
placeholder `autoscaler.example.com` before v0.1.0 (a breaking change, decided 2026-10-09); objects of the old group are
moved with the procedure in [upgrading.md](upgrading.md). The CRD is generated from the API types (`make manifests`).

**There are two forecasting engines.** `statistical`, the default, needs no training. `legacyLstm`, the older one, needs
a training for every autoscaler, and you name it in the autoscaler and in the chart: [its own page](legacy-engine.md).
The fields that only one of them reads say so.

**Where the defaults come from.** The API server fills in the defaults of the CRD when it stores an autoscaler and when
it reads one, but only inside an object that is there. `kubectl get -o yaml` therefore shows `prediction.enabled`,
`engine`, `horizonMinutes`, `leadTimeMinutes`, `updateIntervalSeconds` and `sampleIntervalSeconds` where the autoscaler
has a `prediction`. Without a `prediction` nothing is filled in, and the operator uses the same values. The other
defaults belong to one engine, so the operator knows them and they are not in the object. `status.prediction` shows what
results.

## spec
| Field | Type | Required | Effective default | Read by the operator | Notes |
|---|---|---|---|---|---|
| `mode` | `Recommend` \| `Active` | no | **Recommend** (also when absent) | yes | `Recommend` computes and publishes the decision (status, metrics, ledger) and writes nothing; only `Active` scales the target. Existing objects without `mode` stop scaling after an upgrade until they set `Active`. |
| `scaleTargetRef.apiVersion`, `scaleTargetRef.kind`, `scaleTargetRef.name` | strings | this or `targetDeployment` | — | yes | The workload to scale, named as in an HPA and always in the autoscaler's own namespace: `apps/v1` and `Deployment`, or `argoproj.io/v1alpha1` and `Rollout` ([An Argo Rollout](#an-argo-rollout)). The API server refuses other kinds, and an autoscaler that has both fields or neither. |
| `targetDeployment.name` | string (non-empty) | this or `scaleTargetRef` | — | yes | The Deployment to scale. It means the same as a `scaleTargetRef` to it. |
| `targetDeployment.namespace` | string | with `targetDeployment` | — | yes | Must equal the CR's namespace; any other value is rejected (`Ready=False`, reason `CrossNamespaceTarget`) and nothing is written. |
| `targetDeployment.container` | string | no | — | **no** | Accepted, ignored. |
| `minReplicas` | int ≥ 1 | yes | — | yes | The API server rejects `minReplicas > maxReplicas`. |
| `maxReplicas` | int ≥ 1 | yes | — | yes | |
| `metrics.requests.enabled` | bool | no | **false** | yes (engine `legacyLstm`) | The older engine forecasts only with `true`: with `false` the operator asks the forecaster for a CPU forecast, which it rejects, so every decision falls back to the reactive rule. The statistical engine ignores it. |
| `metrics.requests.capacityPerReplica` | quantity, > 0 and ≤ 1,000,000 | no, but nothing is scaled without it or `metrics.cpu` | **none** | yes | Requests per second **one ready replica** serves within its SLO (for example its p99 latency target) under the real request mix. Decimals are allowed (`"12.5"`, or `12500m`). The reactive rule, the forecast rule and the scale-down headroom floor all divide by this one value. There is no default: without a capacity, and without `metrics.cpu`, the operator calculates no replica count and holds the current one (see [the decision rule](#decision-rule)). Measure it with a load test ([below](#measuring-capacityperreplica)). |
| `metrics.requests.targetRPS` | int ≥ 1 | no | — | yes | **Deprecated:** the integer form of `capacityPerReplica`, with the same meaning. Still honoured (`CapacityConfigured` reason `DeprecatedTargetRPS`); move to `capacityPerReplica`. The API server rejects an object that sets both. |
| `metrics.requests.source.preset` | `istio` \| `prometheus` | no | `istio` | yes | Where the request rate comes from. `istio` uses `sum(rate(istio_requests_total{reporter="destination",destination_workload="<name>",destination_workload_namespace="<namespace>"}[1m]))`; `prometheus` uses `source.query`. The range of a rate should be at least four times the scrape interval, so `istio` needs a scrape every 15 s or faster. With slower scrapes, with VictoriaMetrics, and with a store that holds several clusters, use `prometheus` with the same counter: [the request-rate query](#the-request-rate-query). |
| `metrics.requests.source.query` | string ≤ 8 KiB | with `prometheus` only | — | yes | An instant PromQL expression returning **exactly one series, in requests per second**, for the target (or in what `capacityPerReplica` counts, such as [CPU cores](cpu.md)). It may use only `{{ .Namespace }}` and `{{ .Name }}` (the target), escaped as PromQL string content. No other template features are allowed: no functions, conditions or variables. An invalid query sets `Ready=False` (reason `InvalidMetricQuery`), and nothing is written. An equality matcher without a value (`service=""`) is invalid too: it selects the series that lack the label, not this workload's (where that is meant, write `=~""`). **In a Helm chart, Helm itself fills in the two placeholders, with nothing:** write the plain names there, or `{{ "{{ .Namespace }}" }}` and `{{ "{{ .Name }}" }}`. The forms for each metrics store: [the request-rate query](#the-request-rate-query). The counters of ingress-nginx, Traefik, Envoy Gateway and Linkerd: [gateways.md](gateways.md). Make the range at least four times the scrape interval (`[1m]` for 15 s, `[5m]` for 60 s): with fewer than two samples in it `rate` returns no series, and the count is held. `{{ .Name }}` is the Deployment's name: if the Service is named differently, write the Service's name into the query. Check which labels your store shows (`namespace` or `exported_namespace`, `service` or `exported_service`), and that the series counts this Deployment's traffic only. |
| `metrics.cpu.targetPercent` | int 1–10,000 | no | 70, when `cpu` is there | yes (engine `statistical`) | [The CPU of the pods as the demand](cpu.md), in place of `metrics.requests`: one replica takes this part of the CPU that a pod asks for, like `averageUtilization` of an HPA. Changes nothing when `metrics.requests` has a query or a capacity. |
| `metrics.cpu.enabled` | bool | no | true, when `cpu` is there | yes | `false`: the field changes nothing. |
| `metrics.memory.*` | — | no | enabled, 60 % | **no** | Accepted, ignored. |
| `prediction.enabled` | bool | no | true | yes | `false` = reactive-only. |
| `prediction.engine` | `statistical` \| `legacyLstm` | no | `statistical` | yes | Where the forecasts come from. `statistical` is the demand of one day earlier, without training (forecast contract v2, [below](#forecast-contract-v2-engine-statistical-preview)). `legacyLstm` is [the older engine](legacy-engine.md). The chart installs the service of one of them (`forecaster.engine`): the two must agree. |
| `prediction.horizonMinutes` | int ≥ 5 | no | 60 | yes | How far ahead the forecaster predicts, at most 60 with engine `statistical`. The service of `legacyLstm` refuses less than 10, and the decisions are reactive then. |
| `prediction.leadTimeMinutes` | int ≥ 1 | no | 15 | yes (engine `legacyLstm`) | The operator sizes for the highest forecast in the next `leadTimeMinutes` (see the decision rule). The statistical engine ignores it: there the operator chooses the lead, and `minLeadSeconds` sets its minimum. |
| `prediction.updateIntervalSeconds` | int ≥ 60 | no | 60 | yes | How often the operator decides, the reactive part included. With engine `statistical` it is rounded up to the forecast grid (next row), and it decides how often a bound is issued, so it is part of the settings fingerprint and of the evidence epoch: changing it starts the evidence (calibration, shadow period, trust) again. An autoscaler from before CRD revision 11 has 300 written into it ([upgrading.md](upgrading.md#the-statistical-engine-is-the-default-crd-revision-11)). |
| `prediction.sampleIntervalSeconds` | 60, 120, 180, 240, 300, 360, 480, 600 | no | 60 | yes (engine `statistical`) | The forecast grid: one value every so many seconds. **Every decision is made on a step of it**, the reactive part included: with 300 the operator decides every five minutes, whatever `updateIntervalSeconds` says, and also while there is no forecast. `status.prediction.decisionIntervalSeconds` is what results. |
| `prediction.seasonality`, `historyDays`, `settlementSeconds`, `outcomeGraceSeconds`, `risk.miscoverageBps`, `calibration.*`, `trust.*` | see the CRD | no | daily, 14 days, 120 s, 600 s, 1000 bps, ... | yes (engine `statistical`) | The other v2 forecast settings. The forecasting service derives them from the live object and the operator hashes them the same way (the settings fingerprint both sides check). Cross-field limits (for example a horizon that is a multiple of the grid, at most 60 minutes and 60 steps) make the settings invalid: `PredictionReady=False`, reason `SettingsInvalid`, and decisions stay reactive. |
| `prediction.families` | `seasonalNaive`, `statistical` | no | `[seasonalNaive]` | yes (engine `statistical`) | The forecasts the service makes. `seasonalNaive`, always required, is the demand of one day earlier. `statistical` adds a model that is fitted once there are seven days of history (nothing in the status says that it waits for them), and which the service selects only over a trusted seasonal-naive forecast ([helm.md](helm.md#the-statistical-forecaster)). |
| `prediction.minLeadSeconds` | int 0–3600 | no | 600, or the horizon when that is shorter | yes (engine `statistical`) | The shortest lead the operator selects, rounded up to the grid; the lead is the larger of this and what startup, decision interval and actuation need. `0`: no minimum. Part of the settings fingerprint and of the evidence epoch. The forecast covers the window from the next grid step to the lead; a longer lead does not mean scaling exactly that long before a rise. The upper bound of a forecast can become eligible only with the defaults of all these settings, the one configuration that was validated; anything else stays reactive with `ConfigurationNotValidated`. |
| `prediction.predictiveExtra.maxReplicas`, `maxPercent` | int 0–1000 | no | 2, 50 | yes (engine `statistical`) | The most replicas a verified forecast may add above the reactive need: `min(maxReplicas, ceil(maxPercent × max(reactive, minReplicas) / 100))`. `0` in either disables predictive excess. |
| `behavior.startup.fallbackDelaySeconds` | int 1–3600 | no | **none** | yes (engine `statistical`) | Scale-out-to-Ready budget used until enough starts are measured (20 completed starts of the current pod template in 7 days). Without it, and without measurements, no predictive lead is chosen and decisions stay reactive (`LeadInsufficient`). |
| `behavior.startup.minimumDelaySeconds` | int 0–3600 | no | 0 | yes | A floor for the budget, kept even when measurements are lower. |
| `behavior.startup.actuationAllowanceSeconds` | int 0–300 | no | 15 | yes | Time for the forecast request and the `/scale` write. |
| `behavior.centralForecast.shortageCost` | int 1–100000 | yes, when `centralForecast` is set | none | yes, on days when it pays | Preview. Uses the forecast's central value instead of its upper bound, on days it paid for itself ([below](#central-forecast-preview)). Replica-minutes of idle capacity that one replica-minute of shortage is worth. The defaults of `prediction` fit it. The API server refuses it with `prediction.engine: legacyLstm`, and with a `sampleIntervalSeconds` or `updateIntervalSeconds` above 120. It is used only with `prediction.families: [seasonalNaive]` and `prediction.historyDays` of 9 or more, which are the defaults too. |
| `behavior.scaleDown.headroomPercent` | int 0–99 | no | 10 | yes | Spare request capacity a scale-down must leave in the resulting fleet at the measured rate (see the decision rule). `0` disables it. |
| `behavior.scaleDown.demandMemorySeconds` | int 0–3600 | no | 600 | yes | A scale-down respects the highest rate measured in the last this many seconds instead of the current one. Keeps capacity through short dips of bursty traffic; pods stay that much longer after every peak. `0` switches it off. |
| `resources.*` | — | no | 100 m / 128 MB / 10,000 rpm | **no** | Accepted, ignored. |

## status
| Field | Meaning |
|---|---|
| `mode` | The mode applied in the last reconcile. |
| `observedGeneration` | The spec generation the status describes. |
| `currentReplicas` / `readyReplicas` | The target's replicas and ready replicas (a zero is reported). For a Rollout these are the ready pods [that get requests](#an-argo-rollout). |
| `forecastReplicas` | Replicas from the forecast alone; absent when no forecast was used. |
| `calculatedReplicas` | The decision rule's result, or the held count when the request rate is unavailable (the nearest bound when that count is outside `[minReplicas, maxReplicas]`). **Absent while no per-replica capacity is configured** (`CapacityConfigured=False`): the recommendation is incomplete, and no number stands in for it. Absent too while the target is [paused](#pausing-a-target). |
| `stabilizedReplicas` | Active only: what is applied after scale-down stabilization and cooldown. Absent in Recommend mode, which keeps no hypothetical scale history. |
| `appliedReplicas`, `lastScaleTime` | Active only: the last successful write. Cleared when the target is replaced (`targetUID` changes) or the autoscaler names another one. |
| `targetKind`, `targetName`, `targetUID` | The target that the status describes: its kind, `Deployment` or `Rollout`, its name and its UID. When the autoscaler names another target and that one cannot be read, they are absent and so are the replica counts: nothing of the target before is shown. |
| `conflicts` | The other replica writers the last coexistence check found on the target, each as `{group, kind, namespace, name, reason}`. `reason` is set only where the kind alone does not explain it: `PausedReplicas` (a paused KEDA ScaledObject holding a fixed count) or `LegacyAPIGroup` (an autoscaler of the legacy group). Empty when there are none. After a failed check (`ConflictDetected=Unknown`) it lists those found before the failure. Conditions, events and the decision ledger show the same writers as text (`Kind/name`). |
| `metricSource` | The compiled request-rate query: `query`, `sha256` (of the exact query text), `observedGeneration`, `targetUID`, `contract` (`requests-per-second/v1`). It is published before the forecasting service is asked. The service uses a forecast only when it was computed for this query, generation and target; any other forecast is refused, and the reactive rule applies. It is absent while the configuration is invalid. |
| `prediction` | Engine `statistical` only: `engine`, `settingsSHA256`, `decisionIntervalSeconds` (the time from one decision to the next: `updateIntervalSeconds` rounded up to the grid), the published `lead` (`seconds`, `startupDelaySeconds`, `actuationAllowanceSeconds`, `method` `configured`/`measured`, `sampleCount`, `observedGeneration`; the forecasting service reads it), `leadBasis` and `frozenLeadSeconds`, `startup` (`delaySeconds`, `method`, `sampleCount`, `measuredP90Seconds`, `starts` (the measured starts of the ReplicaSet `replicaSetUID`, each with the `uid` of its pod, `createdAt` and `seconds`), `pendingSeconds` with `pendingEvidence` `neverReady`/`uncertain`, `observable`), and the last forecast: `phase`, `reason`, `model`, `issuanceID`, `decisionOrigin`, `validUntil`, `baseWindowMaxRPS`, `upperWindowMaxRPS`, `calibrationWindows`, `prospectiveWindows`, `gateCoverageBps`, the operator's `eligible` verdict, and `predictiveReplicas` / `cappedReplicas` / `capBinding`. |
| `predictedReplicas` | Deprecated: the calculated count (historical meaning). Use `calculatedReplicas` and `forecastReplicas`. |
| `lastPrediction` | Issue time of the last forecast used. |
| `centralForecast` | Preview, with `behavior.centralForecast`: whether the central forecast is in use and why, and its evidence per UTC day ([below](#the-evidence-in-the-status)). |
| `conditions` | `Ready` (the reconcile completed: `ReconcileCompleted`; when False the reason names the failure: `CrossNamespaceTarget`, `DeploymentNotFound`, `RolloutNotFound`, `RolloutUnreadable` (the operator may not read Rollouts, or the cluster does not serve them; the message says which), `InvalidMetricQuery` or `ScalingError`, and `ScalingActive` gets the same reason), `CapacityConfigured` (`CapacityPerReplica`, `CPUTarget` while it comes from `metrics.cpu`, or `DeprecatedTargetRPS` while it comes from `targetRPS`; False with `CapacityMissing` when none is set, `CPURequestUnknown` when a container of the pods asks for no CPU or the pods could not be read, or `CapacityInvalid` for a value the API server would reject; the message names the resolved requests per second), `TelemetryAvailable` (`Measured` / `MetricsUnavailable`), `ForecastAvailable` (`Used`, `Disabled`, `Unavailable`, `HorizonElapsed`, `SanityRejected`, `CapacityMissing` (no forecast is requested without a capacity), on the v2 path `NotTrusted`, `Rejected`, `LeadInsufficient` and `SettingsInvalid`, with `behavior.centralForecast` that forecast's own reason instead of `NotTrusted` (`EvidenceCollecting`, `NoNetBenefit`, `NotReleased`, `NotEvaluated`, `CadenceTooSlow`, `ForecastMissing` or `RateUnavailable`, [below](#central-forecast-preview)), and for the operator-to-forecaster authentication `Unauthorized` (401), `Forbidden` (403), `AuthUnavailable` (TokenReview could not judge) and `AuthMisconfigured` (the operator's token or CA file is missing, empty or invalid, or a token is set with a non-https URL)); with engine `legacyLstm` a cached forecast used during a forecaster outage counts as `Used`; when the condition is False its message holds the error text, `PredictionReady` (engine `statistical` only; True `Ready` when the operator verified a forecast as usable now, which is readiness to activate, not authorization: Recommend still writes nothing; False with the forecasting service's reason, `HistoryInsufficient`, `CalibrationInsufficient`, `ShadowInsufficient`, `CoverageLow`, `DataUnavailable`, `IdentityMismatch`, `StateUnavailable`, `ConfigurationNotValidated`, `LeadInsufficient` or `ReplayGateMissing`, or the operator's own: `SettingsInvalid`, `CapacityMissing`, `RequestRefused`, `AutoscalerLimitReached` (the service already serves as many autoscalers as it is configured for, see helm.md), `ForecastRejected`, `NotEligible`, `EvidenceInsufficient`, `EvidenceStale`, `IssuedInFuture`, `DeadlinePassed`; with `behavior.centralForecast` that forecast's reasons, and True is `NetBenefit`), `ScaleOutBlocked` (True `Unschedulable`, `QuotaExceeded` or `FailedCreate` while a scale-out cannot complete, and `InvalidSpec`, `CanaryHalted`, `ActiveVersionNotScaled` or `ControllerBehind` while the controller of [a Rollout](#an-argo-rollout) follows no new replica count; False `None`, or `ReleaseUnfinished` while a release of a Rollout is not finished; `Unknown`/`PodsUnreadable` when the target's ReplicaSets or pods could not be read, `Unknown`/`OwnershipUnresolved` when its current ReplicaSet could not be identified with certainty), `ScalingActive` (`Active`, `RecommendMode`, `TargetPaused` (the target has 0 desired replicas: nothing is written in any mode), `CapacityMissing`, `TelemetryHold`, `BoundsEnforced` (no need could be computed and the count was outside `[minReplicas, maxReplicas]`; the message says whether it was written), `TargetNotAllowed` (the operator's write allowlist does not name the target at its current UID, see helm.md), `Conflict`, `CheckFailed`, `ReleaseHold` (a release of [a Rollout](#an-argo-rollout) that is halted, or was given up and still gets requests, takes no new count), `GuardAborted`, or the failure reason), `ConflictDetected` (`NoConflict`; `ReplicaWriter` when an HPA, an unpaused KEDA ScaledObject or another Active PredictiveAutoscaler has the same target; `Unknown`/`CheckFailed` when the check failed), `VPAInterference` (`None`; `VPAUpdatesPods` for a VPA in any mode except `Off`; `Unknown`/`CheckFailed` when the check did not complete), `ScaleDownHeadroom` (`Holding` while a scale-down is held for headroom; `NotHolding` when headroom is not currently blocking a scale-down, which says nothing about how much spare capacity exists; `RecommendMode`; informational: it never affects `Ready` or `ScalingActive`), `ScaleDownReadiness` (True `TargetNotReady` while a scale-down is held because the target cannot serve: a quarter of its pods or more were Ready and are not now, or some pods are not Ready and the Ready ones are no more than the measured rate needs; `NotHolding`; `RecommendMode`; informational too), `ScalingLimited` (True `TooManyReplicas` when the decision needs more than `maxReplicas`, with both numbers in the message; False `DesiredWithinRange`, or `NotMeasured` without a measured rate or a capacity; in both modes). See coexistence.md. |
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
            engine statistical: at most prediction.predictiveExtra above the reactive need
            engine legacyLstm, confidence < 0.7: ceil(minReplicas + confidence × (forecast − minReplicas))
desired   = clamp(max(forecast, reactive), minReplicas, maxReplicas)
```
[Below](#forecast-contract-v2-engine-statistical-preview) is when a forecast of the statistical engine is usable. A
forecast of engine `legacyLstm` has two safeguards: it is discarded when its **first step** exceeds 10× the current rate
(checked only when the current rate is positive); an overestimate cap limits its influence after consecutive forecasts
well above the reactive need.

Scale-up is applied at once. Scale-down never goes below the **headroom floor**: the smallest count that leaves
`behavior.scaleDown.headroomPercent` (default 10 %) of spare capacity at the measured rate,
`ceil(rate / (capacity per replica × (1 − headroom/100)))`, capped at `maxReplicas`. For example, at 798 rpm and 2 requests/s per pod
(120 rpm) seven pods would run at 95 % of capacity, so eight are kept; seven are allowed from 756 rpm down. While the
floor holds the count (ledger action `hold_headroom`, condition `ScaleDownHeadroom=True`), the scale-down window starts
again. The floor is taken at the highest rate measured in the last `behavior.scaleDown.demandMemorySeconds` (default 600; `0`
takes the present rate), also with headroom 0. The ledger shows that rate as `scale_down_demand_peak_rpm`. The memory is in the
operator's process: after a start, a leader change or a changed metric query nothing is scaled down below `maxReplicas` until
it spans the whole time again. The same applies after a gap in the measurements of more than two and a half decision intervals (150
seconds when decisions are one minute apart, 750 when they are five), because the rate inside it is not known; a peak
inside a shorter gap is not remembered.
The floor uses the measured rate only, never the forecast. It is applied after the forecast adjustments (the
sanity check and the overestimate cap) and before the scale-down holds, so neither the overestimate override nor the
restart floor bypasses it; a forecast-derived count above the floor still bounds the scale-down.

The headroom adds no pod, it only keeps those that are there. When the demand needs 10.2 pods, 11 run, and that is right:
the headroom would hold a twelfth, but nothing asks for one. A forecast that asks for 12 once would leave the twelfth there
until the demand falls, be it for days. So, on an operator that may use forecasts, **the headroom keeps no pod that only a
forecast has added while the evidence keeps the forecast out**. It holds no more pods then than your Deployment would have
now without forecasts. The operator counts these beside it, with the same rule, waits and rates, from the first decision on in
which a forecast asks for more pods than the measured rate. What the highest rate of the demand memory needs stays all the
same.

**A pod that may be there for another reason stays**, like any other. So this count ends as soon as anything but the rule has a
say in the Deployment's count:

- Somebody gives it another count.
- Another writer or a check for one that failed (`conflict_hold`), the write allowlist, or a halted release of a Rollout
  (`hold_release`) holds it.
- A write fails, is stopped at the last moment (`guard_abort`), or its answer is lost.
- The query is invalid or has changed, or the Deployment cannot be read or is another one.
- It is paused, the mode is `Recommend`, `behavior.centralForecast` is removed, or the operator starts again.

None of the pods that are there then is a forecast's any more: the headroom keeps them like any others, until the demand
falls. The next forecast that asks for more begins a new count, from these pods. Pods that are not Ready (`hold_not_ready`,
below) do not end it. The count without forecasts is held for them as well, so as a rule the pods of a forecast leave some
minutes after they are Ready, however long they take to start. While forecasting is switched off
(`prediction.enabled: false`) nothing is judged, and the headroom keeps the pods that a forecast has added like any others.
(The virtual fleet of the [evidence](#central-forecast-preview), `virtual_replicas_without` in the ledger, knows nothing of
all this and can have fewer pods.)

Scale-down then needs
desired below current **continuously for 5 minutes** and no scale-up in the last 5 minutes (stabilization), at least 2
minutes since the previous scale-down (cooldown), and then removes at most `max(ceil(10 % × current), 2)` pods per step,
never below the highest count that a decision of the last 5 minutes asked for within the present `maxReplicas`. So when a
forecast ends or is missing, the pods it wanted stay for another 5 minutes. After that they go step by step, like all
others, so a wrong forecast can cost more than these 5 minutes. The ledger's action names the check that held:
`hold_stabilizing` (with [`metrics.cpu`](cpu.md) also a removal for which the pods could not be read), `hold_cooldown`, or
`hold_recent_decision` for what was asked for. When the overestimate cap is active,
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
Thanos Query; Prometheus ignores both). Thanos Query does so only for some seconds: then it no longer counts the lost part among
its own and answers without it ([what helps](#a-guard-that-counts-the-pods)). Without a measurement the operator holds the
current replica count, whether or not a forecast exists: it neither scales down on
missing data nor scales on a forecast alone. The decision ledger records `telemetry_status: unavailable` with the reason and
the safeguard `telemetry_unavailable_hold`, and the measurement gauges (current RPM, actual need, prediction error) are
removed instead of showing stale or invented values.

**As soon as the store answers again, the operator decides again**, and does not wait for the next `updateIntervalSeconds`. So a
store that stands still for a moment costs these seconds and no more. While nobody hears from the store, the
operator asks every five seconds, one autoscaler for all of them, and waits half a second for the answer. A second decision takes
nothing from the next interval: there is none in its last 15 seconds, and none that would use up
[time](#waiting-for-the-forecasting-service-and-the-metrics-backend) which the first questions need then. After a whole answer
that is no measurement (no series, several series, or a status such as 400, 401 or 422) the next decision is that of the next
interval. So a store that was away for longer than the query looks back, and has no series at first, costs the rest of the interval.

**The bounds are enforced also when nothing can be measured.** A hold keeps a count that lies inside
`[minReplicas, maxReplicas]`. A positive count outside them is not held: below `minReplicas` it is raised to `minReplicas`
at once, above `maxReplicas` it is lowered to `maxReplicas` through the usual scale-down holds (stabilization, cooldown,
at most `max(ceil(10 %), 2)` pods per step), without any measurement. This applies to both holds (no measured rate, no
capacity) and is recorded as what it is, never as a hold: the ledger shows `desired_source: min_replicas` or
`max_replicas` with the safeguard `bounds_enforced` (not `keep_current` and not a `*_hold` safeguard), and its `action`
says what became of the write: `scale_up` or `scale_down` (written), `hold_stabilizing` or `hold_cooldown` (a scale-down
that is not due yet), `scale_error` (the write failed), `guard_abort`, `conflict_hold`, `hold_release` or
`target_not_allowed` (refused), `recommend` (Recommend mode: nothing is written). In Active mode `ScalingActive` is False
with reason `BoundsEnforced` (unless a conflict, [a held release](#an-argo-rollout), a guard abort or a failed write is
the reason), and its message names the cause and says "was set from N to M"
or "nothing was written this time". A count of 0 is different: see [Pausing a target](#pausing-a-target).

**Without a per-replica capacity, the replica count is held too.** The capacity is `capacityPerReplica`, the
deprecated `targetRPS`, or what [`metrics.cpu`](cpu.md) makes of the pods' CPU requests; one value serves the reactive rule, the
forecast rule and the headroom floor. When none is set
the operator does not guess one (earlier versions silently assumed 20,000 requests per minute per pod for the reactive
part and 30,000 for the forecast part). It holds the current count (a count outside `[minReplicas, maxReplicas]` is
brought inside them, as above),
requests no forecast, leaves `calculatedReplicas` absent, sets `CapacityConfigured=False` (reason `CapacityMissing`) with
a Warning event `CapacityNotConfigured`, and in Active mode `ScalingActive=False` (reason `CapacityMissing`). The measured
rate is still published (`predictive_autoscaler_current_rpm`); the replica gauges (desired, predicted, actual need,
prediction error) are removed. The ledger records `capacity_source: missing` and the safeguard `capacity_missing_hold`;
with a capacity it records `capacity_source` (`capacityPerReplica`, `targetRPS` or `cpuTargetPercent`) and
`capacity_rpm_per_replica`.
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

### An Argo Rollout
An autoscaler can scale a Rollout of [Argo Rollouts](https://argo-rollouts.readthedocs.io/) in place of a Deployment:

```yaml
spec:
  scaleTargetRef: {apiVersion: argoproj.io/v1alpha1, kind: Rollout, name: web}   # in place of targetDeployment
```

The chart value `operator.rbac.argoRollouts: true` allows it ([what that grants](helm.md#allowing-argo-rollouts)); the
plain manifests in `k8s-manifests/` do not. Without it `Ready` is False with the reason `RolloutUnreadable`, and so it
is in a cluster without Argo Rollouts; the message says which of the two it is. A Rollout that does not exist is
`RolloutNotFound`. The operator reads the one Rollout from the API server at every decision and watches none, so it
needs no restart when Argo Rollouts is installed later. With a `workloadRef`, name the Rollout, not the Deployment that
it takes its pod template from. A Deployment with an autoscaler becomes a Rollout [step by
step](user-guide.md#a-deployment-that-becomes-a-rollout).

What this page says of a Deployment holds for a Rollout too, except for the following. It was checked against the source
of Argo Rollouts v1.9.1 and v1.10.1, and [tried](limitations.md) with the controller of v1.10.1.

- **Scaling goes on in the middle of a release**: at a pause step of a canary, and before a blue-green release is
  promoted. Both versions follow the new count, except a canary whose size a step `setCanaryScale` fixes: it keeps that
  size and its share of the requests. A blue-green preview grows as well, unless the Rollout sets `previewReplicaCount`.
- **In two cases the operator writes no count, up or down**, because Argo's controller could not end the release with a
  new one. `ScalingActive` is then False with the reason `ReleaseHold`, and the ledger has `action: hold_release`:
  - A canary is halted: paused by hand (`spec.paused: true`), or by an inconclusive analysis. Its controller does not
    follow a new count then, and as long as it has not followed it, it acts on no abort and no rollback either.
  - A version was given up, by an abort or because the stable pod template is back, and still gets requests, from a
    router or as the active version of a blue-green release. They go back when all pods of the stable version for the
    present count are Ready. After the abort of a blue-green release it is the pods of the failed version that have to be
    Ready, all of them. A new count would begin that wait again, or keep it from ever ending. (A canary without a router is
    scaled on after an abort. The pods of the failed version go as those of the stable one get Ready, and the last one may
    stay for as long as the count rises.)

  When that has passed, the next decision writes the count. There is no time limit: after ten minutes the alert
  `PredictiveAutoscalerNotScaling` says that the count does not follow the demand.

  **To give up a halted canary, abort it, and then take the pause away as well** (`kubectl argo rollouts promote` does
  so). A canary that was paused by hand needs that in any case. Without a router, its controller does nothing before.
  With one, the requests go back at once, but it follows no new count until the pause is gone. A canary whose count
  somebody has changed while it was halted needs it as well. Another writer is not held back, such as an HPA that uses
  [the number the operator publishes](predictive-scaling.md#8-when-you-have-an-hpa-or-keda).

  **After an abort, put the stable pod template back**: by a revert in Git to the last good version, or with `kubectl argo
  rollouts undo web --to-revision=<n>`, where `n` is the revision that `kubectl argo rollouts get rollout web` marks as
  stable. Without `--to-revision` it takes the revision before the present one, and after a second failed release that is
  the one that failed first. Promote it if the Rollout waits for that. An abort alone leaves requests on the failed version:
  - With a router it keeps its part until all pods of the stable version are Ready. With the stable template back, Argo's
    controller points the `canaryService` to the stable pods at once. Only the router's weight waits, and the operator
    waits for the weight. (With `dynamicStableScale` or Istio's subsets the failed version keeps its part in both cases.)
  - In a blue-green release it keeps the service until every pod of its own is Ready
    ([argo-rollouts issue 5123](https://github.com/argoproj/argo-rollouts/issues/5123)). With one pod that never gets
    Ready, or that finds no room, that is for good.
- **Set `abortScaleDownDelaySeconds: 0` in a blue-green Rollout with a `postPromotionAnalysis`.** That analysis can fail
  while the new version has the service. With any other value (30 by default) Argo's controller removes the pods of the
  aborted version after that many seconds, whether the service has gone back or not, and adds none for a new count. Then
  nobody is behind the service, although all pods of the stable version are Ready. It happens when the count was raised
  right before the abort, by this operator or by an HPA, when an HPA raises it afterwards, and when one of these pods does
  not get Ready. `ReleaseHold` then says that the version has no pods any more; beside an HPA, in Recommend mode, nothing
  says so. Only the stable pod template ends it. With 0 the pods stay, so somebody answers. They also follow every new
  count: you have twice the pods until the stable template is back or the next release comes.
- **A release waits for pods.** A blue-green release, and a canary that has a router and no steps, goes over to the new
  version when all pods of the present count are Ready. Going back to an older version is a release, too. While the count
  rises faster than the pods start, that moment does not come. If you have to get away from a bad version at such a time,
  set `mode: Recommend` until the good one serves. The count stands still then, so that version may have too few pods for
  the demand until you set `Active` again.
- **Promote a blue-green release when all pods of its preview are Ready.** If the promotion comes while the preview gets
  pods for a new count, Argo's controller forgets it: when they are Ready, the Rollout is `Paused` again and has to be
  promoted once more. Before the promotion it says `Paused` as well, whether pods are starting or not, so look at them
  (`kubectl argo rollouts get rollout web`). `promote --full` is not forgotten, but it skips every analysis. With a
  `previewReplicaCount` nothing is forgotten, because the preview does not grow before the promotion. A canary goes on
  from its pause step at once.
- **The ready pods are those that get requests.** In a blue-green release these are the pods of the active version. In a
  canary they are all pods. Where a router divides the requests (`trafficRouting`), each version counts with no more
  pods than its share of the requests needs, and one that gets no requests does not count. An outage is judged by these
  pods, for the scale-down hold as for the evidence of a forecast. So a broken preview is no outage, and neither is the
  switch to the new version. But when a version that gets requests fails, that is an outage, however many idle pods of
  the other version are ready. A healthy canary without a router can be one as well: with Argo's default
  `maxUnavailable: 25%`, a quarter of the pods is replaced at a time if the count is a multiple of four.
  `maxUnavailable: 0` avoids that.
- **No pod start is measured until a release is finished**, nor after one that was aborted: the next pod may be of
  either version. `behavior.startup.fallbackDelaySeconds` applies meanwhile, and `ScaleOutBlocked` has the reason
  `ReleaseUnfinished`. A finished release begins the measurements anew, as a new pod template of a Deployment does.
- **In four states its own controller follows no new count.** With fewer pods than it should have, `ScaleOutBlocked` is
  True then. `InvalidSpec`: the controller ignores the Rollout until its spec is put right. `CanaryHalted`: the canary is
  halted (above) and follows when it is resumed. `ActiveVersionNotScaled`: a third version came while the second one of a
  blue-green release was active and not stable yet (its analysis after the promotion was running). The active version
  keeps its size then, until another one is active. `ControllerBehind`: the controller has not taken note of the new count.
  That takes a second when it runs, so it is probably not running.
- **Istio's metrics tell a Rollout from a Deployment by its name only** (`destination_workload`). While a Rollout and a
  Deployment of the same name both run, the `istio` preset counts the requests of both. The operator's own metrics have the
  label `autoscaler` beside `application`, so each autoscaler has its own. The [conflict check](coexistence.md) does not mix
  them up either: an HPA on the Deployment is no conflict for an autoscaler of the Rollout.

### Waiting for the forecasting service and the metrics backend
The forecast and the current request rate are requested inside the reconcile, before the decision. A few workers decide
for all autoscalers at the same time (the chart value `operator.workers`, 8 by default), so whatever one request waits
holds up one of them. The operator therefore accounts these waits **cumulatively, per service**: every request draws its
deadline from an allowance, and the time it really waited is charged back, whatever came of it: an answer, an error
status, a refusal or a timeout. A slow success costs what a timeout costs.

| | value | meaning |
|---|---|---|
| request deadline | 5 s | the longest one request to the forecasting service, or one metrics query, waits (connect, headers and body) |
| fleet allowance | 5 s for each worker, refilled completely in 30 s | what all requests of all autoscalers to that service may wait together |
| autoscaler allowance | 5 s, refilled completely in 60 s | what one autoscaler's requests to that service may wait. One that goes by [the CPU](cpu.md) has another 5 s for its second question, right after the promotion of a blue-green release |
| reserve | 1 s of the fleet allowance for each worker | what an autoscaler leaves to the others after a request that ran out of its deadline, until one of its requests ends in time (not for the recorded demand) |
| minimum | 0.25 s | with a shorter deadline than this the request is not sent |

A request's deadline is the smaller of the autoscaler's own allowance and its worker's share of the fleet allowance: what
is left of that, divided among the workers that are not waiting already. It is booked before the request is sent, and
what the request did not need is given back. All requests to one service together therefore wait, in any
window of `T` seconds, at most `5 s + T/6` for each worker: 10 s of its 30 in a 30-second round that starts with a full
allowance, and 5 s per 30 seconds for as long as the service stays slow or silent (plus at most each worker's overrun of
one deadline, which is charged and repaid before the next request is sent). This holds for any number of autoscalers and any
mix of slow answers, slow error statuses and requests that never answer; the forecasting service and the metrics backend
each have their own allowance, and requests for the [recorded demand](#evidence-from-the-recorded-demand) have a third,
so together they are bounded by three times that. The autoscaler's own allowance and the reserve keep an autoscaler whose requests hang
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

**What these figures are, and are not.** They are a declared policy, fixed in this version, and no cadence guarantee. The
Helm guide says [how many autoscalers](helm.md#how-many-autoscalers) one installation served in a measurement. With more
of them, or with slower answers, some requests of a round are not sent: the bound is kept at the price of forecasts
(reactive decisions) or measurements (holds) for those autoscalers in that round. More workers help when the metrics
store is slow. They do not make the forecasting service faster, which computes one forecast after the other.

The bound covers these two services only. A reconcile also waits for the Kubernetes API, bounded per reconcile and not
across the fleet: reading the autoscaler itself past the operator's cache (5 s, with `behavior.centralForecast`), reading
the target itself when it is an Argo Rollout, its ReplicaSets and its pods (3 s each), the coexistence check (10 s), the
identity guard before a write (5 s), the scale write (10 s) and every status update (10 s each). A slow API server
therefore holds up as many autoscalers at a time as there are workers, each by up to those figures.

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
a shorter delay, and that only some of the pods are measured: the rate then reads too low
([a guard that counts the pods](#a-guard-that-counts-the-pods)).

**The value** has to be a number from 0 on. The operator takes nothing else: the count is held, and `TelemetryAvailable` says
what is wrong with it. If a part of your query can fall below 0, for example a backlog, write `clamp_min(x, 0)` around it. A
division by 0 gives infinity, and 0 / 0 gives `NaN` with Prometheus and no answer at all with VictoriaMetrics.

**A counter of an ingress controller, a gateway or a mesh** has its own labels, and each counts something else. For ingress-nginx,
Traefik, Envoy Gateway and Linkerd the queries are written and tried: [The request rate from a gateway](gateways.md).
For consumers of Kafka and RabbitMQ: [Applications that take their work from a queue](workers.md). For an application without any
counter: [The CPU that it uses](cpu.md).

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

#### A guard that counts the pods
The guard above notices when no pod at all is measured. When only some are missing, the rate is too low, and after the
stabilization window the operator removes pods that are needed. That can happen in two ways:

- **Several Prometheus servers share the pods (shards), behind one Thanos Query.** When one of them is lost, Thanos Query
  answers with the pods of the others after some seconds, without an error.
- **The scrapes of some pods fail for a long time:** a network policy stops them, or a node cannot be reached.

If one of these can happen to you, add a third line that compares the pods that were scraped with those that are ready:

```promql
sum(rate(http_requests_total{namespace="shop",service="web"}[2m]))
  and count(last_over_time(http_requests_total{namespace="shop",service="web"}[30s]))
  and sum(max by (pod) (last_over_time(up{namespace="shop",service="web"}[30s])))
      >= 0.7 * max(min_over_time(kube_deployment_status_replicas_ready{namespace="shop",deployment="web"}[2m]))
```

When fewer than seven of ten ready pods were scraped in the last 30 seconds, this answers nothing, and the count is held.
When fewer are missing, the rate is too low by what they get: a tenth of the pods, a tenth of the rate, if all get about the
same. After the pods can be scraped again, the rate stays too low for as long as the range of the first line. With the default
settings no pod goes for that: a scale-down needs more time.
`up` is 1 for every scrape that worked, under the labels of that scrape. **Does Prometheus read two ports of each pod?** Then
name the one with this counter in `up`, for example `endpoint="metrics"`. The second number comes from
kube-state-metrics, which the usual Prometheus charts install; both have to be in the store that the operator asks. `[30s]`
is two scrape intervals, as above. New pods count two minutes after they became ready, because Prometheus needs a moment to
find them. For the counter of a gateway, ask for [the pods of the gateway](gateways.md#a-gateway-with-several-pods) in both
places. With VictoriaMetrics, the first line is the one of the second form.

#### A store that is always behind
A store that gets its samples by remote write can be some seconds behind all the time. `time() - max(timestamp(x))` is
the age of the newest sample; the smallest of a few answers is the delay. Prometheus' engine then computes the rate from
an incomplete range, and it reads too low by about the delay divided by the range. Up to half a scrape interval hardly
matters. From two scrape intervals on, the guard holds the count for good. For a longer delay, 30 seconds here, there
are two ways:

| | Query | What it costs |
|---|---|---|
| Ask for the time before the delay | `sum(rate(x[2m] offset 30s)) and count(last_over_time(x[30s] offset 30s))`; with VictoriaMetrics `sum(rate(x[2m] offset 30s) * clamp_max(lifetime(x[2m] offset 30s) / 105, 1)) and count(last_over_time(x[30s] offset 30s))` | A change is seen 30 seconds later. |
| Take a long range | `sum(rate(x[5m])) and count(last_over_time(x[1m]))`: the range at least ten times the delay, the guard's time the delay plus two scrape intervals | A rise is seen in full only after the whole range, and the rate stays up to a tenth too low. |

**VictoriaMetrics hides a delay by itself.** It answers a question about now for 30 seconds ago, unless its flag `-search.latencyOffset`
says another time. For an autoscaler that is long: in a rise it is half a minute in which nobody asks for pods. So the operator asks for
five seconds ago (`latency_offset=5s`), whatever the store is set to. That is enough for samples that need a second or two on their way,
and only a delay beyond these five seconds counts there. Versions before v1.85.2 do not know the parameter and go on answering as they are
set. The query for the delay, above, does not show one of up to 30 seconds there, unless you add `nocache=1` to its address ("Disable
cache" in vmui).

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
time out. (Without a load test: [for a queue](workers.md#choose-the-numbers), and [for the CPU](cpu.md#1-create-the-autoscaler).)
Measure it on one replica with the production resources (CPU and memory requests and limits, concurrency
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

With engine `statistical`, the default, the operator uses the forecasting service's contract v2 (`POST /v2/predict`,
`window-max-rps/v1`). The older engine has the v1 forecast. The service forecasts the **peak request rate
over a fixed future window** `W = {t+Δ, ..., t+L}` (Δ the grid, `t` the current grid origin, `L` the lead) and, once it
has the evidence, a calibrated **upper bound** `U` of that peak, in requests per second. The operator:

1. **Chooses the lead.** Startup budget `D`: the 90th percentile of measured starts plus 25 % once 20 completed starts
   exist in the last 7 days, otherwise `behavior.startup.fallbackDelaySeconds`; at least `minimumDelaySeconds`; and a
   start still pending for longer than the budget becomes the budget. A measured start is **pod creation to Ready** of a
   pod of the target's current ReplicaSet (controlled by the Deployment, at its revision, with its pod template) that
   never restarted **and that the operator watched start**: at its look before, usually a minute ago, the pod had not been
   Ready yet, or had not been created yet. So a pod that is Ready within seconds counts too. A pod that was there already
   when this process first looked (after an operator restart or a leadership change) gives no sample, and neither does a pod
   that lost readiness and recovered: a pod's `Ready` condition keeps only its latest transition, which says nothing reliable
   about the first. Nor does a pod that dropped out of the selector for a while, because somebody had changed its labels, and
   is back, when it was created more than a minute before that look (clocks differ) or took longer than the time since then.
   A sample is never too short, and too long by no more than about the time between two looks. (Two rare pods are measured
   wrongly, by their recovery. One is Ready for a second or two between two looks, and then not for long. The other one was
   younger than a minute at the look that missed it, and has recovered since.) Until 20
   watched starts exist the configured fallback applies. The newest 40 of them are the measure; of pods created in the
   same second the higher UID counts as the newer one. `status.prediction.startup.starts` lists them with the UIDs of their
   pods, so another operator process goes on from them, and no pod counts twice. Only Ready pods count as serving, and pods
   of other owners or older ReplicaSets that share the selector are ignored. It does not include the time from the scale
   request to the pod's creation, which the actuation allowance `A` covers
   (`status.prediction.startup.measures: podCreationToReady`); the configured fallback should cover
   the whole scale request to Ready. When the current ReplicaSet cannot be identified with certainty, nothing is
   measured and the fallback applies. A new current ReplicaSet (a rollout) discards the samples. What is different for an
   Argo Rollout stands [above](#an-argo-rollout).

   **A pending start is a pod that has never been Ready** (`status.prediction.startup.pendingSeconds`, its age since
   creation). A pod that was Ready and is not Ready now (a failed readiness probe, a restarted container) is a
   readiness loss, not a start; a terminal pod (`Failed` or `Succeeded`, for example an evicted pod that stays listed
   until pod garbage collection) and a terminating pod are not starts either. None of them changes the budget or the
   lead. The operator decides this per pod from what it saw itself. After an operator restart it still knows that the
   pods in `status.prediction.startup.starts` were Ready, and for the others it goes by the pod's status. That
   status is **not a readiness history**: it holds one transition time per condition. The operator makes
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
   `prediction.minLeadSeconds` (default 600). The minimum only lengthens the forecast window; the startup budget `D` in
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
   cutoff, an issue time and an origin not ahead of its clock, and the remaining window.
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
5. **Checks the forecast once more immediately before the write**, on its clock, after the fresh scale read and the
   identity check: a decision that used a forecast is not written (`guard_abort`, verdict `DeadlinePassed`) when its window
   is no longer actionable, when its evidence has become too old, or when the clock shows an earlier time than it did for
   the decision, by however little. The next reconcile, seconds later, decides anew. The verdict in step 3 also uses the
   time after the request, not the reconcile's start.

The decision ledger records `forecast_contract: window-max-rps/v1` and a `v2` block per decision: `issuance_id`,
`decision_origin`, `valid_until`, `cached`, the service's `trust_state`, `service_reason` and `service_eligible`, the
operator's `accepted` and `verdict`, `base_window_max_rps`, `upper_window_max_rps`, `capacity_rpm_per_replica`,
`predictive_replicas_uncapped`, `predictive_extra_allowance`, `predictive_replicas` and `predictive_cap_binding`,
`request` (`answered`, `cached`, `timeout`, `not_sent`, `failed` or `none`: what became of this decision's request), the
lead and the startup budget. The capped value is a budget, not the quantile: both are kept. When step 5 has stopped the
write, `accepted` is false, and the line still says how the decision was formed. Metrics:
`predictive_autoscaler_predictive_extra_replicas`, `predictive_autoscaler_predictive_capped` and
`predictive_autoscaler_prediction_gate{phase}`; `predictive_autoscaler_predicted_rpm` shows `U` (in requests per
minute) when a v2 forecast was used.

**Scheduling.** v2 decisions are anchored to the grid origins that are multiples of the decision interval `C`: one per
interval, starting one second after its origin, however long the one before took. Only an operator process's first
decision for an autoscaler can start in the middle of an interval. With `C` = 120 on the 60-second grid that may be an
odd minute; all later decisions are in even ones. A reconcile triggered in between (a status update, a watch event)
decides nothing and keeps that start. Only a write that failed, or that was stopped (`guard_abort`), is decided again
sooner, and so is a decision after which the replayed evidence could not be published.
When the operator's clock is set back, the next reconcile decides at once: it does not wait until the old time is
reached again.

Reading the target's ReplicaSets and pods needs `get`/`list` on `replicasets` and `pods` where the operator scales (the
chart grants them with the write bindings). Where it may not read them, `ScaleOutBlocked` is `Unknown`
(`PodsUnreadable`); where the current ReplicaSet is uncertain, `Unknown` (`OwnershipUnresolved`); in both cases no start
is measured and only the configured budget applies. With [`metrics.cpu`](cpu.md) the pods have to be read for the capacity,
too: from the third decision in a row on for which they cannot be, the count is held.

### Central forecast (preview)

With `spec.behavior.centralForecast` the predictive term is the forecast's **central** value (`base_window_max_rps`)
instead of its upper bound `U`, under the same predictive-extra cap. The defaults of `spec.prediction` fit it. The API
server refuses it with `prediction.engine: legacyLstm`, and with a `prediction.sampleIntervalSeconds` or
`prediction.updateIntervalSeconds` above 120. It also needs `prediction.families: [seasonalNaive]` and
`prediction.historyDays` of 9 or more (14 when absent): with other values it cannot be judged, and is not used. The bound's
coverage trust does not apply to the central value. It has evidence of its own:

- Soon after every midnight UTC the operator **replays the demand that your metrics store has recorded**
  ([how](#evidence-from-the-recorded-demand)). Two **virtual fleets** go through the last days with the operator's own
  decision rule: one never uses a forecast, the other always uses the central one. A virtual pod becomes ready one pod start
  time after its scale-up. The virtual fleets write nothing.
- Per UTC day this adds up the **shortage saved** (demand above ready capacity, in replica-seconds) and the **extra
  replica-time** of the fleet with the forecast. Both can be negative. The last minute before midnight is left out, because
  its rate is measured on the next day. So a whole day has 86,340 seconds with a decision every minute.
- After more than five minutes without a recorded rate nobody knows what the two would have done meanwhile. So the pods
  that the fleet with the forecast has more count as just started: they cost from the first new rate on, and can save
  something only when they are ready again. Like the operator, both fleets then wait a new scale-down window before they
  remove a pod.
- A day is **known** when it was measured for at least 90 % (77,760 seconds). It is **evidence** when it is known and had a
  forecast for at least half of the day (43,200 seconds). The first day of a new workload is no evidence: there is no day
  before it to forecast from. A rate of zero is a measured one: when the counter was already there for a week and the first
  requests come today, the days before are evidence too. Then the forecast can be in use on the third day of traffic instead
  of the fifth, after one day on which it was compared with real requests.
- **The verdict of a UTC day** comes from the seven days before it, in this order:

  1. Fewer than three of them are evidence: `EvidenceCollecting`.
  2. Yesterday is not known: `EvidenceCollecting`.
  3. `shortageCost × shortage saved` is not more than the extra replica-time, both added up over the days that are evidence
     and every other day on which the forecast lost: `NoNetBenefit`. So what it saved counts only on a day that is
     evidence, and what it lost on every day, however little of that day is known.
  4. Yesterday alone lost more than 1 % of its replica-time without the forecast: `NoNetBenefit`.
  5. Otherwise `NetBenefit`: the forecast may be used today.

  A week holds one of every weekday, so a quiet weekend, for which yesterday's demand is the wrong forecast, does not keep
  the forecast out on Tuesday. And a forecast that turns bad is not carried by its good days: it is out on the next one.
  The verdict holds until the next replay. So for the first minutes after midnight UTC it is still the one of the day
  before, but no longer than until 01:00: when no replay succeeds until then, the forecast is out until one does.
- **The operator also watches the forecast itself.** It lets two such fleets decide beside your Deployment, minute by minute
  and with the forecasts that really came, and adds up the present day (`live`). When it saw yesterday for at least 90 %,
  and the forecast lost more than 1 % there, the forecast stays out today, whatever the replay says. This happens when
  forecasts fail to come just when they would help, or when your store changed its data afterwards. It can only keep a
  forecast out, never let one in.
- **There is a limit for one day.** While the forecast has cost more than it saved since midnight UTC, `extra −
  shortageCost × saved` in this comparison, by more than 5 % of yesterday's replica-time without a forecast, it is out:
  `NoNetBenefit`, and the message has the numbers. The virtual fleet with the forecast goes on, so the forecast is in use
  again on the same day when that fleet has saved enough. So as a rule a wrong forecast costs on one day about 5 % more than it
  saves, and the minutes until its last pods have left. It can be more:

  - The forecast is out for some hours and then in use again: what the virtual fleet saves in those hours, your Deployment
    does not.
  - Its pods are not Ready, and hold the scale-down until they are.
  - Something else has a say in the count before the forecast's pods have left, such as a restart of the operator or a failed
    write ([decision rule](#decision-rule)). Then those that the headroom covers stay until the demand falls. With five pods,
    one more costs 20 % on every day.
  - The comparison does not see the whole day. It leaves out outages, times without a rate and times in which the operator is
    away. With other settings it begins again.

  The verdict of the next day is formed as above. When the operator's clock has jumped, it does not know what the forecast has
  cost: then it is out until the operator has watched a day anew
  ([after a jump of the clock](#evidence-from-the-recorded-demand)).
- **The pods of a forecast leave with it.** While the evidence keeps the forecast out, because the day is not allowed or the
  limit is reached, the scale-down headroom keeps no pod that only a forecast has added ([decision rule](#decision-rule)).
  They leave after the usual waits, within minutes. A forecast that is only missing takes none along: that says nothing
  against the last one. Neither does an outage: the rate says nothing about the demand then. And a pod stays that may be there
  for another reason, because something else has had a say in the count since the forecast added it. The decision rule lists
  what that can be. The virtual fleet with the forecast uses every forecast that comes, so in the evidence they always stay as
  long as the headroom says, and count against the forecast.
- `status.centralForecast` shows [the days](#the-evidence-in-the-status), whether the forecast is in use and why. Beside
  the three reasons above there are `NotReleased`, `ForecastMissing`, `RateUnavailable`, `DeadlinePassed`, `NotEvaluated`
  (the target is paused, not there or in another namespace, a Rollout cannot be read, there is no lead, the configuration
  is incomplete, the query is invalid, or forecasting is switched off) and `CadenceTooSlow` (decisions more than 150
  seconds apart). The ledger has `v2.central`.
  While evidence is collected, the message lists how much of each of the last three days was measured and which of them
  lacked forecasts. It also says when only yesterday is not known, or when it was yesterday alone that lost.
- **The evidence is in the status**, so it survives a restart of the operator, a pause of the target, a time without a
  lead, an invalid query and `prediction.enabled: false`. No restart brings back a verdict that a replay has replaced:
  the old days leave the status before the operator asks for the recording, and the new ones are there right after the
  answer. An operator that ends in the seconds between the two leaves none: the next one asks for the recording with its
  first forecast, and uses no forecast until it has the answer. A change of the target, the query, the forecast
  settings, `behavior.startup`, the decision interval or any policy field drops the days, and the recorded demand is
  replayed for the new settings with the next forecast. Only the outages stay. A lead that grows with a slow start and
  comes back drops nothing, and neither does a change of `shortageCost`: the same days are judged at the new price. When
  `behavior.centralForecast` is removed, everything is forgotten, the outages too. So it is when the autoscaler is
  deleted and created again under its name, unless a backup restores its status with it.
- **A new pod template starts the measured start times again.** Until 20 starts of its pods were measured within seven
  days, `behavior.startup.fallbackDelaySeconds` applies, for the lead and for the virtual pods of all days that are
  replayed meanwhile. So keep it close to what your pods take. The longer the virtual pods take, the more the forecast
  seems to save: with a fallback that is far too high, a forecast that does not pay may be let in. The first replay with
  the measured time judges all days anew, usually on the next morning. With fewer than 20 starts in seven days, or between
  two releases, the fallback always counts. Without a fallback there is no lead until then, and nothing is replayed. A
  restart of the operator changes none of this: it goes on from `status.prediction.startup.starts`.
- **The operator has a switch for all of them**: `CENTRAL_FORECAST_USE=enabled`, which the chart sets unless
  `operator.useCentralForecast` is `false`. Without it no decision uses a forecast: the evidence is only collected, every
  message says so, and the reason is `NotReleased` once the evidence is positive.

This limits what a bad forecast can cost; it does not prove a forecast right, and shortage is a capacity proxy, not
latency. `shortageCost` is a business decision: 120 says that being one replica short for a minute is as bad as keeping
one spare replica for two hours.

#### Evidence from the recorded demand

Your metrics store already holds the workload's demand, so the evidence need not wait for days to pass. The forecasting
service returns the recorded rates and, for every past grid step, the central forecast it would have issued then
(`POST /v2/history`). The operator runs both through the two virtual fleets, with decisions in the same minutes as live. No
past forecast reads a later sample, and time without a recorded rate is not compared.

Four complete UTC days before today are enough: three days of evidence and the day before them, because the first day has
no yesterday to forecast from. With eight or more the whole week counts. The evidence is there right after the decision with
the first forecast, and the next decision goes by it.

**Every replay begins anew.** It goes through the last `prediction.historyDays` days, from the first midnight UTC in them,
with forecasts from the second one on. Its seven complete days before today are the evidence. Nothing is kept from the
replay before. The evidence is what your store has given, with the start times (above) and the outages (below) that the operator
knows. So it makes no other difference whether the operator was away or restarted, whether the query was invalid for a
while, or at which hour the replay is made. A day that your store gets or corrects later is another one in the replays after
the forecasting service has [read it again](#what-the-statistical-service-reads-from-the-metrics-store), within a day. One
that it loses stays as it was read. Let the store keep at least `prediction.historyDays` days all the same: an autoscaler with a
query that is new to the service begins with what is there.

**An outage that the operator saw** is not compared, and both virtual fleets hold. It begins when a quarter of the pods or
more were Ready and are not now, or are gone, and lasts until fewer than a quarter are missing. The new pods of a scale-out
begin no outage before they were Ready once; in one that goes on they are missing until they are. A target without pods is
in an outage, too: one that somebody scaled to 0, or whose Deployment is gone. (When the operator has seen neither a Ready
pod of the target nor the target at 0, a Deployment that is not there only has a wrong name. That costs nothing: with the
right one all recorded days count. But when you change a right name, or the namespace, to a wrong one, the time until you
correct it is an outage for the operator.)
An outage counts from the operator's look before it to its look after it, also when the operator was away at one end, the
query was invalid or forecasting was switched off. The recording has the low rate of the outage, as if the demand had
fallen: the virtual fleets shrink, and are short when the pods are back, which looks like something the forecast saved. So
the days are replayed twice, without the rates of the outages and with them, and of every day the smaller saving and the
larger cost count. **What is recorded in an outage can only keep the forecast out**, never let it in. What a wrong
forecast cost in that time is known only as far as the low rate shows it. For you this means:

- A day with an outage of up to about 2.4 hours still counts. After a longer one the day is not known, and the forecast
  stays out on the next. It needs three days of evidence in the week all the same.
- **A Deployment that is at 0 over the weekend** has its forecast on Wednesday, Thursday and Friday at most, when it is
  taken down on Friday evening and brought back on Monday morning, both in UTC: Friday, the weekend and Monday are not
  known. One more day at 0 in such a week can keep the forecast out for a week.
- After an outage a forecast that only just pays may stay out for up to a week.
- With few pods a single one that restarts is an outage, and so is a release that replaces a quarter of the pods at a time.
  These last minutes and change little, **but not at the time of the daily rise**: what the forecast saves then is not
  seen. When it is so on every day, with a release every morning or with pods that fail their probes under the load of the
  rise, the forecast stays out for good. The message of `NoNetBenefit` says how many minutes of the week are listed as
  outages. Release at another time, or raise `minReplicas` so that the pods hold until the new ones are ready.
- Outages stay in the status when you change the settings, the target or the query, for they may be in the new recording
  too. The list has at most fifty entries. Of more, the oldest is dropped when it ended more than nine days ago; otherwise
  the last 49 stay as they are, and all before them become one. With more than about sixteen a day that is less than three
  days, and there is no evidence any more.

**When it asks.** With the first forecast, after a change of the settings, once every UTC day (from 00:05 on, later with a
longer `prediction.settlementSeconds`) and for a new `shortageCost`. It asks after a decision was applied and published, or
its write has failed, so that decision never waits for it, and within a
[wait allowance](#waiting-for-the-forecasting-service-and-the-metrics-backend) of its own, so it uses up no time that
forecasts need. After a failure it asks again ten minutes later, after further failures 20, 40 and 80 minutes later, and
then every two hours. It waits while a pod has been starting for longer than the startup budget: the lead then plans with
the age of that pod, which says nothing about the past days. The metrics store does not notice a replay: the service has
these days [in memory](#what-the-statistical-service-reads-from-the-metrics-store) for its forecasts.

**After a jump of the clock the forecast stays out until the operator has watched a whole UTC day anew.** When the operator's
clock jumps by more than three minutes, ahead or back, somebody has set it, or its machine was asleep. The operator cannot
tell which time was right, so it does not know what the forecast has cost today and yesterday. Its own comparison (`live`)
begins anew, and the forecast is out (`EvidenceCollecting`) until this comparison has at least 90 % of yesterday. As a rule
that is so from the second midnight UTC after the jump on. `clockJumped` in the status says when it was.

- An operator that is started again, or on another node, only knows when the last look was. When its clock is more than three
  minutes behind that, it has jumped. When it is ahead, the operator was away, as far as it can tell. So let your nodes keep
  the same time (NTP).
- Jumps of up to three minutes do not count, however many there are.
- An operator that is away for more than a tenth of every day never has such a day. After a jump its forecast stays out,
  until you change a setting of the forecast, or remove `behavior.centralForecast` and set it again: then the operator begins
  anew.
- When the clock goes back by more than three minutes, or to a time before the end of the last replay, that replay is
  forgotten as well. On a clock that was ahead it may take a day for complete that is not over, or be about a day that has not
  begun. The operator asks again with the next forecast, whatever failed before. The message says so, and after a failed
  request why it failed and when the next try is due.

**What stays unknown, and what this cannot see:**

- **An outage that nobody saw is low demand in the recording**, and can make the forecast look better than it is: one before
  the autoscaler existed, one that began and ended while the operator was away, one that was seen on a wrong clock, or one
  that the readiness of the pods does not show, as with a broken ingress or network in front of them. The store does not say
  how many pods were Ready. The same holds for outages that were forgotten because you removed `behavior.centralForecast`
  and set it again: to stop using forecasts for a while, set `prediction.enabled: false` instead.
- **A Deployment that is at 0 replicas for more than a tenth of every day never becomes known**, whatever your store has for
  that time: nobody served the demand then. So its forecast is never used.
- **A replay takes every forecast as if it had come in time.** When some do not come, the forecast saves less than the
  replay says. What the operator watched itself keeps it out after a day that lost because of that, and on the same day once
  the limit is reached.
- **An operator that restarts often**, every ten minutes to every hour, sees less of what the forecast saves than there is
  when it watches the forecast itself, for it does not know which virtual pods were starting. That can keep a good forecast
  out on the next day, or on the same one.
- **What the operator watched itself is forgotten** with other settings. A forecast that only this kept out is in again
  then.
- **An operator that is started on a wrong clock does not always know that.** When that clock shows a later time than the last
  look, it seems that the operator was away. It is so with every clock that is ahead, and after a long absence with one that is
  behind. Until the clock is put right the operator goes by the day that it shows, and a forecast that has cost too much on the
  right day can be in use. When the clock is put right while no operator runs, what was compared on it goes on counting for the
  wrong day, for a day or two.
- **A clock that stays wrong after a jump is taken for right**, too, as soon as the operator has watched a day on it. And a
  clock can be wrong without any jump, when it is put right slowly or when a paused virtual machine wakes with its old time.
- **While the clocks of the whole cluster and of the metrics store are wrong together, the store records the demand at wrong
  times**, and nothing in it shows that. A day can then lack some of its hours, or have hours of another one, and count all
  the same. An operator that is started only after the clocks were put right may not notice that they were wrong: a replay
  that was made on them then stays until the next one is due.
- **An outage that the operator sees while its clock is days ahead** is listed up to that date, for eight days at most. When
  these days come they are not known, and the forecast stays out.

**What it needs.**

- A first forecast, and so a startup budget: `behavior.startup.fallbackDelaySeconds` until enough starts are measured.
- A decision at least every 150 seconds: the intervals above.
- `prediction.families: [seasonalNaive]`, the default: only this forecast can be recomputed for past days.
- `prediction.historyDays` of 9 or more: the week, the day before it and the present one. The default of 14 gives a report
  of nine judged days.
- A query that gives for a past time what it gave then. Aggregations, arithmetic and functions over a fixed window do,
  for example `sum(rate(x[2m])) and count(last_over_time(x[30s]))`, and so does `offset 30s` after a selector or its
  window. A negative `offset` or one of a whole expression, `@`, `smoothed`, and MetricsQL's `range_*` and `running_*`
  functions do not. Nor does what depends on how the query is asked: a window without a length or a step of its own
  (`rate(x)`, `rate(x[5i])`, and `max_over_time(rate(x[1m])[30m])`, which needs `[30m:1m]`), and one of only a part of
  what the function gets (`rate(x[1m] + y)`). A function or keyword the operator does not know is refused as well, and so
  are `delta` and `idelta`, which are for gauges: take `rate` or `increase`. (Right after a gap in the samples
  VictoriaMetrics can answer another number for a past time than it did then, for a minute or two. Prometheus does not.)

Without a replay there is no evidence, and the forecast is not used. The message of `EvidenceCollecting` says why, and
after a failed request when the next one is due:

| `no replay of the recorded demand: ...` | What to do |
|---|---|
| `only the seasonal-naive forecast can be replayed` | Remove `prediction.families`, or set it to `[seasonalNaive]`. |
| `spec.prediction.historyDays is N and a replay needs at least 9` | Remove the field or raise it. |
| `the query uses "..."` | Rewrite that part of the query. |
| `the forecasting service is older than the operator` | Upgrade the forecasting service. |
| `the forecasting service did not answer in time`, `the time a decision may wait for the forecasting service was used up` | Nothing if it passes. Otherwise the query is slow in your store, or the service has too little CPU: [expensive queries](#what-the-statistical-service-reads-from-the-metrics-store). |
| `DataUnavailable`, `StateUnavailable`, `IdentityMismatch`, `LeadInsufficient`, `RequestRefused`, `ForecastRejected`, `AutoscalerLimitReached` | The same failures as for a forecast; the operator's log has the detail. |

#### The evidence in the status

An autoscaler that was created on 2026-12-25 at 09:00, seen the next morning. At 18:00 half of the pods were out for 30
minutes (invented numbers, some fields left out):

```yaml
centralForecast:
  inUse: true
  reason: NetBenefit
  lastLook: "2026-12-26T10:15:00Z"
  days:                                  # the seven complete UTC days before the last replay; here the last two
  - date: "2026-12-24"
    shortageSavedSeconds: 5700
    extraReplicaSeconds: 63000
    measuredSeconds: 86340
    forecastSeconds: 86340
    replicaSeconds: 431700
  - date: "2026-12-25"
    shortageSavedSeconds: 5160
    extraReplicaSeconds: 60900
    measuredSeconds: 84540               # a whole day has 86340; the 30 minutes of the outage are missing
    forecastSeconds: 84540
    replicaSeconds: 422700
  live:                                  # yesterday, from 09:00 on, and today up to now, as the operator compared them itself
  - date: "2026-12-25"
    shortageSavedSeconds: 2700
    extraReplicaSeconds: 37500
    measuredSeconds: 52140
    forecastSeconds: 52140
    replicaSeconds: 260700
  - date: "2026-12-26"
    shortageSavedSeconds: 2400
    extraReplicaSeconds: 25200
    measuredSeconds: 36900
    forecastSeconds: 36900
    replicaSeconds: 184500
  outages:
  - {from: "2026-12-25T18:00:00Z", until: "2026-12-25T18:30:00Z"}
  virtualReplicas: 5
  virtualReplicasWithForecast: 6
```

- **`days[]`** is what the verdict is formed from: `shortageSavedSeconds` (negative: the forecast's fleet was short of
  more), `extraReplicaSeconds` (negative: it needed less), `measuredSeconds`, `forecastSeconds` (the part of them with a
  forecast) and `replicaSeconds` (the replica-time without the forecast), in whole numbers that are rounded against the
  forecast. While the operator asks for the recording, for some seconds a day, `days` and `history` are missing. Then the
  new ones are there, or the old ones again when no answer came. Until the next decision `inUse`, `reason` and `message`
  still speak of the days before.
- **`live[]`** is the present day and the one before it, as the operator compared them itself. What it missed is missing
  there, and after a longer interruption older dates stay until it compares again. It lets no forecast in; it only keeps
  one out on the day after a day that lost, and today while it has cost too much.
- **`clockJumped`** is when the operator's clock [has jumped](#evidence-from-the-recorded-demand), by the time that it showed
  right after that. `live` has begun anew then. The forecast is out until `live` has at least 90 % of yesterday, and then this
  field goes. As a rule it is not there.
- **`outages[]`** are the times in which it saw the target in an outage, at most 50. Of more, the oldest is dropped when it
  ended more than nine days ago. Otherwise the two oldest become one, with the time between them, so the first entry can be
  much longer than any outage was. `inOutage: true` means that the last one goes on.
- `lastLook` is the operator's last look at the target, whatever it decided then. `servedReplicas` is how many pods would be
  Ready then if none had gone (the most that were, but no more than the count then or since): so pods that are gone are
  found. `virtualReplicas` and `virtualReplicasWithForecast` are the counts of the two fleets beside your Deployment. After
  a restart the operator goes on from these. `publishedBy` is an id that each operator process makes for itself. What a
  process remembers beyond the status counts only while the last status is its own. `basis` is a fingerprint of the settings
  that the days are about, and empty before the first usable lead.

[Adding the days up](predictive-scaling.md#5-read-the-status) takes one command.

**The report.** `status.centralForecast.history` says what the forecast would have done on the recorded days. It is there
in Recommend mode too, and on an operator that does not release central forecasts. `summary` is one sentence, for
example (invented numbers):

```
9 judged days up to 2026-12-24: the forecast would have been allowed on 7; shortage 1204 -> 311 replica-minutes, replica-time +2.9 %; used on every judged day it would have paid from a shortageCost of 14 on
```

- A **judged day** is a known UTC day with at least three days of evidence in the week before it and a known day right
  before it. Each day is judged on those days alone, as live, so the report has no hindsight.
- The shortage is given without the forecast and with it. The forecast counts only on the days it was allowed, and there
  not while it had cost too much since midnight. While it is not used, the pods that it has added leave. Live some of them can
  stay longer, because the replay knows only the rule and not what else holds your Deployment.
- The last part is the break-even price: from this `shortageCost` on, the forecast would have saved more than it cost,
  had it been used on every judged day. It is left out when it saved nothing.
- `too little to judge: ...` says how many of the days are known and what a judged day needs.
- `days[]` has one entry per UTC day of which something was compared, the current one included: `reason` (the verdict for
  the day), `measuredSeconds`, `forecastUsedSeconds`, and `shortageSeconds` and `replicaSeconds`, each without the forecast
  and `...WithForecastSeconds`.
- `from` is the first recorded rate and `to` the end of the replay; `shortageCost` and `startupDelaySeconds` are what it
  was judged with.
- The report's days are the ones of the evidence and those before them. But in the report the forecast is used only when it
  is allowed, and in `status.centralForecast.days` always. The verdict takes the latter.

**What a replay assumes.** It applies today's capacity, bounds, caps and startup delay to every past day. It reads
settled samples, also those that were stored late, while a live decision reads the rate seconds after it was scraped, and
it knows no failed or late forecast. In it no scale-down is held for pods that are not Ready, except in an outage that the
operator saw. None is held for a halted release or another writer, and every write succeeds. The recorded demand is traffic
that was served, so a past overload shows only what got through. The demand is selected by the query, so an earlier Deployment
of the same name counts too. The time of an outage that the operator saw is left out of the report; one that nobody saw counts
as low demand. And a `shortageCost` chosen after reading the report is fitted to its days: decide first what a shortage costs
you.

## Operator environment
| Variable | Default | Purpose |
|---|---|---|
| `ML_API_URL` | `http://ml-api-service.ml-engine.svc.cluster.local:8000` | Forecasting service. |
| `PROMETHEUS_URL` | `http://vmselect-vmst.monitoring.svc.cluster.local:8481/select/0/prometheus` | Prometheus-compatible query endpoint (any Prometheus API works); slashes at its end are ignored. `VICTORIAMETRICS_URL` is still read as a deprecated fallback. |
| `FORECAST_LOG` | unset | Path of the append-only forecast/decision ledger (JSONL). The chart sets it with `operator.forecastLedger.enabled` ([The decision ledger](helm.md#the-decision-ledger)). |
| `WATCH_NAMESPACES` | all | Comma-separated namespaces to watch. |
| `ML_API_TOKEN_FILE` | unset | A projected service account token for the forecasting service's audience, read on every request and sent as `Authorization: Bearer`. With it set, `ML_API_URL` must be https, and a missing or empty file sends nothing (forecast status `auth_misconfigured`, reactive rule). |
| `ML_API_CA_FILE` | unset | The forecasting service's CA bundle. It is reloaded when it changes (checked at most every 60 s); a configured file that is missing or invalid sends nothing. Redirects are never followed. |
| `PROMETHEUS_AUTH_DIR` | unset | A mounted Secret with the key `token` (sent as `Authorization: Bearer`), or the keys `username` and `password` (basic authentication). Read for every query. Anything but one usable credential sends nothing: the rate is unavailable and the count is held. |
| `PROMETHEUS_CA_FILE` | unset | The private CA of an https metrics store, read for every query; the system roots are then not trusted. Without it they are, as they were when the process started. A missing or invalid file, or an http `PROMETHEUS_URL`, sends nothing. |
| `PROMETHEUS_HEADERS` | unset | A JSON object of plain request headers for the metrics store, such as `{"X-Scope-OrgID": "team-a"}`. |

The chart sets the `PROMETHEUS_*` variables alike for the operator, the forecasting service and the trainer
(`prometheus.*`, see [helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca)).
With `PROMETHEUS_AUTH_DIR` or `PROMETHEUS_HEADERS` set, the operator follows no redirect from the metrics store, and none of
its errors quotes anything that came back, because that may repeat the request. The forecasting service and the trainer
never do either. All three refuse user information in `PROMETHEUS_URL` (`user:password@`), and all three speak HTTP/1.1
to the store.

## Forecasting service
The chart sets these for you. They hold for the services of both engines, except where one is named.

| Variable | Default | Purpose |
|---|---|---|
| `PROMETHEUS_URL` | the in-cluster VictoriaMetrics address | Prometheus-compatible query endpoint for the history; slashes at its end are ignored. `VICTORIA_METRICS_URL` is still read as a deprecated fallback. |
| `PROMETHEUS_AUTH_DIR` / `PROMETHEUS_CA_FILE` / `PROMETHEUS_HEADERS` | unset | Access to the metrics store, with the same rules and messages as for the operator above; also for the trainer. Redirects are never followed. |
| `MODEL_DIR` | `/app/models/trained` | Engine `legacyLstm`: model store (artifacts `lstm_<key>.pkl` + `.meta.json`). |
| `COLD_START_CRONJOB` | unset | Engine `legacyLstm`: without any compatible model at startup, create one Job from this CronJob. Unset = never (a local run or a test cannot create Jobs). |
| `FORECAST_ADMISSION` | `16` | Concurrent forecast jobs; beyond that the service answers 503. The chart sets two for each of the operator's workers, at least 8: a request that the operator has given up holds its place until it ends. |
| `FORECAST_INFERENCE_SLOTS` | `2` | Engine `legacyLstm`: concurrent inferences. |
| `FORECASTER_AUTH` | `off` | `tokenreview`: every path except `/health`, `/ready` and open `/metrics` needs exactly one `Authorization: Bearer` token that TokenReview authenticates for `FORECASTER_AUTH_AUDIENCE` (default `predictive-autoscaler-forecaster`) and whose user is in `FORECASTER_AUTH_SUBJECTS` (comma-separated `system:serviceaccount:<ns>:<sa>`; required). This includes API docs, path variants and future endpoints. The token is checked before the body is read; the body is capped at 1 MiB. Answers: 401 Unauthenticated, 403 Forbidden, 503 AuthUnavailable (TokenReview cannot judge: never an open door), 500 TLSRequired (the request did not arrive over TLS). Positive results are cached for at most 60 s and never past the token's expiry, so a revocation takes effect within 60 s. The service needs `create` on `tokenreviews`. Unsafe settings stop the service at startup. |
| `FORECASTER_TLS_CERT` / `FORECASTER_TLS_KEY` | unset | Serve HTTPS (port 8443, `FORECASTER_PORT`). Required with `FORECASTER_AUTH=tokenreview`. When the files change (a renewal), the service restarts itself to load them (checked every 60 s). |
| `FORECASTER_AUTH_METRICS` / `FORECASTER_AUTH_METRICS_SUBJECTS` | `false` / unset | Protect `/metrics` too, for the scraper subjects only (the Helm chart does not offer it yet). Otherwise `/metrics` and `/health` are open; keep them behind network policies. |
| `ALLOW_BENCHMARK_EXPERIMENTS` | unset | Engine `legacyLstm`; the statistical service does not start with it. Benchmark experiment arms (`SEASONAL_EXPERIMENT`, `ENSEMBLE_EXPERIMENT`) refuse to start without it; their answers never carry the product attestation. |

The service never accepts a query or a history from a request. It reads the PredictiveAutoscaler named in the request
and its target Deployment from the Kubernetes API, checks the generation, the UIDs, the query hash and the contract,
and only then reads the history with the compiled query. A refusal is 422, an outage is 503 (Kubernetes or metrics
unreachable, at capacity).

**Engine `legacyLstm`** reads 168 hours on a 10-minute grid. It also refuses (422) without a compatible model, for an
answer that is not one valid series, and for an incomplete input window. Models are keyed by namespace and name and
carry their query hash, contract and autoscaler/target UIDs. **Models trained before this version are not loaded:
retrain** (the training job must run once with the current version). `POST /train` is disabled (410): models come only
from the training job.

Trainings of one autoscaler are serialized with an exclusive `flock` on `lstm_<key>.lock` in the model store, held from
the candidate's creation to the sidecar's publication (`TRAINING_LOCK_WAIT_S`, default 1800 s). The model filesystem
must therefore support cross-process `flock`. The base manifests use a ReadWriteOnce volume with the trainer placed on
the API's node; check `flock` on your storage class before relying on it (same-node placement alone is not that check).

### What the statistical service reads from the metrics store

The service needs the last `prediction.historyDays` of your query (14 days by default), one point per
`prediction.sampleIntervalSeconds` (the step, one minute by default). It keeps them in memory, less than 1 MiB for one
autoscaler, and asks only for what is new, always in range queries at that step:

| When | What it asks for | With 14 days and a 60-second step |
|---|---|---|
| The first request of an autoscaler. Again after a restart of the service, after a day without a request, and after a change of the query, the step, `historyDays` or `settlementSeconds` | Every UTC day, each in one query, the newest day first | 15 queries, 20,160 points together |
| Every later request | The new points, in one query. It begins the lead plus `outcomeGraceSeconds` earlier, for samples that came late. After a pause of almost a day that is more than a day of points, and they come in two queries | 1 query of 21 points (600-second lead) |
| A day that was read in full 24 hours ago, or one hour ago while points are missing in it | That day again, in one query. One day after the other, and at most one for each request | About 15 queries in 24 hours, up to 1,440 points each. 24 for each day with a gap or without any data |

With one decision a minute that is about 51,000 points a day for one autoscaler without gaps. A later correction or
backfill shows when its day is read again. On the day of the first recorded point, the time before it is not a gap.

**What was read once stays**, also when the store does not have it any more: a Prometheus without a volume begins with
nothing when its pod is replaced, some stores keep fewer days than `historyDays`, and two Prometheus servers behind one address
have different gaps. The service goes on with the rates that it has read, for `historyDays`. After its own restart it takes
them from its journal, as they were received first. What the store does have always counts, so a corrected value is taken
over. Only the minutes that nobody had read yet are lost: the last two or three before the store went away. The service's log says once when an hour or
more of what was read is missing in the store.

**The journal goes by the query, not by the autoscaler.** One that you delete and create again, or another one with the same
query, step and settlement time, begins with the rates that were read for the former one, also with those that the store does
not have any more.

**To make it forget**, for example a load test that must not become a forecast, it is not enough to delete the samples in the
store. Change the query as well: one more pair of parentheses around it will do. For the service that is another query, with
a history of its own, and it reads only what the store has now. With `metrics.cpu` the operator writes the query, so change
`prediction.settlementSeconds` by one second in its place. The evidence for forecasts starts again, too. It has to be a
query that no autoscaler of this installation has had before: the rates of a former one come back from the journal. Do the same
when `prometheus.url` or the tenant header named the wrong store for a while: its rates would fill the gaps of the right one.

No decision waits for a day that is read again. If the store does not give that day, it stays in use as it was read
before, until its next turn. The service's log names the day and the reason.

**There is no forecast until every day was read once.** Decisions are reactive meanwhile, and `PredictionReady=False`
(`DataUnavailable`) says how far it is: "the history is being loaded from the metrics store: 6 of 15 days so far". The
operator gets this answer after at most half a second, and the service goes on by itself. It loads four histories at a
time, in the order in which they were asked for; for the others the message says how many are before theirs. After 20
seconds one attempt ends, and the next request goes on with the missing days. If the number does not grow, the message
says why the last attempt failed. After an attempt that got not one day, that history is not asked for again for 15 times
as long as the attempt took: five minutes from the beginning of one that took 20 seconds. The same holds after a query
that the store refused.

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
| `OPERATOR_WORKERS` (environment) | `8` | How many autoscalers are decided at the same time, 1 to 16 (chart: `operator.workers`). With anything else the operator does not start. |
| `--metrics-bind-address` | `:8080` | Prometheus metrics (plain HTTP). |
| `--health-probe-bind-address` | `:8081` | `/healthz` and `/readyz`. `/healthz` fails when one decision has not ended for five minutes, and the kubelet restarts the container; every request in a decision has a deadline of seconds, so that is a fault. |
