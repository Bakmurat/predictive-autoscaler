# Concepts

## Components
| Component | What it does | Where |
|---|---|---|
| **Operator** (Go, controller-runtime) | Watches `PredictiveAutoscaler` objects; every reconcile reads the current request rate, asks the forecasting service for a forecast, combines both and sets the target Deployment's replica count. Appends one JSON line per decision (and per forecast attempt) to an optional ledger (`FORECAST_LOG`). | `k8s-operator/` |
| **Forecasting service** (`ml-api`, Python/FastAPI) | Serves forecasts for the next hour in six 10-minute steps from the trained model blended with the seven-day pattern; refuses when its input window is not complete enough. | `ml-engine/api/` |
| **Trainer** (CronJob) | Every six hours trains a model for one workload from the last seven days of request rate and writes it, with a provenance sidecar, to the model volume; the service reloads it. | `ml-engine/training/`, `k8s-manifests/base/10-training-cronjob.yaml` |
| **Metrics store** (yours) | Prometheus-compatible endpoint holding the workload request counter; read by all three. | — |

This is the default engine, `legacyLstm`. With `forecaster.engine: statistical` a small service without TensorFlow
forecasts from the request history itself, and there is no trainer: [predictive-scaling.md](predictive-scaling.md).

## One decision
1. **Reactive:** current request rate (req/min) → `ceil(rate / capacity per replica)`. The capacity is
   `metrics.requests.capacityPerReplica` (or the deprecated `targetRPS`); the forecast and the headroom floor use the same
   value, and there is no default.
2. **Forecast:** the highest forecast inside the lead window (`leadTimeMinutes`) → replicas; scaled toward `minReplicas`
   when the forecast's confidence is below 0.7; discarded when its first step exceeds 10× the current rate; limited by an
   overestimate cap after consecutive forecasts well above the reactive need.
3. **Combine:** `max(forecast, reactive)`, clamped to `[minReplicas, maxReplicas]`.
4. **Apply:** scale up at once; scale down gradually (5 minutes continuously lower, 2-minute cooldown, then at most
   `max(ceil(10 %), 2)` pods per step, and no step below what a decision of the last 5 minutes asked for within the
   present `maxReplicas`), and not while the target cannot serve: when a quarter of the pods or more have lost readiness,
   or some are not Ready and the Ready ones are no more than the measured rate needs, a falling rate does not show that
   demand fell.
5. **Fallbacks:** no usable forecast → reactive only; no measured request rate (failed, partial or empty metrics answer)
   → hold the current replica count, forecast or not; no configured capacity → hold as well, with no forecast requested
   and no calculated count (`configuration.md`, Decision rule). A held count outside `[minReplicas, maxReplicas]` is
   still brought inside them, recorded as bounds enforcement; a target at 0 replicas is paused and never written. A
   write that fails is decided again 15 seconds later, on fresh measurements.

## Signals and units
- The request rate is in **requests per minute** internally; `capacityPerReplica` (and the deprecated `targetRPS`) in
  the CRD is per second (×60).
- Forecast steps are anchored at the end of the input window on a 10-minute grid; targets are 10–60 minutes ahead.

## Evidence trail
The ledger (`FORECAST_LOG`) records every forecast attempt (issued, refused, unavailable) and every decision with its
inputs, which makes each scaling action auditable afterwards. The research evaluation in this repository uses it.
