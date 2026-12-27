# Concepts

## Components
| Component | What it does | Where |
|---|---|---|
| **Operator** (Go, controller-runtime) | Watches `PredictiveAutoscaler` objects; every reconcile reads the current request rate, asks the forecasting service for a forecast, combines both and sets the target Deployment's replica count. Appends one JSON line per decision (and per forecast attempt) to an optional ledger (`FORECAST_LOG`). | `k8s-operator/` |
| **Forecasting service** (Python/FastAPI) | Forecasts the highest request rate of the next minutes from the request history itself: the rate of one day earlier. Keeps a journal of its forecasts and of what came of them; refuses when the history is not there. | `ml-engine/api/statistical.py`, `ml-engine/forecasting/` |
| **Metrics store** (yours) | Prometheus-compatible endpoint holding the workload request counter; read by both. | — |

This is the default engine, `statistical`: [predictive-scaling.md](predictive-scaling.md). The older one, `legacyLstm`,
has another service, `ml-api` (`ml-engine/api/main.py`), and a **trainer**, a CronJob for each autoscaler
(`ml-engine/training/`): [legacy-engine.md](legacy-engine.md).

## One decision
1. **Reactive:** current request rate (req/min) → `ceil(rate / capacity per replica)`. The capacity is
   `metrics.requests.capacityPerReplica` (or the deprecated `targetRPS`); the forecast and the headroom floor use the same
   value, and there is no default.
2. **Forecast:** the highest forecast inside the lead window → replicas. The operator chooses the window: at least ten
   minutes, and longer when new pods take longer to start. The forecast counts only with `behavior.centralForecast`, on
   days when it recently paid for itself, and at most `prediction.predictiveExtra` above the reactive need. (The older
   engine's forecast always counts, with [safeguards of its own](legacy-engine.md#5-how-a-decision-uses-the-forecast).)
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
- Forecasts and decisions are made on one grid, a step of one minute by default. The older engine has six steps of ten
  minutes, 10–60 minutes ahead.

## Evidence trail
The ledger (`FORECAST_LOG`) records every forecast attempt (issued, refused, unavailable) and every decision with its
inputs, which makes each scaling action auditable afterwards. The research evaluation in this repository uses it.
