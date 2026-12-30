# The older engine, `legacyLstm`

Predictive Autoscaler has two forecasting engines. The default one, `statistical`, needs no training, and
[getting started](getting-started.md) installs it. Nothing on this page is needed for it.

The older one, `legacyLstm`, is a neural network. It needs a **training for every autoscaler**, its image contains
TensorFlow, and it keeps its models on a volume. This page has everything about it, from the image to the training.

> **Status:** a research prototype, tested only in test environments with generated load, with no published performance
> figures. The limits of this engine are in [limitations.md](limitations.md).

| | `statistical`, the default | `legacyLstm` |
|---|---|---|
| The forecast | The request rate of one day earlier | A trained network, blended with the daily pattern of the last seven days |
| The first forecast | Once your metrics store holds a day of requests | After a successful training, which needs about 39 hours of requests |
| When it raises a decision | Only with `behavior.centralForecast`, and only on days when it recently paid | Whenever there is a usable forecast |
| What the chart installs | The operator and the forecasting service | These two, and a trainer for each autoscaler |
| Its volume | 2 GiB, for a journal | 5 GiB, for the models |

**You name it in two places:** `forecaster.engine: legacyLstm` in the chart's values, and
`spec.prediction.engine: legacyLstm` in every autoscaler. The two engines are separate services. Where the two places
differ no forecast arrives, `ForecastAvailable` says which one to change, and only the reactive rule scales.

To see it run first, with generated history: `quickstart/kind.sh up --synthetic-history`
([quickstart](../quickstart/README.md#the-older-engine)).

## 1. Build its image

You need the same as for [getting started](getting-started.md#1-what-you-need), and a default storage class whose
volumes support the file lock `flock`. Local disks and most block storage do, some NFS setups do not. No release is
published yet, so build the images from a checkout:

```sh
TAG=$(git rev-parse --short=12 HEAD)
docker build -t <registry>/predictive-autoscaler-operator:$TAG k8s-operator
docker build -t <registry>/predictive-autoscaler-ml-api:$TAG ml-engine
docker push <registry>/predictive-autoscaler-operator:$TAG
docker push <registry>/predictive-autoscaler-ml-api:$TAG
echo $TAG
```

The operator is the same for both engines. `ml-api` is the forecasting service, and the trainer runs it too.

## 2. Install the chart

`my-values.yaml`. Everything but the image, the engine and the training is as with the other engine:

```yaml
images:
  operator: {repository: <registry>/predictive-autoscaler-operator, tag: "<tag>"}
  forecaster: {repository: <registry>/predictive-autoscaler-ml-api, tag: "<tag>"}
prometheus:
  url: http://prometheus-server.monitoring.svc:80   # its Service and port; kube-prometheus-stack: ...-prometheus, port 9090
networkPolicy:
  prometheus:
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
    ports: [9090]                                   # the port of the pods behind it
forecaster:
  engine: legacyLstm
training:
  targets:                                          # one entry for each autoscaler: its name, not the Deployment's
    - {namespace: shop, name: web-pa, schedule: "0 */6 * * *"}
```

```sh
helm --kubeconfig <file> --kube-context <context> upgrade --install pa charts/predictive-autoscaler \
  -n predictive-autoscaler --create-namespace -f my-values.yaml --wait --timeout 6m
```

The chart makes one CronJob for each entry of `training.targets`: the **trainer**. It has a service account of its own,
which may only read autoscalers and Deployments (and Rollouts, if allowed), and accepts no connection. The other values
for it:

| Value | Default | What it does |
|---|---|---|
| `training.hours` | 168 | How many hours of requests a training reads: seven days. |
| `training.epochs` | the trainer's own | Training epochs. |
| `training.activeDeadlineSeconds` | 3600 | A training that takes longer is stopped. |
| `training.resources` | 300m CPU and 2 GiB, at most 6 GiB | For one training. |
| `forecaster.resources` | 500m CPU and 1 GiB, at most 4 GiB | For the forecasting service. |
| `forecaster.persistence.*` | 5 GiB, kept | The model volume ([section 7](#7-the-model-volume)). |
| `metrics.alerts.modelStaleHours` | 26 | When the alert for an old model fires. |

## 3. Name it in every autoscaler

```yaml
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Recommend
  targetDeployment: {name: web, namespace: shop}
  minReplicas: 2
  maxReplicas: 10
  metrics:
    requests:
      enabled: true                                 # this engine forecasts only with this
      capacityPerReplica: "40"
      source:
        preset: prometheus
        query: >-
          sum(rate(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[2m]))
          and count(last_over_time(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[30s]))
  prediction:
    engine: legacyLstm
    leadTimeMinutes: 15
```

- **`prediction.engine`**: without this line the autoscaler asks for a statistical forecast, which this service does not
  have.
- **`metrics.requests.enabled`** is `false` when you leave it out. The operator then asks for a CPU forecast, the
  service refuses it, and every decision stays reactive. Only this engine reads the field.
- **`prediction.leadTimeMinutes`** is how far a decision looks ahead: it is sized for the highest forecast of the next
  15 minutes. The operator does not measure how long your pods take to start for it, so set it yourself.
- **`prediction.horizonMinutes`**, 60 when you leave it out, is how far the forecast reaches: one hour in six steps of
  ten minutes.
- The query and `capacityPerReplica` are the same as for the other engine:
  [how to choose them](predictive-scaling.md#3-choose-the-numbers).
- `behavior.centralForecast` belongs to the other engine, and the API server refuses it here. `behavior.startup`,
  `prediction.predictiveExtra` and the other settings of forecast contract v2 have no effect.

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o yaml
```

Wait for `Ready=True`, `CapacityConfigured=True` and `TelemetryAvailable=True`. In Recommend mode the operator publishes
`calculatedReplicas` and does not change the Deployment. Before the first training `ForecastAvailable=False`
(`Unavailable`) is expected, and the recommendation is reactive.

## 4. Train, and check the forecast

There is no training by itself after the installation. Wait for the schedule, or start the first one by hand. The
annotation `autoscaling.devkuban.com/training-target` names the autoscaler of each CronJob:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get cronjobs \
  -o custom-columns='NAME:.metadata.name,TARGET:.metadata.annotations.autoscaling\.devkuban\.com/training-target'
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler create job first-training \
  --from=cronjob/<matching-cronjob>
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler wait \
  --for=condition=complete job/first-training --timeout=30m
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler logs job/first-training
```

The log of a successful training ends with `"status": "success"` and an `artifact_sha256`. Then look for
`ForecastAvailable=True` (reason `Used`), a recent `status.lastPrediction`, and `status.forecastReplicas`. From then on
the schedule trains again. The service picks up each new model by itself. `PredictionReady` and `status.prediction`
belong to the other engine and are absent here.

[Switching to Active, and stopping](user-guide.md#8-switch-to-active-and-how-to-stop) is the same for both engines.

**What a training needs.** It reads the last `training.hours` of the autoscaler's request rate, one point for every ten
minutes. Seven days is what it asks for, not a minimum. With the default input of 24 hours it needs at least **235
usable points, about 39 hours**, and after its checks for gaps there must be at least one sequence left to train with
and one to validate with. With less it publishes nothing, and decisions stay reactive. More days show the network more
daily cycles.

**What a forecast needs.** A model for exactly this autoscaler, and the last 24 hours complete: the newest sample must
be fresh and really measured, and only short gaps are filled. Otherwise the service refuses.

**A model belongs to one autoscaler.** It is bound to the autoscaler's namespace, name and UID, to the UID of its
Deployment, and to the exact query. Change the query, or create the autoscaler or the Deployment again, and the old
model is refused: train again. So it is when a Rollout takes the place of a Deployment. There is one model for each name of
a target. So do not train for a Deployment and a Rollout of the same name, nor for two autoscalers of one Deployment: the last
training replaces the other's model.
Models from versions that did not record this are not loaded either.

## 5. How a decision uses the forecast

The operator asks for a new forecast about every five minutes and keeps it in between. It takes the **highest value
inside the lead time** and divides it by `capacityPerReplica`. The higher of this and the reactive count wins, within
your bounds. Three limits keep a doubtful forecast small:

- **Low confidence.** Below 0.7 the count is pulled towards `minReplicas`.
- **A wild forecast.** When its first step is more than ten times the measured rate it is discarded (`SanityRejected`).
- **An overestimate.** After several forecasts in a row far above the measured need, a cap limits what the forecast may
  add. While it is active, a scale-down waits only for the two minutes between two steps.

Nothing checks first whether this engine's forecasts pay for themselves, as the other engine's evidence does. Watch
`forecastReplicas` beside the reactive need in Recommend mode before you switch to Active. The formulas are in
[configuration.md](configuration.md#decision-rule).

## 6. When it refuses, and when it is down

- **A refusal** (HTTP 422) means that the request does not fit: no model for this autoscaler, a model for another query
  or object, a query that does not give one valid series, or an incomplete last day. The kept forecast is dropped, and
  the decision is reactive at once: `ForecastAvailable=False`, reason `Unavailable`.
- **An outage** (HTTP 503, or no answer) is different. The operator goes on with its last forecast while that is less
  than ten minutes old and still covers the lead time, so `ForecastAvailable` can stay True (`Used`). After that it
  turns False (`Unavailable`, or `HorizonElapsed` when all steps have passed), and the decision is reactive.
- **Authentication.** When TokenReview is out of reach, that is an outage like any other (`AuthUnavailable`), and the
  last forecast is still used. A refused or missing token (`Unauthorized`, `Forbidden`, `AuthMisconfigured`) drops it at
  once.
- **A slow service.** One request waits at most five seconds, and all requests of all autoscalers together are bounded
  too. A later answer is never used ([the
  allowance](configuration.md#waiting-for-the-forecasting-service-and-the-metrics-backend)).

Losing the forecast leaves you with reactive scaling. Losing the request rate holds the count, with either engine
([user guide](user-guide.md#7-get-forecasts)).

| Symptom | Likely cause | What to do |
|---|---|---|
| `ForecastAvailable=False`, `Unavailable`, on a new autoscaler | No model yet: too little history, or no training. | Expected. List it in `training.targets`, wait for 39 hours of requests, and train. |
| The same, after it had worked | The query, the autoscaler or the Deployment changed, so the model is refused. Or the service is down. | Train again after a change. Otherwise look at the pod of the forecasting service and its log. |
| The same, and the message names both engines | The autoscaler does not name `legacyLstm`, or the chart does not. | Make the two places the same. |
| A training fails or publishes nothing | Too little history, the deadline or the memory limit reached, or a volume without `flock`. | Read the log of the job. Raise `training.activeDeadlineSeconds` or `training.resources`, or take another storage class. |
| `SanityRejected` | The first step was more than ten times the measured rate, often because the model was trained on other traffic. | Train again. |
| `HorizonElapsed` | All steps of the last forecast have passed, and no new one came. | Look at the forecasting service. |

Two alerts are about this engine ([all alerts](user-guide.md#alerts)). `PredictiveAutoscalerModelStale` fires when the
training data of the model in use ends more than 26 hours ago: look at the last jobs of its CronJob, or train by hand.
`PredictiveAutoscalerForecastUnavailable` is expected until the first successful training.

## 7. The model volume

The forecasting service and the trainers share it.

- With `ReadWriteOnce`, the default, every training pod runs on the node of the forecasting service. `ReadWriteMany`
  takes that away.
- Never use `ReadWriteOncePod`, for the chart's claim or for `forecaster.persistence.existingClaim`: the trainer has to
  mount the claim while the service holds it.
- Two trainings never publish at the same time: a lock on a file (`flock`) keeps them apart, and the volume has to
  support it. A training waits up to 30 minutes for it.
- `forecaster.persistence.retain: true`, the default, keeps the chart's claim when you uninstall the release. With
  `false` it is deleted, with every trained model.

## 8. Change the engine

- **To this engine**: set the image, `forecaster.engine` and `training.targets` in the values, upgrade the release, and
  write `engine: legacyLstm` into every autoscaler. Remove `behavior.centralForecast` from it in the same change.
- **To the default engine**: remove these values, name `images.statisticalForecaster`, upgrade the release, and change
  `engine: legacyLstm` to `engine: statistical` in every autoscaler. Do not only remove the line: with server-side apply
  the field can stay, for example after a `kubectl patch`. [Predictive scaling](predictive-scaling.md) says what else it
  needs.

Each engine keeps its volume while the other one is installed, unless its `persistence.retain` is `false`: then the
upgrade deletes it. The service is stopped before the other one starts, so decisions are reactive for that time. If the
upgrade fails, [delete its Deployment](upgrading.md#the-statistical-engine-is-the-default-crd-revision-11) before the
next one. An installation that had this engine from the old default:
[upgrading.md](upgrading.md#the-statistical-engine-is-the-default-crd-revision-11).
