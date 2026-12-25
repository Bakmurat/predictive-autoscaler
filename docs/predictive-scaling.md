# Predictive scaling, step by step

This page takes you from nothing to a Deployment that gets its pods **before** the daily rise arrives. It uses the
statistical engine: there is no training and no model file, and a forecast is used only on days when it recently paid
for itself. Up to section 6 nothing changes in your workload.

> **Status:** a preview in a research prototype, tested only in test environments with generated load, with
> no published performance figures. Start on a test cluster.

[1. What it does](#1-what-it-does-and-for-which-workloads) ·
[2. What you need](#2-what-you-need) ·
[3. Choose the numbers](#3-choose-the-numbers) ·
[4. Install](#4-install-and-create-the-autoscaler) ·
[5. Read the status](#5-read-the-status) ·
[6. Switch to Active](#6-switch-to-active) ·
[7. When something fails](#7-when-something-fails) ·
[8. Coming from an HPA or KEDA](#8-coming-from-an-hpa-or-keda) ·
[9. Stop or go back](#9-stop-or-go-back) ·
[10. Limits](#10-limits)

## 1. What it does, and for which workloads

Once a minute the operator answers two questions:

- **How many pods does the traffic need now?** The measured request rate, divided by what one pod can serve. This is the
  *reactive* rule. It works from the first minute, without any history.
- **How many pods will it need when a pod started now is ready?** The operator looks at the same query one day earlier
  and takes the highest rate of the next few minutes, as they were yesterday. This is the *forecast*.

It then takes the **higher** number. So a forecast can only add pods early. It never removes a pod that the traffic
needs now. Two more limits keep a wrong forecast cheap: it may add only a few pods (you set how many), and it is used
only on days when the last week says that it pays.

**It helps** when the traffic has a daily pattern, the same rise at about the same time every day, and new pods take so
long to start that scaling after the rise is too late.

**It does not help** with these. The reactive rule still scales them:

- **A weekly pattern.** Today is always predicted from yesterday: Monday from Sunday, Saturday from Friday. On Monday
  morning the forecast is too low and adds nothing. On Saturday it adds pods that nobody needs, up to your limit, and
  then stays out on Sunday. From Tuesday to Friday it helps.
- **A sudden, single event**, such as a campaign or a news item. Yesterday did not have it.
- **Traffic without a pattern.**

## 2. What you need

- **Kubernetes** 1.33 to 1.35 (tested; later versions are not), Helm, and the right to install a CRD and cluster roles.
- **A Deployment.** Other kinds, such as a StatefulSet, are not supported. Its readiness probe must succeed only when
  the pod can really serve.
- **A Prometheus-compatible metrics store** (Prometheus, VictoriaMetrics, Thanos Query, ...) that the cluster can reach.
  If it needs a token, a password, a tenant header or a private CA, read
  [helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca) first. Never write a password
  into the address: the chart refuses it.
- **A counter of the requests** that arrive at the Deployment, in that store. Application libraries, service meshes and
  ingress controllers export one.
- **A default storage class** for one 2 GiB volume (ReadWriteOnce).
- **History, if you have it.** With at least four complete UTC days of this counter in the store the forecast can act
  within minutes: one day for the forecast to look back on, and three to judge it. With less, the operator collects the
  evidence live, and the forecast can act after three complete UTC days at the earliest.

## 3. Choose the numbers

### The query

The query must return **exactly one number: the requests per second that arrive at this Deployment**.

```promql
sum(rate(http_requests_total{namespace="shop",service="web"}[2m]))
  or 0 * sum(up{namespace="shop",service="web"} == 1)
```

**The range**, `[2m]` here, must be at least four times your scrape interval:

| Scrape interval | Smallest range |
|---|---|
| 15 s | `[1m]` |
| 30 s | `[2m]` |
| 60 s | `[4m]` |

`rate` needs two samples inside the range. With a 60-second scrape and `[1m]` there is only one, and Prometheus returns
nothing. With four times the interval the query survives two failed scrapes in a row. A longer range is smoother but
sees a rise later. The built-in `istio` preset uses `[1m]`: with a scrape slower than 15 seconds, write the Istio query
yourself with a longer range.

**The second line keeps a real zero.** Many applications create the counter with the first request, so after a quiet
restart there is no counter at all. An empty answer means "not known" to the operator: it keeps the pod count, and the
time does not count as measured. The second line answers `0` instead, but only while at least one pod is scraped
(`up == 1`). Use the labels under which your scrape stores `up` for these pods.

**Never write a bare `or vector(0)`.** It also answers `0` when the scrape is broken. The operator would take an outage
of your monitoring for a time without traffic, and remove pods.

Run the query in your store before you go on. Look at the value now, and at the last four days.

### What one pod can serve

`capacityPerReplica` is the number of requests per second that **one ready pod serves while it meets your latency
target**. Everything is divided by it, so it is the most important number here. Too high, and your service is always
short of pods. Too low, and you pay for idle ones.

Measure it with a load test on one pod with its production resources, and take about 80 % of the highest rate that still
met the target ([how](configuration.md#measuring-capacityperreplica)). No load test yet? Take the highest rate per ready
pod at which the service met its target in the last weeks. With the same mix of requests this can only be too low.

Measure again when a release makes a request more expensive. Nothing here reacts to CPU.

### How long a pod takes to start

`behavior.startup.fallbackDelaySeconds` is the time from the request for one more pod until that pod is Ready. This
shows when each pod was created and when it became Ready; use pods that have been ready ever since:

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pods -l app=web -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.creationTimestamp} {.status.conditions[?(@.type=="Ready")].lastTransitionTime}{"\n"}{end}'
```

Take a slow start: with the image not yet on the node, and with a new node if your cluster has to add one. Once the
operator has watched 20 starts within seven days, it uses what it measured itself.

### How far to look ahead

`prediction.minLeadSeconds` is the shortest time the forecast looks ahead. Pods are added for the highest rate expected
within it. `600`, ten minutes, is a good start. More means more idle time before each rise. The operator looks further
ahead by itself when your pods need longer to start.

### What a missing pod costs

`behavior.centralForecast.shortageCost` is how many minutes of one idle pod you would pay to avoid one minute with one
pod too few. If a pod costs 0.05 per hour, and a minute without one pod's capacity costs you 0.10, that is
`0.10 / (0.05 / 60) = 120`. A higher number lets the forecast act on more days. You can change it at any time: the
evidence stays and is judged again at the new price.

### How many pods a forecast may add

`prediction.predictiveExtra` limits the forecast. On top of the pods that the traffic needs now it may add at most
`maxReplicas` pods, and at most `maxPercent` of them (of `minReplicas`, if that is more). The smaller one counts. The
defaults, 2 pods and 50 %, are too small for a steep rise.

**Rule:** allow at least the pods that your steepest usual rise adds within the time you look ahead. A rise from 4 to 20
pods in 40 minutes adds 4 pods in ten minutes: `maxReplicas: 4`. At its start 4 pods run, and 4 more are 100 %:
`maxPercent: 100`.

This is also the most that a wrong forecast can cost: 4 idle pods at a time. If you keep `minReplicas` far above what
the traffic needs, the forecast adds nothing.

### The other limits

- `minReplicas` and `maxReplicas` bound every decision. Choose a `maxReplicas` that your cluster can run and that your
  database can take.
- `behavior.scaleDown.demandMemorySeconds: 600` keeps the pods for the highest rate of the last ten minutes, so a short
  dip removes nothing.

## 4. Install and create the autoscaler

No release is published yet, so build the two images from a checkout. Every command names the kubeconfig and the
context, so that nothing lands on the wrong cluster: replace `<file>`, `<context>` and `<registry>`.

```sh
docker build -t <registry>/predictive-autoscaler-operator:dev k8s-operator
docker build -f ml-engine/Dockerfile.statistical --build-arg SOURCE_TREE=$(git rev-parse HEAD) \
  -t <registry>/predictive-autoscaler-forecaster-statistical:dev ml-engine
docker push <registry>/predictive-autoscaler-operator:dev
docker push <registry>/predictive-autoscaler-forecaster-statistical:dev
```

`my-values.yaml`:

```yaml
images:
  operator: {repository: <registry>/predictive-autoscaler-operator, tag: dev}
  statisticalForecaster: {repository: <registry>/predictive-autoscaler-forecaster-statistical, tag: dev}
prometheus:
  url: http://prometheus-server.monitoring.svc:9090     # your store's query API, without /api/v1
networkPolicy:
  prometheus:                                           # the pods behind that address
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
    podSelector: {matchLabels: {app: prometheus}}
    ports: [9090]                                       # the port of the pod, which can differ from the Service's
forecaster:
  engine: statistical                                   # the forecasting service without training
operator:
  useCentralForecast: true                              # decisions may use a forecast, on days when it pays
```

```sh
helm --kubeconfig <file> --kube-context <context> install pa charts/predictive-autoscaler \
  -n predictive-autoscaler --create-namespace -f my-values.yaml --wait --timeout 6m
```

Do not set `training.targets`: it belongs to the other engine, and the chart refuses it here. With Argo CD, read
[helm.md](helm.md#argo-cd) first: the default certificate does not work there. If the command times out, look at the two
pods in that namespace and at the [troubleshooting table](user-guide.md#15-troubleshooting).

`web-pa.yaml`:

```yaml
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Recommend
  targetDeployment: {name: web, namespace: shop}
  minReplicas: 2
  maxReplicas: 20
  metrics:
    requests:
      capacityPerReplica: "40"
      source:
        preset: prometheus
        query: >-
          sum(rate(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[2m]))
          or 0 * sum(up{namespace="{{ .Namespace }}",service="{{ .Name }}"} == 1)
  prediction:
    engine: statistical
    families: [seasonalNaive]
    sampleIntervalSeconds: 60
    updateIntervalSeconds: 60
    minLeadSeconds: 600
    predictiveExtra: {maxReplicas: 4, maxPercent: 100}
  behavior:
    startup: {fallbackDelaySeconds: 120}
    centralForecast: {shortageCost: 120}
    scaleDown: {demandMemorySeconds: 600}
```

| Field | Why it is there |
|---|---|
| `mode: Recommend` | Publish the decision and change nothing. |
| `targetDeployment.name`, `targetDeployment.namespace` | The Deployment to scale, in the autoscaler's own namespace. |
| `minReplicas`, `maxReplicas` | The bounds of every decision, with or without a forecast. |
| `metrics.requests.capacityPerReplica` | What one pod can serve. Without it nothing is calculated. |
| `metrics.requests.source.preset`, `metrics.requests.source.query` | Your own query. `{{ .Namespace }}` and `{{ .Name }}` become the Deployment's namespace and name; if the Service has another name, write that name. |
| `prediction.engine` | The engine you installed. The two settings must agree. If they do not, no forecast arrives and only the reactive rule scales. |
| `prediction.families` | The forecast is yesterday's traffic at the same time, which you can check by eye. |
| `prediction.sampleIntervalSeconds` | One value per minute. The default, 300, is too coarse: the API server refuses it together with `centralForecast`. |
| `prediction.updateIntervalSeconds` | One decision per minute. The default here is 300 too, and it is refused as well. |
| `prediction.minLeadSeconds` | Look at least ten minutes ahead. |
| `prediction.predictiveExtra.maxReplicas`, `prediction.predictiveExtra.maxPercent` | The most pods a forecast may add. |
| `behavior.startup.fallbackDelaySeconds` | How long a pod takes to start. Without it there is no forecast until 20 starts were measured. |
| `behavior.centralForecast.shortageCost` | Lets the forecast raise a decision, on days when it pays at this price. |
| `behavior.scaleDown.demandMemorySeconds` | Do not remove pods in a short dip. |

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
```

## 5. Read the status

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
```

`pa` is short for `predictiveautoscalers`. Go through the conditions in this order. Each needs the one before it.

1. **`Ready=True`**: the operator found the Deployment and could compile the query.
2. **`CapacityConfigured=True`**: the message names the requests per second you set.
3. **`TelemetryAvailable=True`**: the query returns one number. If it is False, run the query in
   `status.metricSource.query` yourself. An empty answer is a wrong label or a range that is too short (section 3).
4. **`Calculated`** in the first command: the pods this autoscaler would run now. Compare it with what you run. If it is
   far off, `capacityPerReplica` or the query is wrong. Nothing below can repair that.
5. **`PredictionReady`**: whether a forecast may raise the decision today. `True` with reason `NetBenefit` is the goal.

| Reason of `PredictionReady` | Means | What to do |
|---|---|---|
| `NetBenefit` | **The forecast is in use today.** In Recommend mode it raises only the recommendation. | Nothing. |
| `EvidenceCollecting` | Fewer than three of the last seven complete UTC days are measured for at least 90 %. | Wait. The message lists how much of the last three was measured, and why no recorded days could be used. If hours are missing every day, the query returns nothing at those times: add the line that keeps a real zero (section 3). |
| `NoNetBenefit` | The forecast would have cost more than it saved, over the measured days of the last week or yesterday alone. | Nothing has to be done: the reactive rule scales. Look at the days below. |
| `NotReleased` | It would pay, but the operator may not use it. | Set `operator.useCentralForecast: true` and upgrade the release. The evidence stays. |
| `NotEvaluated` | The Deployment is paused at 0 replicas, or a setting is missing. | Read the message. |
| `CadenceTooSlow` | Decisions are too far apart to be judged. | Set `prediction.sampleIntervalSeconds` and `prediction.updateIntervalSeconds` to 60. |
| `ForecastMissing` | It pays, but there is no forecast for this minute, often because yesterday's data has a gap at this time. | Nothing if it passes. Otherwise look for the gap in your store. |
| `RateUnavailable` | The request rate cannot be measured now. | See `TelemetryAvailable`. |
| `DeadlinePassed` | The forecast was too old when the pods were to be written. | Nothing: the operator decides again within seconds. |
| `LeadInsufficient` | There is no start time to plan with, or a pod has been starting for very long. | Set `behavior.startup.fallbackDelaySeconds`, or look at the pod. |
| `DataUnavailable`, `RequestRefused` | The forecasting service did not answer, could not read the history, or refused the request. | Read the message, which also says when the installed service runs the other engine, and the service's log. |
| `AutoscalerLimitReached` | The forecasting service already serves as many autoscalers as it is set up for, 8 by default. | Raise `forecaster.statistical.maxAutoscalers` ([with its resources](helm.md#statistical-forecaster-profile-preview)). |

The [user guide](user-guide.md#6-read-its-status) explains every other condition and reason.

**Would it have helped?** If your store holds enough history, the answer is one sentence, a minute after you created the
autoscaler: on how many recorded days the forecast would have been allowed, the shortage without and with it, the extra
pod time, and the `shortageCost` from which it would have paid.

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{.status.centralForecast.history.summary}{"\n"}'
```

**The days that decide.** The operator plays each day twice with your settings, once with the forecast and once without,
and adds up the difference. It keeps the last seven days and today:

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{range .status.centralForecast.days[*]}{.date} saved={.shortageSavedSeconds} extra={.extraReplicaSeconds} measured={.measuredSeconds}{"\n"}{end}'
```

- `saved`: missing pods times seconds that the forecast would have avoided.
- `extra`: idle pods times seconds that it would have added.
- `measured`: the seconds of the day that count. A whole day has 86,400, and 77,760 are enough.
- The last line is today. It counts from tomorrow on.
- A day with `historySeconds` was replayed from your store; without, the operator watched it itself. It replays when you
  create the autoscaler, when you change its settings, and for days it missed.

Divide the sum of `extra` over the measured complete days by the sum of `saved`. The forecast pays when `shortageCost` is
above the result, unless yesterday alone lost more than 1 % of the pod time: then it stays out for a day. If `saved` is 0 on every day, the forecast has nothing to offer here: there is no daily rise, your
pods start fast enough, `minReplicas` already covers it, or `prediction.predictiveExtra` is too small. This compares pod
counts. It does not measure latency.

## 6. Switch to Active

You need not wait for `NetBenefit`: until then the reactive rule scales. But first:

- watch `Calculated` for at least one whole day, with its peak;
- remove every other owner of the replica count: an HPA or KEDA (section 8), and `replicas` in a manifest that a GitOps
  tool applies ([coexistence.md](coexistence.md));
- check that the cluster has room for `maxReplicas` pods.

```sh
kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type merge -p '{"spec":{"mode":"Active"}}'
kubectl --kubeconfig <file> --context <context> -n shop describe pa web-pa
```

`ScalingActive=True` means that the operator may write. The events `ScaledUp` and `ScaledDown` show each change. Pods
are added at once. Pods are removed slowly, and not in the first ten minutes after the switch. The evidence collected in
Recommend mode stays valid.

**Switch the alerts on** before you rely on it. With the Prometheus Operator, add this to `my-values.yaml` and upgrade
the release:

```yaml
metrics:
  serviceMonitor: {enabled: true}
  alerts: {prometheusRule: {enabled: true}}
networkPolicy:
  metricsFrom:                                          # who may scrape the operator and the forecasting service
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
```

What each alert means and what to do: [user guide, Alerts](user-guide.md#alerts).

## 7. When something fails

The alerts named here are the ones from section 6.

| What happens | What the autoscaler does |
|---|---|
| The forecasting service is down, slow or restarting | The reactive rule scales, from the next decision on. One decision waits for it for at most five seconds. |
| Yesterday's data has a gap | No forecast for those minutes. The reactive rule scales. |
| The forecast is wrong, for example because yesterday had a single event | At most `prediction.predictiveExtra` pods too many, never too few for the traffic now. After a day on which it lost, it stays out of the next one, and it comes back only while the last week pays. |
| **The metrics store is down, or the query returns nothing** | **The pod count is held.** More traffic is not followed until the rate can be measured again. `TelemetryAvailable=False`, and an alert after ten minutes. |
| The Deployment's pods lose readiness | No pod is removed while too few are ready to serve the demand (`ScaleDownReadiness=True`): the low rate then does not mean low demand. |
| New pods cannot be scheduled, or a quota is reached | `ScaleOutBlocked=True`, and an alert after ten minutes. |
| The traffic needs more than `maxReplicas` | The count stays at `maxReplicas`. `ScalingLimited=True`, and an alert after ten minutes. |
| The operator is down or restarts | Nothing is scaled until it is back. The evidence continues, and no pod is removed in the first ten minutes. |
| Someone creates an HPA for the same Deployment | The operator stops writing and names it in `status.conflicts`. `ConflictDetected=True`, and an alert after five minutes. |

## 8. Coming from an HPA or KEDA

1. **Keep what you have.** Create the autoscaler in Recommend mode beside it. `ConflictDetected=True` is expected then
   and raises no alert: nothing is written in this mode.
2. **Compare** `Calculated` with the count your HPA sets, over some days with their peaks. If your HPA runs clearly more
   pods, find out why before you go on. Often `capacityPerReplica` is too high.
3. **Remove the other owner.** Save the HPA's manifest and delete the HPA. For KEDA, set the annotation
   `autoscaling.keda.sh/paused: "true"` on the ScaledObject and check that its HPA is gone. The Deployment keeps its
   count.
4. **Switch to Active** (section 6). While an HPA is left, the operator refuses to write.

**What you give up:** an HPA on CPU adds pods whenever the pods are busy, for any reason. This autoscaler sees only
requests. If a release makes each request twice as expensive, it does not notice. Keep an alert on the workload's
latency and CPU, and measure the capacity again.

## 9. Stop or go back

- **Stop scaling.** The Deployment keeps its count:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type merge -p '{"spec":{"mode":"Recommend"}}'
  ```

- **Go on without forecasts.** Only the reactive rule scales:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type merge -p '{"spec":{"prediction":{"enabled":false}}}'
  ```

  For every autoscaler at once, set `operator.useCentralForecast: false` and upgrade the release.
- **Go back to the HPA or KEDA.** Set `mode: Recommend` first. Then apply the saved HPA, or remove the pause from the
  ScaledObject.
- **Uninstall** as described in the [user guide](user-guide.md#14-uninstalling-safely). The CRD, your autoscalers and
  the forecasting service's volume stay until you delete them.

## 10. Limits

- **A daily pattern only.** Weekdays, holidays and trends are not known, and on the day the clocks change the pattern is
  one hour off.
- **Deployments only.**
- **The request rate only.** CPU, memory and queue lengths are not used.
- **No cloud request signing** for the metrics store, and no client certificates.
- **One forecasting service**, one pod with one volume. While it is down, scaling is reactive.
- **No scaling to zero and no schedules.**
- **The evidence is a calculation** on recorded traffic: which pods would have been ready in time. It does not prove
  that your service would have been faster.

The full list: [limitations.md](limitations.md). The rules behind this page:
[configuration.md](configuration.md#central-forecast-preview).
