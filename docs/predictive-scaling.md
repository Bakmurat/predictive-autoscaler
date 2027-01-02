# Predictive scaling, step by step

This page takes you from nothing to a Deployment that gets its pods **before** the daily rise arrives. There is no
training and no model file, and a forecast is used only on days when it recently paid for itself. Up to section 6
nothing changes in your workload. The same way in short: [getting started](getting-started.md).

> **Status:** a preview in a research prototype, tested only in test environments with generated load, with
> no published performance figures. Start on a test cluster.

[1. What it does](#1-what-it-does-and-for-which-workloads) ·
[2. What you need](#2-what-you-need) ·
[3. Choose the numbers](#3-choose-the-numbers) ·
[4. Install](#4-install-and-create-the-autoscaler) ·
[5. Read the status](#5-read-the-status) ·
[6. Switch to Active](#6-switch-to-active) ·
[7. When something fails](#7-when-something-fails) ·
[8. When you have an HPA or KEDA](#8-when-you-have-an-hpa-or-keda) ·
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

- **A weekly pattern.** Today is always predicted from yesterday: Monday from Sunday, Saturday from Friday. When the
  weekends are quiet, Monday's forecast is too low and adds nothing. Saturday's can add pods that nobody needs, up to
  your limit. When they have cost 5 % of a day's pod time the forecast goes out on that Saturday, and after more than 1 %
  it stays out on Sunday. On the other days yesterday looked like today.
- **A sudden, single event**, such as a campaign or a news item. Yesterday did not have it.
- **Traffic without a pattern.**
- **A slow rise, when pods start within a minute or two.** Traffic that takes an hour to double, like that of people who
  come to a website in the morning, is no problem for the reactive rule and its spare capacity. The forecast finds nothing
  to save there, and stays out by itself.
- **A Deployment that rests at 0 replicas for more than a tenth of every day.** Nobody serves its demand then, and a day of
  which so much is missing proves nothing. So the forecast is never used. When it rests only from Friday evening to Monday
  morning, both in UTC, the forecast is used from Wednesday to Friday at most.

## 2. What you need

- **Kubernetes** 1.33 to 1.38 (tested; later versions are not), Helm, and the right to install a CRD and cluster roles.
- **A Deployment**, or an Argo Rollout ([what to write for it](user-guide.md#an-argo-rollout)). Other kinds, such as a
  StatefulSet, are not supported. Its readiness probe must succeed only when the pod can really serve.
- **A Prometheus-compatible metrics store** (Prometheus, VictoriaMetrics, Thanos Query, ...) that the cluster can reach.
  If it needs a token, a password, a tenant header or a private CA, read
  [helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca) first. Never write a password
  into the address: the chart refuses it.
- **A counter of the requests** that arrive at the Deployment, in that store. Application libraries, service meshes and
  ingress controllers export one.
- **Better: a store that keeps its data when its pod is replaced.** The forecasting service remembers the rates that it has read.
  But a query that is new to it begins with what the store has, and a Prometheus without a volume has nothing then. The chart
  `kube-prometheus-stack` has no volume until you write a `storageSpec` into its values, under `prometheus:` and `prometheusSpec:`.
  The chart `prometheus` has one. Let it keep
  eight days at least; the 10 and 15 days that these two keep by default are enough.
- **A default storage class** for one 2 GiB volume (ReadWriteOnce).
- **History, if you have it.** With at least four complete UTC days of this counter in the store the forecast can act
  within minutes: one day for the forecast to look back on, and three to judge it. With less, it can act once
  there are four, or three when the counter began before noon (UTC) on the day before them.

## 3. Choose the numbers

### The query

The query must return **exactly one number: the requests per second that arrive at this Deployment**. It is the value of
a single series, as `sum()` gives it; `scalar()` gives none, and is refused. For Prometheus:

```promql
sum(rate(http_requests_total{namespace="shop",service="web"}[2m]))
  and count(last_over_time(http_requests_total{namespace="shop",service="web"}[30s]))
```

**The first line is the rate** of all pods together, over the last two minutes. **The second line is a guard.** It never
changes the number. But when your store has no sample of the counter from the last 30 seconds, the whole query answers
nothing. To the operator that means "not known": it keeps the pod count, and an alert follows after ten minutes. Without
the guard, a store that falls behind would show less and less traffic, and the operator would remove pods under full
load. A counter from an ingress controller, a gateway or a mesh works as well: [here are the queries](gateways.md) for four of
them. Does your application take its work from a queue? [Kafka and RabbitMQ](workers.md).

**Both times depend on how often your pods are scraped.** The sample is for every 15 seconds. This is how many samples
your store got from one pod in ten minutes:

```promql
max(count_over_time(http_requests_total{namespace="shop",service="web"}[10m]))
```

| Samples | Scraped every | Range, `[2m]` above | Guard, `[30s]` above |
|---|---|---|---|
| 40 | 15 s | at least `[1m]` | `[30s]` |
| 20 | 30 s | at least `[2m]` | `[1m]` |
| 10 | 60 s | at least `[4m]` | `[2m]` |

The range is at least four scrape intervals: `rate` needs two samples, and a scrape can fail. A longer range is smoother
but sees a rise later. The guard is two scrape intervals, so one failed scrape is no outage. The built-in `istio` preset
uses `[1m]` and has no guard. With a slower scrape, write the Istio query yourself
([how](configuration.md#the-request-rate-query)).

**VictoriaMetrics needs another first line.** Its `rate` counts a pod that has just ended and the pod that replaces it
both in full. Every rollout would look like more traffic, up to twice as much, and the operator would add pods for it.
This form counts each pod only for the part of the range that its samples cover:

```promql
sum(rate(http_requests_total{namespace="shop",service="web"}[2m])
    * clamp_max(lifetime(http_requests_total{namespace="shop",service="web"}[2m]) / 105, 1))
  and count(last_over_time(http_requests_total{namespace="shop",service="web"}[30s]))
```

Change `[2m]` and `[30s]` as above. `105` is the range less one scrape interval, in seconds: 120 - 15. Use this form only
there: Prometheus, Thanos and Mimir count like this by themselves, and they do not know `lifetime`. Check it when no pod
starts or ends: it must give the same number as `sum(rate(...[2m]))` alone. If it gives less, `105` is too large for your
range and scrape interval, and the operator would keep too few pods.

**Never write a bare `or vector(0)`.** It also answers `0` when the scrape is broken. The operator would take an outage
of your monitoring for a time without traffic, and remove pods.

**Thousands of series?** Your store then works hard for every answer. Let it compute the rate once, in a recording rule,
and query that ([expensive queries](configuration.md#what-the-statistical-service-reads-from-the-metrics-store)).

Run the query in your store before you go on. Look at the value now, and at the last four days.

If it answers nothing, run its parts alone, in this order:

1. `http_requests_total{namespace="shop",service="web"}`: nothing means a wrong label. Leave out one label after the
   other until lines appear, and read the right ones there. Often they are `exported_namespace` and `exported_service`:
   Prometheus renames a counter's own labels when what it scrapes has labels of the same names.
2. `sum(rate(...[2m]))`: nothing means that the range is too short for your scrape interval.
3. `count(last_over_time(...[30s]))`: nothing means that the guard's time is too short for it, or that your store is
   behind.

**Does your store get its samples by remote write**, as Thanos Receive, Mimir and hosted stores do? Then ask it a few
times for the age of its newest sample, in seconds:

```promql
time() - max(timestamp(http_requests_total{namespace="shop",service="web"}))
```

The smallest answer is the usual delay. If it is more than half your scrape interval, the query reads too low or answers
nothing: [change it](configuration.md#a-store-that-is-always-behind). VictoriaMetrics hides a delay of up to 30 seconds from this query
unless you add `nocache=1` to its address ("Disable cache" in vmui).

**Does your application create the counter only with its first request?** After a restart at a quiet time the query then
answers nothing until somebody calls, and the count is held. That is safe. If it lasts for hours, there is a
[form with a real zero](configuration.md#a-real-zero), which has its price.

### What one pod can serve

`capacityPerReplica` is the number of requests per second that **one ready pod serves while it meets your latency
target**. Everything is divided by it, so it is the most important number here. Too high, and your service is always
short of pods. Too low, and you pay for idle ones.

Measure it with a load test on one pod with its production resources, and take about 80 % of the highest rate that still
met the target ([how](configuration.md#measuring-capacityperreplica)).

**No load test yet?** Begin with the highest rate per ready pod at which the service met its target in the last days. It is
what your pods have served already, and nobody knows how much more they can. For the last seven days this gives the rate that a
ready pod got. The highest moments, 2 % of the time, are left out: at the beginning of a rise many requests meet few pods.

```promql
quantile_over_time(0.98, (
  sum(rate(http_requests_total{namespace="shop",service="web"}[2m]))
  / (max(max_over_time(kube_deployment_status_replicas_ready{namespace="shop",deployment="web"}[5m])) > 0)
)[7d:7m])
```

`[5m]` has to be longer than the range of the rate: right after pods have gone, the rate still has their requests. The ready
pods come from kube-state-metrics, which the usual Prometheus charts install. Look at your latency in these
days, too: if your users had to wait, take less. The [check](user-guide.md#ask-before-the-switch-the-check)
compares this rate with your number.

Measure again when a release makes a request more expensive. Nothing here reacts to CPU.

### How long a pod takes to start

`behavior.startup.fallbackDelaySeconds` is the time from the request for one more pod until that pod is Ready. This
shows when each pod was created and when it became Ready; use pods that have been ready ever since:

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pods -l app=web -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.creationTimestamp} {.status.conditions[?(@.type=="Ready")].lastTransitionTime}{"\n"}{end}'
```

Take what nine of ten of your starts need. A rare slow one, on a new node for example, needs no allowance: while a pod
takes longer than that, the operator looks further ahead by itself. A value that is far too high makes the forecast look
better than it is. Once the operator has watched 20 starts within seven days, it uses what it measured itself.
It begins to count again after every release of your application; a restart of the operator changes nothing. If fewer than 20
pods start between two releases, your number always counts: check it from time to time.

### How far to look ahead

The operator chooses this by itself. It looks at least ten minutes ahead, further while your pods need longer to start,
and adds pods for the highest rate expected within that time. `prediction.minLeadSeconds` changes the ten minutes. More
means more idle time before each rise.

The rate in your store is an average over the last minute or two, so a sudden rise shows there about a minute and a half late,
and the pods are asked for that much later than the number says: with 240 it was 140 seconds before the rise. Count that in
when you choose less than ten minutes.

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

This is also the most that a wrong forecast can ask for at a time: 4 idle pods. They leave as slowly as all others, so
some can still run ten or twenty minutes after the forecast was gone, and longer while pods are not Ready. Those that the
scale-down headroom covers stay until the demand falls. **On a bad day the forecast goes out by itself, and takes these
along:** when it has cost 5 % of yesterday's pod time more than it saved since midnight UTC, no decision uses it until it has
saved enough, or until the next day. If you keep `minReplicas` far above what the traffic needs, the forecast adds nothing.

### The other limits

- `minReplicas` and `maxReplicas` bound every decision. Choose a `maxReplicas` that your cluster can run and that your
  database can take.
- `behavior.scaleDown.demandMemorySeconds` keeps the pods for the highest rate of the last ten minutes (600, the default), so a
  short dip removes nothing. The pods also stay that much longer after every peak. `0` switches it off.

## 4. Install and create the autoscaler

The chart and its two images are released together, for amd64 and arm64. These commands install version 0.2.0;
[the list of releases](https://github.com/Bakmurat/predictive-autoscaler/releases) names the newest one. To run images from your
own registry, or a build of your own, name them in the values ([how](helm.md#your-own-images)). Every command names the
kubeconfig and the context, so that nothing lands on the wrong cluster: replace `<file>` and `<context>`.

`my-values.yaml`:

```yaml
prometheus:
  url: http://prometheus-server.monitoring.svc:80       # your store's query API, without /api/v1: its Service and port
                                                        # kube-prometheus-stack: the Service named ...-prometheus, port 9090
networkPolicy:
  prometheus:                                           # the pods behind that address
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
    ports: [9090]                                       # the port of the pod, which can differ from the Service's
```

```sh
helm --kubeconfig <file> --kube-context <context> upgrade --install pa \
  oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version 0.2.0 \
  -n predictive-autoscaler --create-namespace -f my-values.yaml --wait --timeout 6m
```

The address is the name and the port of the Service in front of your store.
`kubectl --kubeconfig <file> --context <context> -n monitoring get svc` lists them. With Argo CD, read
[helm.md](helm.md#argo-cd) first: the default certificate does not work there.

**If the command times out**, most likely an image cannot be pulled, or the volume finds no storage. This shows which:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get pods,pvc
```

The [troubleshooting table](user-guide.md#15-troubleshooting) says what to correct in `my-values.yaml`. Then run the
same `helm` command again, as after every change of that file.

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
          and count(last_over_time(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[30s]))
  prediction:
    predictiveExtra: {maxReplicas: 4, maxPercent: 100}
  behavior:
    startup: {fallbackDelaySeconds: 120}
    centralForecast: {shortageCost: 120}
```

| Field | Why it is there |
|---|---|
| `mode: Recommend` | Publish the decision and change nothing. |
| `targetDeployment.name`, `targetDeployment.namespace` | The Deployment to scale, in the autoscaler's own namespace. |
| `minReplicas`, `maxReplicas` | The bounds of every decision, with or without a forecast. |
| `metrics.requests.capacityPerReplica` | What one pod can serve. Without it nothing is calculated. |
| `metrics.requests.source.preset`, `metrics.requests.source.query` | Your own query. `{{ .Namespace }}` and `{{ .Name }}` become the Deployment's namespace and name; if the Service has another name, write that name. |
| `prediction.predictiveExtra.maxReplicas`, `prediction.predictiveExtra.maxPercent` | The most pods a forecast may add. |
| `behavior.startup.fallbackDelaySeconds` | How long a pod takes to start. Without it there is no forecast until 20 starts were measured. |
| `behavior.centralForecast.shortageCost` | Lets the forecast raise a decision, on days when it pays at this price. Without it the forecast is only published. |

**What it leaves out has a default that fits.** Write one of these only when you want something else:

| Field | Default | What it is |
|---|---|---|
| `prediction.engine` | `statistical` | The engine of this page. The chart's `forecaster.engine` has the same default, and the two must agree: [the older engine](legacy-engine.md) is named in both. |
| `prediction.updateIntervalSeconds` | `60` | One decision a minute, for the measured traffic as for the forecast. |
| `prediction.sampleIntervalSeconds` | `60` | One value a minute in the forecast. **Every decision is made on this grid**: with 300 the operator decides every five minutes, whatever the line above says, and also without a forecast. `status.prediction.decisionIntervalSeconds` shows what you have. With `centralForecast` both may be 120 at most. |
| `prediction.families` | `[seasonalNaive]` | The forecast is yesterday's traffic at the same time, which you can check by eye. Only this one can be recomputed for the recorded days: with other values there is no evidence, and the forecast is not used. |
| `prediction.minLeadSeconds` | `600` | Look at least ten minutes ahead ([section 3](#how-far-to-look-ahead)). |
| `behavior.scaleDown.demandMemorySeconds` | `600` | A short dip removes no pods ([section 3](#the-other-limits)). |

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
```

- **With VictoriaMetrics**, write the other form of the query ([section 3](#the-query)) here.
- **In the Helm chart of your application**, write the plain names, `shop` and `web`, or `{{ "{{ .Namespace }}" }}` and
  `{{ "{{ .Name }}" }}`. Helm fills in the short form itself, with nothing, and the query then asks for other things.

## 5. Read the status

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
```

`pa` is short for `predictiveautoscalers`. Go through the conditions in this order. Each needs the one before it.

1. **`Ready=True`**: the operator found the Deployment and could compile the query.
2. **`CapacityConfigured=True`**: the message names the number that you set.
3. **`TelemetryAvailable=True`**: the query returns one number. If it is False, read the message:
   - "the query matched nothing": run the query in `status.metricSource.query` yourself, part by part
     ([section 3](#the-query)).
   - "the metrics backend did not answer within 5s": the operator cannot reach your store, even if you can. The port in
     `prometheus.url` is not the port of the Service, or `networkPolicy.prometheus` does not allow the store's pods and
     their port. This shows the pods' labels and both ports:

     ```sh
     kubectl --kubeconfig <file> --context <context> -n monitoring get svc <name> -o jsonpath='{.spec.selector} {.spec.ports}{"\n"}'
     ```
4. **`Calculated`** in the first command: the pods this autoscaler would run now. Compare it with what you run. If it is
   far off, `capacityPerReplica` or the query is wrong. Nothing below can repair that.
5. **`PredictionReady`**: whether a forecast may raise the decision today. `True` with reason `NetBenefit` is the goal.

| Reason of `PredictionReady` | Means | What to do |
|---|---|---|
| `NetBenefit` | **The forecast is in use.** In Recommend mode it raises only the recommendation. | Nothing. |
| `EvidenceCollecting` | Fewer than three of the last seven complete UTC days count, or yesterday is not known. A day is known when it was measured for at least 90 %, and it counts when it also had a forecast for at least half of the day. Or the operator's clock has jumped; then the forecast is out until the operator has watched a whole UTC day anew. | Wait. The message lists what the last three days lack, or says why your recorded days cannot be replayed. After a change of the settings it passes within minutes, and so it does when the message says that there is no evidence yet although there was some: the operator ended while it asked for the recording, or its clock went back a little. When the message says that the clock jumped, compare the clocks of your nodes; as a rule it passes at the second midnight UTC after that. If hours are missing every day, the query answers nothing at those times: run its parts for such an hour (section 3). A Deployment that is at 0 replicas for more than a tenth of every day stays here for good. |
| `NoNetBenefit` | The forecast would have cost more than it saved, over the last week, or yesterday alone lost more than 1 % of the pod time, or today it has cost too much so far (5 % of a day's pod time). | Nothing has to be done: the reactive rule scales. Look at the days below. |
| `NotReleased` | It would pay, but the operator may not use it. | Set `operator.useCentralForecast: true` and upgrade the release. The evidence stays. It is the default, but your values say `false`, or an upgrade with `--reuse-values` has kept the former default. |
| `NotEvaluated` | The Deployment is paused at 0 replicas, not there or in another namespace, a Rollout cannot be read, or the query is invalid. | Read the message. |
| `CapacityMissing`, `SettingsInvalid` | A setting is missing, or does not fit the others. | Read the message. |
| `CadenceTooSlow` | Decisions are too far apart to be judged. An autoscaler from an earlier version can still have 300 seconds. | Set `prediction.sampleIntervalSeconds` and `prediction.updateIntervalSeconds` to 60. |
| `HistoryInsufficient` | There is no forecast for this minute, because the traffic of one day earlier is not known. Less than a day is recorded, or yesterday has a gap of more than five minutes at this time. The message names the first missing minute. | Nothing if it passes. Otherwise look for the gap in your store. If there is none, the store had no data when the forecasting service read that day: the service reads it again after an hour, or at once when you restart it. |
| `ForecastMissing` | It pays, but the forecast for this minute came too late to act on, or its time is ahead of the operator's. | Nothing if it passes. Otherwise compare the clocks of your nodes. |
| `RateUnavailable` | The request rate cannot be measured now. | See `TelemetryAvailable`. |
| `DeadlinePassed` | The forecast was too old when the pods were to be written, or the operator's clock was set back right before. | Nothing: the operator decides again within seconds. |
| `LeadInsufficient` | "Too late to issue": the autoscaler was created, or its settings changed, at the end of a minute. Or there is no start time to plan with, or a pod has been starting for very long. | Too late: nothing, the next minute decides. Otherwise set `behavior.startup.fallbackDelaySeconds`, or look at the pod. |
| `DataUnavailable`, `RequestRefused` | At first: "the history is being loaded from the metrics store: 6 of 15 days so far". Later: the forecasting service did not answer, could not read the history, or refused the request. | Wait while the number grows. Otherwise read the message, which also says when the installed service runs the other engine, and the service's log. "decision_origin is not the current grid origin": the clocks of the operator's node and of the service's node are more than a second apart. Compare them. |
| `StateUnavailable` | The forecasting service cannot write its journal, because its volume is full or damaged. Or it is starting, or busy with other autoscalers. | Nothing if it passes within minutes. The journal needs you: see "Journal failures and recovery" in [helm.md](helm.md#the-statistical-forecaster). |
| `IdentityMismatch` | The forecasting service could not read this autoscaler from the Kubernetes API, or the autoscaler was replaced in that moment. | Nothing if it passes. Otherwise read the message, and check that `networkPolicy.kubeAPI` lets the service reach the API. |
| `AutoscalerLimitReached` | The forecasting service already serves as many autoscalers as it is set up for, 8 by default. | Raise `forecaster.statistical.maxAutoscalers` ([what to raise with it](helm.md#how-many-autoscalers)). |
| `CalibrationInsufficient`, `ReplayGateMissing` or another one, without `behavior.centralForecast` | The forecast is published, and you have not allowed it to act. The reason is about its [upper bound](user-guide.md#forecast-quality-forecast-contract-v2-preview). `ForecastAvailable` says `NotTrusted`. | Nothing, if you want the measured traffic alone to scale. Otherwise add the block. |

The [user guide](user-guide.md#6-read-its-status) explains every other condition and reason.

**Would it have helped?** If your store holds enough history, the answer is one sentence, about two minutes after you
created the autoscaler: on how many recorded days the forecast would have been allowed, the shortage without and with it,
the extra pod time, and the `shortageCost` from which it would have paid.

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{.status.centralForecast.history.summary}{"\n"}'
```

**The days that decide.** Soon after every midnight UTC the operator plays the recorded days twice with your settings, once
with the forecast and once without, and adds up the difference for each day. It reads them from your store. So days before
you created the autoscaler count, and so do days on which the operator was away. (Only when an outage of the pods stood at
one end of its absence, all of it counts as an outage.) This prints the seven days before today, one line each:

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{range .status.centralForecast.days[*]}{.date} saved={.shortageSavedSeconds} extra={.extraReplicaSeconds} measured={.measuredSeconds} forecast={.forecastSeconds} pods={.replicaSeconds}{"\n"}{end}'
```

- `saved`: missing pods times seconds that the forecast would have avoided. Below 0: it would have caused some.
- `extra`: idle pods times seconds that it would have added. Below 0: it would have needed fewer.
- `measured`: the seconds of the day that were compared. A whole day has about 86,340, for its last minute is left out.
- `forecast`: the seconds of these with a forecast. The first day of a new application has none.
- `pods`: the pod time without the forecast, in seconds.

For example, on 2026-12-26 with `shortageCost: 120` (invented numbers):

```
2026-12-19 saved=0 extra=64800 measured=86340 forecast=86340 pods=431700
2026-12-20 saved=240 extra=31200 measured=86340 forecast=86340 pods=431700
2026-12-21 saved=0 extra=3600 measured=86340 forecast=86340 pods=431700
2026-12-22 saved=5400 extra=61200 measured=86340 forecast=86340 pods=431700
2026-12-23 saved=2100 extra=22500 measured=52200 forecast=52200 pods=261000
2026-12-24 saved=5700 extra=63000 measured=86340 forecast=86340 pods=431700
2026-12-25 saved=5160 extra=60900 measured=86340 forecast=86340 pods=431700
```

**Add it up yourself:**

1. Take all lines. They are the seven days before today, in UTC. For some minutes after midnight they are still the ones of
   the day before. A day without any data has no line.
2. Leave out each day with `measured` below 77,760 (90 % of the day) or `forecast` below 43,200 (half of it), unless the
   forecast lost on it: `extra` is more than `shortageCost` x `saved`. So missing hours can hide a profit, but not a loss
   that was seen.
3. Add up `saved` and `extra` of the days that are left. **The forecast pays when `shortageCost` x the sum of `saved` is more
   than the sum of `extra`.** Multiply, do not divide: `saved` can be negative, and a division then misleads.

In the example 2026-12-23 is left out: the store had no data for hours. The other six add up to `saved` 16,500 and
`extra` 284,700. 120 x 16,500 = 1,980,000 is more than 284,700, so the forecast pays, weekend included.

Six more things must be true, or it stays out today although it pays:

- At least 3 of the seven days have `measured` of 77,760 or more and `forecast` of 43,200 or more.
- `measured` of yesterday is 77,760 or more.
- Yesterday alone did not lose more than 1 % of its `pods`: `extra` - `shortageCost` x `saved` is not above that.
- The same holds for yesterday as the operator saw it itself. Beside your Deployment it compares the two minute by minute,
  with the forecasts that really came. The command above prints this for yesterday and today with `live` in the place of
  `days`. It counts when `measured` of yesterday is 77,760 or more there.
- Today has not cost too much so far, as the operator sees it itself (today's line of `live`): `extra` - `shortageCost` x
  `saved` is not above 5 % of yesterday's `pods` in `days`. This can change in the course of the day, in both directions.
- The operator's clock has not jumped by more than three minutes since yesterday (UTC) began. When it has,
  `status.centralForecast.clockJumped` says when ([why it matters](configuration.md#evidence-from-the-recorded-demand)).

If `saved` is 0 on every day, the forecast has nothing to offer here: there is no daily rise, your pods start fast enough,
`minReplicas` already covers it, or `prediction.predictiveExtra` is too small. Or a quarter of the pods are out just when
the traffic rises, on every day: because of a release at that time, or because their probes fail under the load. What a
forecast saves then is not seen, and the message says how many minutes of the week are listed as outages. Release at
another time, or raise `minReplicas`. This compares pod counts. It does not measure latency.

**When a day stays below 77,760**, one of these is the reason:

- **The query answers nothing for some hours of that day.** Run its parts for such an hour ([section 3](#the-query)). For a
  counter that is only there with traffic, there is a [form with a real zero](configuration.md#a-real-zero).
- **The Deployment was at 0 replicas, or gone.** That counts as an outage. When it is at 0 replicas for more than a tenth of
  every day, no day is ever known and the forecast is never used.
- **A long outage.** While a quarter of the pods or more are out, nothing is compared. This prints the outages that the
  operator saw:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{range .status.centralForecast.outages[*]}{.from} to {.until}{"\n"}{end}'
  ```

  Your store recorded them as low demand. So the days are played with these times and without them, and the worse result for
  the forecast counts. An outage that the operator did not see, because it was away or because the pods stayed Ready, is low
  demand for it, and can make the forecast look better than it is.

**When there is no line at all**, your recorded days cannot be replayed, or not yet: the message says why, what to change, and
when the next try is due. There is none for some seconds a day, too, while the operator asks for the recording: look again.
When you change the settings, all days are replayed with the new ones, usually within a minute.
What each field means: [configuration.md](configuration.md#the-evidence-in-the-status).

## 6. Switch to Active

There are two ways to let it act:

| | An HPA that gets the forecast ([section 8](#keep-it-and-give-it-the-forecast)) | Active mode |
|---|---|---|
| Who sets the count | your HPA, or KEDA's | the operator |
| A rise that comes every day | the forecast brings the pods before it | the same |
| A rise that nobody could know | the HPA's own metric answers it. A rate of requests is an average over a minute or two: looking every 15 seconds does not make that answer an earlier one. CPU can show a rise sooner | the measured rate answers it. It is the same average |
| Who removes pods, and when | the HPA, by its `behavior.scaleDown` | the operator, slowly and [by more rules](user-guide.md#9-scale-down-behaviour-and-headroom): not while many pods are out, for example |
| The operator is away | its last number counts for up to five minutes. Then the HPA goes on by its own metric: it adds pods, and removes none until the number is back | nothing is scaled until it is back |
| What it needs | the Prometheus Adapter or KEDA | nothing more |

**Do you have an HPA or KEDA? You can keep it.** Then nothing that works today is taken away, and it goes on by its own metric while the
operator is away. Best that metric does not come through the same adapter as the number
([what to choose](#keep-it-and-give-it-the-forecast)). The autoscaler stays in Recommend mode then. **Do you have none? Then take Active
mode**: it needs nothing more. What follows is Active mode; only the alerts below are for both ways.

You need not wait for `NetBenefit`: until then the reactive rule scales. But first:

- watch `Calculated` for at least one whole day, with its peak;
- remove every other owner of the replica count: an HPA or KEDA (section 8), and `replicas` in a manifest that a GitOps
  tool applies ([in the right order](coexistence.md#a-manifest-with-replicas));
- check that the cluster has room for `maxReplicas` pods;
- make sure that a pod can go without losing requests ([how](user-guide.md#pods-that-come-and-go-lose-no-request)).

[One command](user-guide.md#ask-before-the-switch-the-check) looks at most of this, and changes nothing. It says what is worth
a thought before the switch:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler exec deploy/pa-predictive-autoscaler-operator \
  -- /manager check shop/web-pa
```

Then write `mode: Active` into `web-pa.yaml` in place of `mode: Recommend`, and apply the file again. A `patch` would
hold only until somebody applies the file, which still says `Recommend`, for another change:

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
kubectl --kubeconfig <file> --context <context> -n shop describe pa web-pa
```

With the next decision, within a minute, `ScalingActive=True` says that the operator may write. The events `ScaledUp`
and `ScaledDown` show each change, and `ScaledUp` says when it was the forecast. Pods are added at once. They are removed slowly, and not in the first ten minutes
after the switch. After a fall the operator keeps 10 % spare capacity (`ScaleDownHeadroom=True`), so the count can stay
a little above `Calculated`. As a rule it does not do that for pods that only a forecast has added: they leave when the
evidence keeps the forecast out ([decision rule](configuration.md#decision-rule)). The evidence collected in Recommend mode
stays valid.

**Switch the alerts on** before you rely on it. With the Prometheus Operator, add this to `my-values.yaml` and upgrade
the release. The `networkPolicy` block is the one from section 4 with `metricsFrom` added: put it in the place of the
old one.

```yaml
metrics:
  labels: {release: <name of your kube-prometheus-stack release>}   # leave this line out without kube-prometheus-stack
  serviceMonitor: {enabled: true}
  alerts: {prometheusRule: {enabled: true}}
networkPolicy:
  prometheus:
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
    ports: [9090]
  metricsFrom:                                          # who may scrape the operator and the forecasting service
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
```

With its default values, kube-prometheus-stack loads only objects that carry the label of its own release, and reports no
others. `helm --kubeconfig <file> --kube-context <context> list -A` shows its name. **Check that it worked:** after a few
minutes the page `/rules` of your Prometheus lists the group `predictive-autoscaler`, and
`up{job="pa-predictive-autoscaler-operator-metrics"}` is 1.

What each alert means and what to do: [user guide, Alerts](user-guide.md#alerts).

### Try other settings beside the ones in use

Another query, another `capacityPerReplica` or another `shortageCost` can be tried while the autoscaler in use goes on scaling.
Create a second one for the same Deployment, under another name, with the settings that you want to try and `mode: Recommend`.
It writes nothing. `ConflictDetected=True` of the second one names the first; that is as it should be, and raises no alert. Its
other alerts come as those of any autoscaler do.

- **It is one more autoscaler for the forecasting service**, which serves 8 by default. If you have as many as it serves, raise
  `maxAutoscalers` first ([what to raise with it](helm.md#how-many-autoscalers)). If you do not, one that scales can lose its
  forecast to the second one when the service starts again.
- **Do not do this with the engine `legacyLstm`.** It keeps one model for each Deployment, so training the second autoscaler
  replaces the model of the first.
- **Look first whether the second one says `TelemetryAvailable=True`.** Without a rate it holds the count, and that is the
  count that the first one has set. So it agrees with the first one, whatever you try.

Compare the column `Calculated` of both, or look at both over some days. The second line leaves out the times without a rate:

```promql
predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler=~"web-pa|web-try"}
and on (namespace, autoscaler) predictive_autoscaler_condition{type="TelemetryAvailable",status="True"} == 1
```

The second one collects [evidence](#5-read-the-status) of its own, from the same recorded requests. Compare nothing but
`Calculated` and the evidence: its other numbers begin with the count that the first one has set. **For another
`capacityPerReplica` both show how many pods you would have, and not whether so many are enough:** a number that is too high
always looks better. [Measure it](configuration.md#measuring-capacityperreplica). The second one asks your metrics store as often
as the first one does, so delete it when you know enough.

## 7. When something fails

The alerts named here are the ones from section 6.

| What happens | What the autoscaler does |
|---|---|
| The forecasting service is down, slow or restarting | The reactive rule scales, from the next decision on. One decision waits for it for at most five seconds. After a restart the service first reads the recorded days again. The evidence is replayed from your store as if every forecast had come. When forecasts often fail to come just when they are needed, the operator sees it in its own comparison, and after a day that lost more than 1 % because of that the forecast stays out of the next one. |
| Yesterday's data has a gap | Up to five minutes: the forecast takes the higher of the two rates around it. Longer: no forecast for those minutes, and the reactive rule scales. |
| The forecast is wrong, for example because yesterday had a single event | It asks for at most `prediction.predictiveExtra` pods too many, and never for fewer than the traffic needs now. They leave after the usual waits, except those that the scale-down headroom covers: these stay until the demand falls or the evidence turns against the forecast. On the day itself it is out while it has cost 5 % of a day's pod time more than it saved. After a day on which it lost more than 1 % of the pod time it stays out of the next one, and it is used only while the last week pays. |
| **The metrics store is down or behind, the counter has disappeared, or the query answers nothing for another reason** | **The pod count is held.** More traffic is not followed until the rate can be measured again, and the forecast is back about three minutes after it. `TelemetryAvailable=False`, and an alert after ten minutes. This needs the guard in the query (section 3). |
| The Deployment's pods lose readiness | No pod is removed while a quarter of them or more are out, or while the ready ones are no more than the measured rate needs (`ScaleDownReadiness=True`): the low rate then does not mean low demand. While a quarter or more are out, nothing is compared, and your store records low demand. What is recorded then can only count against the forecast: one that only just pays may stay out for up to a week, and after more than about two hours it stays out on the next day. When it happens on every day at the time of the rise, the forecast stays out for good ([section 5](#5-read-the-status)). |
| New pods cannot be scheduled, or a quota is reached | `ScaleOutBlocked=True`, and an alert after ten minutes. |
| The traffic needs more than `maxReplicas` | The count stays at `maxReplicas`. `ScalingLimited=True`, and an alert after ten minutes. |
| The operator is down or restarts | Nothing is scaled until it is back, and no pod is removed in the first ten minutes. The evidence is in the status and comes from your store, so nothing is missing in it, unless an outage of the pods stands at one end of that time: then all of it counts as one. An outage that began and ended meanwhile looks like low demand. When the operator ended while it asked for the recording, for some seconds a day, the next one asks again, and uses no forecast until it has the answer. |
| Somebody sets the clock of the operator's node, or its machine sleeps | Up to three minutes: nothing. More: the reactive rule goes on, and the forecast stays out until the operator has watched a whole UTC day anew, as a rule until the second midnight after that ([why](configuration.md#evidence-from-the-recorded-demand)). |
| You roll out another pod template | The start times of your pods are measured anew: `fallbackDelaySeconds` applies until 20 of them are known, so keep it close to what they take. |
| Someone creates an HPA for the same Deployment | The operator stops writing and names it in `status.conflicts`. `ConflictDetected=True`, and an alert after five minutes. |

## 8. When you have an HPA or KEDA

You can keep it and give it the forecast, or let this autoscaler take its place ([which one](#6-switch-to-active)). **Does it go by CPU?**
Then [this page](hpa-on-cpu.md) has all of it in one piece, and the query needs no counter of requests.

### Keep it, and give it the forecast

An HPA runs as many pods as the highest of its metrics asks for. The operator publishes the number of pods that it would
run itself, in Recommend mode too. Add this number to your HPA as one more metric, and the HPA has the pods before the
daily rise. Its own metrics go on working: they add pods when something happens that yesterday did not show, or when a
release makes every request more expensive. The operator writes nothing.

**You have none yet?** The one in step 3 is complete: write your own names and numbers into it.

An HPA on an Argo Rollout stays where it is too: name the same Rollout [in the autoscaler](user-guide.md#an-argo-rollout), and
add the number to that HPA in the way described here.

1. **Leave the autoscaler in Recommend mode**, with the `minReplicas` and `maxReplicas` of your HPA.
   `ConflictDetected=True` names the HPA then. That is as it should be, and raises no alert.
2. **Let your store read the operator's metrics**: the values are in [section 6](#6-switch-to-active). The operator needs no
   right to change a replica count here. So you can set `operator.rbac.scaleWrite: false`, but only when none of its autoscalers is in
   Active mode: for them it would end the scaling.
3. **Add the number as a metric.** With KEDA it is one more trigger. The first one here stands for what you have:

   ```yaml
   apiVersion: keda.sh/v1alpha1
   kind: ScaledObject
   metadata: {name: web, namespace: shop}
   spec:
     scaleTargetRef: {name: web}
     minReplicaCount: 2
     maxReplicaCount: 20
     triggers:
       - type: cpu
         metricType: Utilization
         metadata: {value: "70"}
       - type: prometheus
         metadata:
           serverAddress: http://prometheus-operated.monitoring.svc:9090
           query: >-
             max(predictive_autoscaler_calculated_replicas{namespace="shop",autoscaler="web-pa"}
             and predictive_autoscaler_last_decision_timestamp_seconds > time() - 300)
           threshold: "1"                  # the number is a count of pods
           ignoreNullValues: "false"       # no number does not mean no pods
   ```

   Without KEDA, the [Prometheus Adapter](https://github.com/kubernetes-sigs/prometheus-adapter) can hand the number to
   your HPA. Its chart needs the address of your store (`url` and `port` under `prometheus:`; without them it asks a Service
   `prometheus` in the namespace `default`), and one more rule:

   ```yaml
   rules:
     external:
       - seriesQuery: 'predictive_autoscaler_calculated_replicas{autoscaler!=""}'
         resources: {overrides: {namespace: {resource: namespace}}}
         metricsQuery: >-
           max by (autoscaler) (<<.Series>>{<<.LabelMatchers>>}
           and predictive_autoscaler_last_decision_timestamp_seconds > time() - 300)
   ```

   And your HPA one more metric, the second one here. **Write only that one into the HPA that you have.** This file applied over it
   would replace your bounds, your target and your `behavior`:

   ```yaml
   apiVersion: autoscaling/v2
   kind: HorizontalPodAutoscaler
   metadata: {name: web, namespace: shop}
   spec:
     scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: web}
     minReplicas: 2
     maxReplicas: 20
     metrics:
       - type: Resource
         resource: {name: cpu, target: {type: Utilization, averageUtilization: 70}}
       - type: External
         external:
           metric:
             name: predictive_autoscaler_calculated_replicas
             selector: {matchLabels: {autoscaler: web-pa}}
           target: {type: AverageValue, averageValue: "1"}
   ```

4. **Look at both ends.** Asked by hand, your store answers the query with the number that `kubectl get pa` shows under
   `Calculated`. `kubectl describe hpa` lists the new metric with a value, not `<unknown>`, and `ScalingActive` is `True`.
   The value there is the number divided by the present pods: `1500m / 1` with four pods means that six are wanted.

What to know about it:

- **Your HPA's own metric has to show a sudden rise**, for no forecast knows of it. CPU shows one when the pods compute for every request.
  When they wait for something else, such as a database, take the requests per second. That is an average over a minute or two, so
  do not expect an earlier answer than the operator's only because your HPA looks more often.
- **An adapter that fails takes away everything that comes through it.** With both metrics from it the HPA changes nothing until it
  is back (with KEDA a `fallback` can set a count). CPU comes from the metrics-server instead, and goes on.
- **The second line of the query leaves out an old number.** An operator that hangs still shows its last one. So a number
  counts only when the same operator has decided in the last five minutes. Leave the `and` as it is: with
  `on (namespace, autoscaler)` behind it, an old number would pass because another operator has just decided.
- **Does your store hold more than one cluster, or more than one installation of the chart?** Then the autoscaler with the same
  namespace and name in another one counts as well, and the highest number wins. Add to the first line a label that only yours
  has: `cluster="prod"`, or what your store calls it, and for an installation `pa_install_namespace="predictive-autoscaler"`.
  In the rule of the Prometheus Adapter it is `{<<.LabelMatchers>>,cluster="prod"}`. The second line needs no label.
- **On days on which the forecast may not be used**, the number is what the measured requests need (`PredictionReady`).
- **Your HPA removes the pods**, by its own `behavior.scaleDown`. The number falls with the demand at once: the waits and
  holds of Active mode are not in it. The HPA waits as it always does: the highest wish of the last five minutes holds, by
  default, whichever metric it came from. So pods can stay some minutes longer than without the number.
- **When the number is missing**, because the operator or its metrics are gone, the HPA can still add pods by its other
  metrics, but removes none until the number is back. After that its `behavior.scaleDown` holds as always. When the number was
  away for longer than the `stabilizationWindowSeconds` there, five minutes by default, the removal can begin at once. If your
  ScaledObject has a `fallback`, KEDA supplies a substitute once consecutive failures exceed `failureThreshold`. By default it
  uses `fallback.replicas`. Other settings of `fallback.behavior` can change that number.
- **When the operator cannot measure the demand**, because its query has no answer, the number is the present count. So the HPA
  can add pods by its other metrics, but removes none until there is an answer again. After ten minutes the
  [alert](#6-switch-to-active) `PredictiveAutoscalerTelemetryUnavailable` says so.
- **For a missing number there are two more**: `PredictiveAutoscalerOperatorDown` when no
  operator has answered for ten minutes by default, and `PredictiveAutoscalerNotDeciding` when one answers, but has stopped
  deciding.
  When only the HPA does not get the number, `kubectl describe hpa` shows it.
- **Before you uninstall the operator**, take the number out of your HPA or ScaledObject
  ([the order](user-guide.md#14-uninstalling-safely)).
- **An HPA adds pods in steps.** If its `behavior` says nothing about it, it at most doubles them every 15 seconds, or goes to
  four. The ten minutes that the forecast looks ahead leave time for that.
- **An HPA ignores small differences**, 10 % by default: with eleven pods it does not follow a wish for twelve. From
  Kubernetes 1.35 on, an HPA that you write yourself can have a smaller `tolerance` in its `behavior`, for all of its
  metrics (KEDA 2.21 has no field for it).
- **Not with a minimum of 0.** For the operator a Deployment at 0 replicas is paused, and in an outage.
- **On an Argo Rollout an HPA does not wait for a release.** In Active mode the operator writes no count while
  [a canary is halted, or a version that was given up still gets requests](configuration.md#an-argo-rollout), because
  Argo's controller could not end the release then. Your HPA writes one, with this number or without it. So abort a
  halted canary, and then take the pause away as well. For a blue-green Rollout with a `postPromotionAnalysis`, set
  `abortScaleDownDelaySeconds: 0`: with any other value a count that your HPA writes after an abort can leave the service
  without pods, and nothing reports it.
- **The evidence is about the operator's own rule**: the measured requests, divided by `capacityPerReplica`. It says whether
  the forecast would have paid there, not what your HPA saves with it.

### Let this autoscaler take its place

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

- **Stop scaling.** The Deployment keeps its count. Write the mode into `web-pa.yaml` too, or the next `apply` of the
  file switches it on again:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type merge -p '{"spec":{"mode":"Recommend"}}'
  ```

- **Go on without forecasts.** Only the reactive rule scales:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type merge -p '{"spec":{"prediction":{"enabled":false}}}'
  ```

  For every autoscaler at once, set `operator.useCentralForecast: false` and upgrade the release. Pods that a forecast has
  added before can stay until the demand falls.
- **Go back to the HPA or KEDA.** Set `mode: Recommend` first. Then apply the saved HPA, or remove the pause from the
  ScaledObject.
- **Uninstall** as described in the [user guide](user-guide.md#14-uninstalling-safely). The CRD, your autoscalers and
  the forecasting service's volume stay until you delete them.

## 10. Limits

- **A daily pattern only.** Weekdays, holidays and trends are not known, and on the day the clocks change the pattern is
  one hour off.
- **Deployments and Argo Rollouts only.**
- **One rate only:** requests per second, or [messages of a queue](workers.md). In Active mode CPU and memory are not used. An HPA on CPU
  can stay, and [get the forecast of its own demand](hpa-on-cpu.md).
- **No cloud request signing** for the metrics store, and no client certificates.
- **One forecasting service**, one pod with one volume. While it is down, scaling is reactive.
- **No scaling to zero and no schedules.**
- **The evidence is a calculation** on recorded traffic: which pods would have been ready in time. It does not prove
  that your service would have been faster.
- **The evidence has blind spots:** Deployments that are often at 0 replicas, outages that nobody saw, forecasts that came too
  late, and start times that were not measured yet ([limitations.md](limitations.md)).

The full list: [limitations.md](limitations.md). The rules behind this page:
[configuration.md](configuration.md#central-forecast-preview).
