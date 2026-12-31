# User Guide

This guide walks you through Predictive Autoscaler from a first local try to running it on your own workload, and
explains every feature you can see or change. It is written for an operator who is new to the product. The reference
pages hold the full details; this guide links them where they matter.

> **Status:** a research prototype, tested only in test environments with generated load. It has no published
> performance figures. Try it on a test cluster first, and keep a reactive autoscaler you trust ready as a fallback.

Contents:
[1. What it does](#1-what-it-does-and-when-to-use-it) ·
[2. The parts](#2-the-parts) ·
[3. Try it locally](#3-try-it-locally-quickstart) ·
[4. Install with Helm](#4-install-with-helm) ·
[5. Your first autoscaler](#5-create-your-first-autoscaler-in-recommend-mode) ·
[6. Read its status](#6-read-its-status) ·
[7. Get forecasts](#7-get-forecasts) ·
[8. Switch to Active, and stop](#8-switch-to-active-and-how-to-stop) ·
[9. Scale-down and headroom](#9-scale-down-behaviour-and-headroom) ·
[10. Next to HPA/KEDA/VPA/GitOps](#10-running-next-to-hpa-keda-vpa-and-gitops) ·
[11. Monitoring](#11-monitoring-metrics-the-help-dashboard-and-alerts) ·
[12. Security](#12-security) ·
[13. Upgrading](#13-upgrading-and-the-api-group-migration) ·
[14. Uninstalling](#14-uninstalling-safely) ·
[15. Troubleshooting](#15-troubleshooting) ·
[16. Limitations](#16-limitations) ·
[17. Glossary](#17-glossary)

## 1. What it does and when to use it

Predictive Autoscaler sets the replica count of a Kubernetes **Deployment** from its **request rate**. It combines two
answers on every reconcile:

- **Reactive:** how many pods the request rate measured right now needs;
- **Forecast:** how many pods the highest forecast request rate in the next few minutes (the *lead window*) needs.

It takes the **higher** of the two, kept within your minimum and maximum. A forecast can therefore only add capacity
ahead of a rise; it never removes capacity the measured rate needs. When no usable forecast exists, the decision is
reactive only. When the request rate cannot be measured at all, the replica count is **held**, never scaled on a guess.
Both answers divide by one number you configure: the request rate one replica serves within its SLO
(`capacityPerReplica`), or [a part of the CPU that a pod asks for](cpu.md). Without it the operator calculates nothing and holds the
current count; it never assumes one.

Use it for a stateless Deployment whose traffic follows a daily pattern and whose pods take long enough to start that
scaling after the rise is too late. It is less useful for traffic without a repeating pattern. It goes by one number: the
request rate, the [messages of a queue](workers.md), or [the CPU that all pods use](cpu.md). Memory is not used.

The forecast is the request rate of one day earlier, read from your metrics store. Nothing is trained.
**[Getting started](getting-started.md)** is the shortest way to it, and
**[predictive scaling, step by step](predictive-scaling.md)** explains every choice on the way. An older engine, which
trains a neural network for every autoscaler, can be installed instead: [legacy-engine.md](legacy-engine.md).

Every autoscaler starts in **Recommend** mode: it computes and publishes what it would do and changes nothing. You
switch it to **Active** when you trust its recommendations.

## 2. The parts

| Part | What it does |
|---|---|
| **Operator** (Go) | Watches `PredictiveAutoscaler` objects. On each reconcile it measures the request rate, asks the forecasting service for a forecast, decides a replica count, publishes it in the status and metrics and, in Active mode only, writes it to the Deployment's `/scale`. |
| **Forecasting service** (Python) | Serves the forecast for one autoscaler at a time: the highest rate expected within the next minutes. It reads the autoscaler and its Deployment from the Kubernetes API, reads the history itself with the autoscaler's compiled query, and refuses when a request does not fit. |
| **Your metrics store** | Any Prometheus-compatible query API (Prometheus, VictoriaMetrics, Thanos Query, ...) that holds your workload's request counter. Both parts read it. |

The Helm chart installs the first two; it does not install any `PredictiveAutoscaler`. Those live with the workloads
they scale. The older engine has another service, `ml-api`, and a third part: a **trainer** for each autoscaler
([legacy-engine.md](legacy-engine.md)). Details: [concepts.md](concepts.md).

## 3. Try it locally (quickstart)

The fastest way to see the whole loop is the kind quickstart. It creates its own throwaway kind cluster with its own
kubeconfig (it never touches `~/.kube/config`), builds the images from your checkout, installs the chart with TLS,
authentication and NetworkPolicies on, and runs a tiny HTTP app with a request generator and a small metrics store.

You need Docker, kind v0.33 or later, kubectl, Helm and Python 3, about 6 GiB of memory and 15 GiB of free Docker
disk. The first image build can take several minutes.

```sh
quickstart/kind.sh up
quickstart/kind.sh status
quickstart/kind.sh active
quickstart/kind.sh stop
quickstart/kind.sh down
```

`up` installs everything, and the autoscaler starts in Recommend mode. `status` shows the conditions, the replica counts
and the last forecast. `active` lets this demo's operator scale. `stop` goes back to Recommend, and the replica count
stays. `down` deletes only this quickstart's cluster.

To see pods that are ready **before** the demand arrives, use `quickstart/kind.sh up --predictive` instead (its own
`PA_QUICKSTART_STATE` directory, about 30 minutes): two copies of one application get the same traffic, one of them may
act on the forecast, and `quickstart/kind.sh compare` shows what each did in every traffic wave.

On a plain `up` the demo stays at one replica while the operator *recommends* at least two, and
`ForecastAvailable=False` is expected: the forecast is the demand of one day earlier, and this cluster is new. A third
run, `up --synthetic-history`, shows the older engine: it imports eight days of generated traffic and trains a small
demonstration model. Generated history proves that installation, forecasts and scaling work; it says nothing about
forecast quality. Details: [quickstart/README.md](../quickstart/README.md).

## 4. Install with Helm

Requirements: Kubernetes 1.33–1.35 (tested; the chart admits any version from 1.33, later ones are untested), Helm, a
default storage class (ReadWriteOnce), and a Prometheus-compatible query API holding your workload's request counter.
Istio is needed only for the `istio` metric preset; KEDA is optional. There are no published release images yet: build
them from source ([getting-started.md](getting-started.md#2-build-the-images)), which also gives you the `<tag>` below.
Always pass an explicit kubeconfig and context, and start on a test cluster.

The values you must set:

```yaml
images:
  operator: {repository: <registry>/predictive-autoscaler-operator, tag: "<tag>"}
  statisticalForecaster: {repository: <registry>/predictive-autoscaler-forecaster-statistical, tag: "<tag>"}
prometheus:
  url: http://prometheus-server.monitoring.svc:80          # your query API: its Service and port
                                                            # (kube-prometheus-stack: ...-prometheus, port 9090)
networkPolicy:
  prometheus:                                               # where it runs (or networkPolicy.enabled: false)
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
```

```sh
helm --kubeconfig <file> --kube-context <context> upgrade --install pa charts/predictive-autoscaler \
  -n predictive-autoscaler --create-namespace -f my-values.yaml --wait --timeout 6m
```

Run the same command after every change of `my-values.yaml`, also after one that failed. If it times out, the first rows
of the [troubleshooting table](#15-troubleshooting) say what to look at.

Install one release per cluster, or give several releases disjoint `operator.watchNamespaces`. Other options you may
want:

| Value | What it does |
|---|---|
| `prometheus.auth.existingSecret`, `prometheus.caSecret`, `prometheus.headers` | Access to a metrics store that needs a bearer token or basic authentication (from a Secret you create), a private CA, or a tenant header such as `X-Scope-OrgID`. Every part gets the same access. [How, with an example](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca). |
| `operator.watchNamespaces` | Limit the operator to these namespaces (empty: all). The forecaster enforces the same list: a forecast request for another namespace is refused before any lookup (HTTP 422; in the v2 API with the reason `IdentityMismatch`). Its read permissions stay cluster-wide, so the list, not RBAC, is the forecaster's namespace boundary. |
| `operator.forecastLedger.enabled` | Keep one JSON line for every decision, for auditing ([The decision ledger](helm.md#the-decision-ledger)); on an emptyDir unless you give `persistence.existingClaim`. |
| `forecaster.statistical.persistence.*` | The forecasting service's volume: size, storage class, `retain` (`true` by default: the chart-created claim is kept on uninstall), or your own `existingClaim`. |
| `forecaster.statistical.maxAutoscalers` | How many autoscalers the service forecasts for, 8 by default ([what to raise with it](helm.md#how-many-autoscalers)). |
| `forecaster.auth.*`, `forecaster.tls.*` | Authentication and TLS between the operator and the forecasting service (on by default; see [Security](#12-security)). |
| `networkPolicy.*` | The NetworkPolicies (on by default): DNS, Kubernetes API addresses and ports, Prometheus peers, who may scrape metrics. |
| `metrics.serviceMonitor` / `metrics.vmServiceScrape` | Scrape objects for the Prometheus Operator or the VictoriaMetrics Operator. |
| `metrics.labels` | Labels on these objects and on the alert rules. kube-prometheus-stack loads none of them without its label ([Scraping](#scraping)). |
| `metrics.alerts.*` | Alert rules as a `PrometheusRule` or `VMRule`, their thresholds and extra labels ([Monitoring](#11-monitoring-metrics-the-help-dashboard-and-alerts)). |
| `dashboards.*` | The Grafana "Help & Overview" dashboard as a ConfigMap for the Grafana sidecar. |

`values.yaml` documents every option and `values.schema.json` rejects unknown keys. After the install, `helm status`
prints the chart's notes. Full reference: [helm.md](helm.md).

## 5. Create your first autoscaler in Recommend mode

Before you start, check that nothing else scales the Deployment
([checklist](coexistence.md#checklist-before-creating-a-predictiveautoscaler)). In Recommend mode a conflict is only
reported, so you can also create the autoscaler next to an existing HPA to compare the two.

```yaml
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Recommend
  targetDeployment: {name: web, namespace: shop}      # same namespace as the autoscaler
  minReplicas: 2
  maxReplicas: 20
  metrics:
    requests:
      capacityPerReplica: "40"                        # requests per second ONE ready replica serves within its SLO
      source:
        preset: prometheus
        query: >-
          sum(rate(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[2m]))
          and count(last_over_time(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[30s]))
  prediction:
    predictiveExtra: {maxReplicas: 4, maxPercent: 100}   # the most pods a forecast may add
  behavior:
    startup: {fallbackDelaySeconds: 120}              # how long a new pod takes until it is Ready
    centralForecast: {shortageCost: 120}              # lets a forecast raise the decision, on days when it pays
```

An autoscaler of the older engine names it, and has other fields:
[legacy-engine.md](legacy-engine.md#3-name-it-in-every-autoscaler).

The fields that matter:

- **`mode`**: `Recommend` (the default, also when absent) or `Active`.
- **`minReplicas` / `maxReplicas`**: the bounds of every decision.
- **`metrics.requests.capacityPerReplica`**: the requests per second one ready replica serves while meeting its SLO
  (for example its p99 latency target). Decimals are allowed (`"12.5"`). The number above is only an example: measure
  yours with a load test ([how](configuration.md#measuring-capacityperreplica)). There is **no default**: without it the
  autoscaler reports `CapacityConfigured=False` (reason `CapacityMissing`), shows no calculated count and holds the
  current one. The older integer field `targetRPS` means the same and still works, but is deprecated; set one of the
  two, never both.
- **`metrics.cpu.targetPercent`**, in place of all of `metrics.requests`: the autoscaler goes by the CPU of the pods, as an
  HPA does ([when that is a good measure](cpu.md)).
- **`metrics.requests.source`**: where the request rate comes from. `preset: istio` (the default) reads Istio's
  `istio_requests_total` for the Deployment. `preset: prometheus` uses your `query`, which must return **exactly one
  series, in requests per second, for this Deployment**. It may use only `{{ .Namespace }}` and `{{ .Name }}` (the
  Deployment's namespace and name); no other template features are allowed. **If the autoscaler is part of a Helm chart**,
  write the plain names, or `{{ "{{ .Namespace }}" }}` and `{{ "{{ .Name }}" }}`: Helm fills in the short form itself, with
  nothing, and the operator refuses what is left (`namespace=""`).
  The range in the query, `[2m]` above, should be **at least four times your scrape interval**: with fewer than two
  samples in it the query returns nothing and the replica count is held. The second line is a guard: without a fresh
  sample of the counter the query returns nothing either. Its time, `[30s]`, is two scrape intervals.
  **VictoriaMetrics needs another first line**, or every rollout looks like more traffic. Both forms, and how to check
  them: [the query, step by step](predictive-scaling.md#the-query).
  The `istio` preset uses `[1m]`, which needs a scrape every 15 seconds or faster, and has no guard. With a scrape
  every 60 seconds, for example, use the same counter like this:

  ```yaml
  source:
    preset: prometheus
    query: >-
      sum(rate(istio_requests_total{reporter="destination",destination_workload="{{ .Name }}",destination_workload_namespace="{{ .Namespace }}"}[5m]))
      and count(last_over_time(istio_requests_total{reporter="destination",destination_workload="{{ .Name }}",destination_workload_namespace="{{ .Namespace }}"}[2m]))
  ```
- **`prediction.predictiveExtra`**: the most a forecast may add to the pods that the traffic needs now: `maxReplicas`
  pods, and at most `maxPercent` of them. The defaults are 2 pods and 50 %. `prediction.enabled: false` switches the
  forecast off.
- **`behavior.startup.fallbackDelaySeconds`**: how long a new pod takes until it is Ready. The operator looks at least
  that far ahead, and never less than ten minutes (`prediction.minLeadSeconds`).
- **`behavior.scaleDown.headroomPercent`**: spare capacity a scale-down must leave (default 10; see
  [section 9](#9-scale-down-behaviour-and-headroom)).
- **`behavior.scaleDown.demandMemorySeconds`**: how long a scale-down remembers the highest measured rate (default 600, ten
  minutes; `0` switches it off).
- **`behavior.centralForecast.shortageCost`** (preview): lets the forecast raise the decision on days it recently paid
  for itself ([configuration.md](configuration.md#central-forecast-preview)): how many minutes of one idle pod you would
  pay to avoid one minute with a pod too few. Without the block the forecast is only published. Not used for decisions with
  other `prediction.families` than `[seasonalNaive]`, with `prediction.historyDays` below 9, or when the operator was
  installed with `operator.useCentralForecast: false`.

What the example leaves out has a default that fits: one decision a minute, a forecast from the day before, and the
engine that the chart installs ([the list](predictive-scaling.md#4-install-and-create-the-autoscaler)). The CRD accepts
some fields the operator ignores (`metrics.memory`, `resources`, `targetDeployment.container`). Every field:
[configuration.md](configuration.md).

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa
```

Within one reconcile you should see `Ready=True`, `CapacityConfigured=True` and `TelemetryAvailable=True` for the
current generation, and a calculated replica count. The Deployment does not change.

### An Argo Rollout

Do you release with [Argo Rollouts](https://argo-rollouts.readthedocs.io/)? Then the autoscaler can scale the Rollout:

1. **Allow it.** Add this to `my-values.yaml` and upgrade the release. The operator and the forecasting service may then
   read Rollouts, and the operator may set their replica count:

   ```yaml
   operator:
     rbac: {argoRollouts: true}
   ```

2. **Name the Rollout.** In the autoscaler above, write this in place of `targetDeployment`. The Rollout must be in the
   autoscaler's namespace:

   ```yaml
   spec:
     scaleTargetRef: {apiVersion: argoproj.io/v1alpha1, kind: Rollout, name: web}
   ```

Everything else in this guide stays the same. "The Deployment" in it then means your Rollout, and in the commands you write
`rollout` in place of `deployment` or `deploy`. In the middle of a release:

- **The autoscaler goes on scaling**, and both versions get the new count (a canary keeps the size that a step
  `setCanaryScale` gives it). A forecast can add pods during a canary or before you promote a blue-green release.
- **`Ready` counts the pods that get requests**, not those of a preview. An outage is judged by them too.
- **The start time of the pods is not measured**, so set `behavior.startup.fallbackDelaySeconds` for a Rollout.
- **It writes nothing while a canary is halted**, by you (`spec.paused: true`) or by an inconclusive analysis, and while a
  version that you aborted or rolled back still gets requests from a router or as the active one of a blue-green release.
  Argo Rollouts could not take the version away otherwise. `ScalingActive=False` says `ReleaseHold` then. At a pause step
  the canary is scaled.
- **After an abort, put the last good version back**: by a revert in Git, or with `kubectl argo rollouts undo web
  --to-revision=<n>`, where `n` is the revision that `kubectl argo rollouts get rollout web` marks as stable. Without
  `--to-revision` you get the revision before the present one, which may be another failed one. An abort alone is not enough:
  a failed canary with a router keeps a part of the requests until all pods of the stable version are Ready, and a failed
  blue-green version keeps all of them until every pod of its own is Ready.
- **Does your blue-green Rollout have a `postPromotionAnalysis`?** Set its `abortScaleDownDelaySeconds` to 0. With any other
  value, also with the default of 30, a failed analysis can leave the service without pods
  ([why](configuration.md#an-argo-rollout)). With 0 the pods of the failed version stay until the good one is back.
- **A release waits while the count rises faster than your pods start**, and so does the way back to an older version. If
  you have to get away from a bad version at such a time, set `mode: Recommend` until the good one serves.
- **Promote a blue-green release when all pods of its preview are Ready.** Argo Rollouts forgets a promotion that comes
  while the preview gets pods for a new count. The release waits again then: promote it once more.

The details, and what an HPA on the Rollout does in a release: [configuration.md](configuration.md#an-argo-rollout).

#### A Deployment that becomes a Rollout

Do you have an autoscaler for a Deployment, and [turn the Deployment into a
Rollout](https://argo-rollouts.readthedocs.io/en/stable/migrating/)? In this order there are enough pods all the time. Do
one step after the other: one GitOps sync with several of them can remove pods that are still needed.

1. Allow Rollouts, as above.
2. Create the Rollout beside the Deployment, **with the same name**, and with enough replicas: the count that the
   Deployment has now, or that of the next peak if the demand is about to rise. The autoscaler scales the Deployment until
   step 4, but by then the pods of the Deployment may get no requests any more. A blue-green Rollout takes its active
   service over as soon as its own pods are Ready, and one with a router its stable service. With a `workloadRef` and
   `scaleDown`, Argo Rollouts removes the pods of the Deployment.
3. Wait until the pods of the Rollout are Ready. Otherwise the operator takes step 4 for an outage. If you use
   `operator.writeAllowlist`, add the Rollout with its UID ([how](helm.md#limiting-the-replica-write-to-reviewed-deployments-by-uid)).
4. Name the Rollout in the autoscaler, in place of the Deployment.
5. Wait until `Ready` is at least `Calculated` in `kubectl get pa`, for the Rollout. For up to a minute after step 4 the
   numbers are still those of the Deployment: `kubectl get pa web -o jsonpath='{.status.targetKind}'` says which.
6. Only now delete the Deployment. With a `workloadRef` the Rollout still needs it: scale it to 0. Until your first
   release, `scaleDown: progressively` starts pods of the Deployment again for a while at each scale-out.

If the Rollout has another name, the `istio` preset sees only the requests that its own pods get. It is then scaled down to
its share about ten minutes after step 4, although it gets all of them when the Deployment goes.

## 6. Read its status

### `kubectl get pa`

| Column | Meaning |
|---|---|
| Target | The Deployment or the Rollout it scales: the name in `spec.targetDeployment` or `spec.scaleTargetRef`. |
| Min, Max | `spec.minReplicas` and `spec.maxReplicas`. |
| Mode | The mode applied in the last reconcile (`status.mode`). |
| Current | The target's replica count (`status.currentReplicas`). |
| Calculated | The decision: what the operator would set now (`status.calculatedReplicas`), or the held count while the request rate cannot be measured. Empty while no per-replica capacity is configured (the recommendation is incomplete) and while the target is paused at 0 replicas. |
| Applied | The last count the operator successfully wrote. Empty until the first write; it keeps showing that last write after a switch back to Recommend, and is cleared only when the target is replaced, or the autoscaler names another one. |
| Ready | The target's **ready replicas** (`status.readyReplicas`), not the `Ready` condition. |
| Age | Since the autoscaler was created. |

### More in `kubectl get pa <name> -o yaml`

- `observedGeneration`: the spec generation the status describes. Trust a condition only when it matches
  `metadata.generation`.
- `forecastReplicas`: the replica count from the forecast alone (absent when no forecast was used).
- `stabilizedReplicas`: Active mode only, what will be applied after the scale-down rules.
- `appliedReplicas`, `lastScaleTime`: the last successful write (kept after a switch to Recommend). `lastPrediction`: when the forecast in use was issued.
- `metricSource`: the compiled query (`query`, `sha256`, `observedGeneration`, `targetUID`, `contract`). Run this query
  yourself when the telemetry looks wrong.
- `conflicts`: other replica writers found on the target (`group`, `kind`, `namespace`, `name`, `reason`).
- `targetKind`, `targetName`, `targetUID`: the Deployment or the Rollout the status describes. A replaced one clears the
  write history. After a change to another target that cannot be read, Current and Ready show 0.
- `predictedReplicas`: deprecated; use `calculatedReplicas` and `forecastReplicas`.
- `centralForecast` (preview, with `behavior.centralForecast`): the evidence for the forecast's central value. `days` has
  what the forecast would have saved and what it would have cost on each of the last seven UTC days, replayed from the demand
  that your metrics store recorded ([how to add it up](predictive-scaling.md#5-read-the-status)). `live` has the same numbers
  for yesterday and today as the operator compared them itself: they can keep a forecast out, never let one in. `outages` says
  when the operator saw a quarter of the pods or more out of service. `centralForecast.history.summary` says in one sentence
  what the forecast would have done on all recorded days: on how many it would have been allowed, the shortage without and
  with it, the replica-time it would have added, and from which `shortageCost` it would have paid. It appears right after the
  decision with the first forecast, also in Recommend mode, and is renewed once a day: with
  `behavior.startup.fallbackDelaySeconds` set, about two minutes after you create the autoscaler
  ([what it needs and what it assumes](configuration.md#evidence-from-the-recorded-demand)):
  `kubectl -n shop get pa web-pa -o jsonpath='{.status.centralForecast.history.summary}'`

### Conditions and reasons

| Condition | True means | Reasons |
|---|---|---|
| `Ready` | The last reconcile completed. | `ReconcileCompleted` (True). When False, the reason names the failure: `CrossNamespaceTarget` (the target is in another namespace; nothing is written), `DeploymentNotFound`, `RolloutNotFound`, `RolloutUnreadable` (the operator may not read Rollouts, or Argo Rollouts is not installed; the message says which), `InvalidMetricQuery` (the query breaks the template rules, or has a matcher without a value such as `service=""`, or the target's name is too long for `metrics.cpu`; nothing is written), `ScalingError` (the write to `/scale` failed; it is decided again every 15 seconds). |
| `CapacityConfigured` | It is known what one replica can take; the message names it. | `CapacityPerReplica` (True); `CPUTarget` (True: `metrics.cpu.targetPercent` of the CPU that a pod asks for); `DeprecatedTargetRPS` (True, from the deprecated `targetRPS`: move to `capacityPerReplica`); `CapacityMissing` (False: none of these fields is set, so nothing is calculated and the count is held); `CPURequestUnknown` (False: a container asks for no CPU, or the pods could not be read; the message says which); `CapacityInvalid` (False: a value the API server would reject, such as both fields at once). |
| `TelemetryAvailable` | The request rate was measured. | `Measured`; `MetricsUnavailable` when the query failed, returned no series, several series, a partial answer, or a value that is no rate: below 0, infinite, or `NaN` (the message says which). The replica count is then held. With no series the message also says what to check. |
| `ForecastAvailable` | A forecast took part in the decision. | `Used`; `Disabled` (`spec.prediction.enabled: false`); `Unavailable` (no history yet, a refusal or an outage: see [section 7](#7-get-forecasts)); `NotTrusted` (the forecast arrived, and without `behavior.centralForecast` no decision may use it; with it its own reason instead, for example `EvidenceCollecting` or `NoNetBenefit`); `Rejected` (the answer failed the operator's checks); `LeadInsufficient` (no start time to plan with); `SettingsInvalid`; `CapacityMissing` (no forecast is requested without a per-replica capacity); with engine `legacyLstm`, `HorizonElapsed` (every step of the cached forecast has passed) and `SanityRejected` (its first step exceeded ten times the measured rate, so it was discarded); and the authentication failures `Unauthorized`, `Forbidden`, `AuthUnavailable`, `AuthMisconfigured` ([section 12](#12-security)). |
| `ScalingActive` | Scaling is permitted: Active mode, a target above 0 replicas, no conflict, the check succeeded, no held release, no guard abort, a capacity configured, telemetry measured. It does not mean a write happened; `Applied`, `lastScaleTime` and the `ScaledUp`/`ScaledDown` events show writes. | `Active`; `RecommendMode`; `TargetPaused` (the Deployment has 0 desired replicas: nothing is written in any mode, see [Pausing a target](#pausing-a-target)); `CapacityMissing` (holding because it is not known what one replica can take; `CapacityConfigured` says why); `TelemetryHold` (holding because the rate is unavailable); `BoundsEnforced` (nothing could be measured or calculated, and the count was outside `[minReplicas, maxReplicas]`: it is brought inside them, and the message says whether that was written); `TargetNotAllowed` (the operator's write allowlist does not name this Deployment at its current UID; nothing is written until the list does); `Conflict` (another writer); `CheckFailed` (the coexistence check failed); `ReleaseHold` ([a Rollout](#an-argo-rollout) whose canary is halted, or whose given-up version still gets requests: nothing is written until that has passed); `GuardAborted` (a last-moment check stopped a write; it retries within seconds); or the failure reason from `Ready`. |
| `ConflictDetected` | Another replica writer has the same target. | `NoConflict` (False); `ReplicaWriter` (True: an HPA, an unpaused KEDA ScaledObject, another Active PredictiveAutoscaler or a legacy-group autoscaler); `CheckFailed` (status `Unknown`: the check could not finish, which blocks writes like a conflict). |
| `VPAInterference` | A VerticalPodAutoscaler changes the pods' requests. | `None` (False); `VPAUpdatesPods` (True: a VPA in any mode except `Off`; scaling continues, but per-pod capacity may drift); `CheckFailed` (status `Unknown`). |
| `PredictionReady` | Not with engine `legacyLstm`: the operator verified the last forecast as usable now (ready to activate; Recommend still makes no writes). | `Ready` (True). False with the forecasting service's reason (`HistoryInsufficient`, `CalibrationInsufficient`, `ShadowInsufficient`, `CoverageLow`, `DataUnavailable`, `IdentityMismatch`, `StateUnavailable`, `ConfigurationNotValidated` (the grid, lead, target and family set are not a configuration the trust rules were validated for: see "Validated configurations" in section 11), `LeadInsufficient`, `ReplayGateMissing`) or the operator's own: `SettingsInvalid`, `CapacityMissing`, `RequestRefused` (the service refused the request), `AutoscalerLimitReached` (the service already serves as many autoscalers as it is configured for; it lasts while every registration is in use, see [helm.md](helm.md)), `ForecastRejected` (the answer failed the operator's checks), `NotEligible`, `EvidenceInsufficient`, `EvidenceStale`, `IssuedInFuture`, `DeadlinePassed`; with `behavior.centralForecast` ([configuration.md](configuration.md#central-forecast-preview)) `NetBenefit` (True: it paid for itself over the last week), and False with `EvidenceCollecting` (as a rule not three measured days with forecasts yet, or yesterday was not measured; the message says what is missing, why the recorded demand cannot be replayed, or that the operator's clock has jumped), `NoNetBenefit` (it cost more than it saved, over the last week or yesterday alone), `NotReleased` (it pays, but the operator was installed without `operator.useCentralForecast: true`), `NotEvaluated` (the target is paused, not there or in another namespace, a Rollout cannot be read, or the query is invalid), `CadenceTooSlow` (decisions are too far apart: the message names the two settings), `ForecastMissing` or `RateUnavailable` (no usable forecast, or no measured rate, right now). Collecting evidence is normal: decisions are reactive meanwhile. |
| `ScaleOutBlocked` | A scale-out cannot complete. | `Unschedulable` (a pod the scheduler cannot place), `QuotaExceeded` or `FailedCreate` (the ReplicaSet cannot create pods) (True); for [a Rollout](#an-argo-rollout) also `InvalidSpec` (its controller ignores it until its spec is put right), `CanaryHalted` (a canary that is paused by hand or by an inconclusive analysis follows no new count) `ActiveVersionNotScaled` (a third version came before the active one of a blue-green release was stable, and only the other two are scaled) and `ControllerBehind` (its controller has not taken note of the count, so it is probably not running) (True); `None` (False); `ReleaseUnfinished` (False: a release of a Rollout is not finished, or was aborted, and no pod start is measured); `PodsUnreadable` (status `Unknown`: the operator may not read the target's ReplicaSets or pods); `OwnershipUnresolved` (status `Unknown`: the target's current ReplicaSet could not be identified with certainty). Only the current ReplicaSet's pods count, and in a release of a Rollout those of every version that gets requests. |
| `ScaleDownHeadroom` | A scale-down is held to keep headroom. | `Holding` (True); `NotHolding` (headroom is not blocking a scale-down; it says nothing about how much spare capacity exists); `RecommendMode`. Informational: never affects `Ready` or `ScalingActive`. |
| `ScaleDownReadiness` | A scale-down is held because the target cannot serve. | `TargetNotReady` (True: a quarter of the pods or more were Ready and are not now, or some pods are not Ready and the Ready ones are no more than the measured rate needs, so a low rate does not show that demand fell; look at the pods); `NotHolding`; `RecommendMode`. Informational too. |
| `ScalingLimited` | The decision needs more replicas than `maxReplicas`; the message gives both numbers. | `TooManyReplicas` (True); `DesiredWithinRange` (False); `NotMeasured` (False: no measured rate or no capacity, so the need is not known). Set in both modes. |

### Events

`kubectl describe pa <name>` shows events. They are emitted when a condition changes, not on every reconcile: `ScaledUp`
and `ScaledDown` (each applied change; `ScaledUp` names what asked for it: "the forecast asks for 7, the measured rate for 5"); `TelemetryUnavailable` / `TelemetryRestored`; `ForecastUnavailable` /
`ForecastRestored`; `ScalingInactive` / `ScalingActive`; `CapacityNotConfigured` (Warning) / `CapacityConfigured`;
`ScaleOutBlocked` (Warning) / `ScaleOutUnblocked`; `ScaleDownHeld` (Warning: the target is not ready) /
`ScaleDownHoldEnded`; `ScalingLimited` (Warning, at most once an hour); `PredictionReady` / `PredictionNotReady` (a
warning only for `ForecastRejected`, `RequestRefused`, `SettingsInvalid` and `AutoscalerLimitReached`);
`ReconcileFailed` / `ReconcileRecovered`; `RecommendMode`, `Disabled`, `TargetPaused` and the central forecast's
`EvidenceCollecting`, `NoNetBenefit`, `NotReleased`, `NotEvaluated` and `CadenceTooSlow` (configured or normal states,
type Normal); and for coexistence `ConflictDetected` (a warning only in Active mode), `ConflictResolved`,
`ConflictCheckFailed`, `VPAInterference` and `VPAInterferenceCleared`.

## 7. Get forecasts

There is nothing to train. The forecasting service loads the autoscaler's request history from your metrics store once,
and then asks only for what is new. The forecast for the next minutes is the request rate of one day earlier.
(The [older engine](legacy-engine.md) trains a model instead.)

**What a forecast needs.**
1. **One day of history.** A gap of up to five minutes is bridged. Where the rate of one day earlier is not known there
   is no forecast, and `PredictionReady` says `HistoryInsufficient`.
2. **A time to plan with:** `behavior.startup.fallbackDelaySeconds`, how long a new pod takes until it is Ready. Once
   the operator has watched 20 starts within seven days it uses what it measured. With neither, `PredictionReady` says
   `LeadInsufficient`.

**What it needs to raise a decision.** Your permission, and evidence. You allow it in the autoscaler
(`behavior.centralForecast.shortageCost`); with `operator.useCentralForecast: false` in the chart none may act. The operator
collects the evidence: it compares every day with the forecast and without. It needs three measured days out of the last seven,
and on these together the forecast must have saved more than it cost, at your price. With the day before them that makes
about four days of history. Days that your metrics store already holds count. On every other day, and in every
minute without a forecast, the reactive rule decides. A forecast adds at most the pods that
`prediction.predictiveExtra` allows. [What each answer of the status means](predictive-scaling.md#5-read-the-status).

**What refusals and outages mean.** The forecasting service refuses a request that does not fit the autoscaler it reads
from the Kubernetes API (HTTP 422). It answers 503 while the history is being loaded, and when the Kubernetes API, your
metrics store or its own volume fails. Or it does not answer at all. The result is the same each time: this decision is
reactive, `ForecastAvailable` is False, and `PredictionReady` names the reason. A forecast counts only for the minute it
was asked for, so the operator does not go on with an old one. Pods that the last one has added leave with the usual waits,
down to the headroom ([section 9](#9-scale-down-behaviour-and-headroom)). Failed authentication shows as `Unauthorized`, `Forbidden`,
`AuthUnavailable` or `AuthMisconfigured` ([section 12](#12-security)).

**A slow or silent forecasting service is waited for only within an allowance.** One forecast request waits at most
5 seconds, and all forecast requests of all autoscalers together at most 5 seconds plus one sixth of the elapsed time for
each of the operator's workers, whether the service answers slowly, answers with errors or does not answer at all.
Requests the allowance does not cover are not sent; reactive scaling goes on, and an answer that arrives too late is
never used. The same rule, with its own allowance, bounds the metrics query; without a measured rate the count is held
([configuration.md](configuration.md#waiting-for-the-forecasting-service-and-the-metrics-backend)).

Losing the forecast leaves you with reactive scaling. Losing the **request rate** is more serious: the operator then
holds the current replica count and does not follow demand in either direction until telemetry returns
(`TelemetryAvailable=False`, `ScalingActive=False` with `TelemetryHold`). Only the bounds still apply: a count below
`minReplicas` is raised to it at once and a count above `maxReplicas` is lowered to it through the scale-down holds,
shown as `BoundsEnforced` instead of `TelemetryHold`.

## 8. Switch to Active, and how to stop

Before you switch:
- compare the recommendations (`Calculated`, `forecastReplicas`) with what you expect for a while;
- remove or pause every other replica writer: HPAs, KEDA ScaledObjects (`autoscaling.keda.sh/paused: "true"`), and
  GitOps applying a fixed `replicas` ([section 10](#10-running-next-to-hpa-keda-vpa-and-gitops));
- make sure that a pod can go without losing requests ([how](#pods-that-come-and-go-lose-no-request));
- let the operator look at it, too: [the check](#ask-before-the-switch-the-check).

Then write `mode: Active` into the autoscaler's file, and apply it again. (A `kubectl patch` would hold only until
somebody applies the file for another change.)

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
kubectl --kubeconfig <file> --context <context> -n shop get pa/web-pa deploy/web
```

The second command shows the applied and the calculated count and the ready replicas.

`ScalingActive=True` (reason `Active`), with the next decision, means the operator is permitted to write; whether it
writes depends on the decision. Writes show in `Applied`, `lastScaleTime` and the `ScaledUp`/`ScaledDown` events. The
operator writes only the replica count, only through the Deployment's `/scale` subresource, and only if the count is
still the one its decision was based on. Scale-ups are applied at once; scale-downs follow the rules in
[section 9](#9-scale-down-behaviour-and-headroom). After a switch to Active (or an operator restart) a scale-down
normally waits at least ten minutes.

**To stop**, set the mode back, and write it into the file too:

```sh
kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type merge -p '{"spec":{"mode":"Recommend"}}'
```

Writes stop at the next reconcile and the Deployment keeps its current replica count. `ScalingActive` shows
`RecommendMode`. `Applied` keeps showing the last write made while Active. Deleting the autoscaler also stops scaling and leaves the replica count as it is (the operator uses no
finalizer). To hand over to KEDA, follow the [paused-KEDA fallback pattern](coexistence.md#the-paused-keda-fallback-pattern).

### Ask before the switch: the check

One command looks at an autoscaler and at what is around it, and says what could go wrong in mode `Active`. It only reads:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler exec deploy/pa-predictive-autoscaler-operator \
  -- /manager check shop/web-pa
```

It answers nine questions, always all of them. Each answer begins with `ok`, with `LOOK`, or with `?` for what could not be found
out. Below the last two stands what to do.

| Answer | The question |
|---|---|
| Decisions | Does the operator decide for this autoscaler now, with a measured rate and a capacity? |
| Other scalers | Does an HPA, a KEDA ScaledObject or another autoscaler set the count? One that [has this autoscaler's number among its metrics](predictive-scaling.md#keep-it-and-give-it-the-forecast) is as it should be. It has to have the number in the way of the guide, with a target of 1, a value, no lower `maxReplicas` and no minimum of 0, and the autoscaler needs [a forecast](#7-get-forecasts), or the number is that of the present load (`?` when KEDA makes one metric of its triggers by a formula, or asks in another way: that is for you to judge). Does a VPA change what the pods ask for? |
| spec.replicas | Does a manifest or a chart set the count back? Once something has scaled the target, the cluster often no longer shows that (`?`): then look there yourself. |
| Pods that come | Is every pod Ready that is asked for, and no release under way? Has each container a readiness probe? |
| Pods that go | Does each container wait for some seconds before its end ([how](#pods-that-come-and-go-lose-no-request))? Only a plain sleep is understood. With another hook the answer is `?`, and you look yourself. A native sidecar is not asked: Kubernetes ends it after the others. |
| Requests | Does each container ask for CPU and memory? |
| Permission | May the operator set the count of this target? It need not when an HPA or KEDA has its number. |
| Bounds | Is `maxReplicas` enough for the highest rate of the last seven days (`?` with less than one day in the store)? Does the query give exactly one series, and never a value that is no rate? |
| One pod | Did a ready pod get nearly as many requests in the last seven days as `capacityPerReplica` says that it can serve, or as many as it gets on average with `minReplicas` pods? Whether the pods answered them in time is not looked at. This needs the number of ready pods in your metrics store, from kube-state-metrics or from the operator's own metrics (`?` with less than a day of it, or when the few days that are known do not settle it). It says little when the query counts something besides the requests of the pods, such as a backlog, or rounds. With `metrics.cpu` nothing has to be measured. Then the CPU limit counts: without an HPA the application's container should be able to use twice what the autoscaler counts with ([why](cpu.md#without-an-hpa)). The application is the container of the pod template that asks for the most. |

`LOOK` does not mean wrong. A container that answers no requests needs no pause, and a probe only if it takes its work from a queue
([why](workers.md#what-your-consumer-needs)). And a manifest with `replicas` does no harm when your GitOps tool ignores the field.
That is for you to judge: the operator decides the same whatever the list says.
Four things are not looked at: whether one pod can serve what `capacityPerReplica` says
([how to measure it](configuration.md#measuring-capacityperreplica)), whether the cluster has room for `maxReplicas` pods, whether what
they depend on can take them (a database, for example), and whether the application finishes its requests when it is told to end.

The list has names, numbers, reasons and codes, and no message of another program: a message can have an address or a key in it.
Where one says more, the answer names the condition, and `kubectl describe pa` shows it.

The exit code is 0 when all nine are ok, and 1 when there is something to look at or something that could not be found out. It is 2
when there is no list, and then one line says why. A 1 without a list comes from `kubectl` itself, which did not reach the operator.
One check runs at a time: for several autoscalers, run them one after the other. When the operator has more than one pod, only one of
them decides. If you have asked another one and it cannot answer for that reason, it says which pod to ask, as far as it can see that.

### Pausing a target

To take a workload down for maintenance without touching the autoscaler, scale the Deployment to 0:

```sh
kubectl --kubeconfig <file> --context <context> -n shop scale deployment web --replicas=0
```

A Rollout is scaled in the same way (`scale rollout web`). Is there a Deployment behind it, which its `workloadRef` names?
Scaling that one pauses nothing.

A Deployment with 0 desired replicas is **paused**: the operator writes nothing to it in any mode and does not bring it
back to `minReplicas`. `ScalingActive` shows `TargetPaused`, the Calculated column is empty, and the ledger records
`action: paused`. Set a positive replica count to resume; the next reconcile then decides normally (a scale-up at once,
a scale-down after the usual ten minutes of a fresh start). This is not scale-to-zero: the operator never sets 0 itself
and does not wake a paused workload when traffic returns
([configuration.md](configuration.md#pausing-a-target)).

## 9. Scale-down behaviour and headroom

Scaling down is deliberately slow and bounded; scaling up is immediate.

- **Headroom floor:** a scale-down never goes below the count that leaves `behavior.scaleDown.headroomPercent` (default
  10 %) spare capacity at the measured rate. Example: at 798 requests per minute and 2 requests/s (120 rpm) per pod,
  seven pods would run at 95 % of capacity, so eight are kept. While the floor holds, `ScaleDownHeadroom=True`
  (`Holding`). The floor uses the measured rate only, never the forecast. With `behavior.centralForecast` it keeps, as a
  rule, no pod that only a forecast has added, once the evidence is against the forecast
  ([decision rule](configuration.md#decision-rule)). `0` switches it off.
- **Demand memory:** the floor is taken at the highest rate of the last ten minutes, so a short dip between bursts removes
  nothing. It costs replica-time after every peak. `behavior.scaleDown.demandMemorySeconds` changes the time, and `0` takes the
  present rate. After an
  operator restart, or a gap in the measurements (more than 150 seconds when decisions are one minute apart), nothing is
  scaled down until the memory spans its whole time again.
- **A target that is not ready:** no pod is removed while a quarter of the pods or more have lost readiness, or while some
  pods are not Ready and the Ready ones are no more than the measured rate needs. During such an outage the rate shows
  what the pods that are left could serve, not the demand, and the recovery needs the whole fleet.
  `ScaleDownReadiness=True` (`TargetNotReady`) shows the hold, which has no time limit. After the recovery the ordinary
  windows below apply. Pods that never start, or one crash-looping pod in a large fleet, do not block a scale-down while
  more pods are Ready than the rate needs.
- **Stabilization, two windows one after the other:** first, no scale-down within 5 minutes of the last scale-up (or
  of the assumed write after a fresh start); only then does the second window start: the decision must stay below the
  current count **continuously for 5 minutes**. So a fresh state waits at least 10 minutes. And no step goes below the
  highest count that a decision of the last 5 minutes asked for within the present `maxReplicas`: when a forecast ends or
  is missing, the pods it wanted stay for another 5 minutes. After that they go step by step, like all others. While an
  invalid query or a missing Deployment prevents every decision, nobody knows the need, so the second window starts again
  after it.
- **Cooldown:** at least 2 minutes between two scale-downs.
- **Step size:** each step removes at most `max(ceil(10 % of current), 2)` pods.
- **Overestimate override** (engine `legacyLstm`): when the overestimate cap is active, both stabilization windows are
  skipped, and what the last decisions asked for no longer counts, but the 2-minute cooldown and the headroom floor
  still apply. The first scale-down after the target was not ready, or after a time without decisions, waits for all of
  them.
- **After a restart, a leadership change, a switch to Active or a re-created Deployment or autoscaler**, the operator
  behaves as if it had just scaled: scale-down normally waits at least 10 minutes (the two windows above), or the
  2-minute cooldown under an overestimate override. This state lives in memory.

The full rule with its formulas: [configuration.md, Decision rule](configuration.md#decision-rule).

### Pods that come and go: lose no request

An autoscaler adds and removes pods many times a day. Whether your users notice depends on **your application** and its
Deployment. This is what an application that answers requests needs:

**A pod that comes** gets requests as soon as it is Ready. So it needs a readiness probe that succeeds only when it can really
serve.

**A pod that goes** is told to end, and is taken out of the Service
[at the same time](https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/). For a moment new requests still
reach it, and fail when it has already ended. Two things help:

1. **A pause before the end.** The pod goes on serving while everybody learns to stop sending to it:

   ```yaml
   spec:
     template:
       spec:
         containers:
           - name: web
             lifecycle:
               preStop:
                 sleep: {seconds: 10}
   ```

   This needs nothing in the image, and it works on every Kubernetes version that this chart supports. Ten seconds are a value to
   start with. How long requests still come depends on your Service, ingress, load balancer or mesh, so measure it there.
2. **A graceful shutdown.** On the stop signal, normally SIGTERM, which comes after the pause, the application finishes the
   requests it has, closes the connections that its clients keep open, and only then ends. Most web servers have a setting
   for it. The pause and the longest request together have to fit into `terminationGracePeriodSeconds` (30 by default).

In our test neither was enough alone. It was a small web server behind a Service, on a cluster of one node, with a pause
of five seconds. In each case 24 pods were removed under a steady load:

| On SIGTERM the application | Without a pause | With a pause |
|---|---|---|
| ends at once | requests were lost | requests were lost, on connections that a client had kept open |
| finishes its requests first | requests were lost | none was lost |

An application that takes its work from a queue needs the same care in another form: on the stop signal it takes nothing new,
and finishes what it has begun or gives it back ([what else it needs](workers.md#what-your-consumer-needs)).

**Try it before you switch to Active**, in a test environment, with requests like your real ones and at least one pod more
than they need. In Recommend mode the autoscaler leaves your count alone. Take one pod away, look for errors where your users
would see them, and put it back. With four pods:

```sh
kubectl --kubeconfig <file> --context <context> -n shop scale deployment web --current-replicas=4 --replicas=3
kubectl --kubeconfig <file> --context <context> -n shop scale deployment web --current-replicas=3 --replicas=4
```

`--current-replicas` refuses the change when the count is another one by then.

A PodDisruptionBudget does not help here: it limits evictions, not a lower replica count. With a sidecar proxy (a service
mesh) the proxy has to live as long as the application; the documentation of the mesh says how.

## 10. Running next to HPA, KEDA, VPA and GitOps

A Deployment's replica count must have exactly **one** owner. In Active mode the operator refuses to write while any of
these targets the Deployment: an HPA (KEDA creates one too), a KEDA ScaledObject that is not paused, another Active
PredictiveAutoscaler, or a legacy-group (`autoscaler.example.com`) autoscaler. It shows `ConflictDetected=True`,
`ScalingActive=False` (reason `Conflict`), names them in `status.conflicts`, and continues to publish its decision. When
the other writer is gone or paused, it scales again at the next reconcile. If the check itself fails (permissions, API
discovery, a timeout) it writes nothing either (`CheckFailed`).

- **KEDA as a fallback:** keep a ScaledObject for the same Deployment with `autoscaling.keda.sh/paused: "true"`. Hand
  over by switching the autoscaler to Recommend first, then unpausing KEDA; hand back by pausing KEDA, checking that
  no HPA targets the Deployment any more, then switching to Active. A `paused-replicas` annotation is not a pause.
- **VPA:** allowed, but a VPA that changes requests (any mode except `Off`) changes the per-replica capacity
  `capacityPerReplica` assumes; the operator warns with `VPAInterference=True`. Tune the two together, or use `Off`.
- **GitOps (Argo CD, Flux):** remove `replicas` from the managed manifest ([in the right order](coexistence.md#a-manifest-with-replicas)), or let the tool
  ignore the field (Argo CD: `ignoreDifferences` on `/spec/replicas` together with the sync option
  `RespectIgnoreDifferences=true`). The operator cannot detect a GitOps tool, a CI job or `kubectl scale` writing the count.
- **Recommend mode** next to an existing HPA or KEDA is safe: it reports the conflict and writes nothing anyway.

Details, limits and the hand-over checklist: [coexistence.md](coexistence.md).

## 11. Monitoring: metrics, the Help dashboard and alerts

### Scraping

Set `metrics.serviceMonitor.enabled` (Prometheus Operator) or `metrics.vmServiceScrape.enabled` (VictoriaMetrics
Operator). They scrape the operator (port 8080) and the forecasting service, keep the autoscalers' own `namespace`
label, and add `pa_install_namespace` (the namespace the chart is installed in).

A Prometheus Operator loads only the objects its selectors match, and gives no warning about the others. With
kube-prometheus-stack set `metrics.labels: {release: <its release name>}`; it applies to the scrape objects and the alert
rules. Then check in Prometheus that `up{job="pa-predictive-autoscaler-operator-metrics"}` is 1 (for a release named `pa`)
([helm.md](helm.md#monitoring)).

### What the operator exports

Most series carry `application` (the target Deployment's name), `namespace` and `autoscaler` (the PredictiveAutoscaler's
name):

- **Request rate:** `predictive_autoscaler_current_rpm` (measured, requests per minute; absent while unmeasurable) and
  `predictive_autoscaler_predicted_rpm` (the forecast peak in the lead window used by the last decision; absent when no
  forecast was used, so absence is not zero demand).
- **Replicas:** `predictive_autoscaler_desired_replicas` (the decision before scale-down stabilization),
  `predictive_autoscaler_actual_needed_replicas` (what the measured rate alone needs) and
  `predictive_autoscaler_predicted_replicas` (the forecast-side count after its safeguards: 0 while no forecast is
  used, the reactive count after a sanity rejection).
- **Replica disagreement (deprecated name "prediction error"):** `predictive_autoscaler_prediction_error_percent` =
  `|forecast-side replicas − measured need| / measured need × 100`, where the measured need is the reactive count for the
  **current** rate (at least `minReplicas`). It compares two replica counts of the same decision; it is **not** forecast
  accuracy and does not score how a forecast turned out against the traffic it predicted (see "Forecast quality" below).
  It reads 100 whenever the rate is measured and the forecast-side count is 0 (for example while no forecast is used),
  can read 0 after a sanity rejection (the reactive count stands in), and the series is removed while the rate cannot be
  measured. Read it with `ForecastAvailable`.
- **Scaling:** `predictive_autoscaler_scale_events_total{direction="up"|"down"}`.
- **What the operator asks for:** `predictive_autoscaler_decision_requests_total{request="rate"|"forecast"|"recorded_demand", outcome="answered"|"failed"|"timeout"|"not_sent"}`,
  of all autoscalers together and without these labels. `not_sent`: the
  [time set aside for answers](configuration.md#waiting-for-the-forecasting-service-and-the-metrics-backend) was used up.
- **Forecast record** (engine `legacyLstm`): `predictive_autoscaler_forecast_rpm{step}` and
  `predictive_autoscaler_forecast_target_timestamp_seconds{step}` (one series per step),
  `predictive_autoscaler_forecast_issued_timestamp_seconds`, `predictive_autoscaler_forecast_step_minutes`.
- **Model** (engine `legacyLstm`): `predictive_autoscaler_model_info{model_name, model_version}`,
  `predictive_autoscaler_model_trained_timestamp_seconds` and
  `predictive_autoscaler_model_training_cutoff_timestamp_seconds` (-1 when unknown).
- **Guard rails** (engine `legacyLstm`): `predictive_autoscaler_sanity_rejections_total`,
  `predictive_autoscaler_overestimate_overrides_total` and `predictive_autoscaler_overestimate_streak`.

Two series carry only `namespace` and `autoscaler`:
`predictive_autoscaler_condition{type, status}` (1 for each condition's current status, 0 for the other two) and
`predictive_autoscaler_forecasting_enabled` (1 unless `spec.prediction.enabled` is false). All series of an autoscaler
disappear with it, and those with `application` also when it gets another target. The forecasting service exports its own
metrics as well.

The same two labels carry what a dashboard needs to follow one autoscaler through a reconcile. A value that does not
exist has no series (nothing is shown as 0 that was not measured, decided or confirmed), and no label holds free
text: reasons and outcomes are fixed names, anything else is `Other`. The stage, decision, capacity and forecast series
describe the last reconcile that reached a decision: a reconcile that ends before that (no target, an invalid query)
removes them, so an old value is never shown as current.

| Series | Meaning |
|---|---|
| `predictive_autoscaler_mode{mode}` | 1 for the current mode (`Recommend` or `Active`), 0 for the other. |
| `predictive_autoscaler_condition_reason{type, reason}` | One series with value 1 per condition, labelled with its current reason (for example `type="ScalingActive", reason="TargetNotAllowed"`). |
| `predictive_autoscaler_decision_action{action}` | One series with value 1: what the last decision did (`scale_up`, `hold_stabilizing`, `recommend`, `conflict_hold`, ...), the `action` of the decision record. |
| `predictive_autoscaler_last_decision_timestamp_seconds` | When the last decision was completed, whatever it was: a write, a hold or a recommendation. A reconcile that ends before its decision leaves it as it is, so its age is the time without a decision. |
| `predictive_autoscaler_calculated_replicas` | Stage 1: the calculated count, in any mode. An HPA can [use it as a metric](predictive-scaling.md#8-when-you-have-an-hpa-or-keda). |
| `predictive_autoscaler_requested_replicas` | Stage 2: the count the write path intended: the target of a write attempt, or the held count (also that of [a held release](#an-argo-rollout)). A final guard may still have prevented the write (see `scale_writes_total`). Active mode only; absent when nothing was intended (Recommend, a paused target, a conflict, a target that is not allowed). |
| `predictive_autoscaler_applied_replicas`, `predictive_autoscaler_applied_timestamp_seconds` | Stage 3: the last write the API server confirmed, and when. Absent until this operator process has written once, and removed when the Deployment or the autoscaler is replaced by another object; a switch to Recommend keeps it. |
| `predictive_autoscaler_target_replicas`, `predictive_autoscaler_target_ready_replicas` | Stages 4 and 5: the target's desired and Ready replicas as the last reconcile read them. The second one names the target (`kind`, `application`), because the check reads its past. |
| `predictive_autoscaler_scale_writes_total{result}` | Write attempts by outcome: `applied`; `stale` (the target changed since the decision); `guard_abort`; `not_allowed`; `read_failed` (nothing was sent); `rejected` (the API server refused it); `unknown` (no answer: the write may or may not have been applied). Every outcome starts at 0. |
| `predictive_autoscaler_capacity_per_replica_rps{source}` | The configured capacity of one replica in requests per second and the field it comes from (`capacityPerReplica`, `targetRPS`, or `cpuTargetPercent`: then it is in CPU cores). |
| `predictive_autoscaler_prediction_selected_family{family}`, `predictive_autoscaler_prediction_used_family{family}` | Forecast contract v2: the family the service selected in the last verified forecast, trusted or not, and the family of the forecast the operator accepted into its calculation and still accepted at the final check (absent when it accepted none; accepted does not mean it added replicas or that a write happened). |
| `predictive_autoscaler_prediction_lead_seconds`, `predictive_autoscaler_prediction_issued_timestamp_seconds`, `predictive_autoscaler_prediction_window_start_timestamp_seconds`, `predictive_autoscaler_prediction_window_end_timestamp_seconds`, `predictive_autoscaler_prediction_valid_until_timestamp_seconds` | Forecast contract v2: the last verified forecast's lead, when it was issued, the future window it covers and until when it may authorize a write. A forecast's values are about its window, not about the time it was issued: plot them against the window. |
| `predictive_autoscaler_central_forecast_in_use`, `predictive_autoscaler_central_forecast_evidence_days`, `predictive_autoscaler_central_forecast_shortage_saved_replica_seconds`, `predictive_autoscaler_central_forecast_extra_replica_seconds` | The [central forecast](configuration.md#central-forecast-preview)'s evidence: 1 while it may raise the decision and 0 while it may not, the days of evidence among the last seven (measured for at least 90 %, with a forecast for at least half of the day), and the shortage it saved and the replica-time it added in the replay of the recorded demand: over those days, and over each of the others on which it lost. The two sums are absent until there is a day of evidence; all four are absent without `behavior.centralForecast`, and after a reconcile that ended before its decision. |

### Forecast quality (forecast contract v2, preview)

The forecasting service (forecast contract v2, `window-max-rps/v1`; not the older engine's) measures its forecasts
against what actually happened. Each forecast covers a fixed future window and
issues a point peak and, once calibrated, an upper bound for the window's peak request rate. When the window has passed
and every sample in it has arrived, the window **matures**: its realised peak is compared with what was issued. Windows
whose data never arrives are **unscorable** and stay in the availability count; nothing is filled in.

The upper bound is the point peak plus a calibrated multiple of a **scale** that grows with the load: the scale is
`max(s_min, a + beta x peak)`, fitted once a day (at the first forecast of each UTC day) from how much the signal
differed from the same time one day earlier at each load level, so the margin is wider at high load when the noise is.
The fit needs samples one day apart for at least 80 % of a day, so about 1.8 days of history (`prediction.historyDays`
below 2 is refused, at admission and by the forecaster): a younger signal gets point forecasts without a bound. Each
forecast records the scale it was issued with. A limit to know: in the acceptance simulations the bound kept its
coverage across load levels for continuous noise, but not for very low or discrete load. With request counts around 0.5
per second or less (zero at night) the middle load range was covered about 80 % of the time instead of 90 %, while
windows with a zero forecast were covered almost always. For a workload that idles at or near zero the bound is not
validated.

Its series (all listed here) carry `namespace`, `autoscaler` and `model` (`seasonal_naive`, `statistical` or `lstm`),
and at most one more fixed label:

- **Coverage:** `predictive_autoscaler_forecast_window_coverage_ratio{cohort}`: the share of issued upper bounds the
  realised peak stayed under over the last 7 days (`cohort="gate"`: non-overlapping windows, the ones trust uses;
  `cohort="all"`: every window), next to `predictive_autoscaler_forecast_nominal_coverage_ratio` (the target, 0.9 by
  default) and `predictive_autoscaler_forecast_working_miscoverage_ratio` (the adaptive level). Absent, not 0 or 100 %,
  while no bound has matured.
- **Error:** `predictive_autoscaler_forecast_window_mae_rps` and `predictive_autoscaler_forecast_window_bias_rps`
  (forecast minus realised; positive = over-forecast) of the window peak, `predictive_autoscaler_forecast_step_mae_rps`
  at the first, middle and last target, and `predictive_autoscaler_forecast_window_pinball_loss_rps`.
- **Participation:** `predictive_autoscaler_forecast_issued_total`, `predictive_autoscaler_forecast_outcomes_total`
  (`covered`, `missed`, `unscorable`), `predictive_autoscaler_forecast_scored_windows`,
  `predictive_autoscaler_forecast_outcome_availability_ratio` (scored share of the last day's due windows, overdue
  ones included), `predictive_autoscaler_forecast_prediction_availability_ratio` (decision origins of the last day
  that got a forecast, as the trust gate reads it) with its numerator
  `predictive_autoscaler_forecast_prediction_issued_windows` and denominator
  `predictive_autoscaler_forecast_prediction_expected_windows` (a denominator of 0 means the ratio is unknown, and
  the ratio then has no series),
  `predictive_autoscaler_forecast_calibration_windows`, `predictive_autoscaler_forecast_history_seconds`,
  `predictive_autoscaler_forecast_evidence_age_seconds` and `predictive_autoscaler_forecast_fit_failures_total`.
- **Trust:** `predictive_autoscaler_forecast_trusted` (1 when that model's evidence gates pass) and
  `predictive_autoscaler_forecast_trust_reason{reason}` (one series with value 1: the gate's reason for the model
  when its latest committed forecast was issued, for example `CalibrationInsufficient` or `Ready`). It is the reason
  at issuance, not a statement that the forecast may act now: for that, read the operator's `PredictionReady`
  condition and `predictive_autoscaler_prediction_used_family`.
- **The latest committed forecast** (the newest one in the journal, whichever request finished last), shown for
  every model in it, trusted or not, so a forecast can be watched before it may act: `predictive_autoscaler_forecast_base_window_rps` (the point maximum over the window) and
  `predictive_autoscaler_forecast_upper_window_rps` (the upper bound; no series while the model has none, a bound is
  never made up), with `predictive_autoscaler_forecast_latest_issued_timestamp_seconds`,
  `predictive_autoscaler_forecast_latest_window_start_timestamp_seconds` and
  `predictive_autoscaler_forecast_latest_window_end_timestamp_seconds`. The two values are about that future window:
  compare them with the request rate measured in the window, not with the rate at the time of issuance.

A model is trusted only on **prospective** evidence (forecasts issued live before their outcome; offline replays warm up
calibration but never count, not even in availability or error figures): at least 48 hours and 64 non-overlapping
windows with an issued bound, 7-day coverage at least the target minus 5 points, no completed UTC day with far more
misses than the target allows (the day in progress is never judged), no long run of misses in a row and not too many
misses among the last 64 windows, enough calibration history, fresh input, the history minimum (1 day for seasonal-naive, 7 days for the statistical
model), and over the last day at least 95 % of the due windows scored and 95 % of the forecast opportunities issued. A
window whose outcome is overdue (its data deadline passed without one) counts as not scored, and an origin without a
forecast counts as a missed opportunity. Evidence belongs to one model version (recipe): a new recipe starts again. A
trusted model that fails a gate is demoted at once; it is trusted again only after its gates have held for 24 hours and
32 new windows. A new window result is one look of these tests; asking again without a new result changes nothing.

*How the miss limits are set, and what that does and does not show.* The four coverage rules (misses among the last 64
windows, misses in a row, a completed day, the last 7 days) are not fixed percentages. Each threshold is computed
under one stated model of the misses: they occur at the target rate, and a miss follows a miss with probability 0.175
(a two-state Markov chain, started in its steady state; with the default 90 % target an independent sequence would
have 0.10). Under that model the four rules together demote a correctly calibrated forecast with probability at most
5 % in 7 days, shared by the enabled families. This is a computed property of the model, not a promise for every
workload: real misses can cluster differently, and nothing is claimed for them beyond what was measured.

*Validated configurations.* The rules are qualified by a simulation job that runs the complete monitor
(`ml-engine/evaluation/trust_qualification.py`), with acceptance rules frozen beforehand: at most 5 % false coverage
demotions in 7 days, and a bound that misses 40 % of the time detected within 64 windows in at least 95 % of cases; on
independent misses, on noise without serial dependence and on strongly autocorrelated noise (AR(1), coefficient 0.7 per
minute). The allowlist holds **one configuration**: a 60-second grid (`sampleIntervalSeconds: 60`), a 60-second update
interval (`updateIntervalSeconds: 60`), a 600-second lead (`minLeadSeconds: 600`), the default 90 % target and
`families: [seasonalNaive]`, with the default calibration, trust and timing settings. These are the defaults of an
autoscaler that leaves these fields out. Only a configuration on the allowlist can become `PredictionReady`. Every other
configuration is forecast, calibrated, scored and reported in exactly the same way, and stays reactive with the reason
`ConfigurationNotValidated`: at shorter leads the same rules false-alarmed too often on autocorrelated noise or detected
too slowly, and no other lead, grid, target or family set has been validated. A second model family needs its own
evidence. At the validated configuration the limits are 18 misses among the last 64 windows, 7 in a row, 29 in a
completed day of 144 windows, and for the last 7 days a coverage below 85 % together with a miss count a correctly
calibrated forecast would almost never reach (153 of 1,008 windows in a full week; 59 of 288 after two days).

*What it costs.* The limits react to clear miscalibration, not to a mild one. At a 600-second lead 64 windows are
about 10 hours 40 minutes, so even a bound that misses 40 % of the time can stay trusted for hours; a bound that
misses every time is demoted after at most 7 windows (about 70 minutes). A moderate sustained undercoverage (for
example 15 to 20 % misses instead of 10 %) is caught slowly or not at all, because a week of windows at a long lead
cannot tell it from noise at this false-alarm budget. The statistical model is used only when it is trusted **and** has beaten a trusted seasonal-naive
forecast on the same windows (spanning at least 48 hours) for 24 hours in a row; it is then kept until it does worse
than the seasonal-naive forecast, so small differences do not make the choice flip back and forth, but any safety
failure falls back at once. Otherwise the seasonal-naive forecast is used when trusted, and otherwise scaling stays
reactive. Time windows are counted in whole hours ("the last day" starts at the first whole hour inside it, so it can be
up to an hour shorter). "Ready" here means ready to activate: Recommend mode still makes no writes, and coverage of
forecast windows is not a latency or error-rate guarantee.

**What the operator does with it.** It never takes the service's word for a write. It publishes the lead it needs: a
startup budget (pod creation to Ready of the current ReplicaSet's pods once 20 starts are measured, otherwise
`spec.behavior.startup.fallbackDelaySeconds`), plus a decision interval and an allowance that also covers the time from
the scale request to the pod's creation; and never less than `spec.prediction.minLeadSeconds`, 600 by default (rounded
up to the grid; the measured startup delay is not changed by it). A pod that has never been Ready and is already older
than the budget raises it; a pod that was Ready and failed a readiness probe, an evicted pod and a terminating pod do
not. With `spec.behavior.centralForecast` the lead gets shorter again when the slow start is over. Without it the lead
never gets shorter by itself; changing `spec.behavior.startup` starts again from the current budget. A start too slow
for the forecast horizon switches the forecast off (`LeadInsufficient`) while reactive scaling continues. The forecast
covers the window from the next grid step to the lead: a longer lead widens that window, it does not mean scaling
exactly that long before a rise. It asks for the window starting at the current grid time and checks the answer itself:
identity, settings, window, an upper bound backed by enough evidence, and enough time left in the window, checked again
right before the write. Only then does the bound count: `ceil(bound / capacityPerReplica)` replicas, but never more than
`spec.prediction.predictiveExtra` above the reactive need (2 replicas or 50 % by default). Everything else stays as
described here: the reactive need, the hold on missing telemetry, headroom, stabilization and every write check;
Recommend never writes. `kubectl get pa -o yaml` shows it in `status.prediction`; `PredictionReady` says whether it
would be used; the decision ledger links each decision to the forecast's `issuance_id`. The operator exports
`predictive_autoscaler_predictive_extra_replicas`, `predictive_autoscaler_predictive_capped` and
`predictive_autoscaler_prediction_gate`. A scale-out that cannot complete (unschedulable pods, an exceeded quota) shows
as `ScaleOutBlocked` on every autoscaler. Details:
[configuration.md](configuration.md#forecast-contract-v2-engine-statistical-preview).

### The Help & Overview dashboard

Set `dashboards.enabled: true` and the chart ships the Grafana dashboard **"Predictive Autoscaler — Help & Overview
(<namespace>/<release>)"** as a ConfigMap labelled `grafana_dashboard: "1"`, which the Grafana dashboard sidecar loads.
Its uid and file name are derived from the release's namespace and name, so several installations can share one
Grafana without replacing each other's dashboard. Add labels for your sidecar with `dashboards.labels` and, for
example, a folder annotation with `dashboards.annotations`.

The sidecar must be able to see the ConfigMap: by default the Grafana sidecar reads only its own namespace, so either
install the chart there or configure the sidecar to search the chart's namespace or all namespaces (in the Grafana
Helm chart: `sidecar.dashboards.searchNamespace`), which needs RBAC to list and watch ConfigMaps in those namespaces.
The sidecar's label must match `dashboards.labels`.

At the top, choose the data source, then the installation: **Installed in** (`pa_install_namespace`, the chart's
namespace, added by the chart's scrape objects) and **Installation** (the release's full name, from the scrape `job`).
The chart pre-selects its own installation. Every query is limited to that installation; then filter by namespace
and autoscaler. Its first panel is a short version of this
guide; the others show the conditions table, forecasting switch, measured vs forecast request rate, replicas, scale
events, prediction error, model age and model in use, forecast freshness, guard rails and the scrape targets. The
repository's `grafana/dashboards/` holds further, more detailed research dashboards.

### Alerts

Enable `metrics.alerts.prometheusRule.enabled` or `metrics.alerts.vmRule.enabled` (they need the matching scrape object).
Each rule watches only its own installation, and every alert carries `pa_release` and `pa_release_namespace`;
`metrics.alerts.labels` adds your routing labels. Thresholds are values (`notReadyFor`, `telemetryFor`, `forecastFor`,
`conflictFor`, `notScalingFor`, `scaleOutBlockedFor`, `atMaximumFor`, `modelStaleHours`, `decisionStaleMinutes`,
`absentFor`, `journalFor`, `unansweredFor`).

| Alert | Severity | Means | What to do |
|---|---|---|---|
| `PredictiveAutoscalerNotReady` | warning | `Ready` has not been True for 15 minutes: reconciles fail. | `kubectl describe pa`: fix the reason (`DeploymentNotFound`, `RolloutNotFound`, `RolloutUnreadable`, `InvalidMetricQuery`, `CrossNamespaceTarget`, `ScalingError`) and read the operator log. |
| `PredictiveAutoscalerTelemetryUnavailable` | warning | The request rate has been unmeasurable for 10 minutes; the replica count is held. A target paused at 0 replicas never fires it. | Check the metrics store and run `status.metricSource.query` yourself: it must return exactly one finite series. Fix the scrape or the query. |
| `PredictiveAutoscalerForecastUnavailable` | info | No forecast used for 2 hours. Never fires when forecasting is switched off or the target is paused at 0 replicas, or while the forecast arrives and collects evidence, does not pay, is not released or, without `behavior.centralForecast`, may not be used. Label `fallback=reactive`: decisions use the measured rate. `fallback=capacity_hold`: no per-replica capacity is configured, so no forecast is requested and the replica count is held. | `reactive`: expected on the first day of a new workload. After that read the `PredictionReady` reason ([predictive-scaling.md](predictive-scaling.md#5-read-the-status)) and the forecasting service's log. Engine `legacyLstm`: expected [until the first training](legacy-engine.md#4-train-and-check-the-forecast). `capacity_hold`: set `capacityPerReplica` ([section 5](#5-create-your-first-autoscaler-in-recommend-mode)). |
| `PredictiveAutoscalerConflict` | warning | Another replica writer has had the same target as an Active autoscaler for 5 minutes; nothing is written. An autoscaler in Recommend mode beside an HPA never fires it. | Remove or pause the writer in `status.conflicts`, or switch this autoscaler to Recommend. |
| `PredictiveAutoscalerNotScaling` | warning | An Active autoscaler has had `ScalingActive=False` for 10 minutes, so its replica count does not follow the demand. A paused target never fires it; a conflict and a missing request rate have their own alerts. | Read the `ScalingActive` reason ([section 6](#6-read-its-status)): `CheckFailed` (the operator's permissions or API discovery), `TargetNotAllowed` (`operator.writeAllowlist`), `CapacityMissing`, `ReleaseHold` (resume or end the release of [the Rollout](#an-argo-rollout)), or the reason of a failing reconcile. |
| `PredictiveAutoscalerScaleOutBlocked` | warning | Pods of the target have been unschedulable, or could not be created, for 10 minutes (`ScaleOutBlocked`), or the controller of a Rollout has not followed the replica count for that long. | Read the condition's message. Add or free node capacity, raise the quota, correct the Rollout's spec, resume or end its release, or start the controller of Argo Rollouts again. |
| `PredictiveAutoscalerAtMaximum` | warning | The demand has needed more than `maxReplicas` for at least half of the time (`ScalingLimited`). It fires about 15 minutes after a lasting shortage began. | Raise `maxReplicas` if the cluster and what the workload depends on can take it, or measure `capacityPerReplica` again. For a consumer of Kafka: [not beyond its partitions](workers.md#kafka). |
| `PredictiveAutoscalerModelStale` | warning | Engine `legacyLstm` only: forecasts in the last hour came from a model whose training data ends more than 26 hours ago. | Check the training CronJob (schedule, failed jobs, logs, `activeDeadlineSeconds`); train by hand ([how](legacy-engine.md#4-train-and-check-the-forecast)). |
| `PredictiveAutoscalerNotDeciding` | critical | The operator runs, but completed its last decision for this autoscaler more than 10 minutes ago (or, by a clock that was changed since, in the future). Nothing is scaled or recommended meanwhile, and all other metrics and conditions show the state of that time. | Read the operator's log, check the clock of its node, and restart the operator pod. If `updateIntervalSeconds` is above 600, raise `metrics.alerts.decisionStaleMinutes` instead. |
| `PredictiveAutoscalerOperatorDown` | critical | No operator scrape target has been up for 10 minutes. | Check the operator pod, its events and log. An unready operator after an upgrade usually means an old CRD ([section 13](#13-upgrading-and-the-api-group-migration)). Also check the scrape object and NetworkPolicy `metricsFrom`. |
| `PredictiveAutoscalerRequestsUnanswered` | warning | For 15 minutes more than one of twenty requests of one kind (label `request`), and at least three in ten minutes, got no answer in time, or was not sent because the time set aside for answers was used up. Of `recorded_demand`: none in three hours was answered. An answer that says what is wrong is an answer: those show in the conditions. | `rate` comes from the metrics store, and without it a replica count is held. If the store is only slow, raise `operator.workers`, up to 16. `forecast` and `recorded_demand` come from the forecasting service, and without them the reactive rule decides. If the service uses all of its CPU limit, give it more; otherwise it waits for the metrics store, and more workers help ([how many](helm.md#how-many-autoscalers)). |
| `PredictiveAutoscalerForecasterDown` | warning | No forecasting-service scrape target has been up for 10 minutes. | Check the forecasting service pod, its log and its volume. Decisions are reactive meanwhile. |
| `PredictiveAutoscalerForecastJournalUnhealthy` | warning | Not with engine `legacyLstm`: the forecasting service's journal has been unwritable or untrustworthy for 15 minutes, although the service retries by itself. It answers 503 and is not ready. | Read the reason on the forecasting service's `/ready` (or its log). A full quota or state volume: enlarge it, or wait for retention to free expired windows; a corrupt journal: move the file away and the service starts an empty one ([helm.md](helm.md#the-statistical-forecaster)). Decisions are reactive meanwhile. |

Reference: [helm.md, Monitoring](helm.md#monitoring).

## 12. Security

- **Operator → forecasting service:** on by default. The operator sends a short-lived projected service account token
  over TLS (port 8443); the service checks it with a Kubernetes TokenReview and accepts only the operator's service
  account. Another caller gets 401 or 403; if TokenReview cannot answer, the service returns 503 rather than letting
  the request through. Only `/health`, `/ready` and `/metrics` are open. The matching `ForecastAvailable` reasons are
  `Unauthorized`, `Forbidden`, `AuthUnavailable` (TokenReview could not judge) and `AuthMisconfigured` (the operator's
  token or CA file is missing, empty or invalid, or a token is configured with a non-https service URL).
- **Certificates** (`forecaster.tls.source`): `selfSigned` for plain Helm (not with Argo CD), `certManager` for Argo
  CD and long-running installs, or `existingSecret` (`tls.crt`, `tls.key`, `ca.crt`). A renewed certificate reaches
  the pods through the mounted Secret (the kubelet's periodic sync); the forecasting service checks its files every 60
  s and, when they changed, exits so that the kubelet restarts its container with the new files, and the operator
  reloads the CA. Expect a delay of the Secret sync plus up to a minute, and a short restart, not an instant reload;
  meanwhile decisions are reactive (the older engine can go on with its last forecast).
- **Your metrics store:** credentials come only from a Secret you create (`prometheus.auth.existingSecret`), never from
  a value or the URL. They are read again for every request, so a rotated Secret needs no restart. They are never
  written to a log, a status or an event, and never sent to an address a redirect names.
- **NetworkPolicies** (on by default, need an enforcing CNI): only the operator may call the forecasting service, and
  both may reach only DNS, the Kubernetes API and your metrics store (the older engine's trainer too).
  **With `networkPolicy.kubeAPI.cidrs` empty (the default) the "Kubernetes API" rule allows any destination on the
  configured API ports (443 and 6443)**; set it to your API server's addresses.
- **Permissions:** each part has its own service account. The operator reads autoscalers, Deployments and the other
  scalers, and writes only `deployments/scale`, its status, events and its leader-election Lease; with
  `operator.watchNamespaces` set, those writes are granted only in the listed namespaces (its own namespace keeps just
  the Lease and its events). Only with `operator.rbac.argoRollouts: true` may the operator and the forecasting service
  also read Rollouts, and the operator write `rollouts/scale`. The forecasting service only reads autoscalers and
  Deployments and creates TokenReviews, the older engine's trainer only reads. No role can read Secrets or create Pods
  or Jobs. Every container runs non-root with a read-only root filesystem and no capabilities.
- The plain manifests in `k8s-manifests/` do not have these protections; use the chart.

Details: [helm.md](helm.md) (What it installs; Authentication).

## 13. Upgrading and the API-group migration

**Chart upgrades.** Follow [the steps of every upgrade](upgrading.md#every-upgrade). They begin with what has changed
since your version: some revisions of the CRD need something from you **before** you apply them. The images need a new
tag, for with the old one no pod is replaced. Helm never upgrades a CRD. Before `helm upgrade` to a release with a newer
one, apply it:

```sh
kubectl --kubeconfig <file> --context <context> apply --server-side --force-conflicts \
  -f charts/predictive-autoscaler/crds/
# from a release, without a checkout:
helm show crds oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version X.Y.Z | \
  kubectl --kubeconfig <file> --context <context> apply --server-side --force-conflicts -f -
```

The operator checks the CRD's revision label at start. If the CRD is older than it needs, it starts no controller:
the pod stays unready with the reason in its log. With the older engine, check after an upgrade whether models must be
trained again (a version that changes model provenance refuses older models).

**An Argo Rollout as the target (CRD revision 12).** `spec.scaleTargetRef` names a Deployment or
[a Rollout](#an-argo-rollout). The autoscalers you have stay as they are; only the measured start times of their pods begin
again ([upgrading.md](upgrading.md#an-argo-rollout-as-the-target-crd-revision-12)).

**The statistical engine is the default (CRD revision 11).** An autoscaler and a chart that name no engine now use the
one without training. **Before you apply this CRD**, write `engine: legacyLstm` into every autoscaler that is to keep
the older engine: the new default holds for stored autoscalers from the moment the CRD is applied. An autoscaler from an
earlier version keeps deciding every 300 seconds until you write `updateIntervalSeconds: 60`
([upgrading.md](upgrading.md#the-statistical-engine-is-the-default-crd-revision-11)).

**The hidden capacity defaults are gone (CRD revision 3).** Earlier versions assumed 20,000 requests per minute per pod
for the reactive rule and 30,000 for the forecast when `targetRPS` was unset. Now an autoscaler without a capacity holds
its current count and reports `CapacityConfigured=False`. Before upgrading, list the autoscalers without one, and set
`capacityPerReplica` on each. Keep `targetRPS` where it is set until the new operator runs and is verified, and never
hand a capacity-only object back to an older Active operator
([upgrading.md](upgrading.md#capacityperreplica-replaces-the-hidden-defaults-crd-revision-3)).

**Forecast contract v2 (CRD revision 4).** Revision 4 adds the settings of the statistical engine under
`spec.prediction`, `spec.behavior.startup` and `status.prediction`. Its forecasts need
`spec.behavior.startup.fallbackDelaySeconds` (or 20 measured starts): without a startup budget there is no lead, and
decisions stay reactive.

**Forecast families (CRD revision 5).** `spec.prediction.families` lists the statistical forecaster's candidates.
`[seasonalNaive]`, the default since revision 11, never forecasts or selects E1-product. Apply the CRD before the
operator ([upgrading.md](upgrading.md#forecast-families-crd-revision-5)).

**From the legacy API group.** Before v0.1.0 the group was `autoscaler.example.com`; it is now
`autoscaling.devkuban.com`. Objects are not converted; each one is re-created in the new group, in steps that never
let two operators scale one Deployment: install the new version side by side, then `hack/migrate-api-group.py` `plan`,
`prepare` (replacements in Recommend mode), train, `verify`, `cutover` (stops the legacy operators, deletes the legacy
autoscalers), and `activate` one autoscaler at a time. Full procedure: [upgrading.md](upgrading.md).

## 14. Uninstalling safely

1. Switch every autoscaler to `mode: Recommend` (or delete them). Their Deployments keep their replica counts.
2. `helm uninstall pa -n predictive-autoscaler` with an explicit kubeconfig and context.
3. What stays on purpose: the CRD and every PredictiveAutoscaler. The forecasting service's chart-created claim stays
   only with `forecaster.statistical.persistence.retain: true` (the default; the older engine's models have
   `forecaster.persistence.retain`). With `false` it is deleted with the release, and a claim you brought with
   `existingClaim` is never the chart's to delete. Delete your autoscaler objects when you no longer need them, and a
   retained claim only if you mean to lose the journal, or the older engine's models.
4. **Do not delete the CRD as routine.** Deleting it deletes every PredictiveAutoscaler in the cluster.

With Argo CD the CRD (and, with `retain: true`, the claim) are also protected from pruning ([helm.md](helm.md#argo-cd)).

## 15. Troubleshooting

For a forecast that is not used, start with [the status](predictive-scaling.md#5-read-the-status) and with [what happens
when something fails](predictive-scaling.md#7-when-something-fails). The older engine's models and trainings have [a
table of their own](legacy-engine.md#6-when-it-refuses-and-when-it-is-down). [The check](#ask-before-the-switch-the-check) finds
several of the causes below by itself, and says which it is.

| Symptom | Likely cause | Fix |
|---|---|---|
| `helm` times out, and a pod shows `ImagePullBackOff` or `ErrImagePull` | The image cannot be pulled: a wrong name or tag, an image that was never pushed, or a private registry without a pull Secret. | `kubectl -n predictive-autoscaler describe pods` shows the image and what the registry answered. Correct `images.*` in your values, or [name the Secret](predictive-scaling.md#4-install-and-create-the-autoscaler), and run the same `helm upgrade --install` again. |
| `helm` times out, a pod shows `CrashLoopBackOff`, and its log says `exec format error` | The image was built for another CPU than your nodes have. | [Build it again](predictive-scaling.md#4-install-and-create-the-autoscaler) with your nodes' platform, and under a new tag. |
| `helm` times out, and the forecasting service's pod and its volume claim stay `Pending` | The cluster has no default storage class. | `kubectl get storageclass` lists the classes. Set `forecaster.statistical.persistence.storageClass` and run the same `helm upgrade --install` again. |
| The operator pod stays unready; its log says `Waiting for the Kubernetes API before starting` (or the forecasting service cannot connect to it) | The API server's address changed (a rebuilt or readdressed control plane) and `networkPolicy.kubeAPI.cidrs` still allows only the old one. Nothing is scaled meanwhile. | Compare the list with `kubectl get endpointslices -n default -l kubernetes.io/service-name=kubernetes` and upgrade the release with the current addresses. On Cilium use `networkPolicy.kubeAPI.cilium: true`, which follows the API server ([helm.md](helm.md)). |
| `Ready=False`, `CrossNamespaceTarget` | `targetDeployment.namespace` differs from the autoscaler's namespace. | Create the autoscaler in the Deployment's namespace. |
| `Ready=False`, `DeploymentNotFound` or `RolloutNotFound` | Wrong name, or the Deployment or Rollout does not exist yet. | Fix the name in `targetDeployment` or `scaleTargetRef`. |
| `Ready=False`, `RolloutUnreadable` | The message says which: the operator is not allowed to read Rollouts, or the cluster does not serve them because Argo Rollouts is not installed. | Set `operator.rbac.argoRollouts: true` and upgrade the release, or install Argo Rollouts. The operator needs no restart for either. |
| `ScalingActive=False`, `ReleaseHold` | A canary is halted, by hand or by an inconclusive analysis, or a version that was aborted or rolled back still gets requests. With a new count Argo's controller would not take it away. | Halted: resume it (`spec.paused: false`, or `kubectl argo rollouts promote`), or abort it and then take the pause away as well. Given up: [put the stable pod template back](configuration.md#an-argo-rollout). It passes then when all pods of the present count are Ready, so look at those that are not. The count follows after that. **If the message says that the version has no pods any more, nobody is served** until you do so; set `abortScaleDownDelaySeconds: 0`, so that it does not happen again. |
| `ScaleOutBlocked=True`, `InvalidSpec`, `CanaryHalted`, `ActiveVersionNotScaled` or `ControllerBehind` | The controller of the Rollout follows no new replica count. It ignores an invalid Rollout and a canary that is halted. In a blue-green release it scales the stable version and the newest one, but not a third that is active between them. With `ControllerBehind` it is probably not running. | Correct the Rollout as the message says, or start the controller again. For the halted canary see the row above: if somebody else has changed the count, an abort does nothing until the pause is taken away too. Let the newest version become active, or go back to the stable one. |
| `TelemetryAvailable=False`, "the metrics store refused access (HTTP 401 ...)" or 403 | The store needs credentials or a tenant header, or does not accept the ones it got. | Set `prometheus.auth.existingSecret`, and `prometheus.headers` for a store with tenants ([helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca)). After a change of the Secret, wait a minute or two: the pods need no restart. |
| `TelemetryAvailable=False`, "metrics store client not usable: ..." | The Secret with the credentials or the CA is missing or not usable. Nothing was sent. The message names the key. | Correct the Secret. |
| `TelemetryAvailable=False`, "certificate signed by unknown authority" | The store's certificate comes from a private CA. | Set `prometheus.caSecret`. |
| `Ready=False`, `InvalidMetricQuery` | The query uses template features other than `{{ .Namespace }}` / `{{ .Name }}`, is too long, or has a matcher without a value (`namespace=""`): Helm filled in the placeholders of an autoscaler that is part of a chart. Or the autoscaler goes by the CPU (`metrics.cpu`), and the name of its Deployment or Rollout is too long for the operator's query. | Rewrite the query ([configuration.md](configuration.md)). In a chart, write the plain names or escape the placeholders ([section 5](#5-create-your-first-autoscaler-in-recommend-mode)). For a name that is too long, [cpu.md](cpu.md#what-it-stands-for) has another pattern. |
| `TelemetryAvailable=False`, "the metrics backend did not answer within 5s" (or `context deadline exceeded`, `i/o timeout`) | The operator cannot reach the store, even if your own query from elsewhere works. The port in `prometheus.url` is not the port of its Service, or `networkPolicy.prometheus` does not allow the store's pods and **their** port. Or the store is too slow. | `kubectl -n <namespace> get svc <name> -o jsonpath='{.spec.selector} {.spec.ports}'` shows the pods' labels, the Service's port and the pods' port (`targetPort`). Correct the values and upgrade the release. |
| `TelemetryAvailable=False`, `MetricsUnavailable`; replicas do not change | The query returns no series, several series or an error; or the metrics store is down. No series is right while nobody has called since the counter's process started. | Run `status.metricSource.query` against your metrics store; aggregate to one series; check label names (`namespace` vs `exported_namespace`, `service` vs `exported_service`; [a gateway's counter](gateways.md)) and that a Service name differs from the Deployment name. No series at all can also mean that one of the query's two times is too short for your scrape interval, that the store is behind, or that the counter has disappeared: [run the parts one by one](predictive-scaling.md#the-query). |
| `TelemetryAvailable=False`, "not asked: the wait allowance is used up" | Earlier questions to the metrics store have waited too long for an answer. The operator limits that time, so that one slow store does not hold up its decisions. | Look at the store. When only one autoscaler has this, its query is slow: use a recording rule. The operator asks again by itself ([the limits](configuration.md#waiting-for-the-forecasting-service-and-the-metrics-backend)). |
| Calculated is empty, `CapacityConfigured=False` (`CapacityMissing`) | Neither `capacityPerReplica` nor `targetRPS` is set. The operator calculates nothing and holds the current count; it no longer assumes a capacity. | Measure the capacity ([how](configuration.md#measuring-capacityperreplica)) and set `metrics.requests.capacityPerReplica`. |
| Calculated is empty, `CapacityConfigured=False` (`CPURequestUnknown`) | The autoscaler goes by the CPU (`metrics.cpu`), and a container of the pods asks for none, or the pods could not be read. The message says which. | Write `resources.requests.cpu` for each container into the pod template, or let a LimitRange fill it in. An HPA on CPU needs that, too. The count is held until no pod from before is left. A LimitRange counts for new pods only: restart the Deployment after it (`kubectl rollout restart`). When the pods could not be read, the condition `ScaleOutBlocked` (`PodsUnreadable`) has the answer of the API server, for example that the operator's role may not list pods or ReplicaSets. |
| Calculated is empty, `CapacityConfigured=False` (`CapacityInvalid`) | `capacityPerReplica` is no usable number, or the deprecated `targetRPS` is set beside it. The message says which. | Correct `capacityPerReplica` (requests per second that one pod serves, above 0), and take `targetRPS` out. |
| `CapacityConfigured=True`, `DeprecatedTargetRPS` | The capacity comes from the deprecated `targetRPS`. | Replace `targetRPS: N` with `capacityPerReplica: "N"` in one change (setting both is rejected). |
| Calculated is always `minReplicas` | `capacityPerReplica` far too high, or the query counts another workload's traffic or is in the wrong unit (it must be per second). | Check `predictive_autoscaler_current_rpm` against what you expect (requests per minute = 60 × per second). |
| `ForecastAvailable=False`, `Unavailable` on a new autoscaler | The history is still being loaded, or is younger than a day. | Read the message, and the two rows about `PredictionReady` below. |
| `ForecastAvailable=False`, `Unavailable`; the message says that the forecasting service runs the other engine | The chart's `forecaster.engine` and the autoscaler's `prediction.engine` differ. The two engines are separate services. | Make them the same. Where the field is absent the engine is `statistical`, in both places: leave it out of both, or write `legacyLstm` into both. |
| `ForecastAvailable=False`, `Unavailable`, "certificate has expired" | Nobody renews the chart's own certificate (`forecaster.tls.source: selfSigned`). It is valid for ten years, or for one when an older chart made it. | Delete the Secret `<release>-predictive-autoscaler-forecaster-tls` and run `helm upgrade` with your values. The rate alone decides until then. |
| `ForecastAvailable=False`, `Unavailable` after it worked | The forecasting service is down or restarting, or cannot read your metrics store. | Check its pod and log. After a restart it loads the history again. |
| `PredictionReady=False`, `DataUnavailable`, "the history is being loaded from the metrics store: 6 of 15 days so far" | The forecasting service reads the history for the first time, or again after its restart or a changed query. | Expected for a few minutes; decisions are reactive meanwhile. If the number does not grow, the message says why. Usually the query is too expensive for the store: use a recording rule ([configuration.md](configuration.md#what-the-statistical-service-reads-from-the-metrics-store)). |
| `PredictionReady=False`, `HistoryInsufficient` | The rate of one day earlier is missing. The metrics are younger than a day, or have a gap of more than five minutes there. The message names the time. | Wait until a whole day is recorded, or until the gap has passed; decisions are reactive meanwhile. If it comes back every day, look for the gap in your metrics store. If Prometheus has no volume and its pod was replaced, its past is gone, and only the rates that the service had read before are still there: [give it one](predictive-scaling.md#2-what-you-need). If there is no gap, the store had no data when the service read that day: the service reads it again after an hour, or at once when you restart it. |
| `ForecastAvailable=False`, `Unauthorized` / `Forbidden` | The caller is not the operator's service account, or the audience differs. | Use the chart's defaults; do not change `forecaster.auth.audience` on one side only. |
| `ForecastAvailable=False`, `AuthUnavailable` | The service cannot reach TokenReview (Kubernetes API egress blocked or slow). | Check `networkPolicy.kubeAPI` and the forecasting service's role. |
| `ForecastAvailable=False`, `AuthMisconfigured` | The operator's projected token or CA file is missing, empty or invalid, or the service URL is not https. | Re-install with the chart; check the operator pod's volumes. |
| `PredictionReady=False`, `LeadInsufficient` | The message says why. There is no start time to plan with: also in an autoscaler that was made for the older engine and does not name it. Or a pod has been starting for very long. Or it was "too late to issue", because the autoscaler was created or changed at the end of a minute. | Set `behavior.startup.fallbackDelaySeconds`, or for the older engine `prediction.engine: legacyLstm`. Look at the pod. Too late: nothing, the next minute decides. |
| `ScalingActive=False`, `RecommendMode` | The autoscaler is in Recommend mode. | Set `spec.mode: Active` when ready ([section 8](#8-switch-to-active-and-how-to-stop)). |
| `ScalingActive=False`, `Conflict` | An HPA, an unpaused KEDA ScaledObject or another Active autoscaler has the same target. | Remove or pause it (see `status.conflicts`). |
| `ScalingActive=False`, `CheckFailed` | The coexistence check failed: permissions, API discovery, a timeout. | Read the condition message and the operator log; check the operator's RBAC. |
| `ScalingActive=False`, `TargetNotAllowed` | The install limits replica writes to reviewed Deployments (`operator.writeAllowlist`), and this target is not listed or was deleted and created again (its UID changed). The message says which. | Decisions are still computed and published; nothing is written. Review the Deployment, then set its current UID in `operator.writeAllowlist` and upgrade the release. See [helm.md](helm.md). |
| `ScalingActive=False`, `GuardAborted` now and then | The autoscaler or the Deployment changed between the decision and the write. | Normal; it is decided again within seconds, or with the next decision when the autoscaler or the Deployment itself was changed. Frequent aborts mean another writer is changing the replica count. |
| `ScalingActive=False`, `CapacityMissing` | It is not known what one replica can take, so the count is held. | `CapacityConfigured` says why (see above). |
| `ScalingActive=False`, `TelemetryHold` | The request rate cannot be measured, so the count is held. | Fix the telemetry (see above). |
| `ScalingActive=False`, `BoundsEnforced` | Nothing could be measured or calculated, and the replica count was outside `[minReplicas, maxReplicas]`: it was raised to `minReplicas`, or is being lowered to `maxReplicas` through the scale-down holds. | Fix the telemetry or the capacity; the message says whether a write happened. |
| `ScalingActive=False`, `TargetPaused`; the Deployment stays at 0 | The Deployment has 0 desired replicas, so the operator leaves it alone. | Set a positive replica count to resume ([Pausing a target](#pausing-a-target)). |
| Replicas flip back and forth | Another writer (GitOps `replicas`, a CI job, `kubectl scale`) that the operator cannot detect. | Remove `replicas` from the managed manifest or ignore the field in GitOps. |
| No scale-down although traffic dropped | Stabilization, cooldown, the headroom floor (`ScaleDownHeadroom=True`), a target that is not ready (`ScaleDownReadiness=True`), or a forecast that still asks for more pods. | Wait for the windows; look at the pods that are not Ready; compare `forecastReplicas`; see [section 9](#9-scale-down-behaviour-and-headroom). |
| Your users see a few errors at each `ScaledDown` | The pods end while requests still reach them. | A pause before the end and a graceful shutdown, both in your application ([how](#pods-that-come-and-go-lose-no-request)). |
| Replicas stay at `maxReplicas`, `ScalingLimited=True` | The decision needs more replicas than `maxReplicas`. | Raise `maxReplicas` if the cluster and the workload's dependencies allow it, or check that `capacityPerReplica` is not too low. |
| `Ready=False`, `ScalingError` | The API server refused the write to `/scale` or did not answer. The operator decides again every 15 seconds. | Read the condition message and check the operator's permission to update `deployments/scale`, or `rollouts/scale` for a Rollout. |
| Operator pod unready after an upgrade | The CRD is older than the operator needs (revision gate). | Apply the new CRD ([section 13](#13-upgrading-and-the-api-group-migration)). |
| `VPAInterference=True` | A VPA changes the pods' requests. | Use VPA mode `Off`, or measure `capacityPerReplica` again with it. With `metrics.cpu` the autoscaler follows the new requests as an HPA does, and the two work against each other: let the VPA change the memory alone (`controlledResources: [memory]` for `containerName: "*"`), and the condition is `False` again. |
| Dashboard panels are empty | No scrape object, NetworkPolicy blocks the scraper, or the wrong data source. | Enable `metrics.serviceMonitor`/`vmServiceScrape`, set `networkPolicy.metricsFrom`, pick the data source variable. |

## 16. Limitations

The most important ones: during a metrics outage the replica count is held, so load changes are not followed; only
known scalers are detected; only one demand per workload is used (a rate, or [the CPU](cpu.md)); the operator decides once a
minute; cloud request signing for the metrics store is not supported; the forecast knows a daily pattern only, and the older engine needs a model for
each autoscaler and a heavy image; there is a single forecasting replica on a ReadWriteOnce volume; the operator's
scale-down timers live in memory; some CRD fields are accepted but ignored; and there are no published releases
yet. The full, ordered list: [limitations.md](limitations.md).

## 17. Glossary

| Term | Meaning |
|---|---|
| **PredictiveAutoscaler** (`pa`) | The custom resource you create per Deployment or Rollout (`autoscaling.devkuban.com/v1alpha1`). |
| **Recommend mode** | Computes and publishes decisions, writes nothing. The default. |
| **Active mode** | Writes the replica count to the target's `/scale`. |
| **Reconcile** | One evaluation of an autoscaler, every `updateIntervalSeconds`, one minute by default. |
| **Reactive rule** | `ceil(measured rate / capacity per replica)`: the decision without a forecast. |
| **Calculated replicas** | The decision: the higher of reactive and forecast, within `[minReplicas, maxReplicas]`. |
| **Lead window** | The time a decision looks ahead; the operator sizes for the highest forecast inside it. The operator chooses it from the time a pod takes to start, and it is at least `minLeadSeconds`, ten minutes by default. With engine `legacyLstm` it is `leadTimeMinutes`. |
| **Horizon** | How far ahead the forecast reaches at most (`horizonMinutes`, one hour by default). |
| **capacityPerReplica** | Requests per second one ready replica serves within its SLO, measured with a load test. The reactive rule, the forecast rule and the headroom floor all use it; there is no default. Internally the operator works in requests per minute (RPM). |
| **targetRPS** | The deprecated integer form of `capacityPerReplica`. |
| **Telemetry hold** | Keeping the current replica count because the request rate cannot be measured. |
| **Headroom floor** | The lowest count a scale-down may reach while keeping `headroomPercent` spare capacity. |
| **Readiness hold** | Keeping the replica count while the target cannot serve, because the measured rate then does not show the demand. |
| **Stabilization / cooldown** | The waits before and between scale-downs. |
| **Overestimate cap / override** | Engine `legacyLstm`: limits a forecast that has stayed well above the measured need. |
| **Sanity rejection** | Engine `legacyLstm`: discarding a forecast whose first step exceeds ten times the measured rate. |
| **Training target** | Engine `legacyLstm`: the autoscaler a training CronJob trains for (`training.targets`). |
| **Training cutoff** | Engine `legacyLstm`: the time of the last observation a model was trained on. |
| **Provenance** | What a forecast, and a model of the older engine, is bound to: the autoscaler, its target, their UIDs and the query hash. |
| **Replica writer** | Anything that sets a Deployment's replica count: HPA, KEDA, another autoscaler, GitOps, a person. |
| **Decision ledger** | The optional log with one JSON line for every decision ([helm.md](helm.md#the-decision-ledger)). |
| **CRD revision gate** | The operator's start-up check that the installed CRD is new enough. |
