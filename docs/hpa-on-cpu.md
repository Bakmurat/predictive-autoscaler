# Your HPA on CPU gets a forecast

Your Deployment has an HPA that goes by CPU. Every day at about the same time it is late: the rise is there, and the new pods
are still starting. This page gives that HPA one more metric: at 7:45 it says how many pods were needed yesterday between 7:45 and
8:00. So your HPA can have them before the rise. Its CPU metric goes on as before, for everything that yesterday did not show.

**You write no counter of requests, make no load test and train nothing.** Your HPA already measures how much of their CPU request its
pods use, and kube-state-metrics publishes that. From it the operator estimates the demand, counted in pods. The operator changes
nothing: your HPA stays the only one that sets the count.

> **Status:** a preview in a research prototype, tested only in test environments with generated load. Start on a test cluster.

The files and commands here are for the chart `kube-prometheus-stack` in the namespace `monitoring`. For another store, take its
address and its ports [from here](getting-started.md#3-install-the-chart), and [from here](helm.md#monitoring) what to write in place of
`metrics`, so that it reads the operator. Replace everywhere:

| Here | Yours |
|---|---|
| `<file>`, `<context>` | Your kubeconfig and its context, so that nothing lands on the wrong cluster |
| `<release>` | The name of your kube-prometheus-stack release. `helm --kubeconfig <file> --kube-context <context> list -A` shows it |
| `shop`, `web` | The namespace, and the name of your Deployment and of its HPA |
| `web-pa` | The new autoscaler: the name of your Deployment and `-pa`. **No autoscaler of this name may be there yet**, for the file of section 3 would take its place. If the operator is installed already, `kubectl --kubeconfig <file> --context <context> -n shop get pa` lists them. Is there one of this name? Then leave it, and take another name, in section 4, too |

## 1. What you need

- **Kubernetes** 1.33 to 1.38, Helm 3.8 or later, and a default storage class for one 2 GiB volume.
- **kube-state-metrics** 2.7 or later. kube-prometheus-stack brings it. Ask your Prometheus for the four measures that this page uses:

  ```promql
  count by (__name__) (
    {__name__=~"kube_horizontalpodautoscaler_(status|spec)_target_metric",namespace="shop",horizontalpodautoscaler="web",metric_name="cpu"}
    or kube_horizontalpodautoscaler_status_desired_replicas{namespace="shop",horizontalpodautoscaler="web"}
    or kube_deployment_status_replicas_ready{namespace="shop",deployment="web"}
  )
  ```

  **The answer must have four lines.** Is one missing? Then there is no HPA or no Deployment of that name, or the HPA does not go by CPU or
  does not know it yet, or your kube-state-metrics leaves this metric out: it can have a list of those that it writes.
- **An HPA with a target for the CPU of the whole pod** (`type: Resource`). One that KEDA has made is called `keda-hpa-` and the name of
  the ScaledObject, unless that gives it another name. An HPA that goes by the CPU of one container was not tried.
- **Four whole days of these measures**, from midnight to midnight UTC: one to look back on, and three to judge it. Look at the query
  above as a graph over five days. kube-prometheus-stack forgets everything with its pod, unless `prometheus.prometheusSpec.storageSpec`
  in its values gives it a volume. You can begin with less: until the days are there, the number only follows the CPU.
- **The Prometheus Adapter or KEDA**, to hand the operator's number to your HPA: the adapter when you have written your HPA yourself
  (section 4 installs it), KEDA when it has made your HPA. Only one of the two can serve such metrics in a cluster.

## 2. Install the operator

**Is the operator installed already?** It has to be 0.1.0 or newer. Do not use the file and the command below: they would take the place of
your own values, and with `scaleWrite: false` the operator could no longer scale for its autoscalers in Active mode. Keep your
`my-values.yaml`, and go through this list:

- Your Prometheus has to read the operator. Compare `metrics` and `networkPolicy.metricsFrom` with those below.
- `operator.watchNamespaces`, if you have set it, has to name the namespace of your Deployment. That gives the operator its rights there,
  too, and no second installation may watch the same namespace.
- Does `forecaster.engine: legacyLstm` stand there? Then stop here. [The older engine](legacy-engine.md) cannot do what this page says, and
  an installation has one engine for all of its autoscalers.
- Does `operator.useCentralForecast: false` stand there? Then no forecast acts, here neither. If you take it out, the forecasts of all your
  autoscalers that have `behavior.centralForecast` may act, on days when they pay.
- Are there eight autoscalers already, or as many as your own `maxAutoscalers` says? Then [raise it](helm.md#how-many-autoscalers) first.
  Otherwise one that scales can lose its forecast to the new one.

**Did you have to change something? Then apply it:** the last command of [step 7 there](upgrading.md#every-upgrade), with the version that
you have. Then go on with section 3. The new autoscaler is in Recommend mode and changes no count, whatever the operator may do.

**For a new installation**, `my-values.yaml`:

```yaml
prometheus:
  url: http://prometheus-operated.monitoring.svc:9090
operator:
  rbac: {scaleWrite: false}                       # the operator may change no replica count
metrics:
  labels: {release: <release>}                    # without it kube-prometheus-stack does not read the operator
  serviceMonitor: {enabled: true}
  alerts: {prometheusRule: {enabled: true}}
networkPolicy:
  prometheus:                                     # the operator may ask your Prometheus
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
    ports: [9090]
  metricsFrom:                                    # and your Prometheus may read the operator
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
```

```sh
helm --kubeconfig <file> --kube-context <context> upgrade --install pa \
  oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version 0.2.0 \
  -n predictive-autoscaler --create-namespace -f my-values.yaml --wait --timeout 6m
```

**If it times out**, most likely an image cannot be pulled, or the volume finds no storage. This shows which:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get pods,pvc
```

The [troubleshooting table](user-guide.md#15-troubleshooting) says what to correct in `my-values.yaml`. Then run the same `helm` command
again, as after every change of that file.

## 3. Create the autoscaler

`web-pa.yaml`. Write your names into it, and the two bounds of your HPA:

```yaml
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Recommend                                   # publish the number, change nothing
  targetDeployment: {name: web, namespace: shop}
  minReplicas: 2                                    # as in your HPA
  maxReplicas: 20
  metrics:
    requests:
      capacityPerReplica: "1"                       # the query below counts in pods
      source:
        preset: prometheus
        query: >-
          max(last_over_time(kube_horizontalpodautoscaler_status_desired_replicas{namespace="{{ .Namespace }}",horizontalpodautoscaler="{{ .Name }}"}[1m]))
          - clamp_min(
            max(last_over_time(kube_horizontalpodautoscaler_status_desired_replicas{namespace="{{ .Namespace }}",horizontalpodautoscaler="{{ .Name }}"}[1m]))
            - max(min_over_time(kube_deployment_status_replicas_ready{namespace="{{ .Namespace }}",deployment="{{ .Name }}"}[5m]))
            * max(
              max by (container) (last_over_time(kube_horizontalpodautoscaler_status_target_metric{namespace="{{ .Namespace }}",horizontalpodautoscaler="{{ .Name }}",metric_name="cpu",metric_target_type="utilization"}[1m]))
              / max by (container) (last_over_time(kube_horizontalpodautoscaler_spec_target_metric{namespace="{{ .Namespace }}",horizontalpodautoscaler="{{ .Name }}",metric_name="cpu",metric_target_type="utilization"}[1m]))
            ), 0)
  prediction:
    minLeadSeconds: 900                             # look a quarter of an hour ahead
    predictiveExtra: {maxReplicas: 18, maxPercent: 900}  # the most pods a forecast may add: here from 2 up to 20
  behavior:
    startup: {fallbackDelaySeconds: 120}            # how long a new pod takes until it is Ready
    centralForecast: {shortageCost: 120}            # lets a forecast add pods, on days when it pays
```

**What the query says.** It returns the smaller of two numbers. The first one is the demand: the ready pods, times the CPU that they use,
divided by the target of your HPA. For the ready pods it takes the lowest count that your store has seen in the last five minutes. The
second one is the `desiredReplicas` of your HPA. It is the limit, because the first one can be too high while only some of the pods
report their CPU, and because the `behavior.scaleUp` of your HPA may allow fewer.

- **Has your HPA another name than the Deployment**, such as `keda-hpa-web`? Write it in the four places where
  `horizontalpodautoscaler="{{ .Name }}"` stands. The operator puts the namespace and the name of the Deployment into the query.
- **Why five minutes?** A new pod often uses much CPU for a while after it is ready, for example to compile or to fill a cache. So that
  pods which came early do not look like demand, a higher count of pods counts only after five minutes. That makes the measure late after
  a sudden rise, and so `minLeadSeconds` looks fifteen minutes ahead in place of ten. Are your new pods busy for longer than four
  minutes? Then write a window that is a minute longer than that, and as `minLeadSeconds` the window and ten minutes more: for nine
  minutes `[10m]` and `1200`.
- **The times are for a store that reads kube-state-metrics every 30 seconds or more often**, as `kube-prometheus-stack` does. Is it
  every 60 seconds? Then write `[6m]` in place of `[5m]`, and `[2m]` in place of all four `[1m]`.
- **Is the target of your HPA an `averageValue`** and not a percentage? Write `metric_target_type="average"` in both places.
- **Does your store hold more than one cluster?** Add the label that tells them apart, such as `cluster="prod"`, in all five places, and
  [to the rule of the adapter](predictive-scaling.md#keep-it-and-give-it-the-forecast) in the next section.
- **`predictiveExtra`** is the most that a forecast may add, as pods and in percent of those that are needed now. Here it is the whole way
  between the two bounds: from 3 to 30 pods it would be `{maxReplicas: 27, maxPercent: 900}`. (More than 1000 percent is refused.) It is also
  the most that a wrong forecast can cost. So you can take less, but not less than your HPA adds within a quarter of an hour on a usual day
  ([more about it](predictive-scaling.md#how-many-pods-a-forecast-may-add)).
- **The two last lines**: [how long a pod takes until it is Ready](predictive-scaling.md#how-long-a-pod-takes-to-start), and
  [what a missing pod costs](predictive-scaling.md#what-a-missing-pod-costs).

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
kubectl --kubeconfig <file> --context <context> -n shop get pa,hpa
```

After a minute or two:

- **`TelemetryAvailable=True`**: the query has an answer. **Do not go on before that.** Without an answer the operator publishes the present
  count, and with that number your HPA would add pods, but never remove one. Is it False? Then read the message in that line:
  - "did not answer within 5s": the operator does not reach your Prometheus. Compare `url` and `networkPolicy.prometheus` in
    `my-values.yaml` with its Service.
  - "the query matched nothing": ask for the four measures of section 1 again. Are all four there? Then your HPA has another name than the
    Deployment, or its target is an `averageValue` (both above).
- **Calculated**, in the last command, is the number for your HPA: the pods that the CPU calls for now, or more, when a forecast expects
  more for the next quarter of an hour. While your HPA adds pods, and for five minutes after that, it can be lower than your HPA's count,
  sometimes by half or more. That is no error: an HPA goes by the metric that asks for the most pods.
- `ConflictDetected=True` names your HPA, and `ScalingActive=False` stays, for the operator writes no count. That is as it should be.
- `PredictionReady=True` means that a forecast may raise the number. False is no error, and you can go on: four whole days are not there
  yet, or a forecast would not have paid lately ([what each reason means](predictive-scaling.md#5-read-the-status)).

## 4. Give the number to your HPA

**With the Prometheus Adapter.** You have it already? Then write only the rule, which begins with `seriesQuery`, under `rules.external` of
the values that you have, and run your own `helm upgrade` of the adapter in place of the first command. `adapter-values.yaml`:

```yaml
prometheus: {url: http://prometheus-operated.monitoring.svc, port: 9090}
rules:
  default: false                                  # nothing else of the adapter is needed here
  external:
    - seriesQuery: 'predictive_autoscaler_calculated_replicas{autoscaler!=""}'
      resources: {overrides: {namespace: {resource: namespace}}}
      metricsQuery: >-
        max by (autoscaler) (<<.Series>>{<<.LabelMatchers>>}
        and predictive_autoscaler_last_decision_timestamp_seconds > time() - 300)
```

```sh
helm --kubeconfig <file> --kube-context <context> upgrade --install prometheus-adapter \
  oci://ghcr.io/prometheus-community/charts/prometheus-adapter -n monitoring -f adapter-values.yaml --wait
kubectl --kubeconfig <file> --context <context> get --raw \
  '/apis/external.metrics.k8s.io/v1beta1/namespaces/shop/predictive_autoscaler_calculated_replicas?labelSelector=autoscaler%3Dweb-pa'
```

After a minute or two the answer of the second command has the number under Calculated as its `value`. Does it say `NotFound`, or is the
list of `items` empty? Ask your Prometheus for `up{job="pa-predictive-autoscaler-operator-metrics"}` (for a release called `pa`). It must
be 1. Without an answer the `<release>` in `my-values.yaml` is wrong, or nobody has applied the file. With a 0 its `metricsFrom` is wrong.
Is it 1? Then compare the namespace and the name in the address with those of your autoscaler.

Then write this into the file or the chart that your HPA comes from, under `spec.metrics` and below the CPU, and apply it as always. Change
nothing else. (An edit in the cluster alone is gone with your next deployment, and nothing says so.) Has your file
`apiVersion: autoscaling/v1`? Then it has no `spec.metrics`. Write `autoscaling/v2`, and both metrics
[as in this example](predictive-scaling.md#keep-it-and-give-it-the-forecast): with the new one alone your HPA would not go by CPU any more.

```yaml
- type: External
  external:
    metric:
      name: predictive_autoscaler_calculated_replicas
      selector: {matchLabels: {autoscaler: web-pa}}
    target: {type: AverageValue, averageValue: "1"}
```

**With KEDA** it is one more trigger of your ScaledObject: [the second one in this example](predictive-scaling.md#keep-it-and-give-it-the-forecast).
First ask your Prometheus for the whole `query` of this trigger. Is there no answer? Then do not add it yet, and look at `up`, as above: with
a trigger that finds no number your HPA would remove no pods. Write a `minReplicaCount` of at least 1, for without it KEDA may go to 0 pods,
and no `idleReplicaCount`.

**Then look at your HPA:**

```sh
kubectl --kubeconfig <file> --context <context> -n shop describe hpa web
```

Both metrics must have a value, not `<unknown>`. The new one is the number divided by the present pods: `2 / 1` with four pods means that
eight are wanted. From now on your HPA takes the metric that asks for the most pods, within its bounds and its `behavior`.

## 5. What to know

- **The pods come early**, usually by ten minutes or a quarter of an hour. When a pod uses much CPU without any work, it can be half an hour or
  more. That is the price: in these minutes they have little to do. They leave as always, by the `behavior.scaleDown` of your HPA.
  ([How far it looks ahead](predictive-scaling.md#how-far-to-look-ahead))
- **The first morning is the hardest.** Full pods cannot show more CPU than they have. So on a day on which your HPA was late, the demand is
  measured too low at first, and on the next day some pods can still be late. From then on the pods that came in time show more of it.
  A demand that your HPA may not follow, because of its `maxReplicas` for example, never shows in full. Nor may a peak that is over after
  less than ten minutes.
- **Do the pods come earlier every day?** Look after some days. If they do, pods that came early have looked like demand, and a longer window
  helps (section 3). It does not help against the CPU that a pod uses without any work.
- **Does your HPA alone bring far more pods at a rise than it keeps ten minutes later?** Look at the CPU of a new pod. If it uses much for a
  while after it is ready, that looks like demand to the HPA itself, and no window mends that. Let the readiness probe wait until the pod has
  warmed up.
- **A release can look like demand**, when new pods use much CPU after they are ready. Then the forecast asks for more pods at the same time
  of the next day, once, and for no more than `predictiveExtra`.
- **When you change the CPU request of the pods, or the target of the HPA**, the days before were counted in other pods. So the forecast can be
  wrong for a day or longer. If it is too low, your HPA's CPU metric adds the rest.
- **When the query loses its answer**, because kube-state-metrics is away or the HPA has a new name, the operator publishes the present
  count: your HPA goes on adding pods by its CPU, but it removes none. After ten minutes the alert
  `PredictiveAutoscalerTelemetryUnavailable` says so. Without the metrics-server your HPA has no CPU either. Then it removes no pod, and
  adds one only when the operator's last number still asks for it.
- **When the operator is away**, its last number counts for up to five minutes more. Then it is gone, as it is at once when the adapter is
  away. Here, too, your HPA adds pods by its CPU, and removes none until the number is back. With KEDA a `fallback` can set another count
  in its place.
- **The forecast knows yesterday, and nothing else.** Monday is predicted from Sunday.
  [For which workloads it helps](predictive-scaling.md#1-what-it-does-and-for-which-workloads), and
  [what else to know](predictive-scaling.md#8-when-you-have-an-hpa-or-keda) about an HPA with this number.
- **Your HPA goes by the memory, too?** Leave that out of the query. A pod keeps most of its memory whether it has work or not, so pods that
  came early would look like demand, and tomorrow's would come still earlier. Your HPA itself goes on by both.
- **Your HPA goes by requests or messages?** Then there is a counter: take [its query](predictive-scaling.md#the-query) instead.

## 6. Stop

1. **Take the number out of your HPA**, in the file or the chart where you have written it. With KEDA, take the trigger out of the ScaledObject:
   KEDA writes the HPA itself. If only `cpu` and `memory` triggers are left there, take its `fallback` out in the same edit, for KEDA refuses
   it then.
2. **Look at it.** `kubectl --kubeconfig <file> --context <context> -n shop describe hpa web` must list only the metrics that are left, each with a
   value. From then on your HPA goes by them alone. A number that is gone, but still asked for, keeps it from removing pods.
3. **Then end the autoscaler:** `kubectl --kubeconfig <file> --context <context> delete -f web-pa.yaml`

Before you uninstall the chart, read [the order](user-guide.md#14-uninstalling-safely).
