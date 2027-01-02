# Getting started

This page takes one Deployment of yours from nothing to predictive scaling: one chart, one values file, one autoscaler.
Up to step 6 nothing changes in your workload. Nothing is trained: the forecast is the request rate of one day earlier.

**It helps** when the same rise comes every day at about the same time, and new pods need a while to start. It is not
proven for weekly patterns or for irregular traffic. There the measured traffic still scales, and a forecast that did
not pay on the last days stays out.

- **You have an HPA on CPU?** Then [this page](hpa-on-cpu.md) is shorter: it needs no counter of requests and no load test.
- **Just looking?** The [kind quickstart](../quickstart/README.md) runs everything on a cluster of its own, with
  generated traffic.
- **Every step in detail**, and the days after: [predictive scaling, step by step](predictive-scaling.md).

## 1. What you need

- **Kubernetes** 1.33 to 1.38 (tested; later versions are not), Helm 3.8 or later, and a default storage class for one
  2 GiB volume (ReadWriteOnce). Start on a test cluster.
- **A Deployment.** An HPA or KEDA on it can stay, and get the forecast (step 7). Nothing else should scale it.
- **A metrics store with the Prometheus query API**, and in it a **counter of the requests** that arrive at the
  Deployment. Best is one that keeps its data when its pod is replaced: the chart `kube-prometheus-stack` does that only
  [with a volume](predictive-scaling.md#2-what-you-need). A store that needs a token, a tenant header or a private CA has
  [its own values](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca).
- **Time or history.** The first forecast needs one day of this counter. A forecast may act after about four days of it:
  one to look back on and three to judge it. If your store has them, that takes minutes. If not, it takes these days, and
  the measured traffic scales meanwhile.

## 2. Choose the version

The commands here install version 0.2.0. [The list of releases](https://github.com/Bakmurat/predictive-autoscaler/releases)
names the newest one: write its number in place of 0.2.0. The chart and its two images come from `ghcr.io`, for amd64 and
arm64, and you can [verify who has built them](releasing.md#verifying-a-release).

Do your nodes have no way to `ghcr.io`, or do you want to build the images yourself? Then the values of the next step name your
registry too ([how](helm.md#your-own-images)).

## 3. Install the chart

`my-values.yaml`:

```yaml
prometheus:
  url: http://prometheus-server.monitoring.svc:80   # your store's Service and its port, without /api/v1
                                                    # kube-prometheus-stack: the Service named ...-prometheus, port 9090
networkPolicy:
  prometheus:                                       # the pods behind that Service
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
    ports: [9090]                                   # the port of the pods, which can differ from the Service's
```

```sh
helm --kubeconfig <file> --kube-context <context> upgrade --install pa \
  oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version 0.2.0 \
  -n predictive-autoscaler --create-namespace -f my-values.yaml --wait --timeout 6m
```

Every command names the kubeconfig and the context, so that nothing lands on the wrong cluster: replace `<file>` and
`<context>`. With Argo CD, read [helm.md](helm.md#argo-cd) first: the default certificate does not work there.

**If it times out**, most likely an image cannot be pulled, or the volume finds no storage. This shows which:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get pods,pvc
```

The [troubleshooting table](user-guide.md#15-troubleshooting) says what to correct in `my-values.yaml`. Then run the
same `helm` command again, as after every change of that file.

## 4. Create an autoscaler in Recommend mode

`web-pa.yaml`:

```yaml
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Recommend                                   # publish the decision, change nothing
  targetDeployment: {name: web, namespace: shop}    # in the autoscaler's own namespace
  minReplicas: 2
  maxReplicas: 20
  metrics:
    requests:
      capacityPerReplica: "40"                      # requests per second one ready pod can serve
      source:
        preset: prometheus
        query: >-
          sum(rate(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[2m]))
          and count(last_over_time(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[30s]))
  prediction:
    predictiveExtra: {maxReplicas: 4, maxPercent: 100}   # the most pods a forecast may add
  behavior:
    startup: {fallbackDelaySeconds: 120}            # how long a new pod takes until it is Ready
    centralForecast: {shortageCost: 120}            # lets a forecast add pods (step 6)
```

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
```

Everything in it is an example. Set your own:

- **`shop` and `web`**, here and in the commands below: the namespace and the name of your Deployment.
- **The query** must return one number: the requests per second that arrive at this Deployment. `{{ .Namespace }}` and
  `{{ .Name }}` become the Deployment's; if your Service has another name, write that one. **VictoriaMetrics needs
  another first line.** Both forms, and how to test them: [the query, step by step](predictive-scaling.md#the-query).
  Your application has no such counter? [ingress-nginx, Traefik, Envoy Gateway and Linkerd count, too](gateways.md).
  It takes its work from a queue? [Kafka and RabbitMQ](workers.md).
- **Its two times**, `[2m]` and `[30s]`, are for a scrape every 15 seconds. The two usual Prometheus charts scrape less
  often unless told otherwise. kube-prometheus-stack, every 30 seconds: write `[2m]` and `[1m]`. The chart `prometheus`,
  every 60 seconds: write `[4m]` and `[2m]`.
- **`capacityPerReplica`** divides everything, so it is the most important number. Measure it with a load test on one
  pod ([how](configuration.md#measuring-capacityperreplica)). There is no default: without it nothing is calculated.
- **`predictiveExtra`, `fallbackDelaySeconds` and `shortageCost`** say what a forecast may do and what it may cost:
  [choose the numbers](predictive-scaling.md#3-choose-the-numbers).

## 5. Read the status

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
```

`pa` is short for `predictiveautoscalers`. After a minute or two the status must say:

1. `Ready=True`: the Deployment was found, and the query is valid.
2. `CapacityConfigured=True`: with the number that you set.
3. `TelemetryAvailable=True`: the query returned one number. If it is False, read the message, then
   [what to check](predictive-scaling.md#5-read-the-status).
4. **Calculated**, in the first command: the pods it would run now. Compare it with what you run. If it is far off, the
   capacity or the query is wrong.
5. `PredictionReady`: whether a forecast may add pods today. At first it is False, and that is no error:

| Reason | Means |
|---|---|
| `DataUnavailable` | The recorded days are being loaded from your store. The message counts them. |
| `LeadInsufficient` | "Too late to issue": the autoscaler was created at the end of a minute. The next decision has a forecast. |
| `HistoryInsufficient` | The request rate of one day earlier is not known yet. |
| `EvidenceCollecting` | The forecast cannot be judged yet, as a rule because there are fewer than three days for it. The message says what is missing. |
| `NoNetBenefit` | On the last days the forecast would have cost more than it saved, or it has cost too much today. It stays out. |
| `NetBenefit` (True) | The forecast is in use. |

[More reasons, and what to do](predictive-scaling.md#5-read-the-status).

## 6. What the forecast may do

`behavior.centralForecast` is your permission. The operator plays the last days through twice, once with the forecast
and once without, and uses the forecast today only if it paid on them, at your price. `shortageCost` is that price: the
minutes of one idle pod you would pay to avoid one minute with a pod too few.

- A forecast can only add pods, and at most as many as `predictiveExtra` allows. It never removes one that the traffic
  needs.
- **Without the block** the forecast is made and published, no decision uses it, and `PredictionReady` stays False.
  Leave it out if you want the measured traffic alone to scale.
- If your store holds enough history, this says what the forecast would have done on the recorded days:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{.status.centralForecast.history.summary}{"\n"}'
  ```

## 7. Let it act

Watch **Calculated** for a whole day with its peak first, and make sure that a pod can come and go without losing requests
([how](user-guide.md#pods-that-come-and-go-lose-no-request)). You need not wait for `NetBenefit`: until then the measured
traffic scales. Then there are two ways:

- **You have an HPA or KEDA: you can keep it.** It gets the operator's number as one more metric. So it can have the pods before the
  rise that comes every day. For everything else it goes on by its own metric, also while the operator is away. The HPA sets the
  count; the autoscaler stays in Recommend mode and writes nothing. It takes the Prometheus Adapter or KEDA:
  [step by step](predictive-scaling.md#keep-it-and-give-it-the-forecast).
- **You have none: Active mode.** The operator sets the count itself, and nothing more is needed.

In both ways a sudden rise that nobody could know is answered only after it has begun
([how soon](predictive-scaling.md#6-switch-to-active)).

### Active mode

Remove every other owner of the replica count: an HPA, KEDA, or `replicas` in a manifest that a GitOps tool applies
([in the right order](coexistence.md#a-manifest-with-replicas)).

This looks at most of it, and changes nothing. What it calls `LOOK` or `?` is worth a thought before the switch
([more](user-guide.md#ask-before-the-switch-the-check)):

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler exec deploy/pa-predictive-autoscaler-operator \
  -- /manager check shop/web-pa
```

Write `mode: Active` into `web-pa.yaml` in place of `mode: Recommend`, and apply the file again:

```sh
kubectl --kubeconfig <file> --context <context> apply -f web-pa.yaml
kubectl --kubeconfig <file> --context <context> -n shop describe pa web-pa
```

With the next decision, within a minute, `ScalingActive=True` says that the operator may write. The events `ScaledUp`
and `ScaledDown` show each change. Pods are added at once. They are removed slowly, and not in the first ten minutes
after the switch. After a fall the operator keeps 10 % spare capacity, so the count can stay a little above
**Calculated**.

## 8. Stop, or remove it

**An HPA that reads the number:** take the number out of it, and it goes on by its own metric
([with KEDA, and what to look at](user-guide.md#14-uninstalling-safely)).

**Active mode:** this stops every change with the next decision. The Deployment keeps its pods:

```sh
kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type merge -p '{"spec":{"mode":"Recommend"}}'
```

Write it into `web-pa.yaml` too. Otherwise the next `apply` of the file switches it on again.

To remove the installation, do both first, for every autoscaler. Then:

```sh
helm --kubeconfig <file> --kube-context <context> uninstall pa -n predictive-autoscaler
```

The CRD, your autoscalers and the volume stay until you delete them. **Never delete the CRD as a routine step**: that
deletes every autoscaler in the cluster.

## What comes next

- **The days after**: [what the evidence says](predictive-scaling.md#5-read-the-status),
  [alerts](predictive-scaling.md#6-switch-to-active), which you want before you rely on it,
  [what happens when something fails](predictive-scaling.md#7-when-something-fails), and
  [when you have an HPA or KEDA](predictive-scaling.md#8-when-you-have-an-hpa-or-keda).
- **What it cannot do**: [limitations.md](limitations.md). This is a research prototype, tested only in test
  environments.
- **An upgrade**: [upgrading.md](upgrading.md#every-upgrade).
- **The older engine**, a neural network that needs a training: [legacy-engine.md](legacy-engine.md).
