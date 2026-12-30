# An application without a request counter: the CPU that it uses

Many applications have no counter of their requests, and an HPA scales them by their CPU. For these, the CPU that all pods use
together can be the demand. The autoscaler learns its daily pattern, and your HPA has the pods before the daily rise.

In the examples the namespace is `shop`, and the Deployment and its HPA are both called `web`.

All of it was tried on a test cluster (kind, Kubernetes 1.35, one node) with kube-prometheus-stack 96.13.1 and its default
settings. The application was a small web server that needs 11 ms of CPU for each request. The load came from a generator, and the
days before were copies of one recorded rise. The query alone was also tried for a day on a cluster of eight nodes with
VictoriaMetrics and its chart. Not tried: a real application, KEDA, and an Argo Rollout.

## When to take it

**Take it** when your HPA on CPU does well, except at the daily rise, when the load grows faster than new pods start.

**Do not take it** when

- **you have a counter of the requests**, or [a gateway that counts them](gateways.md). That number is better: it shows the whole
  demand even when the pods are at their limit. The CPU shows only what the pods could do.
- **your requests wait more than they compute**, for a database for example. In our test five of six requests to such pods failed
  while they used 14 % of the CPU that they had asked for. An HPA on CPU does not help there either.
- **your pods need much CPU right after they are Ready**, for example to compile their code. Then your HPA itself starts too many
  pods, and the forecast does not change that.
- **something in the pods needs CPU at a fixed time**, such as a nightly job. The next day the forecast asks for pods at that time.

## 1. Create the autoscaler

```yaml
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Recommend                                        # it changes nothing, and your HPA goes on scaling
  targetDeployment: {name: web, namespace: shop}
  minReplicas: 2                                         # these two are the numbers of your HPA
  maxReplicas: 12
  metrics:
    requests:
      capacityPerReplica: "175m"                         # CPU request x target of the HPA: 250m x 70 %
      source:
        preset: prometheus
        query: >-
          sum(avg by (pod, container) (rate(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[2m]))
          and on (pod) kube_pod_status_ready{namespace="{{ .Namespace }}",condition="true"} offset 2m == 1
          and on (pod) min_over_time(kube_pod_status_ready{namespace="{{ .Namespace }}",condition="true"}[2m]) == 1)
          and count(last_over_time(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[1m]))
  prediction:
    predictiveExtra: {maxReplicas: 5, maxPercent: 250}   # the pods that your steepest rise adds: here from 2 to 7
  behavior:
    startup: {fallbackDelaySeconds: 50}                  # how long a new pod takes until it is Ready
    centralForecast: {shortageCost: 120}                 # lets the forecast add pods
```

**The query needs no change** when your store reads the CPU every 10 seconds, as with kube-prometheus-stack ([the
times](#what-the-query-does)).

**`capacityPerReplica`** is the CPU request of one pod, all its containers together, times the target of your HPA. You need no load
test. **When you change the request or the target, change this number, too.** Your HPA follows a new request by itself. This
number does not: with twice the request, the autoscaler would ask for twice the pods that you need, and your HPA would start them.

**Leave out the field `metrics.cpu`.** It does nothing. And where the autoscaler speaks of requests per second, they are CPU cores for
you: 0.86 means that all pods together use 860m. `predictive_autoscaler_current_rpm` is this number times 60.

## 2. Give your HPA the number

Keep the HPA. It looks every 15 seconds and answers what nobody expected, and the forecast brings the pods before the daily rise.
[The guide has the steps](predictive-scaling.md#keep-it-and-give-it-the-forecast), for an HPA and for KEDA. Its example is an HPA on
CPU, like yours. `ConflictDetected=True` then names your HPA, and that is as it should be.

## 3. Check it once

Do this when no pod starts or ends. Run the query in your Prometheus, with your names in it. It has to say about the same as the
sum of these:

```sh
kubectl --kubeconfig <file> --context <context> -n shop top pods -l app=web
```

When the store has four days of history, `PredictionReady=True` says after some minutes that the forecast may add pods
([what each answer means](predictive-scaling.md#5-read-the-status)).

## What the query does

- **The first line** adds up the CPU of all pods of this Deployment. `container!=""` leaves out the series of the whole pod;
  without it everything counts twice. `avg by (pod, container)` takes each container once when your store has its counter twice.
  That is so with the chart of VictoriaMetrics, which reads the counter from two addresses of each kubelet. The pattern behind
  `pod=~` is the way in which Kubernetes names the pods of a Deployment. It leaves out those of a Deployment `web-api`, a
  DaemonSet `web-agent` or a Job `web-migrate`. It does not fit when the name of the Deployment has more than 46 characters: then
  the query answers nothing.
- **The second line** counts a pod only when it was Ready two minutes ago. **Never leave it out.** Many applications need much CPU
  before they are Ready, and that is no demand. Without this line the autoscaler asks for more pods because of it, these need CPU
  for their start, and so on: in our test one pod was enough, and four minutes later eight ran, the maximum. Which pods are Ready
  comes from kube-state-metrics, which the usual charts install.
- **The third line** leaves out a pod that was not Ready at any time since then. When a container starts again in its pod, that
  start needs CPU, too. In our test it looked like the work of one more pod.
- **The fourth line** is [the guard](predictive-scaling.md#the-query): without a fresh sample there is no answer, and the count is
  held.

**The times:** the three `2m` have to be the same. If your store reads the CPU every 30 seconds, as with the chart of
VictoriaMetrics, write `3m` in all three places. Once a minute was not tried. With kube-prometheus-stack the number can be up to a
tenth too low all the time, because the newest samples are still on their way when the autoscaler asks.

**With VictoriaMetrics** it is the same query. With the same samples it gave the same numbers, except after pods were removed: for
two minutes it still counted them. On the cluster with its chart we looked for a day whether the number follows the requests that
arrive. While the load did not change much, nine of ten numbers were within 5 % of what they should be by these.

## The CPU limit decides whether you need the forecast

A pod cannot use more CPU than its limit, so nobody sees more demand than that, neither your HPA nor the autoscaler. When the pods
are as busy as your HPA wants them, this is how far the load can jump before they are full:

```
CPU limit / capacityPerReplica
```

| CPU request | CPU limit | The load can jump to |
|---|---|---|
| 250m | 250m | 1.4 times |
| 250m | 500m | 2.9 times |
| 250m | 1000m | 5.7 times |

**Does your daily rise go beyond this number before new pods are Ready?** Then requests wait or fail until there are enough. The pods
come step by step, because an HPA waits for the pods of one step before it takes the next. The forecast helps you. If your rise
stays below the number, your HPA alone is good enough.

## What to expect

In our test 20 requests per second became 110 within a minute, at the same time as on the days before. A new pod used 20 seconds of
CPU time before it was Ready. That took 40 seconds with a limit of 500m, and 80 with 250m.

| CPU request and limit | HPA alone | HPA with the forecast |
|---|---|---|
| 250m and 500m, the first two and a half minutes, 13,800 requests | 2,664 took more than half a second | none |
| 250m and 250m, the first seven minutes, 43,500 requests | 19,123 failed, 5,525 took more than half a second | none failed, 1 took more than half a second |

With the forecast the pods came in three steps, the last ones two to three minutes before the rise. For the whole rise that was 186
minutes of one pod, and 141 with the HPA alone.

- **When all pods are new, there is no number for two to three minutes, and no forecast for about five.** That is so after the first
  start, and after a release that replaces all pods within this time. `TelemetryAvailable=False` says so.
- **After each new pod the number is too low for some minutes**, down to a half or less: the new pod takes load from the others and
  does not count yet. So it is in every rollout, and after a container has started again. Your HPA has its own CPU metric, so this
  does no harm.
- **The autoscaler can ask for one pod more than your HPA would.** An HPA ignores differences of up to 10 %.
- **After the load the pods go a little later:** in our test after eight minutes, and after six with the HPA alone.

## Without an HPA

In mode `Active` the same autoscaler needs no HPA, and it had the pods before the daily rise, too. But it is slower with everything
that the forecast does not know. It looks once a minute, and for two minutes the new pods are missing in its number while they
take load from the others. After a sudden step to four times the load it took five minutes until it had asked for enough pods. An
HPA alone took less than two. With a CPU limit that is as low as the request it was seven and a half minutes against two and a
half, and most requests failed for five of them. So keep the HPA when you can.
