# An application without a request counter: the CPU that it uses

Many applications have no counter of their requests, and an HPA scales them by their CPU. For these, the CPU that all pods use
together can be the demand. The autoscaler learns its daily pattern, and your HPA has the pods before the daily rise.

In the examples the namespace is `shop`, and the Deployment and its HPA are both called `web`.

All of it was tried on a test cluster (kind, Kubernetes 1.35, one node) with kube-prometheus-stack 96.13.1 and its default
settings. The application was a small web server that needs 11 ms of CPU for each request. The load came from a generator, and the
days before were copies of one recorded rise. An HPA got the number from the Prometheus Adapter, and another one from KEDA 2.21. The
query alone was also tried for a day on a cluster of eight nodes with VictoriaMetrics and its chart. Not tried: a real application.

## When to take it

**Take it** when your HPA on CPU does well, except at the daily rise, when the load grows faster than new pods start.

**Do not take it** when

- **you have a counter of the requests**, or [a gateway that counts them](gateways.md). That number is better: it shows the whole
  demand even when the pods are at their limit. The CPU shows only what the pods could do.
- **your requests wait more than they compute**, for a database for example. In our test five of six requests to such pods failed
  while they used 14 % of the CPU that they had asked for. An HPA on CPU does not help there either.
- **your pods need much CPU right after they are Ready**, for example to compile their code. Then your HPA itself starts too many
  pods, and the forecast does not change that.
- **your pods use much CPU even without a request.** Each new pod brings that with it. When it is nearly as much as the
  target below, the number asks for one more pod again and again, up to `maxReplicas`. (An HPA stands still then,
  because it ignores differences of up to 10 %.) Look at `kubectl top pods` in a quiet hour: less than half of it is fine.
- **something in the pods needs CPU at a fixed time**, such as a nightly job. The next day the forecast asks for pods at that time.

## 1. Create the autoscaler

```yaml
apiVersion: autoscaling.devkuban.com/v1alpha1
kind: PredictiveAutoscaler
metadata: {name: web-pa, namespace: shop}
spec:
  mode: Recommend                                        # it changes nothing, and your HPA goes on scaling
  targetDeployment: {name: web, namespace: shop}
  minReplicas: 2                                         # these three are the numbers of your HPA
  maxReplicas: 12
  metrics:
    cpu: {targetPercent: 70}
  prediction:
    predictiveExtra: {maxReplicas: 5, maxPercent: 250}   # the pods that your steepest rise adds: here from 2 to 7
  behavior:
    startup: {fallbackDelaySeconds: 50}                  # how long a new pod takes until it is Ready
    centralForecast: {shortageCost: 120}                 # lets the forecast add pods
```

There is no query to write and nothing to measure. The demand is the CPU of all pods, and one pod can take `targetPercent` of the CPU
that it asks for, with all its containers. With a request of 250m that is 175m here. The autoscaler takes the request from the pods
that run, as your HPA does. So it counts a container that is put into the pods when they are created, such as the proxy of a service
mesh, and it follows a release that changes the request, pod by pod. When it cannot read the pods, the last request that it knows counts for
two more decisions. In mode `Active` these remove no pod, and in mode `Recommend` your HPA has its own CPU metric for them. After that the
count is held.

**What it needs:**

- **Each container asks for CPU** (`resources.requests.cpu`), in the pod template or by a LimitRange, and so does one that something
  else puts into the pods. Your HPA needs that, too. While one of the pods lacks it, the count is held. So when you add it, the count is
  held until no pod from before is left. In the pod template it makes a release. A LimitRange counts for new pods only: restart the
  Deployment after it (`kubectl rollout restart`).
- **Three series in your store:** `container_cpu_usage_seconds_total` from the kubelets, and `kube_pod_status_ready` and
  `kube_pod_deletion_timestamp` from kube-state-metrics, all with the name of the application's pod in the label `pod`.
  kube-prometheus-stack has them, and so has the chart of VictoriaMetrics. For kube-state-metrics, a ServiceMonitor of your own needs
  `honorLabels: true`, and a scrape job `honor_labels: true`. The third one is there only while a pod ends. The first one has one number
  for each container (`cpu="total"`): a cAdvisor of your own that gives one for each CPU of the node will not do.
- **A read every 30 seconds or more often,** as with these two charts. One a minute is not enough: when many pods end at once, the
  number can be several times too high for five minutes, and an HPA that reads it starts them again.
- **A store for this cluster alone.** If yours holds several, [change the query](#when-the-query-needs-a-change).

Where the autoscaler speaks of requests per second, they are CPU cores for you: 0.86 means that all pods together use 860m.
`predictive_autoscaler_current_rpm` is this number times 60. Leave `metrics.requests` out: with a query or a capacity there, the
autoscaler goes by that.

## 2. Give your HPA the number

Keep the HPA. It looks every 15 seconds and answers what nobody expected, and the forecast brings the pods before the daily rise.
[The guide has the steps](predictive-scaling.md#keep-it-and-give-it-the-forecast), for an HPA and for KEDA. Its example is an HPA on
CPU, like yours. `ConflictDetected=True` then names your HPA, and that is as it should be.

## 3. Check it once

[The check](user-guide.md#ask-before-the-switch-the-check) says whether the store has the numbers, whether each container asks for CPU,
and whether your HPA reads the forecast. Under Bounds it also says how many CPU cores the autoscaler counts now. When no pod starts or
ends, that is about the sum of what your pods use:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler exec deploy/pa-predictive-autoscaler-operator -- /manager check shop/web-pa
kubectl --kubeconfig <file> --context <context> -n shop top pods -l app=web
```

When the store has four days of history, `PredictionReady=True` says after some minutes that the forecast may add pods
([what each answer means](predictive-scaling.md#5-read-the-status)).

## What it stands for

The autoscaler takes the pods that became Ready two minutes ago or earlier: what they used in the last minute, in the mean, times their
number. Of the last five minutes it takes the highest value. `status.metricSource.query` of your autoscaler has the whole query. With
abbreviations it is this one:

```
max_over_time((
    avg(sum by (pod) (avg by (pod, container) (
        rate(USED[1m]) and count_over_time(USED[1m]) > 2 or rate(USED[90s])))
      and on (pod) SETTLED)
    * max(count(SETTLED) or min_over_time(
        sum by (condition) (max by (pod, condition) (READY unless on (pod) ENDING))[150s:30s]))
    unless count(count by (pod) (READY == 1) unless on (pod) last_over_time(USED[90s]))
      > 0.3 * count(count by (pod) (READY == 1))
    unless count(count by (pod) (last_over_time(USED[90s])) unless on (pod) READY)
      > 0.3 * count(count by (pod) (last_over_time(USED[90s])))
)[5m:30s])
and count(last_over_time(USED[2m]))
```

```
SETTLED = (max by (pod) (max_over_time(READY[1h] offset 2m)) == 1 and on (pod) (READY == 1 or READY and on (pod) last_over_time(USED[75s])))
USED = container_cpu_usage_seconds_total{namespace="shop",pod=~"web-[4-9b-df]{6,10}-.{5}",container!=""}
READY = kube_pod_status_ready{namespace="shop",pod=~"web-[4-9b-df]{6,10}-.{5}",condition="true"}
ENDING = kube_pod_deletion_timestamp{namespace="shop",pod=~"web-[4-9b-df]{6,10}-.{5}"}
```

Each part is there because the number was wrong without it:

| Part | What was wrong without it |
|---|---|
| `[1h] offset 2m`: only pods that were Ready at some time in the last hour, two minutes ago or earlier | Many applications need much CPU before they are Ready, and that is no demand. It asked for more pods, these needed CPU for their start, and so on: one pod was enough, and four minutes later eight ran, the maximum. |
| `== 1 or`: only pods that are Ready now, or that are there and whose CPU was read in the last 75 seconds | Pods that had ended, and those of a lost node, still counted. |
| ... and not only those that are Ready now | Nobody saw a great overload. A pod with too much to do does not answer its readiness probe in time, and is Ready again some seconds later. An HPA counts such pods, too. |
| the mean (`avg`) times the number (`count`), and not the sum | While the kubelet of one node could not be read, its pods were missing. |
| the lines from `max(` on: at least as many pods as were Ready at every look of the last two minutes | While a release replaced ten pods one by one, the number fell to 0.8 of the demand. The new pods did not count yet, and the old ones were gone. |
| `unless on (pod) ENDING`: ... but not those that are told to end | While a node was drained, its pods were still Ready and had no requests any more. The number was up to 1.5 times the demand for five minutes. |
| the two parts with `unless count`: a look does not count while the store lacks the CPU or the readiness of more than three in ten of the pods | When the CPU of three of four pods could not be read, the last one stood for all four. When the readiness of half of the pods was missing, the number was half of the demand. |
| `avg by (pod, container)` | The chart of VictoriaMetrics reads the counter from two addresses of each kubelet. The number was twice as high. |
| `[1m]`, or `[90s]` when the last minute has fewer than three samples | The answer to a sudden load came a minute later. |
| the highest value of five minutes, `[5m:30s]` | New pods take load from the others before they count themselves. For these minutes, and in every rollout, the number was too low. |
| the last line | It is [the guard](predictive-scaling.md#the-query): without a fresh sample there is no answer, and the count is held. |

`container!=""` leaves out the series of the whole pod. The pattern behind `pod=~` is the way in which Kubernetes names the pods of a
Deployment. It leaves out those of a Deployment `web-api`, a DaemonSet `web-agent` or a Job `web-migrate`.

**Two kinds of names are too long for it,** because Kubernetes cuts the names of the pods at 63 characters. The autoscaler says
`InvalidMetricQuery` for them. Take the query of an autoscaler whose Deployment has a shorter name, write another pattern behind each `pod=~`, and
[give it to the autoscaler yourself](#when-the-query-needs-a-change):

| Name | Why | Pattern |
|---|---|---|
| more than 47 characters, of a blue-green Rollout | Its versions could look alike. | `"<name>-[4-9b-df]{4,10}-?.{5}"` for up to 53 characters. It counts the preview, too. |
| more than 53 characters | The pods could be those of another workload whose name begins with this one, such as `<name>-db`. | `"<first 53 characters of the name>.{10}"`. It counts the pods of every workload whose name begins so. Use it only when there is no other one. |

These limits are left:

- **While pods are added minute after minute, the number lags behind by two to three minutes.** A new pod takes its part of the load at
  once, and counts only after two minutes. In a simulation the load became eight times as much within ten minutes. For most of
  them the number was more than a fifth too low, and at worst half of the load. Your HPA sees the whole of it. Without one, the
  autoscaler has too few pods for these minutes, unless the forecast has brought them.
- **Up to three in ten of the pods can be missing in the store.** Where the CPU is missing, the other pods stand for them. Where the
  readiness is missing, they do not count, and the number is too low by them. With three pods or fewer, one that is missing is already too
  many: then there is no answer, and the count is held.
- **A pod that works but has not been Ready for an hour does not count.** For an HPA it does.
- **A Job counts when it is called like a ReplicaSet of this Deployment,** such as `web-db5467`: behind `web-` six to ten characters,
  each of them one of `4` to `9`, `b`, `c`, `d` and `f`. So does a DaemonSet. Give it another name.
- **What the preview of a blue-green release uses counts in the forecast of the next day.** With `previewReplicaCount: 1` that is the
  CPU of one pod. After the promotion the version before counts there as well, for as long as `scaleDownDelaySeconds` keeps its pods. The
  decision goes by the active version, as your HPA does. (With [a query of your own](#when-the-query-needs-a-change) the preview counts in
  the decision, too.)
- **After such a promotion there can be too many pods for about twenty minutes.** For five minutes the autoscaler goes by the one of the
  two versions that used more, and it divides the CPU of both by what a new pod can take. So there are too many when you tested the
  preview with more than the real load right before, and when the new version needs and asks for less CPU.
- **A pod that has to end counts until it is gone,** with what it still uses. When it waits long for open connections, this can be some
  pods too many meanwhile. An HPA leaves such pods out.
- **Connections that stay open for many minutes make the number too high after a release.** With ten minutes for each it was up to 1.65
  times the demand, for five minutes. The old pods keep their requests, and the new ones have few.
- **After a restart of Prometheus, pods that ended meanwhile count for five more minutes.** VictoriaMetrics does not do that.

On the cluster with VictoriaMetrics we looked for a day whether the number follows the requests that arrive. It was a little high,
because that store has a sample only every 30 seconds and without its own time. It asked for 2 % more pod minutes than needed
where twelve pods ran all the time, and for 10 % more where three to ten pods came and went. In a simulation of
such a store the number was 12 % too high in the mean for one pod alone, and 20 % with a Prometheus that does not keep the kubelets'
times (`honorTimestamps: false`).

## When the query needs a change

Is one of these your case? Then let the autoscaler write its query first, and change it with the command of your row:

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o jsonpath='{.status.metricSource.query}' | sed '<of the table>'
```

| Your case | `sed` | The capacity |
|---|---|---|
| Your HPA goes by one container (`type: ContainerResource`), here `web` | `s/container!=""/container="web"/g` | the request of this container times the target |
| Your HPA has an `averageValue` as its target | none, the query stays | this value |
| Your store holds several clusters, and pods of the same name and namespace in the others would count, too. Yours has the label `cluster="one"` | `s/{namespace=/{cluster="one",namespace=/g` | the request of a pod times the target |

Put it into the autoscaler in place of `cpu: {targetPercent: 70}`, with the capacity beside it, 250m x 70 % here:

```yaml
metrics:
  requests:
    capacityPerReplica: "175m"
    source:
      preset: prometheus
      query: >-
        <the changed query>
```

**When you change the request or the target later, change this capacity, too.** It does not follow by itself: after twice the request, our
HPA ran four pods where two were enough, because the autoscaler still counted with the old number.

## The CPU limit decides whether you need the forecast

A pod cannot use more CPU than its limit, so nobody sees more demand than that, neither your HPA nor the autoscaler. When the pods
are as busy as your HPA wants them, this is how far the load can jump before they are full:

```
CPU limit / (CPU request x target)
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

In our test 20 requests per second became 110 within a minute and stayed there for eleven more, at the same time as on the days
before. A new pod used 20 seconds of CPU time before it was Ready. That took 40 seconds with a limit of 500m, and 80 with 250m. This
is what happened to the 76,600 requests of the twelve minutes, in two runs of each. In the second one the HPA with the forecast was
that of KEDA, and other work ran on the same computer:

| CPU request and limit | HPA alone | HPA with the forecast |
|---|---|---|
| 250m and 500m | none and 77 failed; 2,699 and 4,084 took more than half a second | none failed, none took more than half a second |
| 250m and 250m | 20,167 and 24,170 failed; 5,471 and 5,980 took more than half a second | none failed; 127 and 15 took more than half a second |

With the forecast the pods came in steps, and all were Ready three to four minutes before the rise. In the fifty minutes around the
first of these rises all pods together ran for 247 minutes, and for 184 with the HPA alone.

- **After the first start of the Deployment there is no number for two to three minutes, and no forecast for about five.**
  `TelemetryAvailable=False` says so. A release leaves no such gap, unless it ends all pods before it starts new ones
  (`strategy: Recreate`).
- **The autoscaler can ask for more pods than your HPA would:** by up to a tenth, rounded up to whole pods, because an HPA ignores
  differences of up to 10 %. It can be more when your pods use CPU without a request.
- **A release that makes a request cost more or less CPU makes the forecast wrong for a day,** by that factor, because it takes
  yesterday's CPU for today's. What the pods use now counts all the same, so there are never fewer pods than without the forecast.
- **A container that starts again in its pod counts with the CPU of its start,** as it does for an HPA. In our two tests, with one of three
  pods, both asked for one or two more: the HPA for six to seven minutes, and an autoscaler alone for more than a quarter of an hour.
- **After the load the pods go later:** in our tests the last extra one went after 11 to 17 minutes, and after 6 with the HPA alone. The
  query holds the highest value of five minutes, the forecast goes on for as long as yesterday's did, and then your HPA waits for five
  minutes.

## Without an HPA

In mode `Active` the same autoscaler needs no HPA, and it had the pods before the daily rise, too. With what nobody expected, an HPA is
quicker. It looks every 15 seconds, and the autoscaler once a minute. And a new pod takes its part of the load at once, but the
autoscaler counts it only after two minutes, so for this time the number is a little too low. This is what a sudden step to four times
the load did in our test, from two pods to six, in two runs of each:

| CPU request and limit | HPA alone | This autoscaler alone |
|---|---|---|
| 250m and 500m | asked for all six after 32 and 45 seconds; no request failed | after 4.5 and 1.5 minutes; no request failed |
| 250m and 250m | after 3 and 8 minutes; 6,646 and 16,288 of 87,492 requests failed | after 7.5 and 9.5 minutes; 18,932 and 18,048 failed |

In the second row the pods had so much to do that they did not even answer their readiness probes in time.

**So give the application's container a CPU limit of at least twice what the autoscaler counts with,** or none. That is the target times
what the whole pod asks for, with the proxy of a service mesh.
When all pods are at their limit, nobody sees how much work is left. Then the pods come in steps: each waits until the pods of the
one before are Ready, and two minutes more. [The check](user-guide.md#ask-before-the-switch-the-check) says `LOOK` when the limit
is lower. It takes the container that asks for the most for the only one that works: when two of them share the work, add up their limits
yourself. If you cannot raise it, keep the HPA.

After the load it keeps the pods longer than an HPA. In our test the last extra one went after 26 minutes, and after 6 with the HPA
alone. A smaller [`behavior.scaleDown.demandMemorySeconds`](configuration.md) makes that shorter.
