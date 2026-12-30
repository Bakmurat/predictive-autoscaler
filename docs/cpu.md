# An application without a request counter: the CPU that it uses

Many applications have no counter of their requests, and an HPA scales them by their CPU. For these, the CPU that all pods use
together can be the demand. The autoscaler learns its daily pattern, and your HPA has the pods before the daily rise.

In the examples the namespace is `shop`, and the Deployment and its HPA are both called `web`.

All of it was tried on a test cluster (kind, Kubernetes 1.35, one node) with kube-prometheus-stack 96.13.1 and its default
settings. The application was a small web server that needs 11 ms of CPU for each request. The load came from a generator, and the
days before were copies of one recorded rise. The query alone was also tried for a day on a cluster of eight nodes with
VictoriaMetrics and its chart. Not tried: a real application, and KEDA.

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
  `capacityPerReplica` below, the number asks for one more pod again and again, up to `maxReplicas`. (An HPA stands still then,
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
  minReplicas: 2                                         # these two are the numbers of your HPA
  maxReplicas: 12
  metrics:
    requests:
      capacityPerReplica: "175m"                         # CPU request x target of the HPA: 250m x 70 %
      source:
        preset: prometheus
        query: >-
          max_over_time((avg(sum by (pod) (avg by (pod, container) (
          rate(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[1m])
          and count_over_time(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[1m]) > 2
          or rate(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[90s])
          )) and on (pod) (max by (pod) (max_over_time(kube_pod_status_ready{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",condition="true"}[10m] offset 2m)) == 1
          and on (pod) (kube_pod_status_ready{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",condition="true"} == 1
          or kube_pod_status_ready{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",condition="true"}
          and on (pod) last_over_time(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[45s]))))
          * count((max by (pod) (max_over_time(kube_pod_status_ready{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",condition="true"}[10m] offset 2m)) == 1
          and on (pod) (kube_pod_status_ready{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",condition="true"} == 1
          or kube_pod_status_ready{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",condition="true"}
          and on (pod) last_over_time(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[45s])))))[5m:30s])
          and count(last_over_time(container_cpu_usage_seconds_total{namespace="{{ .Namespace }}",pod=~"{{ .Name }}-[4-9b-df]{6,10}-.{5}",container!=""}[2m]))
  prediction:
    predictiveExtra: {maxReplicas: 5, maxPercent: 250}   # the pods that your steepest rise adds: here from 2 to 7
  behavior:
    startup: {fallbackDelaySeconds: 50}                  # how long a new pod takes until it is Ready
    centralForecast: {shortageCost: 120}                 # lets the forecast add pods
```

**Copy the query as it is.** It fits a store that reads the CPU every 10 seconds, as with kube-prometheus-stack, and one that does so
every 30, as with the chart of VictoriaMetrics. [Here](#what-the-query-does) is what it does, and
[here](#when-the-query-needs-a-change) are the few cases in which it needs a change.

**`capacityPerReplica`** is for an HPA with `type: Resource` and `averageUtilization`: the CPU request of one pod, all its containers
together, times that target. You need no load test. This shows the requests of the pods that run, also of containers that are put into
them when they are created, such as the proxy of a service mesh:

```sh
kubectl --kubeconfig <file> --context <context> -n shop get pods -l app=web -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.containers[*].resources.requests.cpu}{"\n"}{end}'
```

**When you change the request or the target, change this number, too.** Your HPA follows a new request by itself. This number does not:
with twice the request, the autoscaler would ask for twice the pods that you need, and your HPA would start them.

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

**Does it answer nothing?** Then ask for `container_cpu_usage_seconds_total{namespace="shop"}` and for
`kube_pod_status_ready{namespace="shop"}` alone. Both need the name of the application's pod in the label `pod`. When the second one
has it in `exported_pod`, your store reads kube-state-metrics without `honorLabels: true`.

When the store has four days of history, `PredictionReady=True` says after some minutes that the forecast may add pods
([what each answer means](predictive-scaling.md#5-read-the-status)).

## What the query does

It takes the pods that became Ready two minutes ago or earlier: what they used in the last minute, in the mean, times their number.
Of the last five minutes it takes the highest value. Each part is there because the number was wrong without it:

| Part | What was wrong without it |
|---|---|
| `[10m] offset 2m`: only pods that were Ready at some time, two minutes ago or earlier | Many applications need much CPU before they are Ready, and that is no demand. It asked for more pods, these needed CPU for their start, and so on: one pod was enough, and four minutes later eight ran, the maximum. |
| `== 1 or`: only pods that are Ready now, or that are there and whose CPU was read in the last 45 seconds | Pods that had ended, and those of a lost node, still counted. |
| ... and not only those that are Ready now | Nobody saw a great overload. A pod with too much to do does not answer its readiness probe in time, and is Ready again some seconds later. An HPA counts such pods, too. |
| the mean (`avg`) times the number (`count`), and not the sum | While the kubelet of one node could not be read, its pods were missing. |
| `avg by (pod, container)` | The chart of VictoriaMetrics reads the counter from two addresses of each kubelet. The number was twice as high. |
| `[1m]`, or `[90s]` when the last minute has fewer than three samples | The answer to a sudden load came a minute later. |
| the highest value of five minutes, `[5m:30s]` | New pods take load from the others before they count themselves. For these minutes, and in every rollout, the number was too low. |
| the last line | It is [the guard](predictive-scaling.md#the-query): without a fresh sample there is no answer, and the count is held. |

`container!=""` leaves out the series of the whole pod. The pattern behind `pod=~` is the way in which Kubernetes names the pods of a
Deployment. It leaves out those of a Deployment `web-api`, a DaemonSet `web-agent` or a Job `web-migrate`.

On the cluster with VictoriaMetrics we looked for a day whether the number follows the requests that arrive. It was a little high,
because that store has a sample only every 30 seconds and without its own time: 3 % more pods in the day than needed.

## When the query needs a change

| Your case | What to change |
|---|---|
| Your HPA goes by one container (`type: ContainerResource`) | Write `container="web"`, with its name, in place of `container!=""`, six times. `capacityPerReplica` is the request of this container times the target. |
| Your HPA has an `averageValue` as its target | The query stays. `capacityPerReplica` is this value. |
| Your store holds several clusters | Pods of the same name and namespace in the others would count, too. Put the label of your cluster, such as `cluster="one"`, into each pair of braces behind a metric's name, twelve times. |
| The name of the Deployment has a point | It stands in a regular expression, where a point is any character. For `web.v2` write `web[.]v2` in place of `{{ .Name }}`, twelve times. |
| The name of the Deployment has more than 46 characters | Kubernetes cuts the names of its pods, and the query answers nothing. Write `-?.{5}` in place of `-.{5}`, twelve times. This is good up to 51 characters. |
| The names of the namespace and the Deployment have more than 51 characters together | The query gets longer than the 2,048 characters that it may have. Take `namespace="{{ .Namespace }}",` out of every line but the three with `[10m]` and `[2m]`. It finds the same pods, by their names. |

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

In our test 20 requests per second became 110 within a minute and stayed there for eleven more, at the same time as on the days
before. A new pod used 20 seconds of CPU time before it was Ready. That took 40 seconds with a limit of 500m, and 80 with 250m. This
is what happened to the 76,600 requests of the twelve minutes:

| CPU request and limit | HPA alone | HPA with the forecast |
|---|---|---|
| 250m and 500m | 1 failed, 4,594 took more than half a second | none failed, none took more than half a second |
| 250m and 250m | 18,584 failed, 5,902 took more than half a second | none failed, 23 took more than half a second |

With the forecast the pods came in steps, and all were Ready three to four minutes before the rise. For the whole rise that was 233
minutes of one pod, and 155 with the HPA alone.

- **After the first start of the Deployment there is no number for two to three minutes, and no forecast for about five.**
  `TelemetryAvailable=False` says so. A release leaves no such gap, unless it ends all pods before it starts new ones
  (`strategy: Recreate`).
- **The autoscaler can ask for more pods than your HPA would:** up to 10 %, because an HPA ignores differences of that size, and more
  when your pods use CPU without a request.
- **A release that makes a request cost more or less CPU makes the forecast wrong for a day,** by that factor, because it takes
  yesterday's CPU for today's. What the pods use now counts all the same, so there are never fewer pods than without the forecast.
- **A container that starts again in its pod counts with the CPU of its start,** as it does for an HPA. In our test, with one of three
  pods, the autoscaler asked for one pod more for five minutes, and an HPA for two more.
- **After the load the pods go later:** in our test the last extra one went after 17 minutes, and after 6 with the HPA alone. The query
  holds the highest value of five minutes, the forecast goes on for as long as yesterday's did, and then your HPA waits for five minutes.

## Without an HPA

In mode `Active` the same autoscaler needs no HPA, and it had the pods before the daily rise, too. With what nobody expected, an HPA is
quicker: it looks every 15 seconds, and the autoscaler once a minute. This is what a sudden step to four times the load did in our
test, from two pods to six:

| CPU request and limit | HPA alone | This autoscaler alone |
|---|---|---|
| 250m and 500m | asked for enough pods after 33 seconds, no request failed | after 62 seconds, no request failed |
| 250m and 250m | after 5 minutes, 14,733 of 85,284 requests failed | after 7.5 minutes, 17,940 failed |

In the second row the pods had so much to do that they did not even answer their readiness probes in time.

**So give the pods a CPU limit of at least twice `capacityPerReplica`**, or none. When all pods are at their limit, nobody sees how
much work is left. Then the pods come in steps: each waits until the pods of the one before are Ready, and two minutes more. If you
cannot raise the limit, keep the HPA.
