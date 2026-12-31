# The request rate from a gateway

An ingress controller, a gateway or a mesh in front of your Deployment counts its requests. You can use that counter when
your application has none. This page has the query for four of them. How to write one for a counter of your application:
[the query](predictive-scaling.md#the-query).

In the examples the namespace is `shop`, the Deployment is `web`, and its Service is `web-svc`.

Each query was tried on a test cluster (kind, Kubernetes 1.35) with kube-prometheus-stack 96.13.1 and its default settings:
ingress-nginx 1.15.1, Traefik 3.8.3, Envoy Gateway 1.10.1 and Linkerd edge-26.12.5, with 20 requests per second. The
autoscaler read 19.8 to 20.1. All requests were short ones over HTTP/1.1. Not tried: gRPC, WebSocket and other long
connections, and other metrics stores.

## Three things first

They are the same for every gateway.

1. **Prometheus has to read the gateway.** Each section says what to switch on. kube-prometheus-stack reads only objects
   with the label `release: <name of its Helm release>`; `helm list -A` shows this name. In the examples it is `kps`.
2. **Look at the counter in Prometheus before you write the query.** Type its name alone, for example
   `nginx_ingress_controller_requests`. The labels `namespace` and `service` there are those of the gateway's pods, not yours.
   When the gateway writes labels with these names itself, Prometheus calls them `exported_namespace` and `exported_service`.
   The queries on this page have the names that Prometheus shows with the settings on this page. If your store shows others,
   use those. Linkerd is different: it counts in your own pods, and `namespace` is yours.
3. **The two times depend on how often Prometheus reads the counter.** Every 30 seconds: `[2m]` and `[1m]`. Every 15
   seconds: `[2m]` and `[30s]`. Every 10 seconds: `[2m]` and `[20s]`. The examples have the right ones for what they switch on.

## ingress-nginx

[This project ended in March 2026](https://kubernetes.io/blog/2025/11/11/ingress-nginx-retirement/). The query is for those
who still have it.

**Switch on**, in the values of the chart `ingress-nginx`:

```yaml
controller:
  metrics:
    enabled: true
    serviceMonitor:
      enabled: true
      additionalLabels: {release: kps}
  extraArgs: {metrics-per-host: "false"}   # only for an Ingress without a host, or with one like *.example.com
```

Without the last line nginx does not count the requests of an Ingress that has no host or a wildcard host. With it the
label `host` is gone, in your dashboards too.

**The query:**

```yaml
source:
  preset: prometheus
  query: >-
    sum(rate(nginx_ingress_controller_requests{exported_namespace="{{ .Namespace }}",exported_service="web-svc",status!="308"}[2m]))
    and count(last_over_time(nginx_ingress_controller_requests{exported_namespace="{{ .Namespace }}",exported_service="web-svc",status!="308"}[1m]))
```

**Change** `web-svc`, in both lines: the name of the Service in your Ingress. It is not the name of the Deployment.

**It counts** each request for this Service once, over all its Ingresses, also when no pod can answer (502, 503) and when the
client gives up (499). `status!="308"` leaves out the redirects from http to https, which nginx sends itself. Does your application
answer with 308, too? Then take this part out of both lines. The redirects of nginx count then.

**It also counts** what nginx refuses itself, such as an address that is not allowed (403) or too many requests (503), and
the part of a canary. `,canary=~""` behind `"web-svc"`, in both lines, leaves the canary out. (The operator refuses `canary=""`.)

## Traefik

**Switch on**, in the values of the chart `traefik`:

```yaml
metrics:
  prometheus:
    addRoutersLabels: true
    service: {enabled: true}
    serviceMonitor:
      enabled: true
      additionalLabels: {release: kps}
```

**The query:**

```yaml
source:
  preset: prometheus
  query: >-
    sum(rate(traefik_router_requests_total{exported_service="{{ .Namespace }}-web-svc-8000@kubernetes"}[2m]))
    and count(last_over_time(traefik_router_requests_total{exported_service="{{ .Namespace }}-web-svc-8000@kubernetes"}[1m]))
```

**Change** `web-svc` and `8000`, in both lines: the name of the Service and its port, as your Ingress has them. If the Ingress
has the port by name, write the name: `-web-svc-http@kubernetes`.

**Is it an IngressRoute, not an Ingress?** Then the label has the name of the IngressRoute, not of the Service, and some digits
that change with every change of the rule. For an IngressRoute called `web` write, in both lines,
`exported_service=~"{{ .Namespace }}-web-[0-9a-f]+@kubernetescrd"`. With both, or with several, write them all with a `|`
between them: `exported_service=~"{{ .Namespace }}-web-svc-8000@kubernetes|{{ .Namespace }}-web-[0-9a-f]+@kubernetescrd"`.

**It counts** each request once, also when no pod can answer (502, 503), when Traefik tries again, and when the client gives
up (499).

**It also counts** what a middleware of this route answers itself: a redirect, a refusal, a rate limit. A redirect to https
that is set at the entrypoint does not count.

**Do not take `traefik_service_requests_total`**, although it needs no `addRoutersLabels`. It says 0 while no pod is ready,
and it counts a request again each time Traefik tries again.

## Envoy Gateway

**Switch on:** the counters are on by default. Prometheus needs this object, which is the one of Envoy Gateway's
documentation with the line `labels`:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: envoy-gateway-proxy-monitoring
  namespace: envoy-gateway-system
  labels: {release: kps}
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: envoy
      app.kubernetes.io/component: proxy
  namespaceSelector: {any: true}
  jobLabel: proxy-stats
  podMetricsEndpoints:
    - {port: metrics, path: /stats/prometheus, interval: 15s}
```

**The query**, for an HTTPRoute named `web-route` in the namespace `shop`:

```yaml
source:
  preset: prometheus
  query: >-
    sum(rate(envoy_cluster_upstream_rq_total{envoy_cluster_name=~"httproute/shop/web-route/rule/.*"}[2m]))
    - sum(rate(envoy_cluster_upstream_rq_retry{envoy_cluster_name=~"httproute/shop/web-route/rule/.*"}[2m]))
    + sum(rate(envoy_cluster_upstream_rq_pending_failure_eject{envoy_cluster_name=~"httproute/shop/web-route/rule/.*"}[2m]))
    + sum(rate(envoy_cluster_upstream_rq_pending_overflow{envoy_cluster_name=~"httproute/shop/web-route/rule/.*"}[2m]))
    + sum(rate(envoy_cluster_upstream_rq_active_overflow{envoy_cluster_name=~"httproute/shop/web-route/rule/.*"}[2m]))
    and count(last_over_time(envoy_cluster_upstream_rq_total{envoy_cluster_name=~"httproute/shop/web-route/rule/.*"}[30s]))
```

**Change** `shop/web-route`, in all six lines: the namespace and the name of your **HTTPRoute**. The Service and the Deployment
are not in this counter. If several routes lead to the Deployment, name them all:
`httproute/shop/(web-route|web-api)/rule/.*`.

**Every rule of the route has to lead to this Deployment,** for the query adds them all up. Does one rule send `/api` to another
Deployment? Then give each of the two an HTTPRoute of its own.

**Why five counters?** Envoy has none that counts each request once. The first counts the requests that got a connection to a
pod, and each new try. The others correct that: less the new tries, plus the requests that got no connection, and those that
were too many at a time.

**It counts** each request once, also when a pod cannot be reached (503), when Envoy tries again, when too many requests come at
a time, and when the client gives up. It does not count what the gateway answers itself: a redirect, a refusal, a rate limit.
When there is no pod at all it answers nothing, and the count is held.

**It cannot tell two Deployments apart** when one rule of the route sends requests to both, for example to a canary.

**Do not take `envoy_cluster_upstream_rq_completed` alone.** It is right until your pods are too slow: a request that the
client gave up is not in it.

## Linkerd

Linkerd counts in the pods of your application, not in a gateway.

**Switch on**, in the values of the chart `linkerd-control-plane`:

```yaml
podMonitor:
  enabled: true
  labels: {release: kps}
```

**The query:**

```yaml
source:
  preset: prometheus
  query: >-
    sum(rate(request_total{direction="inbound",namespace="{{ .Namespace }}",deployment="{{ .Name }}",target_port="8000",route_name!="probe"}[2m]))
    and count(last_over_time(request_total{direction="inbound",namespace="{{ .Namespace }}",deployment="{{ .Name }}",target_port="8000",route_name!="probe"}[20s]))
```

**Change** `8000`, in both lines: the port on which your container answers requests.

**It counts** every request that reaches a pod on this port, a scrape of `/metrics` on it too. `route_name!="probe"` leaves out
the probes of Kubernetes. When no pod is ready, no request reaches one: the query answers nothing, and the count is held.

**After ten minutes without a request it answers nothing**, not 0: Linkerd forgets the counter.

## What to expect from every gateway

- **Before the first request the query answers nothing**, not 0. The autoscaler says `TelemetryAvailable=False` and keeps the
  pods. After the first request it takes two minutes until the rate is right; after one minute it shows about half. It is the
  same when the gateway restarts while nobody calls.
- **Later, when nobody calls, the query answers 0.** Only Linkerd's stops to answer, after ten minutes.
- **When the gateway restarts, the rate is too low for about two minutes**, in the worst case by more than half. No pod is removed
  for that: a scale-down needs a longer time, and the pods for the highest rate of the last ten minutes stay. Both hold with the
  defaults of [`behavior.scaleDown`](configuration.md#decision-rule).
- **When your application is rolled out, the rate does not change.** That is an advantage over a counter in the pods.
- **With VictoriaMetrics** a restart of the gateway reads as up to twice the traffic for two minutes, because its `rate` counts the
  old and the new pod in full. [The other first line](predictive-scaling.md#the-query) avoids that.
- **Check it once.** Send a known number of requests per second for five minutes, and compare.

## A gateway with several pods

When Prometheus cannot reach one of two pods of the gateway, the rate is half of the real one, and the second line of the query
does not notice. Add a third line. It compares the pods that were scraped with those that are ready, and the query then answers
nothing until the pod can be scraped again. For Traefik:

```promql
  and sum(max by (pod) (last_over_time(up{namespace="traefik",job="traefik-metrics"}[1m])))
      >= 0.7 * max(min_over_time(kube_deployment_status_replicas_ready{namespace="traefik",deployment="traefik"}[2m]))
```

| Gateway | in `up` | in `kube_deployment_status_replicas_ready` |
|---|---|---|
| ingress-nginx | `{namespace="ingress-nginx",job="ingress-nginx-controller-metrics"}[1m]` | `{namespace="ingress-nginx",deployment="ingress-nginx-controller"}[2m]` |
| Traefik | `{namespace="traefik",job="traefik-metrics"}[1m]` | `{namespace="traefik",deployment="traefik"}[2m]` |
| Envoy Gateway | `{namespace="envoy-gateway-system",job="envoy-gateway-system/envoy-gateway-proxy-monitoring"}[30s]` | `{namespace="envoy-gateway-system",deployment="envoy-<namespace of the Gateway>-<its name>-<digits>"}[2m]` |

These names come from the settings on this page. Look at `up` in your Prometheus to be sure: with a wrong name this line answers
nothing, and the count is held for good. `kubectl --kubeconfig <file> --context <context> -n envoy-gateway-system get deployments`
shows the last name. The time after `up` is that of the query's second line.
[What this line can do, and what not](configuration.md#a-guard-that-counts-the-pods).
