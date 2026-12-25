# Getting started

For a disposable local installation, start with the [kind quickstart](../quickstart/README.md). It builds images,
installs the Helm chart with TLS and authentication, and verifies recommendations against real demo requests.
An optional synthetic history demonstrates training and forecasts without waiting for real history.

For your own workload, use the source Helm chart below. Release images and a published chart are not available yet.
Use an explicit kubeconfig and context for every command, and start on a test cluster.

There are two forecasting engines. This page installs the default one, `legacyLstm`, which needs a training for every
autoscaler. The `statistical` engine needs no training: [predictive scaling, step by step](predictive-scaling.md) installs
it, with its own values file and autoscaler.

## 1. Prepare metrics and images

You need Kubernetes 1.33–1.35 (tested; the chart admits any version from 1.33, later ones untested), Helm, a Deployment, a default storage class supporting ReadWriteOnce and filesystem
`flock`, and a Prometheus-compatible endpoint holding the workload's request counter. A store that needs
credentials, a tenant header or a private CA has its own values
([helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca)). Istio is needed only for the `istio` source preset; a custom
`prometheus` query works without a service mesh. KEDA is optional.

```sh
TAG=$(git rev-parse --short=12 HEAD)
docker build -t <registry>/predictive-autoscaler-operator:$TAG k8s-operator
docker build -t <registry>/predictive-autoscaler-ml-api:$TAG ml-engine
docker push <registry>/predictive-autoscaler-operator:$TAG
docker push <registry>/predictive-autoscaler-ml-api:$TAG
echo $TAG
```

The `statistical` engine runs its own image, without TensorFlow, instead of `ml-api`:

```sh
docker build -f ml-engine/Dockerfile.statistical --build-arg SOURCE_TREE=$(git rev-parse HEAD) \
  -t <registry>/predictive-autoscaler-forecaster-statistical:$TAG ml-engine
docker push <registry>/predictive-autoscaler-forecaster-statistical:$TAG
```

The tag is the commit, so every version has its own: an upgrade under the same tag would replace no pod. Build for your
nodes' architecture (`--platform linux/amd64`, for example). For a private registry, set `images.pullSecrets`. The
trainer and the forecasting service of the default engine use the same image. The quickstart loads local images into
kind and requires no registry.

## 2. Install the chart

Create `my-values.yaml`, replacing the registry, the tag (what `echo` printed), the metrics address and the network
selectors with your own:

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
training:
  targets:
    - {namespace: shop, name: web-pa, schedule: "0 */6 * * *"}
```

If your metrics store needs a token, a password, a tenant header or a private CA, never put them in the URL: see
[helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca).

The chart separates service accounts and permissions, uses non-root containers and NetworkPolicies, and protects the
forecasting API with TokenReview over TLS. The default self-signed certificate is for plain Helm; Argo CD needs
cert-manager or an existing TLS Secret. Tighten the Kubernetes API egress addresses for your cluster. See
[Helm configuration](helm.md), including storage and CRD upgrade requirements.

```sh
helm --kubeconfig <file> --kube-context <context> install pa charts/predictive-autoscaler \
  -n predictive-autoscaler --create-namespace -f my-values.yaml --wait --timeout 6m
```

## 3. Create an autoscaler in Recommend mode

For an application exporting `http_requests_total` with `namespace` and `service` labels:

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
      enabled: true
      capacityPerReplica: "40"
      source:
        preset: prometheus
        query: >-
          sum(rate(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[2m]))
          and count(last_over_time(http_requests_total{namespace="{{ .Namespace }}",service="{{ .Name }}"}[30s]))
  prediction: {enabled: true, leadTimeMinutes: 15, horizonMinutes: 60, updateIntervalSeconds: 60}
```

Adapt the metric and labels to your scrape. The query must return exactly one finite, non-negative series, in
**requests per second for this Deployment**. Its two times are for a scrape every 15 seconds, and VictoriaMetrics needs
another first line: [the query, step by step](predictive-scaling.md#the-query).
`{{ .Name }}` is the Deployment name: use the actual Service label if it
differs. Set `capacityPerReplica` (requests per second, decimals allowed) from a load test of one replica within its
SLO ([how](configuration.md#measuring-capacityperreplica)); 40 above is an example, not measured capacity. There is no
default: without it the autoscaler calculates nothing and holds the count (`CapacityConfigured=False`).
[Configuration](configuration.md) explains templates, units and nested defaults.

```sh
kubectl --kubeconfig <file> --context <context> apply -f my-autoscaler.yaml
kubectl --kubeconfig <file> --context <context> -n shop get pa web-pa -o yaml
```

Wait for current-generation `Ready=True`, `CapacityConfigured=True` and `TelemetryAvailable=True`, and `status.metricSource` with
`observedGeneration` matching `metadata.generation`. Recommend publishes `calculatedReplicas` without changing the
Deployment. Before training, `ForecastAvailable=False` / model unavailable is expected: recommendations are reactive.
Missing telemetry holds the replica count; it is not interpreted as zero traffic.

## 4. Train and verify a forecast

This section is for the default engine. The `statistical` engine has nothing to train, and the chart refuses
`training.targets` with it.

Training looks back seven days by default and needs at least 235 usable 10-minute points (about 39 hours) with the
default model, subject to the trainer's sequence and gap checks, plus a complete recent inference window. Merely waiting for the
first CronJob does not create that history. With insufficient history training publishes nothing and reactive
recommendations continue. The chart schedules one CronJob per `training.targets` entry; its annotation
`autoscaling.devkuban.com/training-target` identifies the target.

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get cronjobs \
  -o custom-columns='NAME:.metadata.name,TARGET:.metadata.annotations.autoscaling\.devkuban\.com/training-target'
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler create job first-training \
  --from=cronjob/<matching-cronjob>
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler wait \
  --for=condition=complete job/first-training --timeout=30m
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler logs job/first-training
```

A successful training log ends with `"status": "success"` and an `artifact_sha256`. Verify current-generation
`ForecastAvailable=True`, a recent `status.lastPrediction`, and `status.forecastReplicas`. A changed query, autoscaler
UID or target UID requires retraining; incompatible models are refused. See [upgrading](upgrading.md) for compatibility
and rollback boundaries. The [limitations](limitations.md) describe the experimental neural model and storage limits.

## 5. Enable scaling, then stop

Review recommendations and [coexistence](coexistence.md) first. Remove or correctly pause other replica writers,
including GitOps applying a fixed replica count. Active mode refuses a detected conflicting scaler.

```sh
kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa \
  --type merge -p '{"spec":{"mode":"Active"}}'
# Check ScalingActive, current/stabilized/applied replicas and the Deployment's ready replicas.
kubectl --kubeconfig <file> --context <context> -n shop get pa/web-pa deploy/web
# Stop writes and retain the current replica count:
kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa \
  --type merge -p '{"spec":{"mode":"Recommend"}}'
```

To remove the installation, stop scaling first, then `helm uninstall pa` with the same explicit kubeconfig, context
and namespace. Helm retains the CRD, PredictiveAutoscalers and model PVC by default. Delete your own autoscaler objects
separately when no longer needed. Delete retained model data only intentionally; never delete the CRD as routine
uninstall, because doing so deletes every PredictiveAutoscaler in the cluster.
