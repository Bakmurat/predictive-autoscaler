# Installing with Helm

The chart `charts/predictive-autoscaler` installs the operator and the forecasting service, each with its own service
account and the least privilege it needs. It installs no PredictiveAutoscaler: those belong with the workloads they
scale. This page is the reference. The shortest way to a first installation is [getting started](getting-started.md).

```
helm upgrade --install pa charts/predictive-autoscaler -n predictive-autoscaler --create-namespace -f my-values.yaml
# from a release (docs/releasing.md):
# helm upgrade --install pa oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version X.Y.Z -n predictive-autoscaler --create-namespace -f my-values.yaml
```

The same command applies a change of `my-values.yaml`, and can be repeated after a failure. Before a new version, read
[upgrading.md](upgrading.md#every-upgrade).

Requirements: Kubernetes 1.33–1.35 (the versions the chart is tested against: rendered and schema-checked on 1.33, 1.34
and 1.35, the operator's envtest on 1.35; the chart's `kubeVersion` admits any version from 1.33, but later ones are
untested), with IPv4 addresses, IPv6 addresses or both, and a Prometheus-compatible query API with the request metrics of
your workloads. Install **one release per cluster**, or give several releases disjoint `operator.watchNamespaces`: each
release elects its own leader in its own namespace, so two releases watching the same namespace would both scale its
autoscalers. Before Helm 3.18, `helm template` needs `--kube-version`, because its offline default is older than 1.33.
Argo CD passes the cluster's version itself.

## The values you must set

```yaml
prometheus:
  url: http://prometheus-server.monitoring.svc:80   # Prometheus, VictoriaMetrics vmselect, Thanos Query, ...: its Service
                                                     # and port (kube-prometheus-stack: ...-prometheus, port 9090)
                                                     # credentials, tenant header, private CA: see the next section
networkPolicy:
  prometheus:                                        # where Prometheus runs (or set networkPolicy.enabled: false)
    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
```

`values.yaml` documents every option, and `values.schema.json` rejects unknown keys and malformed values. Nothing has to
be trained. A forecast needs one day of requests in your metrics store, and about four days of them before it may act
([predictive scaling](predictive-scaling.md)). Until then each autoscaler runs on the reactive rule. New autoscalers run
in Recommend mode: they publish recommendations and change nothing until `spec.mode: Active`.

**The rest has a default. It does not fit every cluster:**

| Value | Default | Set it when |
|---|---|---|
| `images.operator`, `images.statisticalForecaster` | the released images | You build the images yourself. There is no release yet, so now that is always ([how](getting-started.md#2-build-the-images)). |
| `networkPolicy.prometheus.ports` | `[9090]` | The pods of your metrics store listen on another port. |
| `forecaster.statistical.persistence.storageClass` | the cluster's default class | There is none, or you want another one for the 2 GiB volume (ReadWriteOnce). |
| `networkPolicy.dns` | `kube-dns` in `kube-system` | Your cluster's DNS pods have another label or namespace. |
| `networkPolicy.kubeAPI` | any address, on ports 443 and 6443 | Your API server listens on another port, or you want to allow its addresses only ([network policies](#network-policies)). |
| `forecaster.tls.source` | `selfSigned` | You use Argo CD ([certificates](#authentication-between-the-operator-and-the-forecasting-service)). |
| `operator.useCentralForecast` | `true` | No forecast may act yet, whatever the autoscalers ask for: `false` collects the evidence only. |
| `forecaster.statistical.maxAutoscalers` | `8` | You have more autoscalers ([what to raise with it](#how-many-autoscalers)). |
| `operator.workers` | `8` | Your metrics store takes long to answer ([how many autoscalers](#how-many-autoscalers)). |

The older forecasting engine, which trains a neural network, needs other values: [legacy-engine.md](legacy-engine.md).

A key with nothing behind it (`source:`, or `null`) is not the default: Helm takes the key away. The chart refuses the upgrade
where that would do damage: without `forecaster.tls.source`, for example, it would delete the certificate that both pods mount.

## A metrics store that needs credentials, a tenant header or a private CA

The operator and the forecasting service both read your metrics store, and so does the older engine's trainer. These
values give all of them the same access:

| Value | What it is |
|---|---|
| `prometheus.auth.existingSecret` | A Secret **you** create in the release namespace, with the key `token` (sent as `Authorization: Bearer`) **or** the keys `username` and `password` (basic authentication), never both kinds. The chart does not create it and takes no credential as a value. |
| `prometheus.caSecret` | A Secret in the release namespace with the key `ca.crt`: the private CA of an `https` store. It is then the only CA trusted. Leave it empty for a publicly trusted certificate. Refused with an `http` URL. |
| `prometheus.headers` | A map of plain request headers, such as `X-Scope-OrgID` (Mimir, Cortex) or `THANOS-TENANT`. Anyone who may read the pods can read them, so put nothing secret here. `Authorization`, `Cookie`, `Host`, `Content-*` and the connection headers are refused. A VictoriaMetrics cluster needs no header: its tenant is part of the URL. |

A complete example: a store outside the cluster, with a token, a tenant and a private CA. First the Secrets. Files keep
the credential out of your shell history:

```sh
kubectl --kubeconfig <file> --context <context> create namespace predictive-autoscaler
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler create secret generic metrics-store \
  --from-file=token=./token
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler create secret generic metrics-store-ca \
  --from-file=ca.crt=./ca.crt
```

For a user name and a password, give `--from-file=username=./username --from-file=password=./password` in place of the
token. Then the values:

```yaml
prometheus:
  url: https://mimir.example.com/prometheus
  auth:
    existingSecret: metrics-store
  caSecret: metrics-store-ca
  headers:
    X-Scope-OrgID: team-a
networkPolicy:
  prometheus:
    ipBlocks: ["192.0.2.20/32"]          # the store's address
    ports: [443]                         # the port in the URL
```

- **Rotation needs no restart.** The components read the mounted files for every request. Change the Secret; the
  kubelet updates the files within a minute or two, and the next request uses them.
- **Never a request without credentials.** If the Secret, or the key it needs, is missing, empty, longer than 16 KiB or
  more than one line, nothing is sent. The same holds for a CA that is missing or not a certificate.
  `TelemetryAvailable` is then False, its message names the key, and the replica count is held. One final line end is
  ignored. A pod starts without the `auth` Secret and reports it; it does not start without the CA Secret.
- **A refusal names the setting.** When the store answers 401 or 403, `TelemetryAvailable` says "the metrics store
  refused access" and which values to check. The forecaster and the training log say the same.
- **Nothing leaks.** No token, password or header value is written to a log, a status, an event or the decision ledger, nor
  given in an answer of the forecasting service. The store, or a proxy in front of it, may repeat the request anywhere in
  its answer. So with credentials or headers set, an error quotes nothing that came back: it names the kind of problem and
  the HTTP status, and `TelemetryAvailable` mostly also what to check. To see the store's own words, run
  `status.metricSource.query` yourself.
- **Redirects are not followed** with credentials or headers set, because the headers would go to the new address too.
  Set `prometheus.url` to the address that answers (slashes at its end do not matter).
- **No credentials in the URL.** `https://user:password@host` is refused: it would stand in the pod spec in plain text.
- **Use `https`** for a store outside the cluster. With an `http` URL the credentials travel unencrypted; this is
  allowed for a store inside the cluster, and the install notes say so.

**Cloud-managed stores that sign requests** (Amazon Managed Service for Prometheus, Google Cloud Managed Service for
Prometheus, Azure Monitor) are not supported directly. Run a signing proxy that adds the cloud credentials, and point
`prometheus.url` at the proxy. Client certificates (mutual TLS) are not supported either.

## What it installs

| Component | Runs as | Can do | Writes to |
|---|---|---|---|
| operator (Deployment; leader election always on; one replica and Recreate when the ledger uses a claim) | uid 65532 | read autoscalers and Deployments ([and Argo Rollouts](#allowing-argo-rollouts), if you allow it); write replicas only through `deployments/scale` (none with `operator.rbac.scaleWrite: false`, a shadow Recommend-only install: the operator may then only get `deployments/scale`, and an Active autoscaler's write fails with Forbidden; with `operator.rbac.scaleTargets`, a list of Deployment names, `update` on `deployments/scale` carries `resourceNames` with exactly those names while `get` stays unrestricted, see below), its status and events, cluster-wide when every namespace is watched, otherwise only in `operator.watchNamespaces` (the reads stay cluster-wide; the release namespace gets only the Lease and its events). The watched namespaces must exist before install, and when you narrow or change them on an upgrade, check that the old write bindings are gone (with pruning off, Argo CD keeps them); read HPAs, KEDA ScaledObjects, VPAs and legacy-group autoscalers (coexistence); get/list the ReplicaSets and Pods of its targets (startup measurement, `ScaleOutBlocked`), bound like the writes; read its own CRD (revision gate); emit events; a Lease in the release namespace | nothing (or `/var/lib/predictive-autoscaler` with `operator.forecastLedger.enabled`) |
| forecasting service (Deployment, 1 replica) | uid 10001 | get autoscalers and Deployments (and Rollouts, if allowed); create TokenReviews when authentication is enabled | `/state` (its journal; with the older engine `/models`), `/tmp` (an emptyDir with a size limit) |
| trainer, only with `forecaster.engine: legacyLstm` (one CronJob per `training.targets` entry) | uid 10001 | get autoscalers and Deployments (and Rollouts, if allowed) | `/models`, `/tmp` |

Every container runs non-root with a read-only root filesystem, no privilege escalation, all capabilities dropped and
seccomp `RuntimeDefault`. HOME, TMPDIR, the XDG and Keras directories point into `/tmp`. No role can create Jobs or
Pods or read Secrets; Pods and ReplicaSets are only read (get/list), by the operator, where it scales.

### Allowing Argo Rollouts

`operator.rbac.argoRollouts: true` lets an autoscaler scale [an Argo Rollout](configuration.md#an-argo-rollout). It is
`false` by default, and then no role names `argoproj.io`. It adds these rules, and no list, watch or patch:

| Role | Rule | Where |
|---|---|---|
| `<release>-operator-targets` | `get` on `rollouts` | where the operator scales (`operator.watchNamespaces`, or the whole cluster) |
| `<release>-operator-scale` | `get` and `update` on `rollouts/scale`, for the names in `scaleTargets` if there are any | the same; only with `scaleWrite: true` |
| `<release>-forecaster`, and `<release>-trainer` with the older engine | `get` on `rollouts` | the whole cluster, as for Deployments |

With `scaleWrite: false` the operator can still decide for a Rollout, and publish the count
[for an HPA on it](predictive-scaling.md#8-when-you-have-an-hpa-or-keda).

### Limiting the replica write to named Deployments

`operator.rbac.scaleTargets` (a list of Deployment names, empty by default) narrows the one replica write the operator
has:

| `scaleWrite` | `scaleTargets` | Write role (`<release>-operator-write`) | Scale role (`<release>-operator-scale`) |
|---|---|---|---|
| `true` (default) | `[]` (default) | `get`, no names | `update`, no names: every Deployment where the role is bound |
| `true` | `[web, api]` | `get`, no names | `update` with `resourceNames: [web, api]` |
| `false` | `[]` | `get`, no names | not rendered, and neither is its binding (a shadow install) |
| `false` | not empty | refused at render time (the intent is ambiguous) | |

The replica write is a role and binding of its own, bound exactly where the write role is (cluster-wide, or once per
watched namespace). **To withdraw the chart's permission to scale**, delete the binding(s) named
`<release>-operator-scale` (`kubectl delete clusterrolebinding <release>-operator-scale`, or the RoleBinding of that
name in each watched namespace): status, events and the forecasts keep working and nothing else changes. This removes
the grant this chart made, and only that:

- a role binding made outside the chart that names the operator's ServiceAccount or one of its groups still applies.
  Ask about every Deployment the operator manages BY NAME, as the ServiceAccount with its groups:
  `kubectl auth can-i update deployments.apps/<deployment> --subresource=scale -n <namespace>
  --as=system:serviceaccount:<release namespace>:<release>-operator --as-group=system:serviceaccounts
  --as-group=system:serviceaccounts:<release namespace> --as-group=system:authenticated` must answer `no` for each.
  The same question without a name is not enough: a `no` there does not rule out a grant restricted to names. Then
  read every RoleBinding and ClusterRoleBinding whose subjects include that ServiceAccount or one of those three
  groups, and the rules of the role each one refers to: none may allow `update` or `patch` on `deployments/scale`. If the
  operator scales Rollouts, ask about each of them too (`rollouts.argoproj.io/<rollout>` in place of
  `deployments.apps/<deployment>`), and look for `rollouts/scale` in the rules;
- a write the API server admitted before the deletion can still be applied. Wait at least your API server's request
  timeout (kube-apiserver `--request-timeout`; check the value your cluster runs with), then watch the Deployments'
  replica counts over several decision intervals. That is an observation, not a guarantee that no write follows.

Then set `operator.rbac.scaleWrite: false` in your values: an upgrade that still has it `true` creates the binding
again.

**Upgrading from a chart that kept `update` in the write role.** The permissions are the same afterwards with unchanged
values, but the change is not atomic: Helm applies the objects one by one, roles before bindings, so the write role
loses `update` before the scale binding exists. A replica write in that moment fails with Forbidden and is decided again
15 seconds later. Upgrade with the autoscalers in `Recommend` if that matters to you, and afterwards ask the by-name
question above again: it must answer `yes` for exactly the Deployments you mean the operator to scale.

- With `argoRollouts: true` the names hold for Rollouts as well. A Deployment and a Rollout with a listed name can then both
  be written; `operator.writeAllowlist` (below) tells them apart by their UID.
- For a subresource, `resourceNames` holds the parent object's name, so the entries are the Deployments' names. Only
  the write verb the chart grants (`update`) carries them; no `patch` is granted. Names must be distinct DNS-1123
  subdomains (lower-case alphanumeric labels that may contain `-`, joined by single dots, at most 253 characters; so
  `web..api`, `web.-api` and `Web` are refused), at most 64 of them; the schema and the template both check.
- The names apply in every namespace the write role is bound in: each of `operator.watchNamespaces` (one RoleBinding
  per namespace), or the whole cluster when no namespace is watched. To allow `web` in `shop` only, set both
  `watchNamespaces: [shop]` and `scaleTargets: [web]`; with several watched namespaces a Deployment of that name is
  writable in each of them.
- RBAC binds the **name**, not the object. A Deployment deleted and recreated under an allowed name is still
  authorized by RBAC. The operator refuses a replaced target only within the reconcile that read the old object (its
  fresh Scale read and identity guard compare UIDs); on its next reconcile it reads the replacement, starts its state
  again for the new UID, and can then scale it reactively. `operator.writeAllowlist` (below) closes this.
- An autoscaler whose target is not listed keeps working in Recommend mode; in Active mode its write fails with
  Forbidden, as in a shadow install.
- After changing the list, check the effective permissions as the operator's ServiceAccount, for example
  `kubectl auth can-i update deployments/web --subresource=scale -n shop --as system:serviceaccount:<release namespace>:<operator ServiceAccount>`
  (expect `yes` for a listed name and `no` for any other name or namespace). With `argoRollouts: true`, ask the same for
  `rollouts.argoproj.io/web`. Bindings made outside the chart can grant more than the chart renders, so check the answer,
  not only the rendered role.

### Limiting the replica write to reviewed Deployments, by UID

`operator.writeAllowlist` (empty by default) lists the Deployments the operator may scale, each with the UID it had
when it was reviewed. A Rollout is listed in the same way: the UID says which object is meant, whatever its kind. Before
[a Rollout takes over](user-guide.md#a-deployment-that-becomes-a-rollout) from a Deployment of the same name, add an entry
with its UID.

```yaml
operator:
  watchNamespaces: [shop]
  rbac:
    scaleTargets: [web]
  writeAllowlist:
    - {namespace: shop, name: web, uid: 6f1d2c3a-8b7e-4f5a-9c0d-1e2f3a4b5c6d}   # kubectl -n shop get deployment web -o jsonpath='{.metadata.uid}'
```

- With entries, the operator checks every replica write, reactive ones included, before it is sent: the target must
  be listed and its UID must be the listed one. The check runs when the decision is made and again on the `/scale`
  object that carries the write, whose UID the API server enforces.
- A Deployment that is not listed, or that was deleted and created again under a listed name, is never written. Its
  autoscaler keeps computing and publishing decisions and reports `ScalingActive=False` with reason
  `TargetNotAllowed`; the decision record has `action: target_not_allowed`. Recommend mode is unchanged.
- After a replacement has been reviewed, set its new UID and upgrade the release. The operator reads the list only
  at start, so the change takes effect with the restart the upgrade causes.
- An empty list means no restriction by UID (unchanged for existing installs). The list is passed as
  `SCALE_WRITE_ALLOWLIST` (`namespace/name=uid`, comma-separated); an operator that cannot read it exactly does not
  start.
- Refused at render time: an entry outside `operator.watchNamespaces` or, when names are set, outside
  `operator.rbac.scaleTargets` (it could never be written); an entry that is there twice; more than 64 entries. With
  `scaleWrite: false` the list may be set and grants nothing: it stands ready for a permission given outside the chart.
- This is an operator-side check, not a permission. Keep `scaleTargets` and `watchNamespaces` as the RBAC bound: the
  allowlist narrows what the operator does within it.

### A permission that ends by itself

For a trial, such as one evening of scaling in a cluster that others use too, the chart can leave the permission out
(`operator.rbac.scaleWrite: false`), and you give it for a limited time. Nobody has to remember to take it away: a Job
without a pod owns it, and when the Job's deadline has passed, Kubernetes deletes the Job and what belongs to it. This
command prints the name of the operator's ServiceAccount:

```sh
kubectl --kubeconfig <file> --context <context> -n <release namespace> get deployment -l app.kubernetes.io/component=operator -o jsonpath='{.items[*].spec.template.spec.serviceAccountName}'
```

Save the following as `trial.sh`, fill in the lines at the top, and run `bash trial.sh`. It allows the operator to scale
the Deployment `web` in the namespace `shop` for two hours:

```sh
#!/usr/bin/env bash
set -euo pipefail
k() { kubectl --kubeconfig <file> --context <context> -n shop "$@"; }
deployment=web
seconds=7200
account=<ServiceAccount of the operator>
account_namespace=<release namespace>

made=$(k create -o jsonpath='{.metadata.name} {.metadata.uid}' -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata: {generateName: pa-trial-}
spec:
  parallelism: 0
  activeDeadlineSeconds: $seconds
  ttlSecondsAfterFinished: 0
  template:
    spec:
      restartPolicy: Never
      securityContext: {runAsNonRoot: true, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: never-started
          image: registry.k8s.io/pause:3.10
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
EOF
)
name=${made% *}
owner="[{apiVersion: batch/v1, kind: Job, name: $name, uid: ${made#* }}]"

started=
until [ -n "$started" ]; do sleep 1; started=$(k get job "$name" -o jsonpath='{.status.startTime}'); done
[ "$(k get job "$name" -o jsonpath='{.spec.activeDeadlineSeconds}')" = "$seconds" ]

k create -f - <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: $name, ownerReferences: $owner}
rules:
  - {apiGroups: [apps], resources: [deployments/scale], resourceNames: [$deployment], verbs: [update]}
EOF
k create -f - <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: $name, ownerReferences: $owner}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: $name}
subjects:
  - {kind: ServiceAccount, name: $account, namespace: $account_namespace}
EOF
echo "$name: the operator may scale $deployment for $seconds seconds, from $started on"
```

With `parallelism: 0` no pod is started; the API wants a template all the same. `ttlSecondsAfterFinished: 0` deletes the
Job right after its deadline. The permission is made only when the clock of this very Job runs, and the script stops at the
first command that fails. What it has made until then permits nothing, and the Job ends by itself. The name is a new one
every time, so no older binding can refer to the Role. For a Rollout the rule has `apiGroups: [argoproj.io]` and
`resources: [rollouts/scale]`. Then write `mode: Active` into the autoscaler.

- **To end it earlier,** with the name that the script has printed:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n shop delete rolebinding,job <name>
  ```

  The RoleBinding is the permission. Name it, and not the Job alone: a tool that deletes a Job without saying what becomes
  of the rest leaves the permission there.
- **Afterwards** the count stays where the last write left it. While the autoscaler is still `Active`, each change that it
  wants to make fails with Forbidden, and `Ready` is `False` for that reason. So set `mode: Recommend` again, and the count
  that you want.
- **What ends it** are the Job controller and the garbage collector of your cluster, both in `kube-controller-manager`.
  While that is down, the permission stays until it is back.

## The CRD

- Helm installs `crds/` once and never upgrades or deletes it. Before `helm upgrade` to a release with a newer CRD,
  read [what changed](upgrading.md#every-upgrade), because some revisions need something from you first. Then apply it
  explicitly:

  ```
  kubectl apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/
  # from a release, without a checkout:
  helm show crds oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version X.Y.Z | kubectl apply --server-side --force-conflicts -f -
  ```

  `--force-conflicts` is needed because Helm created the CRD with another field manager; without it the apply stops on
  a conflict and leaves the old revision in place, and the new operator then waits, unready, on the revision gate (seen
  in the soak, observation O2). The CRD is the only object it takes over.

  Do the same before a **first installation** on a cluster that has had a release before, for `helm uninstall` leaves the
  CRD there. Helm 3 does not touch the old one, and the operator waits; Helm 4 ends with `conflict occurred while
  applying object` when Helm 3 had made it.

- Upgrading the forecasting service is a short outage: it is one replica with the Recreate strategy (its volume may be
  ReadWriteOnce), so the old pod stops before the new one is ready. Meanwhile the operator decides with the
  reactive rule on live telemetry, subject to the usual scaling safeguards (headroom, stabilization, cooldown, conflict
  checks); the older engine can go on with [its last forecast](legacy-engine.md#6-when-it-refuses-and-when-it-is-down).
  The pods that the last forecasts asked for stay for five minutes and then go step by step. Beyond that, losing the
  forecaster adds no hold of its own, and only a bounded wait: a refused connection costs nothing, and whatever else the
  forecaster does (accept requests without answering, drop packets, answer slowly), all forecast requests of all
  autoscalers together wait at most 5 s plus one sixth of the elapsed time for each of the operator's workers
  ([configuration.md](configuration.md#waiting-for-the-forecasting-service-and-the-metrics-backend)). Missing telemetry
  triggers the existing telemetry hold (user guide, [section 7](user-guide.md#7-get-forecasts)). Upgrade outside your
  peak if you rely on the forecast's lead time.

- The CRD carries a revision label (`autoscaling.devkuban.com/crd-revision`). The operator reads it before starting.
  Revisions: 1 = the first `autoscaling.devkuban.com` schema; 2 = adds `spec.behavior.scaleDown.headroomPercent`; 3 =
  adds `spec.metrics.requests.capacityPerReplica` and deprecates `targetRPS` ([upgrading.md](upgrading.md)); 4 = adds
  the forecast contract v2 settings (`spec.prediction.engine` and the keys after it), `spec.behavior.startup` and
  `status.prediction`; 5 = adds `spec.prediction.families`; 6 = adds `spec.behavior.scaleDown.demandMemorySeconds`; 10 =
  adds `spec.behavior.centralForecast` and `status.centralForecast` (7 to 9 were steps of this preview, never released);
  11 = makes `statistical` the default of `spec.prediction.engine` and 60 that of `updateIntervalSeconds` and
  `sampleIntervalSeconds` beside it, and adds `decisionIntervalSeconds`, `startup.replicaSetUID` and `startup.starts`
  to `status.prediction` ([before you apply it](upgrading.md#the-statistical-engine-is-the-default-crd-revision-11));
  12 = adds `spec.scaleTargetRef`, `status.targetKind`, `status.targetName`, `status.centralForecast.clockJumped`, and the
  pod's `uid` in each of the `startup.starts`.
  While the installed CRD is older than it needs, the operator starts no controller and does not campaign for leadership: its liveness probe passes and its readiness probe fails, with the
  reason in the log.
- `helm uninstall` keeps the CRD, and with it every PredictiveAutoscaler. Delete the CRD by hand only if you want them
  gone.

## Argo CD

- **Set `forecaster.tls.source`** to `certManager` or `existingSecret`. The default, `selfSigned`, does not work: Argo CD
  renders the chart again and again, and each time the chart makes another certificate
  ([the three sources](#authentication-between-the-operator-and-the-forecasting-service)).
- The CRD is annotated `argocd.argoproj.io/sync-options: Prune=false,Delete=false,ServerSideApply=true` and
  `argocd.argoproj.io/sync-wave: "-1"`. It is applied before the workloads, and deleting the chart's Application
  leaves it, and all autoscalers, in place.
- The volume created by the chart is kept too (`forecaster.statistical.persistence.retain`, on by default; with the
  older engine `forecaster.persistence.retain`): Helm's `resource-policy: keep` plus Argo's `Prune=false,Delete=false`.
  Use `existingClaim` beside it to manage the claim yourself. **Turning `retain` off on a running release removes that
  protection from the existing claim**: a later uninstall (or Application delete) then deletes the volume with its
  journal, or with every trained model. The install notes warn when it is off.
- The autoscalers are not the chart's. They live with their workloads, in the app's own Application, and are deleted
  with it. That is safe: the operator has no finalizer, and the Deployment keeps its replica count; only autoscaling
  stops. To keep an autoscaler when its Application is deleted, annotate it
  `argocd.argoproj.io/sync-options: Delete=false,Prune=false`.

## Network policies

They are on by default, and work only with a CNI that enforces them.
- The forecasting service accepts connections only from the operator (and from `networkPolicy.metricsFrom` on its
  port).
- Both may reach DNS, the Kubernetes API and Prometheus. The operator may also reach the forecasting service.
- The older engine's trainer accepts no connection and may reach the same three.

Enforcement depends on the CNI. Some implementations apply a new pod's policies only once their agent has learned the
pod, and let its first connections through (kind's kube-network-policies did for about ten seconds in the smoke test).
Tighten `networkPolicy.kubeAPI.cidrs` to your API server's addresses: the default allows any address on ports 443/6443.
Whether a policy sees the `kubernetes` Service's ClusterIP or the translated endpoint address depends on the CNI
(Kubernetes leaves the order of Service translation and policy evaluation to the implementation), so an allow for the
ClusterIP alone is not portable. Configure the addresses and ports your CNI evaluates; the endpoints are listed by
`kubectl get endpointslices -n default -l kubernetes.io/service-name=kubernetes` (often the control-plane node IPs on
6443, but check). **Keep the list current:** when a control-plane node gets a new address (a rebuild, a new DHCP lease,
a restarted kind cluster), a list with only the old one cuts the operator and the forecasting service off from the API,
and scaling stops until you update it. The operator then stays unready and its log says so. **Cilium** normally excludes
node addresses from CIDR matching (unless `policyCIDRMatchMode: nodes`), so an ipBlock for the API server may never
match; Cilium's documented way is a CiliumNetworkPolicy with `toEntities: [kube-apiserver]`. Note that `cidrs: []`
renders a ports-only rule that allows **every** destination on those ports, and allow rules add up, so adding a Cilium
policy next to it does not narrow anything: the default is a connectivity fallback, not API-only isolation. On Cilium,
set `networkPolicy.kubeAPI.cilium: true` (with `cidrs: []`): the chart then leaves the API rule out of its
NetworkPolicies and renders one CiliumNetworkPolicy for all its pods that allows the `kubeAPI.ports` to the
`kube-apiserver` entity only. It needs Cilium's CRDs (`cilium.io/v2`) and fails on a non-empty `cidrs`. Set
`networkPolicy.enabled: false` if your CNI ignores policies or you manage them elsewhere.

## Persistence

The forecasting service keeps one volume, `ReadWriteOnce`, 2 GiB by default: its journal
([State](#the-statistical-forecaster)). Losing it loses the evidence for the forecast's upper bound, nothing else: the
request history is in your metrics store, and the evidence for the central forecast in each autoscaler's status.

The older engine keeps its models on another volume, shared with its trainer
([what that volume needs](legacy-engine.md#7-the-model-volume)).

## How many autoscalers

One installation forecasts for up to 64 autoscalers. The defaults are for 8. For more, set these together:

| For | `forecaster.statistical.maxAutoscalers` | `forecaster.statistical.stateQuota` | `forecaster.statistical.persistence.size` |
|---|---|---|---|
| up to 8 | `8` (default) | `1536Mi` (default) | `2Gi` (default) |
| up to 20 | `20` | `1536Mi` | `2Gi` |
| up to 64 | `64` | `6Gi` | `8Gi` |

The CPU and memory of the chart's defaults are enough for all three. On a busy node the forecasting service may get no more than the
250m CPU that it requests. Then 64 autoscalers wait about six minutes for their forecasts after a start of the service, and no longer
than others from then on. An autoscaler without a forecast needs none of this: the one that is one too many goes on with the reactive
rule, and its status says `AutoscalerLimitReached`.

**What grows with the number** is the journal of the forecasting service. For each autoscaler with one decision a minute it is about
65 MB after a week, and stays there: that is how long most of it is kept. The volume cannot shrink again, and not every storage class
can enlarge it.

**What limits an installation** is waiting. All autoscalers with the same interval are decided at the start of the same minute, and
each decision asks the metrics store and the forecasting service. When their answers take longer than the
[time that is set aside for them](configuration.md#waiting-for-the-forecasting-service-and-the-metrics-backend), some decisions are
made without: a count is held when the measured rate is missing, and the reactive rule decides when the forecast is. The alert
`PredictiveAutoscalerRequestsUnanswered` says so, and the status of the autoscaler too (`TelemetryAvailable`, `PredictionReady`): "the
wait allowance is used up" or "did not answer within". When the rate is missing the operator decides again as soon as the store
answers again. So a store that stands still for a moment, or starts again, costs these seconds and not the whole minute.

- **The measured rate is missing: the metrics store is slow.** Raise `operator.workers`, up to 16: so many autoscalers are decided at
  the same time, and as much more time is set aside. Or make the query cheaper with a recording rule.
- **The forecast is missing.** Look at the processor time of the forecasting service. If it uses all of its limit, it is behind: it
  computes one forecast after the other, and more workers only make that worse. Raise its limit. If it uses little, it waits for the
  metrics store, which it asks before each forecast: then more workers help here, too.

Measured with this version on one computer: the operator and the forecasting service with the limits of the chart, a journal of
seven days, and a stand-in for the metrics store that answers after a fixed time. 12 minutes, with a new wave for each autoscaler
every 40 minutes. This says how the two keep up, and nothing about your cluster.

| Autoscalers | The store answers after | Decisions with the measured rate | Decisions with a forecast | Operator | Forecasting service |
|---|---|---|---|---|---|
| 8 | 20 ms | 100 % | 100 % | 4m CPU, 43 MiB | 4m CPU, 134 MiB |
| 8 | 250 ms | 100 % | 100 % | 4m CPU, 44 MiB | 4m CPU, 133 MiB |
| 20 | 20 ms | 100 % | 100 % | 12m CPU, 50 MiB | 9m CPU, 141 MiB |
| 20 | 250 ms | 100 % | 100 % | 12m CPU, 48 MiB | 9m CPU, 140 MiB |
| 64 | 20 ms | 100 % | 100 % | 72m CPU, 73 MiB | 27m CPU, 172 MiB |
| 64 | 250 ms | 100 % | 100 % | 69m CPU, 73 MiB | 24m CPU, 166 MiB |

After a start of the forecasting service the recorded days of all autoscalers are read again, four autoscalers at a time. With 64
and a store that needs a quarter of a second 58 had a forecast in the first minute, and all of them in the second. A first
installation takes some minutes longer, because every autoscaler's days then go into the journal.

**Many autoscalers in one namespace?** At every decision the operator looks for other writers of the same target, and for that it
lists all autoscalers and HorizontalPodAutoscalers of the namespace. This work grows with the square of the number of autoscalers in
one namespace: the operator used 0.07 of a processor with 64, and 0.7 with 256. Spread that many over several namespaces, or raise
`operator.resources.requests.cpu` (100m by default).

**More than 64?** Install the chart a second time, with another release name and in another namespace, and give each installation
its own namespaces in `operator.watchNamespaces`. They share the CRD.

## The statistical forecaster

This is the forecasting service that the chart installs by default (`forecaster.engine: statistical`; forecast contract
v2, `window-max-rps/v1`). Its image is `images.statisticalForecaster`, built from `ml-engine/Dockerfile.statistical`,
without TensorFlow, Keras, CUDA, pandas or scikit-learn, and started as `python -m api.serve statistical`.

- **What it serves:** `POST /v2/predict`, `POST /v2/history`, `/health`, `/ready` and `/metrics` only, behind
  TokenReview authentication and TLS. The switches for benchmarks and for experiments of the older service
  (`ALLOW_BENCHMARK_EXPERIMENTS`, `SEASONAL_EXPERIMENT`, ...) stop it from starting.
- **How decisions use it (a preview):** the operator asks it for a forecast for every autoscaler, except those that name
  the older engine.
  - The forecast's **central value** may raise a decision when the autoscaler sets `spec.behavior.centralForecast`, on days
    when it recently paid for itself (`operator.useCentralForecast: false` keeps all of them out). The walkthrough:
    [predictive-scaling.md](predictive-scaling.md).
  - Its calibrated **upper bound** may not: the service issues it, calibrates it on matured windows and reports its quality
    (the `predictive_autoscaler_forecast_*` metrics), but every answer has `predictive_eligible: false` until the release
    gates pass.
- **Resources:** `forecaster.statistical.resources` (requests 256Mi and 250m CPU, limits 512Mi and 1 CPU); one replica,
  `Recreate`. `forecaster.resources` and `forecaster.persistence` belong to the older engine.
- **State:** a retained 2Gi claim (`<release>-forecast-state`, `forecaster.statistical.persistence`) mounted at
  `/state` holds the forecast journal (SQLite, WAL) and the fit artifacts, with a journal budget of
  `forecaster.statistical.stateQuota` (1536Mi). Issuances and outcomes are kept 7 days online, then compacted into
  per-epoch counts. The quota must be at most 80 % of `persistence.size` (the chart refuses more: the volume also
  holds the fit artifacts, and a journal that fills the volume fails); with an `existingClaim` the chart cannot see
  the capacity, so keep the quota at or below 80 % of that claim's capacity yourself. A write that would exceed the
  quota first lets retention free what it may (expired windows and samples); nothing still in retention is deleted to
  make room. After an ordinary restart the service answers at once. After a crash it checks the whole journal first. With
  64 autoscalers, 3.5 GB of journal and an SSD all of them had a forecast again in the fourth minute; a slower volume
  takes longer. The startup probe gives it an hour; the autoscalers are reactive meanwhile. What is kept of an
  autoscaler that you delete goes by itself, the last of it after 28 days.
- **Journal failures and recovery:** when the journal cannot be written or trusted (the quota or the volume is full,
  an I/O error, a record that fails its checksum), nothing is issued: `/v2/predict` answers 503 `StateUnavailable`,
  `/ready` answers 503 with the reason, and the autoscalers are reactive meanwhile. The service then recovers in place,
  without a restart: it reopens the journal 5 s after the failure and, while that fails, 15 s, 1 min, 5 min and 15 min
  after the previous attempt (each attempt: SQLite's checks, every record against its checksum, room for the write
  that did not fit, one durable commit). The waits add up: the attempts fall about 5 s, 20 s, 80 s, 6 min and 21 min
  after the failure. Recovery accepts only the journal the process opened (a journal with another identity is
  refused) and never creates one for a journal it had opened: if that file is gone, the service stays not ready until it is restarted, and the
  restart begins a new journal with no evidence. After those five attempts the failure is **permanent and needs an operator**;
  the service stays up, stays not ready, and tries again every 30 minutes. A recovery that does not last an hour keeps
  its place in this schedule, so a journal that fails again at once is never retried in a tight loop. What to do:
  - *full:* enlarge the volume, raise `stateQuota` (applied by the pod's restart), or wait: retention frees expired
    windows and the next attempt uses the room;
  - *corrupt:* move `/state/journal.sqlite*` away; the next attempt starts an empty journal. A lost or corrupt journal
    never carries evidence over: a new journal starts every trust epoch from nothing.

  Watch it with `predictive_autoscaler_forecaster_journal_unhealthy_since_seconds` (present only while unhealthy),
  `..._journal_permanent_failure` (1 once the five attempts are used up), `..._journal_failures_total`,
  `..._journal_recovery_attempts_total` and `..._journal_recoveries_total`, and the alert
  `PredictiveAutoscalerForecastJournalUnhealthy` (`metrics.alerts.journalFor`, 15m).
- **No trainers:** there is nothing to train for the default forecast. The fitted model that `spec.prediction.families`
  can add runs inside the service on a bounded worker (one process, 30 s, 384 MiB address space). No training CronJob is
  rendered, and `training.targets` with this engine is refused.
- **Switching:** the Deployment, Service and operator URL stay the same with both engines. When the other one is
  installed, each engine's claim is kept (`helm.sh/resource-policy: keep`) if its `persistence.retain` is `true`, the
  default, so both find their volume again; with `false` Helm deletes it. Go back to `legacyLstm` with
  `helm upgrade -f <your old values>`. `helm rollback` needs Helm 3.22 or later for this: earlier versions stop halfway
  with `no PersistentVolumeClaim with the name ... found`. The statistical service then still runs, some objects of the
  older one are there, and the release is marked as failed. After that, and after an upgrade that failed, delete the
  forecasting service's Deployment before the next upgrade
  ([why](upgrading.md#the-statistical-engine-is-the-default-crd-revision-11)). An autoscaler names its engine too
  ([both places](legacy-engine.md#8-change-the-engine)).
- **Checks:** `hack/sbom-check-statistical.py` checks the pinned requirements and the Dockerfile offline (part of the
  test suite); with `--image <ref>` it lists the built image's packages and shared libraries and imports the service
  with TensorFlow blocked (needs docker: a release gate). `hack/statistical-envelope.py` estimates memory, CPU, latency
  and journal growth offline. `hack/statistical-container-envelope.sh` (it needs docker) runs it
  inside the built image under the profile's limits (512 MiB, 1 CPU, read-only root) with the fit worker on and 8
  days of history, and fails on an OOM kill, a budget breach, any failed fit, no issuance that used a fitted artifact,
  or a missing cgroup measurement: the gate for the 384 MiB fit limit and these resources.
- **Readiness:** `/ready` answers 503 while the journal cannot support issuance (and before start-up), naming the
  reason; `/health` stays the liveness probe and stays 200 through a journal failure, because restarting the pod
  repairs neither a full nor a corrupt volume and would only loop. Young history or untrusted models do not make the
  service unready.
- **Autoscaler limit:** the service registers at most `forecaster.statistical.maxAutoscalers` autoscalers
  (namespace/name) at once, 8 by default (1 to 64; [what to raise with it](#how-many-autoscalers)). A request for one more is
  refused with HTTP 503, error `AutoscalerLimitReached`: that autoscaler stays
  reactive (`PredictionReady=False`, reason `AutoscalerLimitReached`, with the error in the condition's message),
  and the others are served as before. It lasts while every registration is in use: raise the limit or free a registration (see below for when one is released). A registration is released, and its metric series removed, only when
  - the Kubernetes API answers a definite 404 for the autoscaler (it was deleted): on a request for it, or when the
    registry is full and the service looks up the registered autoscalers (at most once a minute, for about ten
    seconds, continuing in name order where the last check stopped). Definite means the API server's `NotFound`
    status naming that object; a 404 from a path that is not served (the CRD is missing) or from a proxy is a failed
    lookup;
  - the live object has another UID (deleted and created again under the same name): the new object starts as a new
    identity with no evidence, calibration or trust of the old one;
  - no request arrived for it for `forecaster.statistical.autoscalerIdleReleaseHours` (24; 0 turns this off), for
    example after its namespace left `operator.watchNamespaces` or its engine changed.

  A failed lookup (timeout, 5xx, 401/403, an unusable CA file) releases nothing. A release never deletes journal
  evidence: the same object registering again continues where it was. A request still in flight when its
  registration is replaced or released is answered 503 and publishes nothing; the operator's next request starts
  from the current registration. `predictive_autoscaler_forecaster_autoscaler_slots`,
  `..._autoscaler_slot_limit`, `..._autoscaler_slot_refusals_total` and `..._autoscaler_slot_releases_total{reason}`
  (`not_found`, `replaced`, `idle`) on the forecaster's `/metrics` show the registry.
- **Families and the challenger:** `spec.prediction.families` lists what is forecast. The default, `[seasonalNaive]`, is
  the demand of one day earlier, with no fit. `[seasonalNaive, statistical]` adds the fitted model E1-product as a
  challenger; seasonal-naive is always required. E1 is selected only on bound **same-policy costs**: once the
  retained paired evidence meets `challengerMinPairs` and `challengerMinHours`, both forecasts' issued bounds are
  replayed through the operator's own v2 policy for that autoscaler (`ml-engine/forecasting/policy_sim.py`, held
  decision for decision to the Go replay by `k8s-operator/controllers/testdata/v2-policy-parity.json`), and E1's
  shortage and replica-time must each be at most `challengerCostRatioBps` of seasonal-naive's. The controller input at
  each decision is the newest observation that decision's issuance was computed from (what was available then); the
  eventual measurement only scores. Startup is modelled per cohort: a scale-up is ready only after the startup delay,
  and a scale-down removes starting replicas first, so a quick down-then-up does not count as ready capacity. Costs
  need adequate evidence: at least `challengerMinPairs` matched decisions, at least `minAvailabilityBps` of the
  replayed ones, and at most `1 - minAvailabilityBps` of the time without a measurement (5% by default). The replay
  runs again only when the paired evidence or the policy changed. The costs carry their
  epoch, models, recipes, window and policy fingerprint (capacity, bounds, caps, headroom, startup delay, decision
  interval) and count only when all of them match; an autoscaler without `capacityPerReplica` (or `targetRPS`) has no
  policy, so E1 is never promoted for it. Each issuance records the policy fingerprint and the costs it used.
- **Lab qualification (C2.8 evaluation only):** `forecaster.statistical.labQualification.configMap` mounts a reviewed
  `lab-qualification/v1` file (`ml-engine/forecasting/qualification.py`) and lets the forecaster read the
  `kube-system` Namespace (the cluster UID). It is honoured only by the evaluation image of a pushed commit, built
  with `hack/build-statistical-evaluation.sh --push <commit> <ref>` (the context is `git archive` of the commit,
  verified file by file in the image's verify stage; a dirty or mismatched context fails the build), and only when the
  chart runs that image by digest (`images.statisticalForecaster.digest`, required with this option): the file names
  both the commit and the image digest. A release image, a malformed, expired or over-wide file, another tree or
  another image stops the forecaster from starting. The file also names the run-lock digest, G0-G4 as `pass`, at
  least two reviewers, a validity window of at most 60 days, and its
  scope: one cluster UID, namespaces and every target Deployment by namespace, name and UID. For a request whose live
  cluster, namespaces and target are all in that scope while it is valid, it stands in for the release gate and
  nothing else: identity, settings, calibration, coverage, availability, prospective evidence, selection, the issuance
  deadline, caps, telemetry and the operator's write guards apply as always, so an untrusted forecast stays
  ineligible. Every issuance records `release_gate` (`passed`, `basis`, the qualification's digest), and every answer,
  a retry included, re-checks it: once the qualification has expired or been removed or replaced, even a stored
  issuance is not eligible, and a lab-qualified answer whose `valid_until` falls after the expiry is never eligible.
  `/health` shows the build and the qualification.
- **Demonstration qualification (a scoped live demonstration only):**
  `forecaster.statistical.demonstrationQualification.configMap` mounts two reviewed files from one ConfigMap and lets
  the forecaster read the `kube-system` Namespace (the cluster UID). It is a demonstration basis. It is **not** a
  release and **not** an evaluation (lab) qualification: it records no gate and grants no G0-G5 pass, and neither file
  has a `gates` field (a document that carries one is refused). What it does is exactly what the lab qualification
  does, for a narrower scope: it stands in for the release gate and nothing else. Identity, settings, calibration,
  coverage, availability, prospective evidence, selection, the issuance deadline, caps, telemetry and the operator's
  own verdict and write guards apply as always. An eligible answer is an answer, not an action: the operator still
  needs Active mode and the RBAC write (`operator.rbac.scaleWrite`), so the document can be mounted while every
  replica write is denied.
  - **The two files** (`ml-engine/forecasting/demonstration.py`), each one JSON object with exactly these keys:

    | File (value key) | Keys |
    |---|---|
    | `demonstration-qualification/v1` (`key`, default `demonstration-qualification.json`) | `schema`, `source_tree`, `image_digest`, `contract_sha256`, `reviewers`, `not_before`, `expires`, `families`, `scope` {`cluster_uid`, `namespace`, `targets` [{`namespace`, `name`, `uid`}]} |
    | `demonstration-contract/v1` (`contractKey`, default `demonstration-contract.json`) | `schema`, `checked` {`qualification` {`expires_not_after`}, `families`, `cadence` {`grid_seconds`, `update_interval_seconds`}, `targets` [{`namespace`, `name`, `uid`, `min_replicas`, `max_replicas`, `capacity_per_replica`, `settings_sha256`}]}, optionally `unchecked` (any object: the rest of the reviewed contract, hashed with the file, never interpreted) |

    `settings_sha256` is the resolved forecast settings fingerprint of the target's autoscaler (the
    `settings_sha256` the operator sends with every request: risk, calibration, trust, predictive extra, grid,
    history, horizon and families), so a reviewed trust or calibration setting cannot change under the same contract.
    `capacity_per_replica` is compared as **exact text** with `spec.metrics.requests.capacityPerReplica`: a
    numerically equal spelling (`5.50` for `5.5`) is refused. Generate the contract from the admitted
    PredictiveAutoscaler object as the API server returns it, never from a number typed again. Two more keys of
    `checked` are **reserved and not enforced by this build**: `calibration_policy_revision` and
    `trust_policy_revision`. A contract that carries either is refused, so that nobody takes them for compared before
    they are. The two revisions are nevertheless bound: they are fields of the resolved settings, so
    `settings_sha256` changes with either. Every digest, time, name and number in both files is matched whole: no
    trailing newline passes.

    **Writing them:** `python -m forecasting.demonstration_tool` (in `ml-engine`) generates both files from the
    objects themselves and refuses anything the forecaster would refuse:
    - `contract --pa PA.json [--pa PA2.json] --deployment DEP.json [--deployment DEP2.json] --expires-not-after T
      --out contract.json`, from `kubectl get -o json` of the autoscalers and their target Deployments. Each
      autoscaler must be in Recommend mode and the one validated profile, stated in the object: 60 s grid,
      `updateIntervalSeconds: 60`, `minLeadSeconds: 600`, risk 1000 bps, `[seasonalNaive]`, default calibration and
      trust. The operator's selected lead (`status.prediction.lead`, for the object's current generation) must be
      600 s. The target UID comes from the Deployment and must equal the autoscaler's
      `status.metricSource.targetUID` when the status has one.
      The unchecked part records the calibration and trust policy revisions, the lead and the autoscalers' UIDs and
      generations for the reader.
    - `qualification --contract contract.json --source-tree TREE --image-digest sha256:... --cluster-uid UID
      --reviewer A --reviewer B --not-before T --expires T --out qualification.json`: namespace, targets and families
      are taken from the contract.
    - `check --qualification ... --contract ... --source-tree ... --image-digest ... [--at T]` runs the forecaster's
      own admission on the two files.
    Both files are canonical JSON of at most the forecaster's 64 KiB per mounted file, each is admitted by the
    forecaster's parser before it is written, and an existing
    file is never overwritten. The tool reads no cluster: the cluster UID (the `kube-system` namespace's UID) is an
    input, and the forecaster compares everything with the live objects at every answer.

  - **At start-up** the forecaster refuses to start unless all of this holds: the image is the evaluation build of
    the `source_tree` the qualification names, run by the `image_digest` it names
    (`images.statisticalForecaster.digest`, required with this option); the mounted contract's sha256 equals
    `contract_sha256`; the qualification's families and targets equal the contract's and it expires no later than the
    contract's `expires_not_after`; at least two distinct reviewers; a validity window that is positive, at most 21
    days and not yet over; reviewers compared without surrounding whitespace and without regard to case; one cluster
    UID, one namespace (a DNS-1123 label) and one or two targets, each by namespace, name and UID;
    families from `seasonalNaive` and `statistical` (the names of `spec.prediction.families`); a cadence of exactly
    60 s grid and 60 s update interval; replica bounds and a plain decimal `capacity_per_replica` for each target.
    The chart refuses `demonstrationQualification` together with `labQualification`, and the forecaster refuses it
    when the release gates have passed (no silent precedence between the three bases).
  - **For each request** the demonstration basis holds only when: both mounted files still hold exactly the bytes
    admitted at start-up; the live cluster, the autoscaler's namespace and its target (name and UID) are in scope;
    the document is valid now and at the answer's `valid_until`; the live autoscaler is configured as the contract
    says (`spec.prediction.families` within the listed families, `sampleIntervalSeconds` 60 and
    `updateIntervalSeconds` 60 set explicitly, the resolved settings fingerprint, `minReplicas`, `maxReplicas`, and
    the exact text of `spec.metrics.requests.capacityPerReplica` without `targetRPS`); and the family that was
    actually **selected** for that answer is listed. Otherwise the answer is not eligible under it, with the first
    failing check recorded.
  - **The mounted files are checked at every authorization.** Both files are read through their paths and hashed
    again each time an answer is issued or a stored answer is served (no cache and no reliance on modification
    times, so the delay is zero: the next authorization after a change sees it). A missing, unreadable, oversized or
    changed file withdraws the basis (`qualification-file` or `contract-file`). What is found there is never loaded:
    a replacement document is admitted only by restarting the forecaster. If the mounted bytes are again exactly the
    admitted ones, the same authority applies again to answers issued from then on.
  - **Withdrawing is not revoking.** Removing or changing the mounted qualification stops further authorization by
    the forecaster, but it does not instantly recall an answer the operator has already received and holds until its
    `valid_until`. The emergency stop is revoking the scale permission (`operator.rbac.scaleWrite: false`, or the
    autoscaler back to Recommend).
  - **What is recorded and shown:** every issuance's `release_gate` holds `basis: demonstration`, the qualification's
    and the contract's sha256 and, when it did not pass, `refused` (`release`, `qualification-file`, `contract-file`,
    `cluster`, `namespace`, `target`, `validity`, `families`, `cadence`, `settings`, `bounds`, `capacity` or
    `family`). Every answer, a retry of a stored one
    included, re-checks the basis, both digests, the live configuration and the selected family: after expiry,
    removal, replacement or drift a stored issuance is not eligible. `/health` shows `demonstration_qualification`
    (with `withdrawn`: the mounted file that no longer matches, if any) and `qualification_basis`. `/metrics` has
    `predictive_autoscaler_forecaster_qualification_basis{basis="none|lab|demonstration|release"}` (1 for the basis in
    force for the process, by validity window; scope is per request),
    `predictive_autoscaler_forecaster_qualification_expires_timestamp_seconds{document="lab|demonstration"}` (it stays
    exported after the expiry) and `predictive_autoscaler_forecaster_demonstration_refusals_total{reason}`.
  - Authority is admitted once, at start-up: after changing the ConfigMap the running forecaster authorizes nothing
    under the demonstration basis until it is restarted with the new files (or the admitted files are back).

## Monitoring

`metrics.serviceMonitor.enabled` (Prometheus Operator) or `metrics.vmServiceScrape.enabled` (VictoriaMetrics
Operator) scrapes the operator (port 8080) and the forecasting service (port 8443 over HTTPS, or 8000 over HTTP with
`forecaster.auth.enabled: false`). Both scrapes keep the metrics' own
`namespace` label (the autoscaler's and its workload's namespace; `honorLabels`), so it is not renamed to
`exported_namespace` even for a workload outside the chart's namespace. Both add `pa_install_namespace`, the namespace
the chart is installed in; together with `job` (the Service name) it identifies one installation within a cluster.

**Do your alert rules or your Grafana read a store that holds several clusters?** Then `job` has to differ between them,
because the rules and the dashboard tell installations apart by these two labels only. Give the release another name in each
cluster (its first 40 characters count, and a `fullnameOverride` that they share makes them equal again), and look:
`count by (job) (up{job=~".+-operator-metrics"})` shows one line for each cluster. With the same `job` they take both for one:
an operator that hangs raises no alert for an autoscaler that the other cluster has under the same name. A running release
cannot be renamed: that takes a new installation, with new volumes.

**A monitoring operator loads only the objects that its selectors match, and reports no other.** `metrics.labels` puts
labels on all of them, the scrape objects and the rule objects. kube-prometheus-stack with its default values needs its
own release name there; without it nothing is scraped, and no alert exists:

```yaml
metrics:
  labels: {release: <release name of your kube-prometheus-stack>}
```

Then look in Prometheus: `up{job="pa-predictive-autoscaler-operator-metrics"}` is 1 (for a release named `pa`), and the
page with the rules lists the group `predictive-autoscaler`.

The operator exports every autoscaler's conditions as `predictive_autoscaler_condition{namespace, autoscaler, type,
status}`: 1 for the current status (`True`, `False` or `Unknown`), 0 for the other two, in the style of
kube-state-metrics. `predictive_autoscaler_forecasting_enabled{namespace, autoscaler}` is 1 unless
`spec.prediction.enabled` is false. All series of an autoscaler are removed with it. Those labelled with the target
(`application`) instead of the autoscaler are removed too when it gets another target; they stay while a second autoscaler
has the same target.

### Dashboard

`dashboards.enabled` installs the Grafana dashboard "Predictive Autoscaler — Help & Overview (<namespace>/<release>)"
(`dashboards/overview.json`) as a ConfigMap labelled `grafana_dashboard: "1"` for the Grafana dashboard sidecar;
`dashboards.labels` and `dashboards.annotations` add your sidecar's labels or a folder annotation. Its uid and data key
are derived from the release's namespace and name, so several installations can share one Grafana, and it
pre-selects its own installation (`pa_install_namespace` and the scrape `job`, from the scrape objects above); every
query is limited to the selected installation. The sidecar reads only its own namespace by default: install the chart
there, or let the sidecar search this namespace or all namespaces (Grafana chart: `sidecar.dashboards.searchNamespace`),
which needs RBAC to list and watch ConfigMaps there. Its first panel is a Help / User Guide text (walkthrough, panels,
alerts); the panels use only the operator's metrics and `up`, with a data source variable. The full guide is
[user-guide.md](user-guide.md).

### Alerts

`metrics.alerts.prometheusRule.enabled` (Prometheus Operator) or `metrics.alerts.vmRule.enabled` (VictoriaMetrics
Operator) installs these rules. They need the matching scrape object above. Every rule selects only this
installation's metrics (its `job` and `pa_install_namespace`), and every alert carries `pa_release` and
`pa_release_namespace`, so several installations in one cluster never fire or merge each other's alerts.

| Alert | Fires when | Default `for` | Severity |
|---|---|---|---|
| `PredictiveAutoscalerNotReady` | `Ready` is not True (reconciles fail) | `notReadyFor` 15m | warning |
| `PredictiveAutoscalerTelemetryUnavailable` | the request rate cannot be measured, so the replica count is held. Never for a target paused at 0 replicas | `telemetryFor` 10m | warning |
| `PredictiveAutoscalerForecastUnavailable` | no forecast is used. Expected on the first day of a new workload. After that the forecasting service, the history in your metrics store or `behavior.startup.fallbackDelaySeconds` is missing. Never for `spec.prediction.enabled: false` or a target paused at 0 replicas, nor while a forecast that arrives is not used for a normal reason (`NotTrusted`, `EvidenceCollecting`, `NoNetBenefit`, `NotReleased`, `NotEvaluated`). With `forecaster.engine: legacyLstm`: expected until the first training has enough history. Label `fallback`: `reactive` (decisions use the measured rate) or `capacity_hold` (no per-replica capacity: nothing is forecast or calculated and the count is held; set `capacityPerReplica`) | `forecastFor` 2h | info |
| `PredictiveAutoscalerConflict` | another replica writer has the same target as an autoscaler in mode `Active`, so the operator writes nothing. Never in Recommend mode: running beside an HPA to compare the two is a normal use | `conflictFor` 5m | warning |
| `PredictiveAutoscalerNotScaling` | mode `Active`, but `ScalingActive` is False: the replica count does not follow the demand (`CheckFailed`, `TargetNotAllowed`, `CapacityMissing`, `ReleaseHold`, a failing reconcile). Never for a paused target, a conflict or a missing request rate, which the alerts above cover | `notScalingFor` 10m | warning |
| `PredictiveAutoscalerScaleOutBlocked` | pods of the target cannot be scheduled or created, or the controller of an Argo Rollout does not follow the replica count (`ScaleOutBlocked`) | `scaleOutBlockedFor` 10m | warning |
| `PredictiveAutoscalerAtMaximum` | the demand needed more than `maxReplicas` in at least half of the last ten minutes (`ScalingLimited`). A lasting shortage fires it after about 15 minutes, demand around the maximum a little later | `atMaximumFor` 10m | warning |
| `PredictiveAutoscalerModelStale` | `forecaster.engine: legacyLstm`: forecasts in the last hour came from a model whose training cutoff is older than `modelStaleHours` (26) | 15m | warning |
| `PredictiveAutoscalerNotDeciding` | the operator is scraped, but its last decision for the autoscaler (`predictive_autoscaler_last_decision_timestamp_seconds`) is older than `decisionStaleMinutes` 10, or lies in the future because its clock was changed. Never while `Ready` is False. With `spec.prediction.updateIntervalSeconds` above 600, raise the value | 2m | critical |
| `PredictiveAutoscalerOperatorDown` | no operator scrape target is up (down or missing); a healthy scrape does not prove reconciles succeed, which `NotReady` covers | `absentFor` 10m | critical |
| `PredictiveAutoscalerRequestsUnanswered` | more than 5 % of the operator's requests of one kind in the last ten minutes, and at least three, got no answer in time, or were not sent because the time set aside for answers was used up (`predictive_autoscaler_decision_requests_total`, outcomes `timeout` and `not_sent`); of the requests for the recorded demand, which are seldom, none was answered in three hours ([what to do](#how-many-autoscalers)) | `unansweredFor` 15m | warning |
| `PredictiveAutoscalerForecasterDown` | no forecaster scrape target is up | `absentFor` 10m | warning |
| `PredictiveAutoscalerForecastJournalUnhealthy` | the statistical forecaster's journal has been unhealthy (`predictive_autoscaler_forecaster_journal_unhealthy_since_seconds` present) although the service retries by itself; never with `forecaster.engine: legacyLstm` | `journalFor` 15m | warning |

`metrics.alerts.labels` adds labels (for example a team label for routing) to every alert. `make chart-check` runs
the rules' unit tests with promtool (`hack/alerts/alerts-test.yaml`): each alert firing, recovering and staying silent,
including missing series.

## The decision ledger

`operator.forecastLedger.enabled: true` makes the operator append one JSON line for every decision to
`/var/lib/predictive-autoscaler/forecasts.jsonl` in its pod. Status and metrics show the last decision; the ledger keeps all of
them, for an audit or an evaluation. It is off by default.

| Line | Written |
|---|---|
| `"event": "decision"` | At every decision, by default once a minute for each autoscaler: the measured rate, the forecast and whether it was used, the count that the decision wanted and the one that it left, the checks that changed it (`safeguards`), and what was done (`action`). |
| all others | With engine `legacyLstm` only: every forecast that was issued (a line without `event`), the requests for them (`forecast_attempt_started`, `forecast_attempt_completed`), one line for each run of the operator (`forecast_ledger_session`), and forecasts that were discarded (`sanity_rejected`). |

`action` is `scale_up` or `scale_down` when the count was written, and `recommend` in Recommend mode. `at_target` means that
the count is right, `keep_current` that no need could be computed, for example without a measured rate, and `paused` that the
target is at 0. A name that begins with `hold_` says which check held a scale-down. `conflict_hold`, `target_not_allowed`,
`guard_abort` and `scale_error` say why a count was not written.

- **Where it lies.** In an `emptyDir`, which is gone with the pod. To keep it, name a claim in
  `operator.forecastLedger.persistence.existingClaim`, with `operator.replicas: 1`; the chart then replaces the pod instead of
  rolling it.
- **How to read it.** The operator's image has no shell and no `tar`, so `kubectl exec` and `kubectl cp` do not work. Mount the
  claim read-only in a pod of your own, on the same node when it is ReadWriteOnce.
- **It is never rotated.** A decision takes about 2 KB, so an autoscaler that decides every minute writes about 3 MB a day.
  When the volume is full the operator logs `forecast log write failed` and goes on scaling.

## Authentication between the operator and the forecasting service

It is on by default (`forecaster.auth.enabled`).
- The operator sends a projected service account token for the forecasting service's audience. The kubelet rotates
  it (it is valid for an hour) and the operator reads it on every request.
- The forecasting service checks each token with TokenReview, before reading the request, and accepts only the
  operator's service account: another caller gets 401 or 403. If TokenReview cannot answer it gets 503, never an open
  door. Kubernetes may report a wrong-audience token as a TokenReview error; that also returns 503 AuthUnavailable.
  A bearer value that does not have the form of a token (three unpadded base64url segments, a JSON header that names
  an algorithm, a JSON payload) is refused with 401 by the service itself, before any TokenReview. That check judges
  the form only; a well-formed token whose TokenReview reports an error still gets 503.
  API docs and new endpoints require authentication too; only `/health`, `/ready` and open `/metrics` are exempt.
- Everything runs over TLS (port 8443). The operator verifies the certificate against the CA, and it mounts only the
  CA, never the private key. `/health` and `/metrics` stay open, behind the network policies.

The certificate comes from `forecaster.tls.source`:

| Source | Use it for | Renewal |
|---|---|---|
| `selfSigned` (default) | plain Helm, the quickstart | valid `selfSigned.validityDays` (3650, ten years: when it expires, no forecast arrives any more); it is **not** renewed automatically (the install notes say so): renew it by deleting the Secret `<release>-predictive-autoscaler-forecaster-tls` and running `helm upgrade`; prefer `certManager` for an installation that stays. The Secret's `ca.crt` does not tell you the served certificate's expiry: check `tls.crt` or the served certificate. `helm upgrade` keeps it through `lookup`, which Argo CD and `helm template` cannot do, so **do not use it with Argo CD** |
| `certManager` | Argo CD, installations that stay | cert-manager renews it (`duration`, `renewBefore`); the Issuer must put its CA into the Secret's `ca.crt` (a CA issuer does) |
| `existingSecret` | certificates managed elsewhere | yours: a Secret with `tls.crt`, `tls.key` and `ca.crt` |

When the certificate files change, the forecasting service restarts itself within about a minute to load them, and
the operator reloads the CA. Until both have, for two to three minutes, decisions are reactive (the older engine can go
on with its last forecast). The smoke test runs a rotation.

**Extra certificate names and routes.** `forecaster.tls.extraDNSNames` adds names to the certificate, so the operator
can dial the forecaster through a named route (`operator.forecasterAddress`, for example the C2.8 evaluation's
forecast route) with verification on. The chart refuses an address whose host is not in that list. With `selfSigned`,
adding names does **not** change a certificate that already exists: `helm upgrade` keeps the stored Secret (`lookup`),
so the new names are absent until you rotate. To rotate:

1. Delete the Secret `<release>-predictive-autoscaler-forecaster-tls`.
2. Run `helm upgrade` with the new names.
3. Wait for the forecasting service to reload, and the operator its CA (two to three minutes).
4. Check the served certificate's SANs, for example with `openssl s_client -connect <route>:8443 -servername <route>`.

Meanwhile the operator falls back as described above. With `certManager`, the Certificate's `dnsNames`
change on upgrade and cert-manager reissues it. With `existingSecret`, you issue the names yourself.

`forecaster.auth.enabled: false` goes back to plain HTTP on port 8000, with the network policies as the only boundary.

## Not in the chart (yet)
- The release images and the published chart: these come with v0.1.0.
- Benchmark tooling (forecast experiments, evidence archiving): repository only.

Moving from a legacy (`autoscaler.example.com`) install: see [upgrading.md](upgrading.md).
