# Upgrading

## Every upgrade

The sections below say what changed. The steps are always the same:

1. **Build the new checkout's images under a new tag**, and push them. The commit is a good tag. With the tag you
   already run, Helm reports success and changes nothing: no pod is replaced, and the old version goes on.

   ```sh
   TAG=$(git rev-parse --short=12 HEAD)
   docker build -t <registry>/predictive-autoscaler-operator:$TAG k8s-operator
   docker build -f ml-engine/Dockerfile.statistical --build-arg SOURCE_TREE=$(git rev-parse HEAD) \
     -t <registry>/predictive-autoscaler-forecaster-statistical:$TAG ml-engine
   docker push <registry>/predictive-autoscaler-operator:$TAG
   docker push <registry>/predictive-autoscaler-forecaster-statistical:$TAG
   echo $TAG
   ```

   The second image is for `forecaster.engine: statistical`. The default engine uses
   [another one](getting-started.md#1-prepare-metrics-and-images).
2. **Write the new tag** into both `tag:` entries of `my-values.yaml`.
3. **Apply the CRD, then upgrade the release.** Helm never upgrades a CRD, and the new operator waits, unready, for the
   revision it needs.

   ```sh
   kubectl --kubeconfig <file> --context <context> apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/
   helm --kubeconfig <file> --kube-context <context> upgrade pa charts/predictive-autoscaler \
     -n predictive-autoscaler -f my-values.yaml --wait --timeout 6m
   ```
4. **Check that the pods were replaced.** The operator and the forecasting service must be Ready, and their images must
   end in the new tag:

   ```sh
   kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get pods \
     -o custom-columns='POD:.metadata.name,READY:.status.containerStatuses[*].ready,IMAGE:.spec.containers[*].image'
   ```

## What counts as evidence for the central forecast (CRD revision 9)

This concerns autoscalers with `behavior.centralForecast`. The last two points concern others, too: the one about removing
pods every autoscaler, and the one about the start of decisions every one with engine `statistical`. There is no new spec
field. Revision 9 adds `observedFrom`, `observedUntil`, `virtualReplicas` and `virtualReplicasWithForecast` to
`status.centralForecast`, and `observedSeconds`, `outageSeconds` and `recorded` to its `days[]`. Apply the CRD before the
operator, as for every revision: an older one would drop these fields, so the operator waits, unready, until revision 9 is
installed.

- **The evidence starts again once**, because its days are counted in another way: each second once, on its own day, and
  the last minute of a day not at all ([configuration.md](configuration.md#central-forecast-preview)). The rule for scaling
  down has changed too (below), and the evidence of one rule says nothing about another. Where the recorded demand can be
  replayed, it is there again within two decisions. Otherwise the forecast is out until enough days are collected.
- **What the operator saw itself is no longer replaced by a replay.** A day that it missed for some hours used to be filled
  from the metrics store. It now keeps what was seen, and does not count when more than a tenth is missing. A day that the
  operator missed whole is replayed as before.
- **Yesterday has to be known.** The forecast stays out on the day after one that was measured for less than 90 %. After a
  day that the operator missed whole it waits for the replay.
- **A loss counts, however little of its day is known.** A day that was measured for less than 90 % used to say nothing.
  What the forecast lost on it now counts in the week. And when more than 864 seconds of a day that the operator watched
  are missing, the replay of the whole day (`recorded`) is judged instead if the forecast did worse in it. So a forecast
  that was used until now may be out for up to a week: the message then says `NoNetBenefit`.
- **An outage that the evidence did not see is no longer taken for low demand.** This is about a quarter of the pods or more
  that were out of service for more than 864 seconds of a day, before the evidence started again, or while the query was
  invalid or forecasting switched off. Whatever the settings, the target or the query are later, a replay of that day then
  counts only against the forecast, and the forecast stays out on the day after it. When the evidence has seen the outage, that
  time is not compared, and the rest of the day counts, unless the forecast did worse in the recording of the whole day.
- **Queries with `delta` or `idelta` are no longer replayed**: next to a gap in the samples VictoriaMetrics answers them
  differently for a past time. Write the rate with `rate`, in [your store's form](configuration.md#the-request-rate-query).
  Another query starts the evidence again, too.
- **Pods that a forecast asked for no longer go with the first decision without one.** After a peak, when the count was
  already above what the forecast asked for, a missing forecast could remove pods that it had wanted a minute before. No
  step now goes below the highest count that a decision of the last five minutes asked for within the present
  `maxReplicas`. After that the pods go step by step, so a wrong forecast can cost more than five minutes. And the five
  minutes for which the need must stay below the count start again after a time without decisions, as with an invalid query
  or a missing Deployment. This holds for every autoscaler, whatever its engine. The ledger and
  `predictive_autoscaler_decision_action` have a new action, `hold_recent_decision`, for what was asked for.
- **Decisions now start at the multiples of the decision interval**, so that a live day and a replayed one see the same
  rates. With `prediction.updateIntervalSeconds: 120` on a grid of 60 seconds these are the even minutes.

## Evidence from history for the central forecast (CRD revision 8)

**Before you apply this CRD, look at the autoscalers that set `behavior.centralForecast`.** Revision 8 accepts it only
with `prediction.engine: statistical`, `prediction.sampleIntervalSeconds: 60` and `prediction.updateIntervalSeconds: 60`
(up to 120 each). Revision 7 took it without them. An autoscaler like that goes on running, but the API server then
refuses every change of its spec that does not set all three as well, even `mode: Recommend`. So set them first. The
evidence collected under revision 7 no longer counts, and starts again.

Revision 8 adds `status.centralForecast.history` and, in `status.centralForecast.days[]`, `historySeconds` and
`replicaSeconds`: the evidence for a central forecast can come from the demand the metrics store already holds
([configuration.md](configuration.md#evidence-from-the-recorded-demand)). There is no new spec field. Apply the CRD
before the operator, as for every revision: an older one would drop these fields, so the operator waits, unready, until
revision 8 is installed. The forecasting service needs this release too (`POST /v2/history`); with an older one the live
days are collected as before, and the message says so.

**The verdict takes the last seven days** instead of three, and keeps the forecast out of a day after one on which it
lost. It needs at least three days that were measured and had a forecast for at least half of the time, so the first day
of a new workload no longer counts ([configuration.md](configuration.md#central-forecast-preview)).

**The look-ahead comes back after a slow start** when `spec.behavior.centralForecast` is set. Until now it kept the
longest value it ever had. An autoscaler that still looks further ahead than its pods need returns to the shorter time
with the first decision after the upgrade.

**An autoscaler may start predicting minutes after the upgrade.** This concerns only an autoscaler that has all four:
`spec.mode: Active`, `spec.behavior.centralForecast`, `prediction.families: [seasonalNaive]`, and an operator installed
with `operator.useCentralForecast: true`. Until now it needed three live days of evidence. Now the recorded days count,
and a central forecast that paid for itself on them raises the replica count from the second decision on. The limits do
not change: the predictive-extra cap (2 replicas or 50 % by default) and `maxReplicas`. To read the report first, set
`spec.mode: Recommend` before you upgrade.

## Statistical engine: the history is read once, short gaps are bridged (no new CRD revision)

This concerns only autoscalers with `engine: statistical`.

- **Much smaller queries.** The forecasting service read the whole history again for every request: 20,160 points a
  minute with 14 days and a 60-second step. It now keeps the history in memory and asks only for what is new
  ([numbers](configuration.md#what-the-statistical-service-reads-from-the-metrics-store)). After the upgrade, and after
  every restart of the service, the history is loaded once, in one query per day. Until then decisions are reactive and
  `PredictionReady` says how many days are loaded.
- **The journal no longer fills up behind two Prometheus replicas.** They answer with slightly different rates, and the
  service kept every difference for good. It now keeps the newest 100,000 of them. A journal that is full of them gets its
  room back step by step.
- **One failed scrape yesterday no longer stops the seasonal-naive forecast.** For a point missing in a gap of at most
  five minutes the forecast takes the higher of the two measured rates around the gap. A longer gap stops it as before,
  and with a step of 360 seconds or more one missing point is already longer. The recorded rates are not changed.
- **The evidence for the seasonal-naive upper bound starts again.** The gap rule can change its values, so the forecast
  has a new recipe name, `seasonal-naive/daily/v2`, and old results do not count for it. A forecast that was `Trusted`
  has to earn it again: **about three days with the validated configuration, and decisions are reactive meanwhile**. A
  trusted statistical (E1) forecast waits with it. The evidence for a [central
  forecast](configuration.md#central-forecast-preview) is the operator's own and goes on.
- **`PredictionReady` shows the forecasting service's own reason** when the service cannot answer:
  `HistoryInsufficient`, `StateUnavailable`, `LeadInsufficient` or `IdentityMismatch`. Until now all of them were
  `DataUnavailable`. If you have alerts or dashboards of your own on
  `predictive_autoscaler_condition_reason{type="PredictionReady"}`, check them.

**Rolling back** the forecasting service: an older version cannot go on with a journal this one has written to. It still
answers until the first forecast it made itself has its outcome, which takes the lead and the settlement time (about
twelve minutes with a lead of ten). After that it answers HTTP 500 and decisions are reactive. Move
`/state/journal.sqlite*` away on its volume and restart it. It then starts without evidence.

## Central forecast, preview (CRD revision 7)

Revision 7 adds `spec.behavior.centralForecast` and `status.centralForecast`
([configuration.md](configuration.md#central-forecast-preview)). Apply the CRD before the operator, as for every
revision. Nothing changes for an autoscaler that does not set it, and no decision uses a central forecast unless the
operator is installed with `operator.useCentralForecast: true`. An autoscaler that sets it needs engine `statistical` and
the intervals named there; from revision 8 on the API server refuses it otherwise.

## A target that cannot serve is not scaled down (behaviour change)

In Active mode a scale-down is now held while a quarter of the target's pods or more have lost readiness, and while some
are not Ready and the Ready ones are no more than the measured rate needs
([configuration.md](configuration.md#decision-rule)); earlier versions followed the collapsed rate down to `minReplicas`.
A replica write that fails is decided again after 15 seconds instead of at the next decision. With a demand memory, a gap
in the measurements starts its time again, as an operator restart does. Metrics queries now also ask Thanos Query to fail
rather than answer partially. `ScaleDownReadiness` and `ScalingLimited` are new conditions. No CRD change.

## Demand memory for scale-down (CRD revision 6)

Revision 6 adds `spec.behavior.scaleDown.demandMemorySeconds` (default 0, off): a scale-down then respects the highest
rate measured in the last this many seconds. Apply the CRD before the operator, as for every revision: an older CRD would
prune the field and silently switch it off, so the operator waits, unready, until revision 6 is installed. Nothing
changes for an autoscaler that does not set it.

## Access to the metrics store (no new CRD revision)

New values give every component credentials, a private CA and plain headers for the metrics store
([helm.md](helm.md#a-metrics-store-that-needs-credentials-a-tenant-header-or-a-private-ca)). Nothing changes for
a store that needs none of them. **User information in `prometheus.url` is now refused** (`https://user:password@host`):
the operator used to send it and the forecasting service did not. Move it to a Secret with the keys `username` and
`password`, and name it in `prometheus.auth.existingSecret`.

## Wait allowances for the forecasting service and the metrics backend (behaviour change)

One request to the forecasting service now waits at most 5 s (the client used to wait up to 120 s) and one metrics
query at most 5 s (was 10 s), and all such waits are accounted across autoscalers
([configuration.md](configuration.md#waiting-for-the-forecasting-service-and-the-metrics-backend)). On the legacy engine
a forecast that takes longer than 5 s is no longer received: the cached forecast (under ten minutes old) or the
reactive rule applies instead. No CRD change.

## Pending starts (no new CRD revision)

`status.prediction.startup.pendingEvidence` is new and only informative. The CRD revision stays 5: on a CRD without
the field the API server drops it from the status and nothing else changes. Apply this release's CRD to see it.
`pendingSeconds` now counts only pods that have never been Ready, and a completed start is sampled only when the
operator watched it (a pod already Ready when first seen, or one that recovered readiness, is no sample), so
`sampleCount` grows more slowly and the configured `fallbackDelaySeconds` applies for longer; see
[configuration.md](configuration.md#forecast-contract-v2-engine-statistical-preview).

## Forecast families (CRD revision 5)

Revision 5 adds `spec.prediction.families`: the forecast families the statistical forecaster issues and may select
(`[seasonalNaive, statistical]` when unset; `[seasonalNaive]` removes E1-product as a candidate; seasonal-naive is always
required). Apply the CRD before the operator, as for every revision: an older CRD would prune the field and silently
widen a naive-only autoscaler, so the operator waits, unready, until revision 5 is installed. Nothing changes for an
autoscaler that does not set it.

## Forecast contract v2 settings (CRD revision 4)

Revision 4 adds the statistical engine's settings (`spec.prediction.engine` and the keys after it), the startup budget
(`spec.behavior.startup`) and `status.prediction`. Apply the CRD before the operator, as for every revision (the operator
waits, unready, on an older one). Autoscalers without `engine: statistical` behave exactly as before.

An autoscaler switched to `engine: statistical` needs a startup budget for its forecasts to count: set
`spec.behavior.startup.fallbackDelaySeconds` to a conservative scale-out-to-Ready time, or let the operator measure 20
starts. It also reads the target's ReplicaSets and pods (`get`/`list`) to measure starts and to report
`ScaleOutBlocked`. The chart grants these with a new role, `<release>-operator-targets`, bound like the write role (only
in `operator.watchNamespaces` when set); the plain manifests in `k8s-manifests/` grant them cluster-wide. Where they are
not granted it reports `PodsUnreadable` and uses only the configured budget. Switching back (`engine: legacyLstm` or no
engine) returns to the v1 path; `status.prediction` and `PredictionReady` are removed.

## capacityPerReplica replaces the hidden defaults

**What changed (CRD revision 3).** The per-replica capacity is now `spec.metrics.requests.capacityPerReplica`: the
request rate, in requests per second, that one ready replica serves within its SLO. It is a Kubernetes quantity, so
decimals work (`"12.5"`). The integer `targetRPS` still works with the same meaning, but is deprecated, and an object that
sets both is rejected.

Earlier versions filled in a capacity when `targetRPS` was unset: 20,000 requests per minute per pod for the reactive
rule and 30,000 for the forecast, two different numbers for the same service. **Those defaults are removed.** An
autoscaler without a capacity now calculates no replica count. It holds the current count (Active mode writes nothing,
except to bring a count outside `[minReplicas, maxReplicas]` back within them), requests no forecast, leaves
`status.calculatedReplicas` empty, and reports `CapacityConfigured=False` with reason `CapacityMissing` and a Warning
event `CapacityNotConfigured`. The API server still accepts objects without a capacity, so nothing is rejected during the
upgrade; a later release will require one for Active mode once existing objects have been migrated.

**The order matters.** An operator older than this change does not know `capacityPerReplica`: for an object that has
only `capacityPerReplica` it falls back to its 20,000/30,000 defaults. So keep `targetRPS` until the new operator runs and
is verified, and never hand a capacity-only object back to an old Active operator.

1. **Apply the new CRD** (revision 3; the new operator waits, unready, on an older one, and the old operator accepts it):
   `kubectl --kubeconfig <file> --context <context> apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/`.
   Leave every `targetRPS` in place.
2. **List the autoscalers without any capacity.** Today they run on the hidden defaults; after the upgrade they hold:

   ```sh
   kubectl --kubeconfig <file> --context <context> get pa -A -o json | jq -r '.items[]
     | select(.spec.metrics.requests.capacityPerReplica == null and (.spec.metrics.requests.targetRPS // 0) == 0)
     | "\(.metadata.namespace)/\(.metadata.name) mode=\(.spec.mode // "Recommend")"'
   ```

   For each one, measure the capacity of one replica with a load test
   ([configuration.md](configuration.md#measuring-capacityperreplica)) and set `capacityPerReplica`. The old operator
   ignores the field and keeps its defaults, which it applied to these objects anyway; the new operator uses it from
   its first reconcile, so they do not start holding. Do not copy the old defaults: 20,000 requests per minute is 333
   requests per second per pod, which is rarely what a pod serves within its SLO, so an Active autoscaler relying on it
   may have been running too few replicas.
3. **Upgrade the operator** (`helm upgrade`, or the manifests) and **verify it** before changing anything else: the
   operator pod is ready (it passed the CRD revision gate), and every autoscaler reports, for its current generation,
   `Ready=True` and `CapacityConfigured=True` (reason `DeprecatedTargetRPS` or `CapacityPerReplica`, with the capacity in
   the message) and a calculated count in `kubectl get pa -A`. An empty Calculated column means no capacity
   (`CapacityConfigured=False`, reason `CapacityMissing`): go back to step 2 for it.
4. **Then migrate `targetRPS` to `capacityPerReplica`**, one object at a time, in one change that removes `targetRPS`
   (setting both is rejected): in Git, or with
   `kubectl --kubeconfig <file> --context <context> -n <namespace> patch pa <name> --type merge -p '{"spec":{"metrics":{"requests":{"targetRPS":null,"capacityPerReplica":"10"}}}}'`.
   The decision does not change: `targetRPS: 10` and `capacityPerReplica: "10"` mean the same, and the condition reason
   turns from `DeprecatedTargetRPS` to `CapacityPerReplica`.

**Rolling back** to an operator older than this change:
- Keep the revision-3 CRD. Applying an older CRD removes `capacityPerReplica` from the schema, and the API server then
  drops the field from stored objects.
- First give every autoscaler that has only `capacityPerReplica` a `targetRPS` again, or switch it to `mode: Recommend`.
  Otherwise the old operator scales it on its 20,000/30,000 defaults. Remove `capacityPerReplica` in the same change,
  because setting both is rejected.
- `targetRPS` is an integer of at least 1, so a fractional capacity may not be representable. Round **down** (12.5
  becomes 12: slightly more replicas), never up. Keep a capacity below 1 request per second in Recommend mode, since
  it has no `targetRPS` equivalent.
- After the rollback the old operator again applies its defaults to any object without `targetRPS`.

## From the legacy API group (`autoscaler.example.com`) to `autoscaling.devkuban.com`

Before v0.1.0 the API group was the placeholder `autoscaler.example.com`. It is now `autoscaling.devkuban.com`. A
different group is a different CRD, so existing objects are **not** converted: each one is re-created in the new group,
and the hand-over is done in explicit steps with [`hack/migrate-api-group.py`](../hack/migrate-api-group.py).

**Why the order matters.** The legacy operator has no Recommend mode: it writes the replica count of every legacy
autoscaler it watches, on every reconcile. It knows nothing about the new group. The new operator, for its part, treats
every legacy autoscaler on its target as another replica writer and refuses to write next to it (see
[coexistence.md](coexistence.md)), so nothing is scaled by both. But stopping a legacy operator stops autoscaling for
**all** its targets at once. That is why every replacement is prepared and verified first, and why the tool works from
one inventory of all legacy autoscalers and all legacy operators.

### 1. Install the new version next to the legacy one

The two installs must not share any object. The legacy install used the names in `k8s-manifests/base`, in namespace
`ml-engine`: the Deployments `predictive-operator` and `ml-api`, the ClusterRole `predictive-operator-role` and its
binding. Applying `k8s-manifests/base` over it would replace the legacy operator and take away its permissions on the
legacy group before anything is migrated. **Do not do that.** Use the overlay `deploy/migration` instead:

```
kubectl kustomize deploy/migration | kubectl apply --server-side -f -
```

It installs into namespace `predictive-autoscaler`, prefixes every name with `pa-` (the ClusterRole and its binding
included), points the operator at its own forecasting service, and leaves cold start off. The two operators also elect
on different Leases (`predictive-autoscaler.autoscaling.devkuban.com`; the legacy one used
`predictive-autoscaler-leader`), so both run side by side. Set the training CronJob's `TRAINING_TARGET` to the
replacement you train first (step 4). Its RBAC can read every namespace, as the legacy one could.

### 2–7. The hand-over

| Step | Command | Changes |
|---|---|---|
| 2. Record the inventory | `hack/migrate-api-group.py plan --legacy-operator <ns>/<deployment> [...] --out inventory.json` | nothing (writes the file) |
| 3. Create the replacements | `hack/migrate-api-group.py prepare --inventory inventory.json` | creates new-group autoscalers in **Recommend** mode |
| 3a. Give each replacement a capacity | for every replacement without one (prepare names them): `kubectl patch predictiveautoscalers.autoscaling.devkuban.com <name> -n <ns> --type merge -p '{"spec":{"metrics":{"requests":{"capacityPerReplica":"<rps>"}}}}'` | the **replacement** only |
| 4. Train for the new autoscalers | the training CronJob with `TRAINING_TARGET=<namespace>/<name>`, once per replacement | models |
| 5. Check every replacement | `hack/migrate-api-group.py verify --inventory inventory.json` | nothing |
| 6. Stop the legacy operators, delete the legacy autoscalers | `hack/migrate-api-group.py cutover --inventory inventory.json` | scales every legacy operator to 0, then deletes the legacy autoscalers |
| 7. Activate, one autoscaler at a time | `hack/migrate-api-group.py activate --inventory inventory.json <ns>/<name>` | sets `mode: Active` |
| 8. Remove the legacy install and CRD | `kubectl delete` of the legacy install (namespace `ml-engine` and the cluster-scoped `predictive-operator-*` objects), then `kubectl delete crd predictiveautoscalers.autoscaler.example.com` | removes the legacy install |

What each step checks:
- **plan** records every legacy autoscaler and every legacy operator Deployment you name. Name **all** of them
  (`--legacy-operator` is repeatable), because cutover deletes every legacy autoscaler.
  - For each autoscaler it records the namespace, name, UID, generation and spec, plus the replacement it maps to.
    The replacement lives in the target's namespace, because the new operator requires the same namespace.
  - It refuses two legacy autoscalers that would map to one replacement (pass `--rename NS/NAME=NEWNAME`), and an
    existing new-group object holding a replacement's name that is not that replacement.
  - It prints GitOps ownership markers that cutover will ask about.
- **Every later step first checks that the cluster still matches the inventory.** That means no legacy autoscaler
  added, recreated (new UID) or edited (new generation), and the legacy operator Deployments unchanged. Otherwise it
  stops: run `plan` again.
- **prepare** copies each legacy spec with `mode: Recommend`, and records its provenance in the annotations
  `autoscaling.devkuban.com/migrated-from` (source namespace/name) and `autoscaling.devkuban.com/migrated-from-uid`.
  - It drops the server metadata, the status, `kubectl.kubernetes.io/last-applied-configuration`, and possible
    GitOps ownership: `argocd.argoproj.io/*` annotations, and the labels `argocd.argoproj.io/instance`,
    `kustomize.toolkit.fluxcd.io/name`, `helm.toolkit.fluxcd.io/name`, `app.kubernetes.io/instance` and
    `app.kubernetes.io/managed-by`.
  - It never changes a legacy object, and it refuses an existing object without that provenance.
- **Training is needed again.** Models are bound to the autoscaler's UID and compiled query, so the legacy models are
  not served for the new objects. Until the first training succeeds, a replacement reports "model unavailable" and
  the legacy operator keeps scaling.
- **A capacity is needed on each replacement.** A legacy autoscaler without `targetRPS` ran on the legacy operator's
  hidden defaults; its replacement has no capacity, so the new operator holds and recommends nothing
  (`CapacityConfigured=False`, reason `CapacityMissing`). `prepare` names each such replacement. Measure the capacity
  ([configuration.md](configuration.md#measuring-capacityperreplica)) and set `capacityPerReplica` on the **new
  Recommend replacement only** (step 3a). Leave the inventoried legacy object unchanged: an edit gives it a new
  generation, and every later step then stops until `plan` is run again. A replacement may also carry a legacy
  `targetRPS` as the same value in `capacityPerReplica`; verify accepts that as unchanged.
- **verify** requires, for every replacement:
  - the provenance of its recorded source, the recorded target, and the same value for every field the legacy spec
    set;
  - `mode: Recommend` in both spec and status;
  - its current generation observed, with `Ready` and `TelemetryAvailable` True for that generation;
  - `ForecastAvailable` True as well (`--allow-reactive` waives only this one);
  - a per-replica capacity in its spec, with `CapacityConfigured` True for its generation. This is never waived, not
    even by `--allow-reactive`: without a capacity there is no recommendation, and waiting does not create one, so
    verify names the replacement and the command that sets it;
  - `ConflictDetected` either False, or naming only inventoried legacy autoscalers (from `status.conflicts`);
  - a recommendation in its status.
- **cutover** changes nothing until the inventory matches and every replacement verifies. It also refuses while the
  legacy autoscalers or the legacy operator Deployments carry possible GitOps ownership, which would restore them:
  Argo CD or Flux markers, or `app.kubernetes.io/instance` (Argo CD's label tracking uses it; so does Helm). Remove
  them from Git or suspend the sync, then pass `--gitops-handled`.
  - It scales each legacy operator to 0, bound to the resourceVersion it inspected, and waits until none of their pods
    remain (`--timeout`, default 300 s). Every read of a legacy operator Deployment must still show its recorded UID,
    so a Deployment recreated under the same name is never scaled or trusted.
  - Then it checks the inventory and every replacement **again**.
  - Before each delete it checks that no legacy operator pod has come back, that the legacy autoscaler is still the
    recorded one, and that its replacement still verifies. It deletes with UID and resourceVersion preconditions, so
    the API server refuses anything that changed after the check. It then waits until that object is actually gone:
    a finalizer can hold it, and then cutover stops before the next one.
  - The targets keep their current replica counts in between. Running cutover again after an interruption continues
    where it stopped.
- **activate** requires the replacement to be in the inventory and the cluster to match it, refuses while any legacy
  autoscaler still targets the Deployment, and checks the replacement as verify does, now with no conflict at all. A
  replacement that is already Active (activate run again) must still have its recorded provenance, target and
  configuration.
  - Its patch to `mode: Active` carries the inspected UID and resourceVersion. A concurrent change makes it check
    again, at most three times.
  - Then it waits until the operator reports `mode: Active` with no other replica writer, for the same object (UID)
    it patched, still with the recorded target and configuration.

Put the new autoscalers in Git (or wherever your manifests live) before activating them, so that a sync does not undo
the change.

Exit status of the tool: 0 done, 1 a check failed (nothing further was changed), 2 usage. It uses `$KUBECTL`
(default `kubectl`) and `--context`.

### History
The 2026-10 benchmark campaign on prodcluster ran on `autoscaler.example.com`. To reproduce a past run, check out its
pinned commit rather than the renamed tree.
