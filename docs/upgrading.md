# Upgrading

The commands are for a release called `pa` in the namespace `predictive-autoscaler`. Its objects are called
`pa-predictive-autoscaler-operator` and so on. If the name of your release contains `predictive-autoscaler`, they are called
`<release>-operator`, without the second one. `helm list -A` shows the name.

## Every upgrade

The steps are always the same:

1. **Keep what you have now.** You need it to [go back](#going-back): the values, the autoscalers, and the tags of your images.

   ```sh
   cp my-values.yaml my-values-before.yaml
   kubectl --kubeconfig <file> --context <context> get predictiveautoscalers.autoscaling.devkuban.com -A -o yaml > autoscalers-before.yaml
   kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get deployments \
     -o custom-columns='NAME:.metadata.name,IMAGE:.spec.template.spec.containers[*].image'
   ```

   Is the file with your values lost? `helm --kubeconfig <file> --kube-context <context> get values pa -n predictive-autoscaler -o yaml`
   prints them.
2. **Look for what was changed by hand.** The upgrade writes your values over everything that somebody changed with `kubectl edit` or
   `kubectl scale`, and nothing warns you. Run this in the checkout that you installed from:

   ```sh
   helm template pa charts/predictive-autoscaler -n predictive-autoscaler -f my-values.yaml \
     | kubectl --kubeconfig <file> --context <context> diff -f -
   ```

   A line with `-` is what runs, one with `+` is what your values say. Write what you want to keep into `my-values.yaml`. The Secret of
   the chart's own certificate is always listed, and the upgrade keeps it.
3. **Read what changed since your version.** This prints the revision of the CRD that you have now:

   ```sh
   kubectl --kubeconfig <file> --context <context> get crd predictiveautoscalers.autoscaling.devkuban.com \
     -o jsonpath='{.metadata.labels.autoscaling\.devkuban\.com/crd-revision}{"\n"}'
   ```

   **[This table](#what-your-version-needs) says what you have to do, and when.** The sections after it say what else is different, the
   newest change first. Read them down to the one of your revision.
4. **Build the new checkout's images under a new tag**, and push them. The commit is a good tag. An image that was built
   again under the tag you already run is not used: its pod is not replaced, and the old version goes on.

   ```sh
   TAG=$(git rev-parse --short=12 HEAD)
   docker build -t <registry>/predictive-autoscaler-operator:$TAG k8s-operator
   docker build -f ml-engine/Dockerfile.statistical --build-arg SOURCE_TREE=$(git rev-parse HEAD) \
     -t <registry>/predictive-autoscaler-forecaster-statistical:$TAG ml-engine
   docker push <registry>/predictive-autoscaler-operator:$TAG
   docker push <registry>/predictive-autoscaler-forecaster-statistical:$TAG
   echo $TAG
   ```

   The older engine has [another image](legacy-engine.md#1-build-its-image) in place of the second one.
5. **Write the new tag** into `my-values.yaml`, for the two images that you built, and what the table says.
6. **Try the upgrade.** This changes nothing, and prints only what is wrong, such as a value that the new chart refuses:

   ```sh
   helm --kubeconfig <file> --kube-context <context> upgrade pa charts/predictive-autoscaler \
     -n predictive-autoscaler -f my-values.yaml --dry-run=server > /dev/null
   ```
7. **Apply the CRD, then upgrade the release.** Helm never upgrades a CRD, and the new operator waits, unready, for the
   revision it needs. The operator that still runs goes on with the new CRD, so there is time for what the table wants between the two.

   ```sh
   kubectl --kubeconfig <file> --context <context> apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/
   helm --kubeconfig <file> --kube-context <context> upgrade pa charts/predictive-autoscaler \
     -n predictive-autoscaler -f my-values.yaml --wait --timeout 6m
   ```

   This takes less than a minute when the images are there. No decision is left out for longer than that, and the forecasting service
   is away for about twenty seconds.
8. **Check that the pods were replaced.** The operator and the forecasting service must be Ready, and their images must
   end in the new tag:

   ```sh
   kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get pods \
     -o custom-columns='POD:.metadata.name,READY:.status.containerStatuses[*].ready,IMAGE:.spec.containers[*].image'
   ```

   Two minutes later `kubectl get pa -A` shows a calculated count for every autoscaler. Then do what the table names for after the upgrade.

## What your version needs

Every line that fits the revision of your CRD is for you, from top to bottom. Even with many of them the CRD is applied once, and the
release is upgraded once. Nothing that is not listed here has to be done.

| You have revision | When | What |
|---|---|---|
| any, and samples that reach VictoriaMetrics more than five seconds late | before the upgrade | [Write the delay into the query](#the-rate-of-five-seconds-ago-not-of-half-a-minute-ago-the-crd-stays-the-same) of every autoscaler. The store hid up to 30 seconds of it until now. |
| any, and an autoscaler has `spec.metrics.cpu` without a query and without a capacity | before the upgrade | [Decide whether it is to go by the CPU](#an-autoscaler-can-go-by-the-cpu-the-crd-stays-the-same). Until now it held the count. From the upgrade on it scales, in mode `Active` or through an HPA or KEDA that reads its number. |
| any, and an autoscaler says `InvalidMetricQuery` because its query exceeds 2048 bytes | before the upgrade | [Decide whether it is to scale](#an-autoscaler-can-go-by-the-cpu-the-crd-stays-the-same), in mode `Active` or through an HPA or KEDA that reads its number. The limit is 8,192 now. |
| 4 to 10 | **before** the CRD | [Decide which engine every autoscaler uses](#the-statistical-engine-is-the-default-crd-revision-11). An autoscaler that does not say it changes to the statistical engine the moment the CRD is there. |
| 3 or older | before the CRD, and right after it | [The same](#the-statistical-engine-is-the-default-crd-revision-11). Your CRD does not know the field yet: make the list before, and write the engine after. The old operator does not know the field either, and goes on as before. |
| 10 or older | in `my-values.yaml` | [The image of the new forecasting service, and no `training.targets`](#the-statistical-engine-is-the-default-crd-revision-11). |
| 5 or older | in `my-values.yaml` | No user name and password in `prometheus.url`: [name a Secret](#access-to-the-metrics-store-no-new-crd-revision). |
| 2 or older | between the CRD and the release | [Give a capacity](#capacityperreplica-replaces-the-hidden-defaults-crd-revision-3) to every autoscaler that has none. The new operator does not scale without one. |
| 10, and an autoscaler sets `behavior.centralForecast` | in `my-values.yaml` | [Its forecast may act from the upgrade on](#forecasts-may-act-without-a-switch-in-the-chart-the-crd-stays-the-same), also through an HPA or KEDA that reads its number. `operator: {useCentralForecast: false}` keeps it out. |
| 10 or older | after the upgrade | [Allow the forecast](#allow-the-forecast) in every autoscaler that shall have one and does not set `behavior.centralForecast` yet. **Until then no forecast adds a pod for it.** |
| 2 or older | after the upgrade | [`targetRPS` becomes `capacityPerReplica`](#capacityperreplica-replaces-the-hidden-defaults-crd-revision-3), when it suits you. |
| no such CRD, but `predictiveautoscalers.autoscaler.example.com` | instead of all this | [The hand-over from the legacy API group](#from-the-legacy-api-group-autoscalerexamplecom-to-autoscalingdevkubancom). |

## Going back

You need what you kept in step 1, and the checkout and the images of before. **The CRD stays as it is.** Never apply an older one: it
drops every field that it does not know from the autoscalers that are stored, and applying the new CRD again does not bring them back.

1. **First the autoscalers.** An older operator does not know the newer fields. In every autoscaler, in one change, and in the file that it
   comes from:

   | You go back to a version before | Write |
   |---|---|
   | [the CPU as the demand](cpu.md) (the CRD is the same) | `metrics.requests` with a query and a capacity in place of `metrics.cpu`, or delete the autoscaler, and before that take its number out of your HPA: the older operator holds the count and publishes the present one. A query can have 2,048 characters there, so the one of `docs/cpu.md` is refused. |
   | CRD revision 12 | `targetDeployment` in place of `scaleTargetRef`, or delete the autoscaler. It cannot scale a Rollout there. |
   | CRD revision 11 | `prediction.engine: legacyLstm`, and remove `behavior.centralForecast`: the API server refuses the two together. Or, to stay with the statistical engine, name it, with `families: [seasonalNaive]` and `minLeadSeconds: 600`: the older operator has other defaults, and with those the evidence starts again. |
   | CRD revision 3 | `targetRPS` in place of `capacityPerReplica`. **Without it an operator that old counts with 20,000 requests a minute for every pod, and leaves one pod where you need many.** `targetRPS` is a whole number of at least 1: round down (12.5 becomes 12, which is slightly more pods). For a capacity below 1 set `mode: Recommend`. |

   The last two in one command, for a pod that serves 10 requests a second:

   ```sh
   kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type=merge \
     -p '{"spec":{"prediction":{"engine":"legacyLstm"},"behavior":{"centralForecast":null},"metrics":{"requests":{"capacityPerReplica":null,"targetRPS":10}}}}'
   ```

   A model of the older engine belongs to one exact query. If you have changed the query since, write the old one back
   (`autoscalers-before.yaml` has it), or [train again](legacy-engine.md#4-train-and-check-the-forecast).
2. **Then the values.** `my-values-before.yaml` does not have what was changed by hand at that time. You found that in step 2 of the
   upgrade: write it in.
3. **Only if the engine changes:** delete the Deployment of the forecasting service, so that no part of the new service stays in it.
   After an upgrade that failed Helm 3 would leave some. The volumes stay.

   ```sh
   kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler delete deployment pa-predictive-autoscaler-forecaster
   ```
4. **Then the release**, in the checkout of the older version:

   ```sh
   helm --kubeconfig <file> --kube-context <context> upgrade pa charts/predictive-autoscaler \
     -n predictive-autoscaler -f my-values-before.yaml --wait --timeout 6m
   ```

   That brings the older service and its models back. `helm rollback` does it too, but only from Helm 3.22 on. An earlier one stops
   halfway: it leaves the new service running and the release marked as failed. Then go on with step 3.
5. **A statistical service from before [the history was read once](#statistical-engine-the-history-is-read-once-short-gaps-are-bridged-no-new-crd-revision)**
   cannot go on with the journal of a newer one. It still answers until the first forecast it made itself has its outcome, about twelve
   minutes. After that it answers HTTP 500 and decisions are reactive. Move `/state/journal.sqlite*` away on its volume and restart
   it. It then starts without evidence.

## The history stays when the metrics store loses it (the CRD stays the same)

The forecasting service goes on with the request rates that it has read, also when the metrics store does not have them any more, for
example after a restart of a Prometheus without a volume. Before, there was no forecast for up to a day then. After its own restart it
takes them from its journal, which has recorded them all along: so this holds from the first start of the new version on. There is nothing
to do for it.

**Did you delete samples in the store so that they do not become a forecast?** That alone does not help any more:
[what does](configuration.md#what-the-statistical-service-reads-from-the-metrics-store).

## An autoscaler can go by the CPU (the CRD stays the same)

`spec.metrics.cpu` was accepted and ignored. Now an autoscaler that has it, and neither a query nor a capacity in
`spec.metrics.requests`, goes by [the CPU of its pods](cpu.md). **Is there one like that in your cluster?** Until now it held the count
(`CapacityConfigured=False`, reason `CapacityMissing`). After the upgrade it calculates one. In mode `Active` it scales then, and in any
mode an HPA, or KEDA, that reads its number does. This shows those that have the field:

```sh
kubectl --kubeconfig <file> --context <context> get predictiveautoscalers.autoscaling.devkuban.com -A -o \
  custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,MODE:.spec.mode,CPU:.spec.metrics.cpu.targetPercent,ENABLED:.spec.metrics.cpu.enabled,CAPACITY:.spec.metrics.requests.capacityPerReplica,TARGETRPS:.spec.metrics.requests.targetRPS,SOURCE:.spec.metrics.requests.source.preset,ENGINE:.spec.prediction.engine,READY:.status.conditions[?(@.type=="Ready")].reason'
```

It concerns those with a number under CPU, `true` under ENABLED, `<none>` under CAPACITY, TARGETRPS and SOURCE, and `statistical` or
`<none>` under ENGINE. **To keep one as it was**, take the field `cpu` out of its manifest before the upgrade.

**Has one `InvalidMetricQuery` under READY,** and does `kubectl describe pa` say that its query `exceeds 2048 bytes`? It held the count,
too, and had no number for an HPA. A query can have 8,192 now, so it works after the upgrade, and scales in the same two ways. To keep
it as it was, set `mode: Recommend`, and take its number out of your HPA or KEDA.

The CRD has the same revision. Apply it again all the same: `targetPercent` can be more than 100 then, and a query can have 8,192
characters.

`/manager check` knows an HPA, or KEDA, that [has the forecast as one of its metrics](predictive-scaling.md#keep-it-and-give-it-the-forecast):
it says `ok` now. It says `LOOK` when that is not as in the guide: another target than 1, a lower `maxReplicas`, a minimum of 0, no value
for the metric, or no forecast that can take part in the number.

## Two autoscalers of one Deployment have their own numbers (the CRD stays the same)

The operator's metrics with the label `application` have the label `autoscaler`, too. So a second autoscaler that [tries other
settings](predictive-scaling.md#try-other-settings-beside-the-ones-in-use) no longer writes over the numbers of the first. The chart's
alerts and its dashboard go by the new label. **Do you have a rule or a graph of your own** that joins these metrics by
`on (namespace, application)`? Write `on (namespace, autoscaler)`: with a second autoscaler it fails otherwise. A line in the decision
ledger says in `autoscaler_name` whose decision it was.

## The check asks what one pod got (the CRD stays the same)

`/manager check` compares `capacityPerReplica` with what the query gave for each ready pod in the last seven days, as a ninth question,
"One pod" ([what it needs](user-guide.md#ask-before-the-switch-the-check)). A script that waits for the exit code 0 gets a 1 when your
metrics store does not know how many pods were ready, or when no pod got nearly so many requests. The question about the permission
now comes before the two that ask the store about seven days. For an Argo Rollout, and without kube-state-metrics, there is an answer
a day after the upgrade: only then the store has enough of `predictive_autoscaler_target_ready_replicas` with its new labels `kind`
and `application`, which say of which target the number is.

## The rate of five seconds ago, not of half a minute ago (the CRD stays the same)

With VictoriaMetrics every decision went by the rate of 30 seconds ago, because by default the store answers a question about now that way
([why](configuration.md#a-store-that-is-always-behind)). Now it goes by the rate of five seconds ago, whatever `-search.latencyOffset` the
store is set to. So in a rise the pods are asked for up to one decision sooner. Nothing changes with Prometheus and other stores, nor with
VictoriaMetrics before v1.85.2.

**There is something to do before the upgrade when your samples reach VictoriaMetrics more than five seconds late**, for example through
remote write in large batches. The store hid that until now. Without a change the rate can read a little too low, and from a delay of more
than a scrape interval on some decisions have none (`TelemetryAvailable=False`) and hold the count.

1. Ask the store a few times for the age of the newest sample, with `nocache=1` in the address:
   [the query](predictive-scaling.md#the-query). The smallest answer is the delay.
2. If it is more than five seconds, write it into the query of every autoscaler, as an `offset` in all places of the counter:
   [the form for VictoriaMetrics](configuration.md#a-store-that-is-always-behind). Keep the correction with `lifetime`. The old operator can
   go on with the new query.

## A check before the switch (the CRD stays the same)

`/manager check` in the operator's pod says what could go wrong with an autoscaler in mode `Active`
([how to use it](user-guide.md#ask-before-the-switch-the-check)). It only reads. There is nothing to do for it.

## Forecasts may act without a switch in the chart (the CRD stays the same)

`operator.useCentralForecast` is `true` unless your values say otherwise; it was `false`. It concerns only autoscalers that set
`behavior.centralForecast`, and only days on which their evidence says that the forecast pays. From the first decision after the
upgrade on, such an autoscaler can ask for more pods:

- In `mode: Active` it adds them.
- In `mode: Recommend` its recommendation and its published number rise. **An HPA or KEDA that
  [reads this number](predictive-scaling.md#keep-it-and-give-it-the-forecast) then adds the pods**, although the operator writes
  nothing.

To go on without, write `operator: {useCentralForecast: false}` in your values before the upgrade. (`--reuse-values` keeps the
former default.)

## What the operator says and measures (the CRD stays the same)

- **Pods that are Ready within seconds count as measured starts.** The operator looks once a minute, and until now it counted only
  a start that it saw going on. An application that starts quickly never had the 20 measured starts that take the place of
  `behavior.startup.fallbackDelaySeconds`. When they are there, the forecast is judged with the measured time, from the recorded days.
- **The event `ScaledUp` names what asked for more pods**: "the forecast asks for 7, the measured rate for 5".
- **`status.lastPrediction`** is the time of the forecast in use with the statistical engine, too. After an upgrade it stood still at
  the last forecast of the older engine.
- **An autoscaler without `behavior.centralForecast`** says so: "no decision uses it, because spec.behavior.centralForecast is not
  set". The event about it is `NotTrusted`, of type Normal. It was the Warning `ForecastUnavailable`.
- **The operator's log names the CRD revision** that it found at every start.
- **A cluster with IPv6 addresses only** can run it. The forecasting service listened at IPv4 addresses only, and did not reach an
  API server at an IPv6 address.

## The chart's own certificate is valid for ten years (the CRD stays the same)

This is about `forecaster.tls.source: selfSigned`, the default. Nothing renews this certificate, and it was valid for one year. After
that the operator would have got no forecast any more, and decided by the measured rate alone. A new one is valid for ten years
(`forecaster.tls.selfSigned.validityDays`).

**An upgrade keeps the certificate that you have.** This prints its last day:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler get secret pa-predictive-autoscaler-forecaster-tls \
  -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -enddate
```

For a new one, delete this Secret right before the `helm upgrade`. Until both pods have loaded it, for two to three minutes,
decisions are made without a forecast.

## Several autoscalers at the same time (the CRD stays the same)

The operator decided for one autoscaler after the other, and all of them shared a short time for the answers of the metrics store
and of the forecasting service. With many autoscalers, or a slow store, some were not asked for: they held their count, or decided
without a forecast. Now eight are decided at the same time (`operator.workers`), and eight times as much time is set aside for the
answers. Fewer requests are left out, and with a very slow store some still are. How a count is decided stays the same.

- **Your metrics store** gets more queries at the same time: up to eight from the operator, where it was one, and usually as many from
  the forecasting service. While recorded days are loaded that is four more, and one for a day that is read again; at most it is 21,
  where it was five. Prometheus runs 20 at the same time by default and lets the others wait.
- **Your API server** gets the requests of eight decisions at the same time.
- **After a start of the forecasting service** the recorded days of all autoscalers are read in the background, four at a time.
  Before, each waited for a request of its own, and a request for another autoscaler could be refused meanwhile ("the service is at
  capacity").
- **A new alert**, `PredictiveAutoscalerRequestsUnanswered`, says when more than one of twenty requests is left out or gets no
  answer in time. It comes with the chart's other alerts, if you have them.
- **When the metrics store answers again** after it stood still or started again, every autoscaler that had no rate decides at once.
  Until now the count was held until the next interval.
- **To have what you had**, set `operator.workers: 1`.

[How many autoscalers](helm.md#how-many-autoscalers) one installation serves was measured with this version.

## An Argo Rollout as the target (CRD revision 12)

An autoscaler can now name its target in `spec.scaleTargetRef`, as an HPA does: a Deployment, or
[an Argo Rollout](configuration.md#an-argo-rollout). `status.targetKind` and `status.targetName` say which one it is.

**Your autoscalers stay as they are**: `spec.targetDeployment` goes on meaning the same. Before you apply the new CRD, check
`behavior.startup.fallbackDelaySeconds` (the last point below). The chart grants nothing new until you set
`operator.rbac.argoRollouts: true`.

- **Do you read `.spec.targetDeployment` in a script?** An autoscaler with a `scaleTargetRef` does not have it. The column
  `Target` of `kubectl get pa` shows the name from either field.
- **Three alerts have other words.** `PredictiveAutoscalerConflict` says "another replica writer has the same target".
  `PredictiveAutoscalerNotScaling` and `PredictiveAutoscalerScaleOutBlocked` also name what stops a Rollout. Their
  expressions and labels are the same.
- **Does a Deployment with an autoscaler become a Rollout?** [In this order](user-guide.md#a-deployment-that-becomes-a-rollout)
  there are enough pods all the time.
- **An older version does not know `scaleTargetRef`**, and scales nothing for such an autoscaler: [going back](#going-back).
- **The measured start times begin again, once.** Each start in `status.prediction.startup.starts` now has the UID of its pod.
  Those that a version with revision 11 wrote have none and are left out. Until the operator has watched 20 starts again,
  `behavior.startup.fallbackDelaySeconds` applies, so it should be
  [close to what your pods take](predictive-scaling.md#how-long-a-pod-takes-to-start). Without it the autoscaler has no forecast
  until then (`LeadInsufficient`). If it is much too long, an autoscaler without `behavior.centralForecast` goes on looking that
  far ahead afterwards, because its lead never gets shorter by itself.

## The pods of a forecast leave with it (the CRD stays the same)

This is about autoscalers with `behavior.centralForecast`. While the evidence keeps the forecast out, the scale-down headroom keeps, as a
rule, no pod that only a forecast has added ([the exceptions](configuration.md#decision-rule)). Until now it kept one for as long
as the demand did not fall, also for days on which the forecast was out. The report in the status,
`status.centralForecast.history`, shows from the next replay on what the operator does with both this rule and the limit of a day.
There is nothing to set, and the evidence stays.

## A forecast that costs too much today is out today (the CRD stays the same)

This is about autoscalers with `behavior.centralForecast`. While a forecast has cost more than it saved since midnight UTC, by more than
5 % of yesterday's replica-time, no decision uses it: `NoNetBenefit`, with the numbers in the message. It is in use again when it
has saved enough, and otherwise from the next day on that its evidence allows. Until now nothing ended a bad day before midnight.
There is nothing to set, and the evidence stays.

## A scale-down remembers ten minutes (the CRD stays the same)

`behavior.scaleDown.demandMemorySeconds` is 600 where an autoscaler does not name it, with either engine; it was 0. A scale-down
respects the highest rate of the last ten minutes. Short dips remove no pods any more, and after every peak the pods stay ten
minutes longer. For the former behaviour write `demandMemorySeconds: 0`. The evidence for a forecast belongs to these settings, so
it is collected anew once, from the days that your metrics store has.

**The pods can stay for longer than that.** The ten minutes begin again when the operator restarts, and when two measurements in a
row are missing, because nobody knows the rate of that time. A single missing measurement begins the last five minutes again. Where
one of these happens every few minutes, no pod is removed for as long as it goes on, however low the demand is. A lower
`maxReplicas` is not held back by missing measurements: the count goes down to it in the usual steps, the first one five to ten
minutes later. After a restart the first step takes ten minutes, so an operator that restarts more often than that does not lower
the count at all.

## The statistical engine is the default (CRD revision 11)

An autoscaler without `prediction.engine` and a chart without `forecaster.engine` now use `statistical`, which needs no
training. Until now they used the older engine, `legacyLstm`. It still works, but you have to name it, in both places
([its own page](legacy-engine.md)).

**With the new engine no forecast adds a pod until you allow it.** The older one did that without being asked. An autoscaler that had
its pods before the daily rise until now gets them after it, from the upgrade until you have [allowed the forecast](#allow-the-forecast).
So upgrade right after a daily rise, and not before one.

**Decide before you apply the new CRD.** The API server fills in defaults whenever it reads an object. An autoscaler
that was stored without the field therefore changes its engine at the moment the CRD is applied, and an operator of revision 4 or newer
that still runs follows. The service of the older engine has no forecast for it, so only the reactive rule scales it. A few
seconds later the operator's next status update stores the new engine in it. Applying the old CRD again does not undo
that. An operator older than revision 4 does not know the field: it goes on with its own forecasts until it is replaced.

1. **List your autoscalers, and keep the output.** `<none>` under `ENGINE` means that the field is missing. `<none>`
   under `EVERY` too means that the autoscaler has no `prediction` at all:

   ```sh
   kubectl --kubeconfig <file> --context <context> get predictiveautoscalers.autoscaling.devkuban.com -A \
     -o custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,ENGINE:.spec.prediction.engine,EVERY:.spec.prediction.updateIntervalSeconds'
   ```

   **Is the new CRD there already?** Then every one with a `prediction` has an engine. This lists those in which nobody
   wrote it:

   ```sh
   kubectl --kubeconfig <file> --context <context> get predictiveautoscalers.autoscaling.devkuban.com -A -o json --show-managed-fields | jq -r '.items[]
     | select(.spec.prediction.engine == "statistical" and all(.metadata.managedFields[]; .fieldsV1["f:spec"]["f:prediction"]["f:engine"] == null))
     | "\(.metadata.namespace)/\(.metadata.name)"'
   ```
2. **To keep the older engine**, write it into each of these, and into the file that it comes from. A CRD older than revision 4 does not
   have the field: then do it right after the new one is applied.

   ```sh
   kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type=merge -p '{"spec":{"prediction":{"engine":"legacyLstm"}}}'
   ```

   Is there no `prediction` at all in it? Then write
   `{"engine":"legacyLstm","updateIntervalSeconds":60,"leadTimeMinutes":20}`: that is what it runs with, and the old CRD
   would fill in 300 and 15.

   In `my-values.yaml` it is `forecaster: {engine: legacyLstm}`.
3. **To take the new one**, in `my-values.yaml`:
   - Name its image (`images.statisticalForecaster`), and remove `training.targets`. What you set for the older service's volume and
     resources does not count for this one.
   - Without a default storage class in your cluster, set `forecaster.statistical.persistence.storageClass`. For more than eight
     autoscalers, raise `forecaster.statistical.maxAutoscalers` ([what to raise with it](helm.md#how-many-autoscalers)).
   - **Only with `forecaster.persistence.retain: false`:** the upgrade then deletes the volume with every trained model. If you may want
     to go back, keep it by hand:

     ```sh
     kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler annotate pvc pa-predictive-autoscaler-models helm.sh/resource-policy=keep
     ```
4. **Go on with [the steps of every upgrade](#every-upgrade)**: the images, the values, the CRD, the release.

### Allow the forecast

After the upgrade: a CRD older than revision 10 does not know `centralForecast`, and revision 10 takes it only from an autoscaler that
names the statistical engine. An autoscaler needs two numbers of yours:

```sh
kubectl --kubeconfig <file> --context <context> -n shop patch pa web-pa --type=merge \
  -p '{"spec":{"prediction":{"updateIntervalSeconds":60},"behavior":{"startup":{"fallbackDelaySeconds":60},"centralForecast":{"shortageCost":120}}}}'
```

- **`fallbackDelaySeconds`**: [how long a pod takes to start](predictive-scaling.md#how-long-a-pod-takes-to-start).
- **`shortageCost`**: [what a missing pod costs](predictive-scaling.md#what-a-missing-pod-costs).
- **`updateIntervalSeconds: 60`** belongs into the same change: the old CRD has stored 300 there, and with that the API server refuses
  `behavior.centralForecast`.

With four whole days of the counter in your metrics store the forecast is in use about two minutes later: `PredictionReady` says
`NetBenefit`. [Predictive scaling](predictive-scaling.md) explains the rest, and what to do when it says something else.

**An autoscaler that shall go on without a forecast needs nothing.** It scales by the measured rate, and `PredictionReady` says why no
forecast is used. With `prediction.enabled: false` its status says that this is what you want.

### What stays and what goes

- **The upgrade deletes the CronJobs of the trainings**, with all their Jobs and logs, and ends a training that is running.
- **The volume with the trained models stays**, unused, and costs its size. When you are sure that you do not go back, delete it. That
  deletes every trained model:

  ```sh
  kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler delete pvc pa-predictive-autoscaler-models
  ```
- **Settings of the older engine** (`prediction.leadTimeMinutes`, and in the values `forecaster.resources`, `forecaster.persistence` and
  `training.resources`) have no effect any more. You can remove them.

**If the upgrade fails**, for example because an image cannot be pulled or the volume finds no storage, delete the
forecasting service's Deployment before you upgrade again, whichever engine you then choose. Helm 3 compares with the
last upgrade that worked, so it would leave parts of the failed one in it. The volumes stay:

```sh
kubectl --kubeconfig <file> --context <context> -n predictive-autoscaler delete deployment pa-predictive-autoscaler-forecaster
```

**What `helm upgrade` does with `forecaster.engine`:**

- With `-f my-values.yaml`, without any values, or with `--reset-then-reuse-values`, the new default applies: the
  statistical service replaces the older one, unless your values name that. `engine:` with nothing behind it, or `null`,
  names none. If your values still have `training.targets`, the chart refuses, and the release stays as it is.
- With `--reuse-values` the release keeps every value it has, also the defaults of the chart it was installed from. So
  the older engine stays, for this one upgrade: the next one without the flag takes the new default. An empty `engine:`
  among the values of the release is refused here, because it does not say which engine runs: name one. An empty `engine:`
  in the command itself, in a file behind `-f` or as `--set forecaster.engine=null`, names none either: the statistical
  service then replaces the older one. An autoscaler that
  names no engine is a statistical one all the same, and gets no forecast. `PredictionReady` and `ForecastAvailable`
  then name the two engines, or, for an autoscaler without `behavior.startup`, ask for a start time and name the older
  engine. Name the engine in the autoscaler or in the values.

**What else changes for an autoscaler that is already there:**

- **Its query may be an older form.** With VictoriaMetrics it reads too much after every scaling, up to twice as much during a rollout.
  Without the guard it reads too little when the store is behind. [The present forms](predictive-scaling.md#the-query) do neither.
- **It keeps its 300 seconds** (`EVERY` in your list). The old CRD wrote `updateIntervalSeconds: 300` into every
  autoscaler with a `prediction` that left it out, so it goes on deciding every five minutes, with or without a
  forecast. Write `updateIntervalSeconds: 60`, the default of every new one. To apply your file again without the field
  does not take the 300 away.
- **One that already names `engine: statistical`** gets the new defaults for what it leaves out: `sampleIntervalSeconds`
  60 (was 300), `families: [seasonalNaive]` (was both) and `minLeadSeconds` 600 (was 0). Its evidence was about the old
  values and starts again. Write the old values out to keep it. Otherwise, with enough recorded days, the evidence is
  there again within two decisions, and in Active mode the forecast may then act, also where it was out until now. To
  read the evidence first, set `mode: Recommend` before you upgrade.
- **One with the values that the guide's example had** (`families: [seasonalNaive]`, `sampleIntervalSeconds: 60`,
  `updateIntervalSeconds: 60` and `minLeadSeconds: 600`) has exactly the new defaults. It keeps its evidence, and these
  four lines and `engine: statistical` can go. So can the example's `behavior.scaleDown.demandMemorySeconds: 600`, which is
  the default now, too.
- **The statistical engine takes fewer settings.** `historyDays: 1` or a `horizonMinutes` above 60, which the older
  engine accepts, stop its forecasts: `PredictionReady` says `SettingsInvalid`, and the reactive rule goes on.
- **`status.prediction.decisionIntervalSeconds`** is new. It says how often the autoscaler decides.

**To an older version:** [going back](#going-back).

## Central forecast, preview (CRD revision 10)

Revision 10 adds `spec.behavior.centralForecast` and `status.centralForecast`: a forecast's central value may raise a
decision, on days for which the operator's own evidence says that it pays
([configuration.md](configuration.md#central-forecast-preview), step by step in
[predictive-scaling.md](predictive-scaling.md)). Apply the CRD before the operator, as for every revision: an older one
would drop these fields, so the operator waits, unready, until revision 10 is installed. Revisions 7 to 9 were previews of
it: a cluster that ran one of them begins its evidence anew.

Nothing changes for an autoscaler that does not set `behavior.centralForecast`. For one that does:

- **The API server accepts it only** with `prediction.engine: statistical`, and with `prediction.sampleIntervalSeconds` and
  `prediction.updateIntervalSeconds` of 60 (up to 120 each). From revision 11 on these are the defaults, and only another
  value is refused.
- **No decision uses it** while the operator is installed with `operator.useCentralForecast: false`, which was the default at
  first. The evidence is only collected and published then.
- **It can act within minutes.** The demand that your metrics store already holds is the evidence. So with
  `spec.mode: Active`, `prediction.families: [seasonalNaive]`, which is the default since revision 11, four complete UTC days
  in the store and an operator that is released for it, a central forecast that paid for itself on these days raises the
  replica count from the decision after the first forecast on, usually the third. The limits are the predictive-extra cap (2
  replicas or 50 % by default) and `maxReplicas`. To read the report first, set `spec.mode: Recommend`.
- **It needs `prediction.families: [seasonalNaive]` and `prediction.historyDays` of 9 or more** (14 when absent). With other
  values the recorded demand cannot be judged, the forecast is not used, and the message says so.
- **The forecasting service needs this release too** (`POST /v2/history`). With an older one there is no evidence, and the
  message says so.
- **The look-ahead comes back after a slow start.** Without `behavior.centralForecast` it keeps the longest value it ever
  had, as before.
- **Check `behavior.startup.fallbackDelaySeconds`** before this upgrade: the starts that the operator has measured were not
  published until now, so the forecast is judged with this value until the new process knows 20. It should be [close to
  what your pods take](predictive-scaling.md#how-long-a-pod-takes-to-start).

## Steps down after a forecast, and the minute of a decision (behaviour change)

- **Pods that a forecast asked for no longer go with the first decision without one.** This holds for every autoscaler,
  whatever its engine. After a peak, when the count was already above what the forecast asked for, a missing forecast could
  remove pods that it had wanted a minute before. No step now goes below the highest count that a decision of the last five
  minutes asked for within the present `maxReplicas`. After that the pods go step by step, so a wrong forecast can cost more
  than five minutes. And the five minutes for which the need must stay below the count start again after a time without
  decisions, as with an invalid query or a missing Deployment. The ledger and `predictive_autoscaler_decision_action` have a
  new action, `hold_recent_decision`, for what was asked for.
- **Decisions of engine `statistical` now start at the multiples of the decision interval.** With
  `prediction.updateIntervalSeconds: 120` on a grid of 60 seconds these are the even minutes.

## Statistical engine: the history is read once, short gaps are bridged (no new CRD revision)

This concerns every autoscaler but those with `engine: legacyLstm`.

- **Much smaller queries.** The forecasting service read the whole history again for every request: 20,160 points a
  minute with 14 days and a 60-second step. It now keeps the history in memory, reads each day again once a day (every
  hour while points are missing in it), and otherwise asks only for what is new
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
  forecast](configuration.md#central-forecast-preview) is the operator's own and has nothing to do with it.
- **`PredictionReady` shows the forecasting service's own reason** when the service cannot answer:
  `HistoryInsufficient`, `StateUnavailable`, `LeadInsufficient` or `IdentityMismatch`. Until now all of them were
  `DataUnavailable`. If you have alerts or dashboards of your own on
  `predictive_autoscaler_condition_reason{type="PredictionReady"}`, check them.

**To an older version** of the forecasting service: [going back](#going-back), step 5.

## A target that cannot serve is not scaled down (behaviour change)

In Active mode a scale-down is now held while a quarter of the target's pods or more have lost readiness, and while some
are not Ready and the Ready ones are no more than the measured rate needs
([configuration.md](configuration.md#decision-rule)); earlier versions followed the collapsed rate down to `minReplicas`.
A replica write that fails is decided again after 15 seconds instead of at the next decision. With a demand memory, a gap
in the measurements starts its time again, as an operator restart does. Metrics queries now also ask Thanos Query to fail
rather than answer partially. `ScaleDownReadiness` and `ScalingLimited` are new conditions. No CRD change.

## Demand memory for scale-down (CRD revision 6)

Revision 6 adds `spec.behavior.scaleDown.demandMemorySeconds` (off by default at first): a scale-down then respects the highest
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
(`[seasonalNaive, statistical]` when unset, from revision 11 on `[seasonalNaive]`, which has no E1-product as a
candidate; seasonal-naive is always required). Apply the CRD before the operator, as for every revision: an older CRD
would prune the field and silently widen a naive-only autoscaler, so the operator waits, unready, until revision 5 is
installed. Nothing changes for an autoscaler that does not set it.

## Forecast contract v2 settings (CRD revision 4)

Revision 4 adds the statistical engine's settings (`spec.prediction.engine` and the keys after it), the startup budget
(`spec.behavior.startup`) and `status.prediction`. Apply the CRD before the operator, as for every revision (the
operator waits, unready, on an older one). It changed nothing for autoscalers without `engine: statistical`. Since
revision 11 that is the default ([above](#the-statistical-engine-is-the-default-crd-revision-11)).

An autoscaler switched to `engine: statistical` needs a startup budget for its forecasts to count: set
`spec.behavior.startup.fallbackDelaySeconds` to the time from scale-out to Ready that nine of ten of your starts need.
The operator uses what it measures itself once it has seen 20 starts within seven days, which an application that is scaled a
few times a day does not reach. It also reads the target's ReplicaSets and pods (`get`/`list`) to measure starts
and to report `ScaleOutBlocked`. The chart grants these with a new role, `pa-predictive-autoscaler-operator-targets`, bound like the
write role (only in `operator.watchNamespaces` when set); the plain manifests in `k8s-manifests/` grant them
cluster-wide. Where they are not granted it reports `PodsUnreadable` and uses only the configured budget. Switching back
(`engine: legacyLstm`) returns to the v1 path; `status.prediction` and `PredictionReady` are removed.

## capacityPerReplica replaces the hidden defaults (CRD revision 3)

**What changed.** The per-replica capacity is now `spec.metrics.requests.capacityPerReplica`: the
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

1. **Apply the new CRD**, as in [every upgrade](#every-upgrade). The operator that still runs accepts it. Leave every `targetRPS` in
   place.
2. **Before you upgrade the release, list the autoscalers without any capacity.** Today they run on the hidden defaults; after the
   upgrade they hold:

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

**To an operator older than this change:** [going back](#going-back). Without `targetRPS` it leaves one pod where you need many.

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

It installs the [older engine](legacy-engine.md), which is the one the legacy install had. It uses the namespace
`predictive-autoscaler`, prefixes every name with `pa-` (the ClusterRole and its binding included), points the operator
at its own forecasting service, and leaves cold start off. The two operators also elect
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
  - It writes `prediction.engine: legacyLstm` into each replacement. That is the engine of the legacy install and of the
    overlay above. After the migration you can [change to the default engine](legacy-engine.md#8-change-the-engine),
    which needs no training.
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
