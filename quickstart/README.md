# Local quickstart

Run the source Helm chart on its own kind cluster. It uses a tiny Python HTTP application, a request generator and
a single-node VictoriaMetrics store implementing the Prometheus query API. No Istio, KEDA, registry or lab access is
required. API authentication, TLS and the chart's NetworkPolicies stay enabled. kind v0.33+ provides policy enforcement.

Install Docker, kind v0.33+, kubectl, Helm and Python 3. Allocate at least 6 GiB memory and 15 GiB free Docker disk.
The script builds local images from this checkout; the first build and its downloads can take several minutes. Only
`--synthetic-history` needs the large TensorFlow image. To reuse known local images, explicitly set both
`OPERATOR_IMAGE` and `FORECASTER_IMAGE` to `repository:tag` references.

There are three ways to run it, each on its own cluster:

| Command | What it shows | Time |
|---|---|---|
| `quickstart/kind.sh up --predictive` | **pods that are added before the demand**, beside the same application without a forecast | about 30 minutes |
| `quickstart/kind.sh up` | a plain install, recommendations, then reactive scaling | about 5 minutes |
| `quickstart/kind.sh up --synthetic-history` | the older engine, `legacyLstm`, which trains a model | up to 35 minutes |

## Pods before the demand

```sh
export PA_QUICKSTART_STATE="$HOME/.local/state/pa-predictive"
quickstart/kind.sh up --predictive
quickstart/kind.sh active
quickstart/kind.sh compare
quickstart/kind.sh stop
quickstart/kind.sh down
```

`up` takes about five minutes, and both autoscalers start in Recommend mode. `active` lets both scale their application.
`compare` shows what each of them did in every traffic wave so far: repeat it later. Keep the computer awake meanwhile. When
it has slept for more than three minutes, the forecast stays out until the second midnight UTC after that.

Nothing is trained: the forecast is the demand of one day earlier. Two copies of one small web application get the same
requests at the same moments. One pod serves about 40 requests a second and no more, a new pod needs 45 seconds before
it is ready, and twice an hour the demand jumps from 15 to 140 requests a second for eight minutes. The two autoscalers
are the same except for one block, `behavior.centralForecast`:

- `web-reactive` scales on the measured request rate. It notices the jump when it has happened, and until the new pods
  are ready requests wait or fail.
- `web-forecast` may also act on yesterday's demand at the same time, so its pods start about four minutes earlier.

A new cluster has no past, so the script first writes nine days of **generated** history with the same demand. The
operator then replays those days with and without the forecast and uses the forecast only because it paid; `up` waits
until that is decided and prints the result: on how many days it would have been allowed, and what it would have saved. The first wave comes about 14 minutes after the installation. `compare`
counts failed and slow requests as the client saw them, the pods that were ready when the wave began, and the pod time
each copy used. `compare --check` waits for the next complete wave and fails unless the forecast's pods were there
first.

The demand is made to repeat every day, which is what a daily forecast needs. This proves that the parts work together
on such a demand. It does not say how much a forecast would help your service; for that, let the operator replay your
own history in Recommend mode ([predictive scaling, step by step](../docs/predictive-scaling.md)).

## Fresh install

From the repository root:

```sh
quickstart/kind.sh up
quickstart/kind.sh status
```

The workload starts at one replica. The generator sends about eight actual requests per second, and the scraper
imports each replica's request counter every 15 seconds. The PA query sums per-pod rates, with `origin="demo"`.
`capacityPerReplica: "4"` is a demonstration capacity, not a measured throughput limit. The operator recommends at least two
replicas while **Recommend leaves the Deployment at one**. `ForecastAvailable=False` is expected: the forecast is the
demand of one day earlier, and this cluster is new. Until then the recommendation comes from the measured rate.

```sh
quickstart/kind.sh active
quickstart/kind.sh stop
```

`active` explicitly allows this demo's operator to write `/scale`. `stop` returns to Recommend and retains the current
replica count.

`active` waits for the applied count to match the calculation and for all demo replicas to become Ready. This fresh
path demonstrates reactive scaling. It does not pretend a forecast already exists.

## The older engine

`legacyLstm`, a neural network, needs a training for every autoscaler ([its own page](../docs/legacy-engine.md)). This
run names it in the values and in the autoscaler. Use a different private state directory for a separate cluster:

```sh
export PA_QUICKSTART_STATE="$HOME/.local/state/pa-synthetic"
quickstart/kind.sh up --synthetic-history
quickstart/kind.sh active
quickstart/kind.sh status
quickstart/kind.sh stop
```

This option imports eight days of a generated daily request cycle (5–15 requests/s), continues that generated signal
and changes the PA query to `origin="synthetic"`. The HTTP workload still exists, but its request counter is not the
signal in this mode. The script runs the real trainer for two demonstration epochs, verifies a fresh forecast in
Recommend mode without changing replicas, then lets you opt into Active. Training can take several minutes; the
bounded training wait is 25 minutes and a forecast refresh can take up to seven minutes. The scheduled retraining
interval is six hours. Two epochs demonstrate the pipeline, not a production training recommendation.

Generated history proves installation, publication, authenticated inference and the scaling loop. It says nothing
about accuracy, latency, cost savings or real workload performance.

## Inspect and remove

The script prints the private kubeconfig path and unique cluster context. For manual inspection, pass both
explicitly; it never updates `~/.kube/config`. State defaults to
`$HOME/.local/state/predictive-autoscaler-quickstart` (or `$XDG_STATE_HOME/predictive-autoscaler-quickstart`). Use the
same `PA_QUICKSTART_STATE` for all commands on a run. `status` shows conditions, replica counts and last forecast.

```sh
quickstart/kind.sh down
```

This deliberately deletes **only the recorded local cluster**, including its metrics and volumes. The script
checks its saved Docker node identity; other clusters and images are kept. State and diagnostic logs remain private
in the state directory. Choose a new state directory for a new run. Existing state is never overwritten or adopted.
An installation failure leaves its cluster for inspection. The script prints the pods, the autoscalers and the last
lines of the operator's and the forecasting service's logs; look also at `last-check.log` and the pod events.
No automatic broad Docker prune or cleanup runs. If kind fails before any node can be recorded, inspect the printed
unique name with `kind get clusters` and Docker before manually removing that failed run.

For your own workload and metrics, use [getting started](../docs/getting-started.md). For full security, persistence,
upgrade and uninstall checks, run `make smoke` on another disposable cluster: it installs the older engine, with a
training. This quickstart is the shorter user path.
