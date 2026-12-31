# Limitations (current version)

This is a research prototype that has run only in test environments with synthetic, generated load. It is not
production-ready. Known limits, most important first:

1. **Holds during metrics outages.** Without a measured request rate the operator holds the current replica count (see
   configuration.md, Decision rule), so a real load change during a monitoring outage is not followed until metrics return.
   Only the bounds are still enforced. There is no scale-to-zero: a target at 0 replicas is paused, not managed.
   The count is also held while the store is behind or the request counter has disappeared, if the query has its
   [guard](configuration.md#the-request-rate-query). The guard does not notice a store that is less than two scrape
   intervals behind, or one that has only some of the pods: the rate then reads too low, and pods are removed. For the
   second there is [a guard that counts the pods](configuration.md#a-guard-that-counts-the-pods).
2. **Only known scalers are detected.** In `Active` mode the operator refuses to scale while one of these has the same
   target: an HPA, an unpaused KEDA ScaledObject, or another Active PredictiveAutoscaler. It does not detect other
   writers (CI jobs, `kubectl scale`, GitOps applying `replicas`), and the check is not atomic. A write is refused if
   the replica count changed after the decision (see coexistence.md).
3. **One request-rate series per workload.** The `istio` preset needs Istio sidecars. Other sources need a `prometheus`
   query, restricted to `{{ .Namespace }}` and `{{ .Name }}` substitutions, that returns exactly one series in requests
   per second, or in [messages per second](workers.md) for an application that takes its work from a queue. CPU and memory
   are not supported. Active mode needs the HPA removed, and after that
   nothing reacts to CPU: a release that makes each request more expensive gets no more pods until `capacityPerReplica`
   is measured again. An HPA that has to go on reacting to CPU can stay and
   [get the forecast as one more metric](predictive-scaling.md#8-when-you-have-an-hpa-or-keda).
4. **As a rule, one decision a minute.** The operator decides every `prediction.updateIntervalSeconds`, rounded up to the forecast's
   grid: 60 seconds by default, and not less. Only when the store answers again, or a write has failed, does it decide sooner. An HPA
   looks every 15 seconds by default. So a sudden rise that no forecast knows can be answered most of a minute later here. When your
   pods cannot take that, keep spare capacity (a lower `capacityPerReplica` than you measured, or a higher `minReplicas`), or keep an
   HPA, leave the autoscaler in Recommend mode and [give the HPA the forecast](predictive-scaling.md#8-when-you-have-an-hpa-or-keda).
5. **No cloud request signing for the metrics store.** A bearer token, basic authentication, plain headers and a
   private CA work (helm.md). Amazon, Google and Azure managed Prometheus sign requests or use short-lived cloud
   credentials: they need a signing proxy in front. Client certificates (mutual TLS) are not supported.
6. **Deployments and Argo Rollouts only.** StatefulSets and other kinds with a scale subresource are not supported. A
   Rollout has limits of its own ([all differences](configuration.md#an-argo-rollout)):
   - No pod start is measured in the middle of a release, and a finished one begins the measurements anew. A workload that is
     released often seldom has 20 of them, and then the configured `fallbackDelaySeconds` applies.
   - While a canary is halted, or a version that was given up still gets requests, the count stays as it is
     (`ReleaseHold`): Argo's controller could not end the release with a new one. Nothing stops an HPA from writing one.
   - While the count rises faster than the pods start, a release does not get through, and neither does the way back to an
     older version. Argo's controller forgets a promotion of a blue-green release that comes while its preview gets pods.
   - After the abort of a blue-green release the failed version keeps the service until every pod of its own is Ready. With
     `abortScaleDownDelaySeconds` above 0, as by default, Argo's controller can remove these pods before that, and then nobody
     is behind the service. With 0 they stay, but the service goes back for certain only when you put the stable pod template
     back. The operator reports it in Active mode only, and does nothing about it.
   - It was tried with the controller of Argo Rollouts v1.10.1 on a test cluster (kind, Kubernetes 1.35) and with waves of
     generated requests: canaries without a router and with the one for NGINX Ingress, blue-green releases, an HPA beside
     it, and the move from a Deployment. A test client divided the requests as the Ingress of the canary says. Not tried:
     NGINX or any other router itself, Istio's subsets, the `istio` preset and mirrored requests with a Rollout, the alerts
     about one, KEDA on a Rollout, other versions of Argo Rollouts, and a real application.
7. **The forecast knows a daily pattern only** (a preview; it raises a decision only of an autoscaler that sets
   `behavior.centralForecast`). It is yesterday's traffic at the same time: Monday is predicted from Sunday and Saturday from
   Friday. With quiet weekends it adds nothing on Monday, and on Saturday it can add pods nobody needs. Holidays, trends
   and single events are not known. The reactive rule applies on all these days. `prediction.predictiveExtra` limits the
   pods a wrong forecast asks for. While it has cost 5 % of a day's pod time more than it saved since midnight UTC it is out,
   and after a day on which it lost more than 1 % it stays out for a day. The pods that it has added leave some minutes after
   that. While they are not Ready they hold the scale-down, and those that the headroom covers can stay when something else
   has had a say in the count, such as a restart of the operator ([what can](configuration.md#decision-rule)). The check
   compares calculated pod counts, not latency, and the method was tuned offline on public traces; it is not validated for
   any release. How to use it: [predictive-scaling.md](predictive-scaling.md).

   **What the check does not see** ([the rules](configuration.md#central-forecast-preview)):
   - A Deployment that is at 0 replicas for more than a tenth of every day never collects evidence, so its forecast is never
     used. One that is at 0 from Friday evening to Monday morning, in UTC, uses it from Wednesday to Friday at most.
   - An outage that nobody saw is low demand in the recording, and can make the forecast look better than it is: one before
     the autoscaler existed, one while the operator was away, or one that the readiness of the pods does not show, such as a
     broken ingress. What is recorded in one that the operator saw can only keep the forecast out.
   - Until the operator has watched 20 pod starts within seven days, since the last release of the workload, the configured
     `fallbackDelaySeconds` counts as the start time for all days. With fewer starts it always does. A value that is far too
     high can let in a forecast that does not pay.
   - The recorded days are replayed as if every forecast had come in time. When some do not come, the forecast saves less
     than that. The operator's own comparison keeps it out only after a day on which it lost more than 1 % that way, or on
     the same day after 5 %.
   - Before a rise a forecast only costs, and it saves when the demand is there. With pods that take about half an hour to
     start, and one steep peak a day on a low base, that can reach the 5 % just before the peak. The forecast is out then
     when it would help, and the evidence goes on saying that it pays.
   - With more than about sixteen outages a day fewer than three days are left as evidence, and the forecast is not used.
   - Where the query or the settings allow no replay there is no evidence, and the forecast is not used.
8. **History first.** The first forecast needs one day of requests in your metrics store, and a forecast may act only
   after about four days have been recorded. A new workload is scaled by the reactive rule until then. A Prometheus
   without a volume loses this history when its pod is replaced. The forecasting service remembers what it has read, but
   a query that is new to it begins from nothing then.
9. **Single forecasting replica on a ReadWriteOnce volume:** it is a single point of failure (the operator falls back to
   the reactive rule when it is down).
10. **Operator state in memory:** the stabilization timers, the demand memory and the forecast cache are lost on restart
    and when leadership moves to another instance. Scale-down holds restart conservatively (see Configuration: a fresh
    state is held as if a scale write had just happened, at least 10 minutes before a scale-down), but forecast-dependent
    decisions may differ from an uninterrupted run.
11. **Permissions and authentication outside the chart:** the Helm chart gives each component its own least-privilege
    service account, NetworkPolicies, and TokenReview authentication over TLS between the operator and the forecasting
    service (helm.md). The plain manifests in `k8s-manifests/` still share one broad role and run the forecasting
    service without authentication.
12. **Silent configuration mistakes:** ignored CRD fields (CPU, memory, resources, container); see configuration.md.
    A missing per-replica capacity is no longer silent (it holds and reports `CapacityConfigured=False`), but admission
    does not require one yet.
13. **The older engine, `legacyLstm`** ([its page](legacy-engine.md)), has limits of its own:
    - **One training per autoscaler.** The training CronJob trains for one PredictiveAutoscaler (`TRAINING_TARGET`), on
      its compiled query. A workload without a model gets no forecast (422) and runs reactive-only. Models are keyed by
      namespace and name. Models from earlier versions carry no query provenance and must be retrained after an upgrade.
    - **The trainer must run on the forecasting service's node**, unless the model volume is `ReadWriteMany`.
    - **`metrics.requests.enabled` is `false` when it is not set**, and then it never forecasts.
    - **A heavy footprint.** The forecasting image includes TensorFlow (about 1 CPU / 1 GiB requested); the neural
      component has not shown a consistent advantage over the seasonal pattern in the evaluations so far.
14. **The upper bound of a statistical forecast is eligible in one validated configuration only** (without
    `behavior.centralForecast`), and not before its release gates pass: the defaults, a 60-second grid, a 60-second
    update interval, a 600-second lead, the 90 % target and the seasonal-naive family alone, with default calibration
    and trust settings. Any other grid, lead, target or family set is forecast and scored but stays reactive
    (`ConfigurationNotValidated`): at shorter leads the trust rules either demoted a correctly calibrated forecast too
    often on autocorrelated noise or detected a bad one too slowly, and nothing else has been validated. The rules'
    thresholds are computed under one stated model of the misses and qualified by simulation on named noise models; they
    are not a guarantee for real traffic, they need about 10 hours 40 minutes (64 windows) to detect a bound that misses
    40 % of the time, and they do not detect a mild sustained undercoverage. The calibration itself is not validated for
    workloads that idle at or near zero (user guide, section 11: coverage about 80 % instead of 90 % at low discrete
    load in the acceptance simulations).
15. **No published images, chart or releases yet:** the chart is installed from the source tree (helm.md); images are
    built from source (getting-started.md).

The plan to address these is tracked by the maintainers; items 1–2 come first.
