# C2.8 evaluation fixture and harness

Offline code for the C2.8 study. Its manifest and its plans are kept outside this repository; "manifest section N" below
refers to them. `prodcluster` ("prod") is the name of the author's own test cluster at home, not a production environment.
Nothing here runs an experiment, deploys to a lab cluster or produces C2.8 evidence by itself. The executor uses it under a
locked run-lock and the change gates of manifest section 11.4.

| Path | What it is |
|---|---|
| `fixture/` | The HTTP fixture: one binary in three modes. `server` is the workload: fixed CPU work, a fixed response, a bounded queue, a measured startup delay and `/ready`, `/metrics`. `ingress` counts offered demand per target before the target can reject it, with a 2 s timeout and no retries (a connection attempt to an upstream is bounded by the same timeout, so attempts to an address that never answers cannot pile up after their requests have ended); with `ROUTING=endpoints-rr` (what every evaluation and calibration rendering sets) it sends each request to the next READY pod of the target in a strict per-request round-robin, discovered by a namespaced LIST + WATCH of the target Services' EndpointSlices (`endpoints.go`: per-pod dispatch counters, endpoint-set generation and ready count, discovery errors, last-sync age and a stale flag; a stale discovery keeps the last known set and says so), instead of through the Service ClusterIP, where the cluster balances per kept-alive connection. `ROUTING=service` (the binary's default, no API access needed) is the earlier behaviour. `tcpproxy` is the evaluation-owned metrics and forecast routes, with scheduled outages. `Dockerfile` builds a static, non-root image. |
| `load/c28.js` | The k6 open-loop generator (ramping-arrival-rate, one request per iteration), driven by a plan from `python -m c28 plan`. |
| `load/c28-demo.js` | The demonstration's continuous generator (k6; a NEW script, the two above stay pinned): one single-VU scenario per target runs an event loop that times arrivals against wall-clock time from ONE recorded origin and sends them asynchronously (open loop, targets independent), follows a FINITE schedule of 28 predeclared days (one table row and one seed per day, never repeated or wrapped), resumes at the current position after any restart, and writes one JSON record per target and minute. See "The demonstration stage" below. |
| `load/c28-calibrate.js` | The k6 script of the S5a capacity calibration (`staging/calibrate.py`): settle and measure scenarios at one constant arrival rate, per-scenario counts and latencies in the pod's termination message. |
| `harness/c28/` | `render` (fixture, ingress with its namespaced EndpointSlice-reader ServiceAccount/Role/RoleBinding, routes, quota and the five arms for both startup profiles, with an exclusive-writer audit, a sidecar-free audit, an RBAC least-privilege audit and the residency budget), `schedule` (programs, k6 plans, fault timetable, the frozen session order), `runlock`, `collect` (hashed evidence bundle), `reduce` (per-window metrics), `score` (paired day-block bootstrap, Holm correction, the section 8 classification), `inject` (the guarded quota fault). `frozen.py` holds every value the manifest freezes. |
| `trace/` | PROPOSAL (draft contract v2, pending Codex review): the pre-declared selection and transformation of the Azure Functions 2019 trace (CC BY 4.0) for a separate public-trace demonstration. Not part of C2.8 scoring and no replacement for the manifest's ordinary warm-up. `azure_functions_2019.py select|prepare|plan|rules` (standard library, one file, run with `python -I`): each stage checks the reviewed sha256 of its input and records the hashes it was built from (source, selection, prepared, plan), validates schema, membership, length and transformation consistency, and never overwrites an output. `plan` emits exactly the `c28-k6-plan/v1` that `load/c28.js` accepts (kind `trace-demo`), one constant rate per trace minute, so each minute's scheduled count equals its intended count; `tests/c28js_loader.js` runs the real `c28.js` validator on it under node. Generated requests are "derived from per-minute invocation counts", never real arrival timestamps or real traffic. `k6_points.py` sums k6 counter samples into per-minute "metric-point buckets" anchored to a declared scenario start (emission/completion time, so not dispatch or ingress receipt times). It never runs a forecaster. |
| `params/` | `kind-demo.json` and `demonstration.template.json` for the demonstration stage (no `c0_rps`, HPA target or KEDA setting). `kind-smoke.json` for the kind smoke. `prodcluster.template.json` lists what the run-lock must resolve; it cannot be rendered until every placeholder is replaced (the calibrated fixture resources and the W/S residency inputs included). |
| `smoke/kind.sh` | The kind smoke (a host with docker and kind), on its own cluster and kubeconfig only. `--render-only` renders and audits offline; `scripts/verify.sh` runs that mode. `--images images.json` runs the exact reviewed digests of a `c28-images/v1` file (pulled by digest, no build) and fails on any other running image. `--shadow` (with or without `--images`) installs the release as the S3 shadow install runs it (`operator.rbac.scaleWrite: false`, the forecast ledger on) and adds checks S1–S5: the live scale rule is `get` only; the API server's authorizer answers no to `update` and `patch` (yes to `get`) on `deployments/scale` for the operator's ServiceAccount, asked without a name and for the Deployment name of every PredictiveAutoscaler target (a grant restricted by `resourceNames` answers only the named question), an error counting as unproven, never as no; and no RoleBinding or ClusterRoleBinding of the cluster that names that ServiceAccount, its username or one of its groups, whatever its labels, resolves to a rule that may write a scale subresource. S1 then tests itself: a Role without the release's labels granting `update` on `deployments/scale` for one named target, bound to the operator's ServiceAccount, must make it refuse, and after the Role and RoleBinding are deleted it must pass again, all before any load. Under a second accelerated load a Recommend arm recommends at least 4 replicas while its Deployment keeps 2 replicas and its generation, with `ScalingActive=False/RecommendMode` (an unavailable forecast is expected and only reported); the operator log has no `deployments/scale` line at any time and no `forbidden` line up to the point before the quota check (check 6), after which the only `forbidden` lines allowed are the smoke's own quota denial as the operator's ScaleOutBlocked event quotes it (`pods … is forbidden: exceeded quota: c28-fixture-quota`), counted separately and reported, any other failing; the ledger advances and holds only `recommend` decisions; and at the end no autoscaler left Recommend or records a write. `--render-only --shadow` renders the chart with and without the shadow values (`helm template`, no cluster) and self-tests those checks' classifiers, the name-restricted outside grant included; `scripts/verify.sh` runs it where helm is installed (always in CI). |
| `smoke/kind.sh --shadow` checks S6 to S8 (2026-11-13, for the r3 images) | S6: one more Recommend autoscaler, rendered by the demonstration stage at its validated profile (explicit 60/60, minimum lead 600 s, `[seasonalNaive]`, default trust and calibration) on a target of its own, must resolve to that profile with a resolved lead of 600 s, and the forecast service must have answered for it with a history or data reason (an issued, untrusted forecast, or the service's own 503 body with `HistoryInsufficient` or stale `DataUnavailable`); a transport or TLS failure, a refused request, `AutoscalerLimitReached`, the service failing to read its metrics backend, or a configuration refusal fails (`smoke/shadow_checks.py`, self-tested by `--render-only --shadow`). S7: every operator and forecaster pod (the count its Deployment asks for) and every container Ready with no restart (pod JSON kept), the forecaster's journal healthy, no confirmed scale write (`scale_writes_total{result="applied"}` 0), and the shadow arm's `calculated_replicas` equal to the ledger's last decision. S8: after the metrics outage the shadow arm's ledger has measured recommendations again and `TelemetryAvailable` is True. |
| `smoke/demo-kind.sh` | The demonstration-stage smoke. `--render-only` (offline; `scripts/verify.sh` runs it): the params stage and its refusals, the rendering audits, and the real generator script under node through `demo-reduce`. `--k6-local`: the real k6 binary against a dummy server on 127.0.0.1. Without a flag: a throwaway kind cluster with its own kubeconfig. `--images images.json`: the full mode with the reviewed fixture and k6 images of a `c28-images/v1` record, pulled by digest on the nodes (no build, no local registry). `--replacement`: the generator's restart and replacement smoke (three consecutive planned restarts with their gaps, `kubectl delete pod` with its grace period, one target that stops answering with the generator's memory read from its cgroup, and the reducer over the continuously collected log of the whole smoke, with verdicts per phase); `smoke/demo_kind.py` holds its log follower and its analysis, self-tested offline by `--render-only`. |
| `smoke/calibrate-kind.sh` | The kind smoke of the calibration path (`--images images.json --out report.json`, own cluster and kubeconfig only, reviewed digests pulled on the nodes): non-root summary delivery through the termination message, the actual scenario timing, zero drops reconciled against the ingress's own counters, reported drops with starved VUs, refusal of truncated or malformed summaries, UID-bound stop, `activeDeadlineSeconds` expiry, cleanup and image identity (`calibrate_kind.py`). Required before any prod calibration; not C2.8 evidence. |

```sh
cd deploy/eval-c28/harness
python -m c28 render --params ../params/kind-smoke.json --out /tmp/c28.yaml
python -m c28 plan --kind scored --seed 201 --capacity 35 --target c28-pa-n-s20 --out plan.json
python -m c28 order
python -m c28 runlock lock runlock.json && python -m c28 runlock verify runlock.json --manifest-root <dir>
python -m c28 release-values --params P --out release-values.yaml   # the evaluation release's routes and TLS name
python -m c28 residency --params P          # W/S maximum resident requests against 75 % of allocatable (exit 1 when over)
python -m c28 collect --runlock runlock.json --targets c28-pa-n-s20 --start 2026-11-20T00:00:00Z \
  --end 2026-11-21T00:00:00Z --out bundle/ --file plan=plan-201-c28-pa-n-s20.json --file ledgers=decisions.jsonl
python -m c28 reduce --runlock runlock.json --bundle bundle/ --target c28-pa-n-s20 --block-start 2026-11-20T00:00:00Z
python -m c28 score --runlock runlock.json --study study.json
```

Frozen inputs are enforced, not just recorded.

- **collect:** runs exactly the run-lock's query definitions against its query API and namespace, for its targets and inside its schedule.
- **reduce:** works only on a bundle whose hashes verify, that was collected under that run-lock, with the locked queries and a locked confirmation plan. Capacity comes from the run-lock, and the output carries its binding.
- **score:** re-derives every block from the bundle it names: the seed's locked plan, a date the run-lock permits for that arm/profile/seed, an identical binding, windows, day and measured validity. Evidence reused for another block, or an edited derived metric, is refused. It refuses malformed studies outright: an incomplete prerequisite schema, non-boolean flags, non-finite or inconsistent counts, or duplicate records.

The error endpoint's denominator is the plan's **scheduled** arrivals.

- Every scheduled arrival has one client-side terminal outcome: dropped by k6, failed (including timeouts and no response), or succeeded.
- Arrivals with no observed outcome count as failures.
- Each window reconciles scheduled = dropped + dispatched within 1 %. An unreconciled block makes the result INCOMPLETE.
- Per minute, the running balance of scheduled minus terminal outcomes may only be what is still in flight. Beyond that, the minute is unknown, never healthy.
- Dispatched minus admitted at the ingress gives the pre-ingress failures. They are reported and never counted twice.

The windows tile the day: the manifest's omitted 03:00–06:00 is an explicit ordinary window.

Arms. Every arm runs as its own Deployment (`c28-<arm>-<s20|s90>`, so each has a new UID) and has exactly one writer:

- **H-CPU:** an autoscaling/v2 HPA on CPU utilization.
- **H-RPS:** a KEDA ScaledObject on the target's offered RPS, `AverageValue` = c, `ignoreNullValues=false`. Its generated HPA is the writer.
- **PA-R, PA-N, PA-E:** PredictiveAutoscalers on the statistical engine with capacity c, scale-down headroom 0, the frozen calibration and caps, and the profile's startup budget.
  - PA-R sets the predictive extra to 0, so it is reactive on the same Go policy, grid and scheduling. Its forecasting keeps running, with its overhead (shadow issuances); the forecasts just never add replicas.
  - Each PA arm sets the real `spec.prediction.families` (C2.8a, #27): PA-N `[seasonalNaive]` (E1-product is never fitted or offered), PA-R and PA-E `[seasonalNaive, statistical]`. The run-lock records each arm's families and effective candidate set; every PA block reports the families observed at confirmation and the candidates its issuances carried. A missing record is INCOMPLETE; any other set is a contract failure (FAIL).

All PredictiveAutoscalers render in Recommend mode; activation is the executor's gated step. HPA and KEDA keep their native cadence on prodcluster (section 11.3).

Faults are scheduled. A ConfigMap written before each block lists absolute UTC windows, so ConfigMap propagation never moves a boundary.

- **Metrics and forecast outages:** the `tcpproxy` routes refuse and cut connections during their windows.
- **Slow start:** decided by each server process at start.
- **Quota block:** the one live mutation. The `quota` command patches the PriorityClass-scoped ResourceQuota after checking the cluster UID; without `--apply` it is a dry run.

Faults and their limits.

- **Forecast route:** a TCP pass-through. The evaluation release dials it by name (`operator.forecasterAddress`), and that name is in the forecaster's certificate (`forecaster.tls.extraDNSNames`), so TLS verification stays on. The chart refuses an address whose host is not in the certificate. The fixture tests verify through the proxy; the smoke checks a forecast answer over the route.
- **H-CPU's CPU-metric outage is N/A, not tested (manifest section 12).** CPU HPA reads the resource-metrics API through the shared metrics-server, and the protocol never intervenes there. H-CPU runs the full 24-hour program, the 12:20 step included, with normal CPU telemetry. Its 12:00–14:00 window is an unperturbed control that stays in every total; it is never zero-filled and never counted as fault coverage.
  - **Request-metric arms:** the 12:15–12:30 RPS-query outage stays required for H-RPS, PA-R, PA-N and PA-E. The `rps_metric_fault` prerequisite and a per-block `metric_outage: verified` record are needed. Anything else keeps the study NOT READY or INCOMPLETE.
  - **Applicability declaration:** the run-lock and the study carry exactly the frozen declaration (`frozen.APPLICABILITY`), bound to the amended manifest's digest, and the cohort is locked before its first scored run. There is no `cpu_metric_fault` flag and no caller-supplied waiver.
  - **Comparisons:** the eight-test Holm family is unchanged, and H-CPU is in no inferential comparison.
  - **Disclosure:** every score carries this sentence: "CPU HPA metric-outage behavior was not tested; its corresponding interval retained normal CPU telemetry. Outage comparisons concern request-metric controllers only."
- **Quota fault:** the injector binds to the locked cluster UID, quota UID, run label and PriorityClass scope before patching (the patch carries the UID). It counts only the run's pods with the run's PriorityClass, so the ingress is never counted. Restore uses only the approved original limit recorded in the run-lock (`fault_scope.pods_normal`).
- **New certificate names need a rotation.** Adding `forecaster.tls.extraDNSNames` does not renew an existing self-signed certificate on upgrade: delete the forecaster TLS Secret and `helm upgrade` (docs/helm.md).

Other open items:

- The default queries are a starting point. They must be adapted to the observer (k6 remote-write series, kube-state-metrics) and frozen in the run-lock, and the collector then uses exactly those.
- The E1 policy-cost binding and the lab-qualification mechanism are implemented by C2.8a (#27). The study still records them as section 1 prerequisites, which are true only for the reviewed evaluation build of the pinned tree.

## Sidecar-free evaluation

The evaluation runs in prodcluster's `demo`, which has Istio sidecar injection enabled namespace-wide
(`istio-injection=enabled`; the injector webhook's objectSelector is `sidecar.istio.io/inject NotIn [false]`). That
policy is not changed. Instead every Pod template rendered for the evaluation carries `sidecar.istio.io/inject: "false"`
both as a pod **label** (the webhook's objectSelector then excludes the pod, so the API server never calls the injector)
and as a pod **annotation** (the injector's own per-pod opt-out), on the pod template's metadata, never only on the
workload's own metadata or in a selector. That covers the ten fixture Deployments, the ingress, the two fault routes
(`render`), the generator Jobs (`staging/session.py`) and the evaluation release's operator and forecaster (`podLabels`
and `podAnnotations` in `release-values` and in `prepare.py`'s staging overlay, which `values_problems` checks; the
chart gained `operator.podLabels` and `forecaster.podLabels`, which may never set its selector keys). `render` refuses a
rendering in which any Pod template lacks the label or the annotation (`audit_sidecar_free`); `session.py` audits its
generator Job the same way. Any admitted evaluation pod whose regular or init containers include
`istio-proxy`/`istio-init` (`render.unexpected_injection` via `execlib.injection_problems`: the run's pods, the
release's pods and any pod controlled by the session's generator Job, replacements included) is a problem for
`prepare.py verify`, refuses a session start, and is a stop for every `session.py verify` and watchdog check, which
then takes the existing stop/unresolved path. A default sidecar
(100m CPU / 128Mi requested per pod) would otherwise make the workload node unschedulable.

**Claim limit.** Results concern this sidecar-free fixture, not mesh-enabled workloads. They are not directly comparable
with the old prodcluster benchmark, whose `demo` pods ran with sidecars.

## Params stages: reservation before calibration

The full c28-params/v1 file can only be completed after capacity calibration on the reserved W (`c0_rps`, fixture
resources, `work_iterations`, the HPA target, routes, ...), so the S2 reservation validates only the fields it
consumes: `render.validate_stage(params, "reservation")` (`execlib.load_params_stage`) checks `schema`, `run_id`,
`nodes.workload`/`nodes.support`, `reservation.taint_key`/`taint_value`/`role_label` and `control_namespace` +
`release` (occupant classification on S) with the full validation's strictness (no placeholders, DNS names,
qualified label keys, the taint value equal to the run id); every other field may still be a placeholder.
`reserve.py` plan/apply/rollback-plan/rollback/verify use it, so rollback never needs calibrated parameters.
Passing a stage validation says nothing about readiness: `render.full_validation_problems(params)` (and
`execlib.experiment_params_problems`, which adds the residency requirement) list why the params are incomplete. `reserve.py
verify` reports `reservation: PASS|FAIL`, `placement: PASS|FAIL|NOT READY` (the rendered placement is checked only
on complete params), `ready_for_experiment` and `experiment_readiness`, which follows the combined verdict and names
every failing part (`reservation FAIL (...)`, `params incomplete (...)`, `rendered placement FAIL (...)`); exit 0
ready, 3 reserved but not ready, 1 fail; its `problems` include the NOT READY item. `validate` (the full validation,
used by `load_params` in prepare, freeze and session) includes the reservation stage and refuses any remaining
placeholder anywhere in the file.

Two gates read that verdict. `reserve.require_ready_for_experiment` needs the complete experiment parameters on a
passing reservation: `prepare.py` requires it live in every phase's plan and again in apply's recomputation under the
shared lock, so a reservation lost between review and apply creates nothing. It is NOT the calibration gate (it needs
the calibrated values themselves, which would recreate the c0/HPA-target cycle). Capacity calibration on W
(`staging/calibrate.py`, below) needs `reserve.require_reservation_pass` (the reservation part alone) plus its own
separately validated calibration contract and admission checks. `residency` stays outside the reservation stage and
mandatory for workload admission (`load_params`, prepare's residency audit).

## The metrics route's query path

The metrics route is a plain TCP proxy to `routes.metrics_upstream`, so the upstream's Prometheus-API prefix travels in
the URL: `routes.metrics_query_path` is required, `/select/0/prometheus` for the cluster VictoriaMetrics (vmselect,
tenant 0), `/` for a non-tenant backend (the kind smoke's single-node VictoriaMetrics). It must start with `/` and has
no query string, fragment, `..`, empty segment or trailing slash (except the root). `render.metrics_query_url` builds
the one URL the evaluation release's `prometheus.url` and KEDA's `serverAddress` use (the bare route for `/`); the
operator appends `/api/v1/query`, the forecaster `/api/v1/query_range`. `keda.server_address` must equal it exactly.

## Fixture resources and the residency budget

The fixture's CPU/memory requests and limits are a calibrated, reviewed parameter (manifest section 3), identical for
every arm. They are never invented or lowered to make the budget fit. `validate` refuses a missing or placeholder value
(`<...>` or `__...__`) and a request above its limit. The prodcluster template keeps them as placeholders; the kind smoke keeps its
own values.

When the params carry a `residency` section, `render` computes the evaluation's maximum resident requests on each
reserved node and refuses when evaluation plus node-system requests exceed **75 % of allocatable** (the manifest's
>= 25 % headroom), CPU and memory checked separately, listing every contribution. The prodcluster staging helpers
(`execlib.load_params`) require the section; the kind smoke may omit it. `prepare.py` runs the complete residency and
sidecar audits over the whole evaluation (every phase's objects plus the staging overlay) before every phase's plan,
and so again when `apply` recomputes the plan: no phase is prepared while the evaluation as a whole would be refused.

| Field | Meaning |
|---|---|
| `residency.workload` / `residency.support` | `allocatable` {cpu, memory} from the fresh dated node inventory; `system_requests` {cpu, memory}: the summed requests of the node-level pods that stay on that node (DaemonSets, allowlisted agents). Required. |
| `overlap_pods` | Extra pods of the loaded arm counted on W for startup/termination overlap. Default 2 (= the frozen scale-down step of two pods: terminating pods keep their requests on the node until gone while scale-up, stabilization 0, already creates replacements); at least 1. |
| `idle_arm_replicas` | Replica count of every arm that is not loaded. Default 2, the fixed starting count every target is created and verified at (no parking). A higher, conservative value is allowed. A lower value is refused (see below). |
| `operator`, `forecaster` | Declared budgets on S. Defaults: the chart's operator request 100m/128Mi; the forecaster at 1 CPU/512Mi, which is also its floor (STAGING S2). The evaluation release requests exactly these (`release-values` and the staging overlay set `operator.resources` and `forecaster.statistical.resources`; limits below a request are raised to it). The accounting reads what the final chart values (values.yaml merged with the overlay) request, and refuses a chart pod requesting less than its budget; a test checks that model against `helm template`. |
| `generator` | `concurrent` generator Jobs (warm-up/history generators included) and the requests of each. Default one Job at 500m/256Mi (session.py's default). `session.py` refuses a generator that requests more. |
| `support_extra` | Every other evaluation pod on S (recorder, adapters): `[{name, replicas, cpu_request, memory_request}]`, or `[]`. |

How it is computed, from the rendered pod templates (each pinned to its role by required node affinity):

- **W:** nine idle arms × `idle_arm_replicas` + the loaded arm × maxReplicas (12) + `overlap_pods` of the loaded arm
  (the arm with the largest per-pod request, so the worst case) + the ingress at its replicas + W's system requests.
  One arm is loaded at a time (confirmation is sequential; `session.py` refuses a second open session or generator).
- **S:** the two fault routes + operator and forecaster (as the chart values request them) + `concurrent` generators +
  `support_extra` + S's system requests.

Example (W allocatable 4000m / 7.75Gi, system 400m / 512Mi, fixture 50m / 32Mi, ingress 100m / 64Mi, defaults):
CPU 9 × 2 × 50 + 12 × 50 + 2 × 50 + 100 + 400 = 2100m = 52.5 % (limit 3000m); memory 32 × 32Mi + 64Mi + 512Mi =
1600Mi = 20.2 % of 7936Mi. The same node with a 100m fixture needs 3700m = 92.5 % and is refused.

**Idle-arm parking below the starting count is not implemented**, so `idle_arm_replicas` below the starting count is
refused (that would need the writers stopped, the count restored before each session, history preserved and the loaded
arm's frozen bounds unchanged). `session.py` admits a session only when EVERY target, the selected one included, exists
with its recorded UID, sits at exactly the common starting count and has converged there (`idle_arm_replicas` is only
the budget's upper bound): desired replicas equal to the count, status (observed generation, replicas, updated, ready,
available) equal to it, and exactly that many Pods owned through its ReplicaSets (bound by controller UID to the
Deployment's UID), none of them terminating and every one Running and Ready. A session never scales a target, and a
stopped session leaves its target at whatever count its writer last set; the start refusal names those targets and
points to the restore.

## The demonstration stage

"Predictive scaling on live synthetic diurnal traffic" (`LIVE-DEMO-PLAN.md` sections 5 and 6): two fixture targets
under their own run id, fed the same finite schedule (28 days of one program, each day with its own predeclared seed) by
one continuous generator. It shows a running system.
It is not real business demand, not a comparison result, and it earns no confirmation or qualification credit for the
study. It is a stage of these tools (`harness/c28/demo.py`, `demo_reduce.py`, `load/c28-demo.js`,
`staging/prepare.py` with `prepare.stage: "demonstration"`), with no experiment-only field and no dummy value.

**Not in this stage:** the Active period of one autoscaler ([below](#the-active-period-of-one-autoscaler)), the
demonstration qualification and its mount, the chart's `operator.rbac.scaleTargets`, the dashboard, and the admission
exercise's executor. Every PredictiveAutoscaler is rendered in Recommend and the release overlay withholds the scale write.

### Params stage `demonstration`

`render.validate_stage(params, "demonstration")` (`python -m c28 validate --params P --stage demonstration`) checks
exactly `render.STAGE_FIELDS["demonstration"]` with the full validation's strictness: schema, run id, namespaces,
release, the fixture image and its calibrated resources, W and S, the reservation keys, ingress and proxy resources,
routes and query path, priority class and quota, the scrape kind, `release_network_policies`, `residency` (required),
and the `demonstration` block. It never reads `c0_rps`, `hpa_cpu_target_percent` or `keda.*`
(`render.EXPERIMENT_ONLY`): they may be absent or still placeholders. Passing it says nothing about the comparison
experiment (`full_validation_problems`).

| Field of `demonstration` | Rule |
|---|---|
| `run_id` | The params' `run_id` (objects, receipts and journals use it; `c28.devkuban.com/run` carries it). |
| `reservation_ref` | `{run_id, taint_value, nodes: {workload: {name, uid}, support: {name, uid}}}`: the reservation's OWNER. `taint_value` is the owner's run id and equals `reservation.taint_value`; the node names equal `nodes.*`; the UIDs are UUIDs and differ. The stage never retags a node. |
| `targets` | Exactly two, exactly the roles `forecast` and `reactive`: `{name, role, families}` and `{name, role}`. Names are `c28-*` DNS labels, different, and never a comparison arm's or a run-wide object's name. `families` must be `["seasonalNaive"]`; the reactive reference runs the same families. |
| `profile` | `"s20"`: one startup profile. |
| `bounds`, `shadow_replicas` | Bounds exactly `{min: 1, max: 12}`; the fixed shadow replica count an integer within them. |
| `capacity_per_replica_rps`, `capacity_label`, `capacity_source_calibration` | A positive number (the PredictiveAutoscaler's `capacityPerReplica`, already 0.875 x the reviewed rate), the literal `"provisional"`, and the calibration id it comes from (`c28cal-<10 hex>`). |
| `cadence` | Exactly `{grid_seconds: 60, update_interval_seconds: 60}`. Any other combination is refused, and the rendering is checked against it. |
| `min_lead_seconds` | Exactly `600`: with the cadence, risk 1000 bps and `["seasonalNaive"]` this is the ONE forecast profile that was qualified (`ml-engine/forecasting/contracts.py` `VALIDATED_PROFILES`). Any other lead is refused. It is rendered as `spec.prediction.minLeadSeconds`; without it the s20 startup profile would let the operator select a 180 s lead, which was never qualified. |
| `schedule_origin_utc` | ONE UTC midnight (`YYYY-MM-DDT00:00:00Z`), set once at the start of history. Every reader bins from it. |
| `peak_multiple` | `9`, the ordinary program's peak in units of c. |
| `program` | `{kind, seed, days}`; `kind` is `"ordinary"` (the slow daily cycle) or `"recurring"` (see below): a FINITE schedule of `days` whole UTC days from the origin (an integer 1..28; exactly 28 for a demonstration, fewer only render as a smoke). `seed` is the BASE seed: day d (0-based) is `schedule.program(kind, seed + d)`, so the seeds are consecutive and predeclared, and none of them (`seed` … `seed + days − 1`) may be a tuning or confirmation seed of the comparison. No day repeats: every day has its own ±5 % per-minute perturbation. After the last day the generator sends nothing. |
| `generator` | `{image, k6_version, resources, segment_hours, remote_write_url}`: the reviewed k6 image by digest (`sha256:70af91f8…`, any mirror repository), `0.57.0`, requests at most limits, a whole number of days in hours (24 … 672), an http(s) URL without user-info. The memory limit must cover the estimate of `demo-sizing`. |

**The recurring program.** The ordinary day rises by one replica in half an hour: a rule on the measured rate follows it
without a shortage, so it can show that a forecast does no harm, not what a forecast is for. The recurring day has five
rises of four to six replicas within one minute, at about the same times every day (each start drifts by up to three
minutes, each level by up to 8 %), and one rise of 15 minutes at a time that only the day's own seed decides. Yesterday
shows the first kind and says nothing about the second. It is synthetic and was made for this purpose; it is not
business demand, and a result on it says nothing about another workload.

Unknown fields are refused; so is any `<...>` or `__...__` placeholder in a consumed field.

The stage also sets a floor for the ingress (`demo.ingress_problems`): `ingress.memory_limit` at least 128Mi, and
`ingress.memory_request` equal to it, so that the residency count (which reads requests) holds what the limit allows.
Both targets' traffic passes through that one container, so if it is killed both lose requests. On kind
(2026-11-11) an ingress with bounded dials peaked at 41.3 MiB with one target unreachable at the schedule's peak
rate; two unreachable targets and longer faults were not measured. The floor is a rule for admission, not evidence
that 128Mi is enough: that is the fault test on the final images. `params/kind-demo.json` uses the floor, and the
replacement smoke no longer raises the ingress limit on its own (`DEMO_INGRESS_MEMORY` overrides it for a
comparison run).

`demo.active_values_problems(values, params)` validates the scale-write part of the release's chart values for both
configurations and produces neither: shadow (`scaleWrite: false`) may name no `scaleTargets`; Active
(`scaleWrite: true`) must name exactly the two targets, and an empty or missing list (the chart's namespace-wide
default) is refused.

### What is rendered

`python -m c28 render --params P --stage demonstration [--part common|targets|pas|generator]`. Every name is `c28-*`
and every object and pod carries `c28.devkuban.com/run=<the demonstration's run id>`; pods tolerate the OWNER's taint.

| Phase | Objects |
|---|---|
| common | PriorityClass and scoped ResourceQuota (the params' names), the ingress with its ServiceAccount, Role and RoleBinding (routing `/t/<target>/` to the two targets only), `c28-metrics-route` and `c28-forecast-route` with their EMPTY fault ConfigMaps, the route NetworkPolicies when the release enforces them, and two scrape objects in the modes `VMPodScrape` and `PodMonitor`: `c28-ingress` and `c28-targets` (the fixture targets' own `c28_queue` and `c28_requests_total`; without it nothing scrapes the target pods and no admission verdict can pass) (`render.common_objects`). |
| targets | Per target an EMPTY fault ConfigMap, the Deployment at `shadow_replicas` and the Service, exactly as the s20 arms are rendered (`render.target_objects`: image by digest, the calibrated resources, probes, placement). |
| pas | Two PredictiveAutoscalers in Recommend through the arms' own rendering (`render.pa_object`), pinned to the ONE qualified forecast profile: engine statistical, `sampleIntervalSeconds: 60`, `updateIntervalSeconds: 60`, `minLeadSeconds: 600`, `families: ["seasonalNaive"]`, risk 1000 bps, settlement 120 s, outcome grace 600 s, and NO `calibration` or `trust` block (the defaults apply; `demo.qualified_prediction_problems` refuses anything else at render time). A test resolves the rendered objects with the forecaster's own `contracts.resolve_settings` and requires `contracts.validated_profile(settings, 600)` to be the allowlist entry. The reactive reference is the same object with `predictiveExtra` an explicit `{maxReplicas: 0, maxPercent: 0}`, as PA-R. |
| generator | ConfigMap `c28-demo-generator` (the script and its configuration), a headless Service and StatefulSet `c28-demo-generator` with ONE replica, on S, `k6 run` of the reviewed image. Its only pod is `c28-demo-generator-0`. |

`python -m c28 residency --params P --stage demonstration` is the stage's admission audit, on
`render.residency_report`'s machinery and the same 75 % rule: on W both targets at `maxReplicas` plus `overlap_pods`
each and the ingress; on S the two routes, the rendered generator, and the operator and forecaster as the release's
final chart values request them; each node's system requests on top.

### `prepare.py` for the stage

The record's `prepare` section gets `"stage": "demonstration"` and `"reservation": {"record", "sha256"}`, the
reservation OWNER's preparation record. The phases are the experiment's six (`namespaces`, `storage`, `values`,
`common`, `targets`, `pas`) plus `generator`. Every existing refusal stays: an existing name (cluster-scoped ones
included), a name outside `c28-*`, a writer that references a target, a PredictiveAutoscaler not in Recommend, a
non-empty fault schedule, the residency audit and the reservation gate in every plan and again under the lock at apply.

- **The reservation is another run's.** `demonstration_gate` loads the owner's record (bound by sha256) and checks the
  reference against it: owner run id, taint key and value, role label, both node names and UIDs, the same cluster and
  lock directory, the same release and control namespace. Then it requires the owner's LIVE verdict with the
  demonstration as an authorized occupant (`reserve.verify(owner, occupant={run_id, namespaces})`: a pod with the
  demonstration's run label in its namespaces classifies as `authorized-occupant`; any other pod is still unplanned)
  and the placement of the demonstration's rendered pods. Without that reference, reserve.py's own `verify`,
  calibration and sessions see the demonstration's pods as unplanned occupants, as before.
- **Values.** The overlay as before (`operator.rbac.scaleWrite: false`, no lab qualification), plus the release's own
  scrape object from `params.scrape`: `VMPodScrape` → `metrics.vmServiceScrape.enabled: true`, `PodMonitor` →
  `metrics.serviceMonitor.enabled: true`, `annotations` refused for the release. `values_problems` requires exactly
  one. Stage `experiment` writes the overlay it wrote before, unchanged.
- **Generator.** Created only after `targets` and `pas` (this run's objects, same UIDs, both PAs in Recommend), with the
  schedule origin not in the future and the finite schedule not yet over (an expired schedule is refused: the
  generator would send nothing), and only when no other Deployment, StatefulSet or Pod carries the generator's name
  label (strict listings: a failed list is never "no generator"). The clock is a parameter of `plan`, `apply` and
  `main` (`now`), so tests never read the real one. `verify` checks the fixed shadow count, that the generator is
  still a StatefulSet with one replica, that at most ONE generator pod may be running and that it is the
  StatefulSet's own (`c28-demo-generator-0`, controlled by it). A TERMINATING pod counts as possibly running (a
  deletion timestamp only asks it to stop); only phase Succeeded or Failed is not a sender.

### The continuous generator (`load/c28-demo.js`)

- **Program: a finite schedule of 28 days.** `python -m c28 demo-plan --params P` writes its configuration
  (`c28-demo-generator/v2`): the origin, `days`, the seed of every day (`seeds`, consecutive from `program.seed`) and
  `per_minute_days`, one row per day with the intended arrivals of each of its 1,440 minutes,
  `round(u × capacity_per_replica_rps × 60)` of that day's own program, the same for every target. Python is
  the only source of the numbers: the script reads the table and never draws a random number. Minute
  m = floor((t − origin) / 60 s), day d = floor(m / 1440) (whole UTC days from the one origin), count
  `per_minute_days[d][m − 1440 d]`. The day comes from the clock and the origin, so a restart never changes it.
  The configuration's digest covers the whole table, the seed list, the origin and the schema; the script's
  `checkConfig` refuses a table whose day count, any day's length (1,440) or any count's range is wrong, a seed list of
  another length, or a schedule length that is not days × 1,440 minutes.
- **Deterministic spacing, not Poisson.** Inside a minute the arrivals are EVENLY SPACED (arrival j at
  `floor((j + phase) × 60 s / n)`, the targets interleaved by a phase); nothing inside a minute is random. The
  day-to-day variation is the per-minute count: each day's row carries its own seeded ±5 % perturbation of the
  diurnal shape.
- **Before the origin and after the last day.** The schedule never wraps. Before the origin nothing is sent: an
  incarnation that starts at most 10 minutes early says so in its start record (`phase: "pre-origin"`), waits and
  begins with minute 0; an earlier one only idles and exits 0 five minutes before the origin. At the schedule's end
  (origin + days × 1,440 minutes) the generator stops scheduling and writes ONE record (`event: "exhausted"`,
  `reason: "schedule-exhausted"`); an incarnation that starts after the end writes its start record
  (`phase: "schedule-exhausted"`) and that record, sends nothing, idles to its segment end and exits 0 (no hot loop).
  There is no per-minute line before the origin or after the end: intended is undefined there, not zero.
- **Smoke-only origin.** A configuration labelled `smoke` (`generator_config(..., smoke_segment_minutes=N,
  smoke_origin_ms=T)`, on the command line `--smoke-segment-minutes N --smoke-origin-utc YYYY-MM-DDTHH:MM:00Z`) may
  start on any whole minute, so a smoke can put a day boundary of the table a few minutes ahead of its start, or
  sit at the daily peak whatever the wall clock says. A configuration labelled `demonstration` always has a UTC-midnight origin and exactly 28 days;
  Python and the script both refuse anything else.
- **Open loop, independent targets.** One k6 scenario per target with ONE virtual user, whose single iteration runs
  an event loop: arrivals are timed by `setTimeout` against wall-clock time and sent with `http.asyncRequest`, so no
  arrival waits for a response and a slow or failing target cannot delay the other (separate VUs and event loops).
  The script, not a k6 arrival-rate executor, schedules the arrivals: per-minute accounting needs state shared by all
  of a target's requests, which k6's VUs do not have, and the VU count would otherwise grow with rate × timeout.
- **Resume, no replay, no reset.** The position is a pure function of wall-clock time and the origin. A process that
  starts at any time sends only what is scheduled from then on. An arrival more than 1 s late (a stalled process, a
  forward clock step) is dropped with reason `late`, never sent in a burst (a whole skipped minute is accounted in
  one step); one that would exceed `max_inflight` requests in flight is dropped with reason `inflight`; and one that
  is still owed when the incarnation's span is over (the process was delayed across its segment end or the
  schedule's end) is dropped with reason `segment-end`: nothing is ever sent at or after the end of the span, so
  every request an incarnation sends is in one of the minute lines it writes. Nothing is retried or caught up. The position only moves forward: after a backward clock step the generator waits until its
  clock reaches the next arrival again and never sends an arrival twice.
- **Segments and incarnations.** One k6 process is one incarnation, id `<pod UID>/<start, epoch ms>`. It runs to the
  next multiple of `segment_hours` from the origin (a UTC midnight, the program's lowest demand; the one after it when
  closer than 5 minutes), writes its end record, and k6 exits 0; the kubelet restarts the container and the next
  incarnation resumes. That bounds anything that could grow with run time.
- **Single generator: at most one pod.** A StatefulSet with one replica. Its only pod is always
  `c28-demo-generator-0`, and the API server never holds two pods of one name: a replacement (an update, a deleted or
  evicted pod, a drained node) is created only after the old pod object is gone. A Deployment does not give that:
  strategy Recreate orders an update, but when a pod is merely deleted the ReplicaSet creates its replacement at
  once while the old pod may still run for its termination grace period. The price is availability, the right side
  to err on: with S unreachable no replacement starts until the old pod is confirmed gone. The planned restart at a
  segment end is the kubelet restarting the container inside the same pod. `prepare.py` refuses a second generator
  and `verify` counts every pod that may still run, terminating ones included. Detection does not rely on that: every record
  names its incarnation, records of two incarnations whose active spans overlap in a minute are
  `duplicate_generators` (the minute is unknown and listed in the reduction's `duplicate_generators`, never summed
  silently), and a generator whose log is missing shows as received ≫ dispatched (`unreconciled`).
- **Limits (review finding R2-18).** `python -m c28 demo-sizing --params P` states the arithmetic: 3 VUs (one per
  target and k6's setup VU), `max_inflight = ceil(peak arrivals per second × 2 s × 1.5) + 10` per target, and a memory
  ESTIMATE from assumed constants (128 MiB base, 16 MiB per VU, 128 KiB per request in flight, 64 B per table entry
  and VU) that the memory limit must cover. The peak is the MAXIMUM minute of the WHOLE table (all days, each day's
  perturbation included; the report names the day and its seed), never one day's. For 17.5 rps per replica the peak
  is about 165 arrivals per second per target, `max_inflight` 505, the estimate about 310 MiB against a 512 MiB
  limit. The constants are assumptions, not measurements. One measurement exists (2026-11-11, real k6 under docker
  with a 512 MiB limit, a local stand-in server, every minute at the peak of 9,898 arrivals per target, 330 per
  second in total, `docker stats` every 5 s over two 2-minute incarnations): at most 25.7 MiB. The stand-in answers
  in about 5 ms, so few requests were in flight and no remote-write output ran: it is a floor for a healthy target,
  not a worst case, and the estimate stays the admission rule. The kind smoke's full mode prints the generator's
  `memory.current`. The ConfigMap carries the script and the whole table (about 0.2 MiB for
  28 days); rendering refuses more than three quarters of the 1 MiB limit, and the kind smoke applies it server-side
  (a client-side apply would copy it into an annotation limited to 256 KiB).
- **A failed request is a record, not a log line.** The script sets k6's `throw` option: a request without an HTTP
  response (a timeout, a refused or cut connection) rejects its promise and is recorded as status 0, exactly as
  before, but k6 no longer writes a "Request Failed" warning for each. On the kind bed one target that did not answer
  produced 16,683 such lines in two minutes; at the peak rate that is about 9 kB of log per second, enough to
  rotate the container's log within minutes and take the minute lines with it.
- **The configuration that runs is the one reviewed.** At start the script recomputes the configuration's digest
  from what it parsed, exactly as `schedule.digest` does (SHA-256 over the JSON with sorted keys, separators `,` and
  `:`, non-ASCII escaped, the `digest` key left out; `k6/crypto`), and refuses to start on a mismatch: a table edited
  after rendering cannot run under its old digest. The configuration holds only integers, strings, booleans, arrays
  and objects (the per-replica capacity is its decimal string): Python and JavaScript write floats differently, so
  both sides refuse them. The start record carries `config_schema` and `config_digest`.
- **Records.** One JSON line per target and minute (`c28-demo-minute/v3`, under 800 bytes, with the minute's `day`
  and `day_minute`), written 2.5 s after the minute ends, when every request dispatched in it has its outcome; a
  start and an end record (`c28-demo-incarnation/v2`) frame each incarnation (the start record names its `phase` and
  the span it will schedule), and the `exhausted` record marks the schedule's end. Two targets write at most
  2 × 1,440 × 800 B ≈ 2.3 MiB a day, 64 MiB in 28 days. k6 writes `console.log` to STDERR, so the records are on the
  process's stderr; the pod's log carries both streams and does not depend on remote-write delivery. **The API serves only the
  current and the previous container's log**, and each segment is a new container: with 24-hour segments the logs
  must be collected at least daily (or kept by the cluster's log pipeline).
- **Remote write** (dashboards only): counters `c28d_scheduled`, `c28d_dispatched`, `c28d_dropped{reason}` (`late`, `inflight`, `segment-end`) and
  `c28d_completed{outcome}` per `c28_target`, tagged `c28_run` and `c28_pod`. `c28d_completed` and k6's own
  `http_reqs` are stamped at completion and are never dispatch counts. A missing series is unknown, never zero.
- **Clock.** Each minute's record carries the `Date` header of its response with the SHORTEST round trip, with the
  local receive time and that round trip: the tightest evidence the minute has of the offset between the generator's
  and the ingress's clocks. The schedule is never corrected by it.

| Count | Timestamp it uses |
|---|---|
| `intended` | none: the plan's count for the minute |
| `due` | the arrival's scheduled time, inside the incarnation's active span (`active: [from, to]` ms of the minute) |
| `dispatched` | the generator's clock immediately before the send (dispatch time) |
| `carried` | `[in, out]`: dispatched in this minute but scheduled in the previous one / due here but dispatched in the next |
| `dropped.late`, `dropped.inflight`, `dropped.segment_end` | the scheduled time of an arrival the generator did not send |
| `ok`, `failed`, `failed_by`, `unresolved` | the outcome of the requests dispatched in the minute (never the completion time); status `0` is no HTTP response |
| received (reducer) | the ingress's clock at arrival (`c28_ingress_requests_total`) |

Every line satisfies `due = dispatched − carried[0] + carried[1] + dropped.late + dropped.inflight +
dropped.segment_end`; a carry never leaves the incarnation (a line's carry-out is the next line's carry-in, the first
line carries nothing in, the last nothing out); and
`dispatched = ok + failed + unresolved`.

### The reducer (`python -m c28 demo-reduce`)

`demo_reduce.reduce(config, records, ingress, start, end)` returns per-minute rows of every target, binned from the
configuration's recorded origin and nothing else, so a late or restarted generator costs only the minutes it did not
cover (review finding R2-01). Every record's `day`, `day_minute` and `intended` are checked against the table entry
of that ABSOLUTE minute (`per_minute_days[m // 1440][m % 1440]`), never against one repeated day; the CLI refuses a
configuration whose digest, table shape, seed list or schedule length is not intact. Its inputs are the pod logs (any number of pulls; a line read twice is dropped; k6's
raw, JSON and text log formats and `kubectl logs --timestamps` are read) and the ingress's RAW counter samples with
their own timestamps, `{"<target>": [[t_seconds, value], ...]}` (a range-vector query such as
`c28_ingress_requests_total{target="…"}[1d]` or an export; a stepped range query would hide scrape gaps, R2-19).
`reduce.py` and the study's scoring are unchanged.

| State | Meaning |
|---|---|
| `observed` | One incarnation covered the whole minute; that incarnation has a valid start record bound to this configuration; its record is self-consistent, equals the table and accounts for every arrival the schedule places in the minute (`due` is exactly that number); the ingress count is known; the WHOLE interval the clock evidence allows lies inside the limit; and the running balance reconciles. |
| `partial` | Trustworthy but not a whole, fully observed minute: an incarnation started or ended inside it (`incarnation_boundary`, with the exact active span and counts), the generator was provably absent between an end record and the next start (`generator_gap`), or the ingress count is unknown (`ingress_gap`, `ingress_reset`, `ingress_absent`). |
| `unscheduled` | The minute is outside the finite schedule (`before_origin`, `schedule_exhausted`) and no generator line claims it: `intended` is null (undefined, never zero), nothing is judged. A line that claims such a minute is a `plan_mismatch`. |
| `unknown` | The generator's side is missing or cannot be trusted: no record yet for the range's first minutes (`before_first_record`), a killed incarnation's unrecorded tail within the span it declared at its start, up to the next start (`unrecorded_tail`), a lost line (`generator_record_missing`), two incarnations whose active spans overlap in the minute (`duplicate_generators`, also listed per target in the output's `duplicate_generators`), `inconsistent_line` (also a line outside the span its start record declared), `plan_mismatch`, `config_mismatch`, `conflicting_lines`, `generator_counter_reset`, `unresolved_outcomes`, no valid start record for the incarnation (`start_record_missing`, `start_record_invalid`), a `due` that is not the schedule's arrivals in the active span (`due_mismatch`), a carry without its counterpart in the same incarnation (`carry_unmatched`), a proven clock offset (`clock_offset`), clock evidence that is missing for a contributing incarnation, contradicts itself or only overlaps the limit (`clock_unverified`), or a balance that does not reconcile (`unreconciled`). Never zero, never healthy. |

- The ingress count of a minute is the counter's difference between its two boundaries, each estimated from the
  adjacent raw samples (`received`, with hard `received_bounds` and a stated `received_err`); two missed scrapes
  (more than 35 s between samples) are a gap, a decrease is a reset, no series is `ingress_absent`.
- Received and dispatched are not required to match inside a minute. A running balance of dispatched minus received
  may hold what can be in flight (the timeout plus 1.1 s of arrivals, plus two) and the ingress estimate's error;
  requests without any HTTP response explain a positive imbalance up to their number. Beyond that the minute is
  `unreconciled` and the balance restarts.
- **Provenance.** A minute line counts only under its incarnation's START record, and only when that record is this
  configuration's: run id, `config_schema`, `config_digest`, origin, schedule end, day count, a segment end that
  follows from its start time by the script's rule, an incarnation id of `<pod UID>/<start>`, and a declared span
  that follows from those. Each line must lie in that span with exactly the active part it gives the minute. With
  the incarnation records removed, no minute is observed.
- **Accounting.** In its active part of a minute an incarnation owes every arrival the schedule places there: the
  table row's count, the target's phase and the span give the number exactly (`demo_reduce.scheduled_arrivals`, the
  script's own arithmetic), and `due` must equal it. A complete minute that reports due = dispatched = dropped = 0
  against an intended count is `due_mismatch`, not observed, however flat the ingress.
- **Conservation.** A carry-out must be matched by the carry-in of the following minute of the SAME incarnation
  (and a carry-in by the previous line's carry-out). An unmatched carry is `carry_unmatched` and neither minute is
  observed: it means requests were dispatched that no line records. The script cannot produce one (it never sends
  at or after the end of its span and records what it still owes there as `dropped.segment_end`); the records of the
  script before that fix (a final row with `carried: [0, 2]`) are caught by this rule.
- **Clock.** The evidence of a minute bounds (generator clock − ingress clock) to an interval at least one second
  wide (the `Date` header has whole seconds). The minute is trusted only when the WHOLE interval lies inside the limit
  (default ±2 s, recorded in the output) for EVERY contributing incarnation: bounds of [−2500, 500] are
  `clock_unverified`, an interval entirely outside is `clock_offset`, and an incarnation without evidence of its own
  (its sample of the minute or within five minutes) or with samples that cannot both be true is `clock_unverified`.
- The newest minutes of a running incarnation are `unrecorded_tail` until their lines exist: end the range at least
  three minutes before the log was pulled.
- Summary totals cover observed minutes only. What is missing is never zero intended traffic: a scheduled minute
  always carries the table's intended count. In a restart gap the DELIVERY is missing (`generator_gap`: dispatched 0
  against that count); with a lost line the EVIDENCE is missing (`unknown`). The summary states
  `scheduled_intended` (all scheduled minutes of the range) and `unobserved_intended` (those not observed).

### Smoke and what was run

`smoke/demo-kind.sh --render-only` runs in `scripts/verify.sh`. The generator's logic (position in the schedule, the
day change inside an incarnation and across a restart, the start before the origin, the schedule's end, forward and
backward clock steps, arrival times, resume, segments, bookkeeping, drops) and the reducer are tested on the real
script under node with a virtual clock (`harness/tests/demo_sim.js`). k6 itself ran this script only in local
accounting smokes without a cluster (the reviewed k6 image under docker against a counting stand-in server on
127.0.0.1, 2026-11-11): unequal adjacent days with a restart across their boundary and with the boundary inside one
incarnation (both with the script as it was before the digest check), and, with the present script, every minute at
the peak rate with the memory sampled, plus an altered table under its old digest, which k6 refused at start
(`k6/crypto`). In all of them the per-minute dispatched counts equal the server's own counts, with no drops. That
exercises k6's event loop, `http.asyncRequest`, `k6/timers`, `k6/crypto`, the stderr record stream and the exit
status at a segment end; it is functionality, not evidence. **Not run for the 28-day schedule:**
`demo-kind.sh --k6-local` (needs k6 on PATH) and the full mode on a throwaway kind cluster. Nothing on a cluster has
therefore exercised the default full mode's own checks. The generator's restart and replacement were run on kind
(next paragraph).

**The full mode's default path collects each incarnation's log as it ends (2026-12-14).** The generator restarts in
place at every segment boundary and the kubelet keeps the log of one earlier container only. The default path used to
read `kubectl logs` and `kubectl logs --previous` once, seven minutes after the first restart; with 3-minute segments
those were the third and fourth incarnations, and its window (ending three minutes before the read) held no fully
recorded minute: a qualifying run of 2026-12-14 failed there with `observed: 0`. Now `demo_kind.py incarnations` saves
the log of each of the first two incarnations while its container is the pod's last terminated one. Which container
that is, is decided only while a container is running (the kubelet gives each container the count of those before
it, so with container count+1 running the last terminated one is number count; in back-off the count is ambiguous
and nothing is read). The text read must lie inside that container's lifetime as the API reports it (2 s allowed for
whole-second timestamps), and the pod's last terminated container must be the same after the read as before. It
refuses: a count ahead of the saved logs (a short or failed incarnation in between counts too), another container
than the one seen running, another pod, a non-zero exit, a first container that started after the generator was
first seen running, a restart more than 90 s late, a log that is not exactly one complete incarnation, and a passed
deadline (checked before every read, after it, and before the log is saved; each read's timeout is what is left).
The window is fixed before any
record is reduced: from the minute the generator was first seen running to the second incarnation's segment
boundary; the smoke waits (bounded) for an ingress sample later than that end for each target. The pass criteria are
the earlier ones (`observed >= 2` per target, no reason outside the three expected ones, exact totals) plus: exactly
the collected incarnations, in order, each ended at its segment boundary with a valid start record and no lost line.
The helper's self-test (in `--render-only`, so in `scripts/verify.sh`) covers several boundaries passing before the
first read, a restart delayed by the kubelet's back-off, a short failed incarnation in between, another container's
log under an unchanged status, a restart during the read, a log arriving after the deadline, and missing or
incomplete logs.

**On a kind cluster (2026-11-11, `demo-kind.sh --replacement --images`, the laptop bed; functionality, not
evidence).** The reviewed fixture and k6 images by digest, no operator and no forecaster, the schedule placed at its
daily peak with 17.5 rps per replica (about 157 arrivals a second per target), 3-minute smoke segments, remote write
into an in-cluster VictoriaMetrics.
- *Apply.* The stage's 24 objects applied; the generator's ConfigMap (234 kB as JSON) through server-side apply; the
  StatefulSet with one replica and its headless Service (no port) were accepted and the pod `c28-demo-generator-0`
  ran on S.
- *Planned restarts.* Seven in the run, every one exit 0 (`Completed`) in the same pod, each next incarnation
  resuming exactly at its start with nothing replayed. The gap from the segment end to the first scheduled arrival
  of the next incarnation was 4.0 s, 15.3 s and 26.5 s in the first pod and 4.6 s, 15.4 s, 33.4 s and 51.5 s in
  the second: the old incarnation waits 2.5 s for its last outcomes before it exits; the first restart of a pod
  then takes 1.5 to 2.1 s (the kubelet restarting the container, k6 starting); every further one also waits for the
  kubelet's restart back-off (10 s, 20 s, 40 s, ... up to 5 minutes),
  which is only reset after a container has run for 10 minutes. With the smoke's 3-minute segments it never is;
  with the demonstration's 24-hour segments every restart should be a first one, which this smoke does not show.
- *Pod deletion with its grace period (never forced).* The old pod object was gone 1.1 s after the delete (k6 stops
  at once on SIGTERM, so the 15 s grace period was not used up), the replacement was created 24 ms after that and
  ran 2.1 s after the delete; never two pod objects at once (watch events and polls). The reducer shows no
  `duplicate_generators`; the minute of the deletion is `unknown` (`unrecorded_tail`: the killed incarnation wrote
  no line for it), the next ones `partial` (`incarnation_boundary`) and `observed`.
- *One target not answering, remote write on.* Its pods' responses were dropped for 110 s. In the whole minute inside
  that span all 9,429 requests to it failed (9,133 at the generator's own 2 s timeout, 296 as the ingress's 504),
  314 requests in flight on average against `max_inflight` 505, none dropped; the other target was served
  completely (9,429 of 9,429, dispatch lateness under 10 ms). The generator container's memory (cgroup `memory.current` and
  `memory.peak` on the node) reached 50.2 MB (47.9 MiB), 9.4 % of its 512 MiB limit; about 26 MB otherwise.
- *Reducer over the whole smoke* (19 minutes per target, the log collected continuously): 11 `observed`, 7
  `partial` (`incarnation_boundary` at each restart, `ingress_gap` in the first minute of the series), 1 `unknown`
  (the deletion); no forbidden reason, every incarnation with a valid start record, no lost line.
- *What a pass needs to have seen* (`demo_kind.py`, `evidence_problems`; added after review, the run above passes
  it unchanged). Missing evidence fails instead of reading as "nothing wrong": every phase ran; in the steady and
  recovery phases each target has an `observed` minute with served requests; in the timeout phase the unanswered
  target has failed requests and the other target an `observed`, served minute; the memory limit is known and the
  timeout phase holds at least 10 memory samples above 0. With the run's memory samples removed, or its ingress
  evidence replaced by `{}`, the analysis now fails (both passed before).
- *Seen in the first run and changed.* k6's per-request warnings (above). And the fixture's INGRESS container was
  restarted about a minute after the packets TO a target's pods were dropped (a network blackhole); its exit reason
  was not captured. The smoke's default drops the target's responses instead (the ingress stayed up).
- *Blackhole direction and the ingress's own verdict.* `DEMO_BLACKHOLE=requests` makes the timeout phase drop the
  packets TO the target's pods again (the SYN never arrives; `responses`, the default, is the direction above). The
  follower samples the ingress container's cgroup on the workload node once a second (`memory.current`,
  `memory.peak`, `memory.max`, the `oom_kill` counter of `memory.events`, and the pod cgroup's, which outlives a
  restarted container), and the smoke keeps the ingress pod's statuses (before the fault, right after it and after
  the recovery), previous log, events and description. A pass now also needs, as positive evidence: the ingress
  status AFTER THE RECOVERY with a restart count of 0; the same pod UID and container ID as before the fault, and
  exactly that container in the samples from the fault to the end of the recovery; real samples of its memory in the
  timeout phase below its limit; and both OOM counters read at 0 from the start of the fault to the end of the
  recovery (within 5 s of each end, no gap over 15 s). A counter that was read once, or a status taken before the
  recovery, proves nothing about what came after and fails. The two archived comparison runs predate the captures
  before the fault and after the recovery, so this verifier reports them as not captured; their samples show one
  container and counters at 0 throughout for the new build. The fixture's ingress bounds its upstream dials by the request
  timeout since PR #76; the two runs that compare the reviewed image with a build of that source under
  `DEMO_BLACKHOLE=requests` are recorded with the evidence, not here.
- *The ingress fault test on the final images* (`demo-kind.sh --ingress-faults --images <images.json>`; verdict
  `smoke/ingress_faults.py`, criteria fixed before any run in `c28-staging/live-demo/INGRESS-FAULT-TEST-CRITERIA.md`
  and Codex's decisions of 2026-11-12). Fixed by the script, not the caller: 20-minute segments, the constant-peak
  smoke schedule (`--smoke-constant-peak`: every minute holds the full schedule's largest minute count, program kind
  `constant-peak`, label `smoke`, digest-bound), request-direction blackholes, the ingress at the params' 128Mi. In the
  first incarnation: steady 180 s, one target unreachable 300 s, recovery 360 s; then the first planned restart; in
  the second: steady 180 s, both targets unreachable 300 s, recovery 360 s; then the second restart. The result is
  PASS, FAIL or UNPROVEN: the ingress keeps its pod and container with no OOM kill from the first fault to the end
  of the last recovery, its memory.peak stays at most half the limit, and in every fault and recovery its largest
  memory in the last minute is at most 110 % of the second minute's, compared only between minutes with identical
  intended and dispatched counts per target; the unaffected target is served during the single fault; both fail
  cleanly, nothing dropped, in the double fault; every steady and recovery phase is served; and two consecutive
  planned restarts, each after more than 600 s, have their first dispatch to each target within 10 s of the segment
  end (the restart-gap budget; this alone does not prove the absence of kubelet back-off). After review: every phase
  boundary is a schedule minute; the traffic of every minute except the transition minute (the first of each fault
  and recovery) is judged from the reducer's rows (one observed row per target, the constant peak intended and
  dispatched, nothing dropped, every request failed when unreachable and served otherwise); memory windows need
  readings within 5 s of each edge and no gap over 15 s; the run must be the frozen test (limit exactly 128 MiB, the
  prescribed faults and durations, each phase group inside one incarnation); and the restart budget is read from the
  container terminations and the generator's new unnumbered `first_send` record (the actual instant of an
  incarnation's first send, per target), not from the scheduling span. After the second review: every minute's
  accounting is judged, the transition minutes included (the last minute of a steady phase, where the blackhole is
  installed in its last seconds, and the first minute of a recovery, where it is removed); the observed installation
  and removal times must show the fault fully blackholed for its whole length and at least 300 s of recovery after
  the removal completed (hence 360 s recoveries and 20-minute segments); any memory reading above 64 MiB fails and
  memory.peak readings must cover the run; and first_send records are validated by the reducer (run, target,
  incarnation, integer time, its minute, after the start, inside the declared sending span; a conflicting reread
  makes it unknown).
  Amendment 1 (after run 1, which stays FAIL): the blackhole is held until the fault's end + the request timeout + 1 s
  (`REMOVE_HOLD_MS` 3,000), and the generator sends one clock probe per minute, a GET of the ingress's own /healthz,
  recorded apart as the minute line's `probe_clock` and intersected by the reducer with the workload's clock sample;
  probes are never dispatches, arrivals or outcomes.
  Amendment 2 (after run 2, which stays FAIL): each judged minute must show equal scheduled load with accounted
  boundary carries (due == the constant peak and dispatched + carried_out - carried_in == due, each carry matched by
  the adjacent minute and at most the last second's arrivals plus one), with no drop and no unresolved outcome; the
  reducer now reports each minute's carried_in and carried_out.
- *Not shown.* A pod that needs its whole grace period to stop, a node failure, the `--k6-local` mode and the
  default full mode of this script, 24-hour segments, the operator and the forecaster (not installed), and any rate
  above the one used.

## Changing the fixture image of an existing installation: `staging/imageroll.py`

`prepare.py` creates objects and never updates them. The fixture image is one digest shared by every rendered
Deployment that runs it (the two routes in the control namespace, the ingress and the targets), so changing it on an
existing demonstration installation is its own journalled operation, a **transition**:

```
imageroll.py --record R status
imageroll.py --record R plan-open --new-params P [--supersedes ID]   ->  open --plan F --plan-digest D
imageroll.py --record R plan-roll                                    ->  roll --plan F --plan-digest D
imageroll.py --record R plan-complete --query-api U                  ->  complete --plan F --plan-digest D --query-api U
imageroll.py --record R plan-open-recover | plan-void | recover-plan ->  open-recover | void | recover
```

- **The fence.** `open` first appends `transition-prepared` to the `imageroll` journal, then replaces the record by
  one that names the new params file (identical except `image`) and carries an `image_transition` block, then
  appends `transition-open`. From the first receipt until `transition-complete` every other helper is refused at the
  shared mutation entry (`execlib.mutating`), in recovery follow-ups and, visibly, in its plans; `prepare.py verify`
  answers `IN_TRANSITION` (exit 5), never PASS. The fence is read from the run's receipts, so loading an archived
  record does not lift it. Ids are `ir-<sequence>-<hash over the binding and a nonce>`: a later attempt at the same
  change never shares an id, and a completion closes only the transition it names.
- **One member at a time.** Each Deployment gets ONE JSON Patch whose `test` operations (UID, resourceVersion,
  container name, old image) the API server enforces in the same request, and which writes the operation id into the
  annotation `c28.devkuban.com/image-roll`. A refusal is recorded as not-applied; an answer is accepted only when it
  shows the same UID, that annotation, a moved resourceVersion and exactly the expected spec; anything else stays an
  unresolved intent that keeps the lock. The rollout is then verified before the next member is touched: generation
  observed, exact counts, one active ReplicaSet on the new image, no pod of an older ReplicaSet left (terminating
  ones included), every pod's imageID, placement, and the Service's ready endpoints being exactly the new pods.
- **Safety, every time.** Before every patch and on every resume: the params files the transition bound are still
  those files (the same bytes are hashed and parsed) and are what this process loaded, no generator-like workload, no restore obligation,
  no unresolved intent, the structural checks of `prepare.py verify` (both PredictiveAutoscalers in Recommend, empty
  fault schedules), the reservation gate, the operator's missing replica-write permission (the `permissions.py`
  proof, in process), Ready nodes, and room for the member's worst case of extra pods. `maxSurge: 0` bounds starting
  pods, not existing ones: terminating pods overlap their replacements, so a target is budgeted with its whole
  replica count and a single-replica member with two.
- **No retry, no rollback.** A stop leaves the fence in place; a new reviewed `plan-roll` resumes (rolled members are
  re-verified and skipped, a patched member is only waited for). A member whose image changed without this
  transition's patch is `divergent` and refuses. The read that precedes a patch must be exactly the reviewed object
  (generation and spec digest of the plan), and every earlier member must still verify before the next one is touched.
- **A lost patch.** If the object still shows the old image and the original resourceVersion, the request may still
  commit, so the intent stays unresolved. `void` (under the recovery guard) sends one JSON Patch that tests the
  original UID and resourceVersion and adds `c28.devkuban.com/image-roll-void`; once applied, the lost patch can never
  commit and `recover` reconciles it as not-applied. If the original commits first, the void write is refused and
  the patch is reconciled as done.
- **Completion.** `complete` requires every member rolled and re-verified in one pass, the structural checks, the
  telemetry gate, and evidence the gate does not give: the replacement processes expose the ingress arrival
  counters, the dispatch counters of every discovered endpoint and the fixture request counters at exactly zero
  before any traffic: per series at least three fresh raw samples without a gap, every value exactly 0, the fixture
  counters only with `code="200"`. Each attempt keeps its own file (`evidence/imageroll/zero-counters-<id>-<nn>.json`);
  the terminal receipt names the one that completed.
- **Going back** is a successor transition (`plan-open --supersedes`), never automatic. It is a REVERSE only when it
  restores exactly the params file and image a forward transition started from; then members that were never
  patched may stay as they are, and its completion needs neither the zero counters nor the gate and records why (an
  image without the zero-valued counters has none before its first request). Every other successor is a forward
  transition with the full completion criteria. Abandoning a successor whose record was never published returns its
  parent to open.
- **A killed executor.** The lock of a process that died inside `open` is released by `recover` with the record that
  took it (after publication: the kept copy `<record>.before-<id>`); the fence stays, and `open-recover` then decides
  from the canonical record's path, which the transition binds. An archived copy decides nothing.

The spec comparison is whole-object: a live field the render does not set is ignored only when it holds an
enumerated server default (`imageroll.DEFAULTS`); every other difference is shown.

`status` is a report, not a gate: it shows the fence, the transition's journal state, each member's state and, for an
open transition, the problems a plan would refuse on (another record loaded, a bound params file that changed).

### The roll on a throwaway cluster: `smoke/roll-kind.sh`

The unit tests run the helper against an in-memory API and the API-server test checks the patch itself; neither has a
Deployment controller, a scrape path or a real installation. `smoke/roll-kind.sh` does, on its own kind cluster (own
kubeconfig, a local API server, the cluster UID in the records; it deletes only the cluster it created):

- **The bed.** One control plane, W and S. The images are pulled by digest inside the nodes with no registry
  credential. The metrics path is the lab's: the victoria-metrics-k8s-stack chart (pinned by version and sha256),
  reconciled by its operator, with node-exporter and the kubelet/cAdvisor scrape, everything but node-exporter on the
  control plane. The demonstration is installed as a real one is: `reserve.py` for an owner run, `prepare.py` phase by
  phase, the chart release with prepare's staging values, a StorageClass that retains.
- **bedcheck.** The permission proof and the UNMODIFIED telemetry gate must work on the bed before anything is
  rolled: with an image whose counters are born at the first request, the gate's only refusals are those missing
  series; anything else is a bed mismatch and stops the smoke.
- **Scenario `forward`** (12 replicas per target, about 90 minutes): `open`; `roll` in a process group of its own,
  killed with SIGKILL after two members; the dead executor's lock refuses an apply while status and planning still
  answer; `recover`; the fence stays; the reviewed resume; exactly one applied patch per member; and from the cluster
  itself: the Deployments differ in the image only, all pods are new and on the new digest, the ready endpoints are
  the new pods, the release's pods are untouched. Then cold completion: re-planned read-only until a fresh window is
  clean, because the new ingress keeps the dispatch counters of the old target pods it discovered for a while
  (`retiredSeriesKeep`), and nothing is classified away. Then the routes (stage `routes`).
  (The bed is an installation whose release enforces NetworkPolicies, and its params say so, as a real
  installation's do: only then does `prepare` render the route policies that let the operator reach the routes and
  the forecast route reach the forecaster. Until this stage existed the bed's params said the opposite and its
  operator could reach neither route, which no stage noticed.) Both route Deployments
  must be served only by Ready pods of the new image, each route's Service must select exactly those pods and land
  on the route port of their forwarding container, and each must forward one real request. For the metrics route
  the operator's own telemetry query for one target, at one fixed past instant, goes through the route and directly
  to the store, and both answers must be one well-formed series at that instant with identical data (an answer's own
  text is never copied into a log). For the forecast route the forecaster's
  serving certificate is read from the forecaster pod itself, a TLS connection through the route is then verified
  (chain and name) against exactly that certificate and the route's DNS name, and `/health` and `/ready` must be
  answered by the application over it. The trust mode is a pinned serving leaf: it does not establish trust under
  the operator's CA, and a documented 503 from `/ready` shows that the answer was forwarded, not that the forecaster
  is ready. No credential is read or used: this shows forwarding and the forecaster's liveness, not prediction
  capability; and a port-forward to a Service enters the selected pod directly, so neither the ClusterIP path nor
  NetworkPolicy behaviour is part of it (the PA conditions the operator reports are archived beside it as supporting
  evidence from the real client). Then ONE unmodified `bounded.py` admission run, of which the
  origin's first minute is asserted (the generator ran before the origin; raw ingress samples bracket the minute
  from a zero; the reducer observes it). Then an endpoint leaves and another arrives, read from the ingress's own
  counters without and with requests.
- **Scenario `reverse`** (4 replicas, a reduced size, about 10 minutes): a roll held before the fourth member's patch
  by a smoke-only barrier (a `kubectl` in front of the real one on the executor's PATH that passes every call through
  until three members are rolled and then waits; no answer is fabricated and no helper code changes) and killed
  there; the mixed state asserted; a successor transition with the original params (kind reverse); the fence
  continuous; the three members rolled back; completion without an observer, with its limitation, which the gate then
  shows to be real.

Its results are functional smoke evidence, not production performance or admission evidence. It does not show a lost
patch response (the API-server test and the unit tests do) or the same endpoint identity leaving and returning (the
fixture's unit tests do). A fixture built locally can be used through an owned local registry for development
(`REGISTRY_MIRROR`); a qualifying run uses published digests.

## Upgrading the release of an existing installation: `staging/release.py`

The chart release is changed by one reviewed helper, never by a typed `helm upgrade`. An upgrade is exactly one
declared change set, planned with the operator in Recommend and no replica-write permission.

| `release_upgrade.change` | What may differ between the two renderings |
|---|---|
| `forecaster` (default) | the forecaster's image and one added environment entry, `WATCH_NAMESPACES=<the demonstration namespace>` |
| `operator` | the operator's image; with `"forecaster_image": true` also the forecaster's (a new version of the product is both); with `"central_forecast": true` also the one added entry `CENTRAL_FORECAST_USE=enabled`; with `write_allowlist` (namespace, name, UID of ONE Deployment) also its `SCALE_WRITE_ALLOWLIST` entry, which permits nothing by itself |
| `operator-config` | on the same image, that one entry `CENTRAL_FORECAST_USE=enabled`: added (`"central_forecast": true`) or taken out (`false`) |
| `version` | a new version of the chart as a whole: both images, and whatever else differs, word for word as `declared` in the record says it: `{object, path, installed, new}`, each place once. What differs and is not declared is refused, and so is what is declared and does not differ. Refused whatever is declared: an added object, a Secret that differs or goes, a hook, and a difference in something that the sanitizer does not show (a credential, the contents of a ConfigMap) |

No rendering may let the operator write replicas: that permission is two objects of their own, which exist only during
[an Active period](#the-active-period-of-one-autoscaler). While they are there, this helper plans nothing that Helm may run.

For `version` a first plan with `"declared": []` prints under `difference.found` what there is to review. A person reads it and
copies it into the record. What one rendering does not have lacks its word, `installed` or `new`. When a list of named things
(environment entries, containers, volumes) gets another order, a new member or loses one, all its names in both orders are a place
of their own, `[order]`: an environment entry can refer to one that stands before it.

For `operator` and `version` the live CRD must already BE the new chart's own CRD: the same revision label, the same whole spec (an old
schema under the new label is refused, and so is a newer revision) and Established; the plan binds both digests and the
apply computes them again. Helm never upgrades a CRD: `kubectl apply --server-side` of that file is a separate reviewed
step before the plan. The live forecaster must
equal the installed rendering as well. A rollback restores the previous operator and leaves the CRD; the previous
operator's first status write erases status fields it does not know, the central forecast's evidence days among them.

```
release.py --record R status
release.py --record R plan-upgrade   ->  apply-upgrade  --plan F --plan-digest D
release.py --record R plan-rollback  ->  apply-rollback --plan F --plan-digest D
release.py --record R plan-dispose   ->  dispose        --plan F --plan-digest D
release.py --record R recover-plan   ->  recover        --plan F --plan-digest D
```

The record gets a section `release_upgrade`: `from` (the installed revision, the commit whose chart tree was
installed, its values file and sha256), `to` (a NEW immutable values file and its sha256), `helm` (binary, sha256,
version, timeout, kube_version and, for the offline renderings, api_versions) and `metadata_reader` (the
`c28-secretmeta` binary and its sha256). The new chart is the tree of the record's `source.commit`, which must be the
clean executing checkout.

**What is installed is a person's word here.** Of the cluster only the Deployments are compared with the rendering of
`from`. Helm goes by the manifests that it has stored: an upgrade deletes what is in the stored one and not in the new
rendering, and a rollback puts the stored one back, whatever it holds. They hold the certificate's private key as well, and
the helper never reads them. So whoever reviews the record compares `from` with the last applied plan of this release:
commit, values and the sha256 of the rendering.

- **No Helm and no metadata reader is executed unless it is the record's.** Each one (in planning, apply, status and
  recovery) is checked against the recorded path and sha256 first, and runs through
  `staging/procgroup.py`: a process group of its own that cannot act before its identity is on record, a whitelist
  environment, a deadline for the whole group (TERM, then KILL), and a proof from /proc that the group is empty.
  Output is counted and hashed, never stored; a read's answer is parsed in memory and dropped. The `kubectl` and the `git`
  that the helper asks are the ones of `PATH`, and they only read.
- **The plan** renders the installed chart tree with the installed values and the new tree with the new values,
  offline, and compares the UNSANITIZED documents in memory, Secrets included (a redacted value equals every other
  redacted value, so the sanitized renderings are only hashed and shown). It refuses any difference but the
  declared ones: an added, removed or renamed object, a Role, a NetworkPolicy, a ConfigMap, a Secret, a literal value,
  another field of the changed Deployment. The one exception is the forecaster's generated TLS Secret: offline each
  rendering makes a new certificate, so only its shape is compared. A plan names objects and paths, never values.
- **What the offline renderings cannot show.** The plan lists every template of both chart trees that reads the live
  cluster (`lookup`, `.Capabilities`). The one reviewed `lookup` keeps the forecaster's TLS Secret across
  upgrades (the plan binds that Secret's live UID and resourceVersion for the read-back). It is accepted by CONTENT:
  the template and the helpers it includes must have the reviewed sha256; another template with a lookup, or that
  file changed, is refused until reviewed. Capabilities must be bound in the record. An offline rendering is that of an
  installation, revision 1. So both charts are rendered once more as in an upgrade (`--is-upgrade`), and an object that comes
  out differently is refused, in whatever words the template asks. Refused as well: a template that asks for the `Revision`
  (the notes may), a hook, which Helm would run beside the declared change, and a packed subchart, whose templates nothing
  searches here.
- **Also bound:** the release's history (each description as a class and a sha256, never its text), the storage
  Secret of the installed revision by UID and version (metadata only), both chart trees (extracted once under the evidence
  directory and verified file by file against git's listing), the live forecaster against the installed rendering
  (every field, minus enumerated server defaults), the TLS Secret's metadata and the release's pods with their restarts, the
  other helpers' safety conditions, the permission proof for the operator, the forecaster AND the trainer (which a
  statistical release of this commit's chart no longer has: with `version` it is asked for as long as its ServiceAccount is
  there), and the argument array, whose options are an exact ordered list. Not for a rollback: the pods, because those of the version that it takes back
  may be crashing, and the Secret, because Helm puts the old certificate and key back, whatever is there now (the plan says so).
  A release that crashes is rolled back first: an upgrade needs pods that stay the same between its plan and its apply.
- **The call** is journalled with the shared intent protocol (unsafe, the intent, the launch identity, then the
  release of the command), so every other helper's "no open intent" gate sees it.
- **The last look.** The apply makes the plan again, but the proofs in it take minutes, and Helm acts on what is there when it
  runs. So while Helm's process waits at its gate, there is a last look. It asks the cluster again: which APIs it serves (there
  may be another kind of autoscaler now), the other helpers' safety conditions, an open Active period, and all that the plan
  has bound of the release, the history and the storage Secrets last. Then the files of this host: the charts, the values, the
  checkout and the Helm binary, and whether the lock file and the kubeconfig are still the ones that this command began with.
  When anything has changed the gate stays closed: nothing was executed, the journal and `status` say why, and when that is put
  right the same command may be typed again. (A lock file that somebody deleted during a guarded rollback is put right by typing
  `apply-upgrade` once more: it is refused, and leaves one.) What does not answer is asked again, for twenty seconds and once at
  least. A look that is more than a minute old when Helm would go on is none: a helper that was stopped meanwhile (Ctrl-Z)
  would let Helm act on what it saw before.
  For a **rollback** the look leaves out the safety conditions, the charts, the values and the checkout. Helm does not read them
  then, and an edited file or another load that comes while the proofs run is no reason to keep a bad release. The plan of a
  rollback does ask for them, when it is made and when the apply makes it again: while one of them fails, a node under memory
  pressure for instance, there is no plan, and what to do is a person's decision.
  Not asked again are the release's pods and the permission proof, which takes the minutes: whether an identity may write
  replicas does not depend on Helm, and neither rendering brings such a right. And nobody sees what changes after it was asked,
  until Helm has ended: the first things are asked some ten seconds before Helm goes on. Afterwards the history and the storage
  Secrets are compared once more.
- **The outcome is read, not inferred from the exit status.** `applied` needs revision from+1 as the newest,
  `deployed`, with a storage Secret that carries this operation's identifier (a Helm release label) and the UID
  first seen, and the installed revision's storage Secret still present at its bound UID. A `failed` or
  `pending-upgrade` revision of ours, no revision evidence after Helm executed (whatever its exit), a revision that
  is not ours, a missing or replaced storage Secret, a group not proven empty or a failed read all keep the lock.
  Nothing is retried, and the same operation identifier is never submitted twice. A command whose gate was never
  opened certainly did not execute and may be planned again.
- **Rollback** is `helm rollback` to the installed revision: a NEW revision that restores the installed chart and
  values. After an applied upgrade it is an ordinary reviewed operation. For a failed or pending upgrade it runs under
  the recovery guard, with the dead executor's lock retained and only that upgrade's intent open. What Helm does
  depends on two storage Secrets, the installed revision's and the upgrade's, and nothing here reads them. So the plan
  binds both by name, UID and version, and both are looked at again: in the last look, and when Helm has ended (replaced:
  `foreign`; gone: `unknown`). The first must be the one that the upgrade recorded before it ran, the second the one that
  was there when its outcome was first read. Helm prunes old revisions (`--history-max`): nobody returns to one that is gone,
  and the plan says so. Helm does not mark a rollback as ours, so it counts only when our own Helm process ended cleanly and
  the expected revision appeared as a rollback to the destination. If the helper is interrupted after the rollback's `applied`
  receipt, the next `plan-rollback` is a `finalize` plan: it records the reconciliation and releases the lock without
  running Helm.
- **Recovery** decides only what is proven, and nothing while a helper is at work: an intent without a launch receipt never
  executed; a released upgrade is done only when its own revision is deployed and its process group is gone; everything else
  stays unresolved.
- **Disposition.** An interrupted rollback whose revision exists is settled by a reviewed disposition, which runs no
  Helm and changes nothing in the cluster. `plan-dispose` gathers the evidence and refuses unless all of it holds:
  only this helper's intents are open and each one's process group is gone; every released command's revision is in
  the history; the newest revision is the one deployed revision, and its storage Secret the one that the helper saw
  first, if it saw one; and the release is in exactly one of two states, shown by the live forecaster equalling the
  installed or the new rendering in every field together with the matching revision (and, when that is a rollback, the
  storage Secret it returned to being still the one that the upgrade recorded). `dispose` recomputes the plan (the state
  must not have moved during the review), enters the recovery guard, journals the disposition and releases the lock. A
  release in neither state is brought into one by hand first. When the storage Secret that a rollback returned to was
  replaced or is gone, every plan refuses for good, because nothing here can say what Helm has restored: a person compares
  the live objects with the installed chart's rendering, brings the release into that state, and moves the journals and the
  lock file into the evidence before a new record begins. NOT disposable: a released command WITHOUT revision
  evidence. A request the API server accepted can still commit after the client is gone, and neither two equal
  observations nor a waiting time shows that it will not; in version 1 that case stays unresolved, with the lock held.

`applied` means that Helm recorded our revision as deployed. The application read-back (pods, certificate,
PredictiveAutoscalers, ledger, permissions) is a separate reviewed step. The helper is run directly: starting it
through the systemd unit wrapper is not supported (the wrapper's ownership proof is not part of its recovery).
No test runs Helm: the helper is tested against a fake Helm state machine that speaks the runner's interface, and the
runner has its own tests with harmless local commands; a smoke with the real Helm on a throwaway cluster is a
separate step before first use.

### The helper with the real Helm on a throwaway cluster: `smoke/release-kind.sh`

No unit test runs Helm. `smoke/release-kind.sh` does, on its own kind cluster (own kubeconfig, a local API server, the
cluster UID recorded once and required on every invocation; it deletes only the cluster it created and publishes its
result only after that cleanup). The bed has no metrics stack (nothing here reads telemetry), only the scrape CRDs
from the pinned metrics chart. The demonstration is installed as a real one is, and the chart release as revision 1
**from the installed chart tree** (`release.chart_artifact` of `--from-commit`, not the working tree) with the
installed values and statistical image. The driver (`smoke/release_kind.py`) then writes the candidate record (the new
image, `release_upgrade`, the real Helm binary and `c28-secretmeta` pinned by sha256) and runs ONE scenario per
cluster:

| Scenario | What it shows |
|---|---|
| A | upgrade, then rollback: `applied` twice; the operation label and the storage UID through the real metadata reader; from the cluster itself every object the installed chart renders (cluster-scoped objects and objects of other namespaces included; a Secret by its metadata only) except the forecaster's Deployment, ReplicaSets, pods and EndpointSlices keeps its uid and resourceVersion, untouched pods keep their containers, and the Deployment differs in the image and the one environment entry only; the TLS Secret's UID and resourceVersion and the certificate served by the NEW forecaster pod are unchanged (a port-forward to that pod, a fresh connection); the three permission proofs |
| B | a failed upgrade (a digest that does not exist, a short timeout): `failed`, the lock kept, nothing retried; the guarded rollback |
| C | Helm's process group is killed (from the journalled identity, once the pending revision is in the history and the group is alive): `unresolved`; the guarded rollback from `pending-upgrade` |
| D | the executor is killed while Helm, held by SIGSTOP, is alive: recovery refuses ("it is alive"); after SIGCONT Helm finishes and recovery reconciles the upgrade as done |
| I | the same state settled by a disposition as `upgraded` |
| E | an interrupted rollback: recovery refuses; `plan-dispose` shows the installed state; `dispose` settles exactly that intent |
| H | a guarded rollback interrupted inside the recovery guard, both intents open: one disposition settles both, entering through the takeover of the dead recoverer's guard record |
| F | finalize: the guarded rollback runs in a child interpreter that kills itself (SIGKILL) right before the upgrade's reconciliation (a wrapper around the receipt writer in that child only); the next plan is `finalize` for the same revision and storage UID; applying it takes the guard over and submits no further upgrade or rollback |
| G, K | no revision evidence for an upgrade (G) and for a rollback (K), by a RECORDED SHIM in place of Helm that passes every read to the real Helm and exits 1 on the mutating command without contacting the cluster: `unresolved`; `plan-dispose` refuses three times; the lock stays; nothing is submitted again. A synthetic refusal test, not transport-loss evidence |
| O | the change set `operator`, with `--new-operator` instead of `--new-statistical` and `--from-commit` naming the installed chart: on the older CRD the plan names the CRD, applying that plan is refused and no Helm runs; the working tree's CRD is applied server-side without force to the same object; then upgrade and rollback as in A, with the OPERATOR's Deployment, ReplicaSets, pods and EndpointSlices the only changed objects, and the forecaster's pod, its served certificate and the TLS Secret the same ones throughout |

A kill is injected only after the driver has seen the real command progress (its launch receipt, its revision in the
history, its recorded leader alive); a boundary that is not reached is reported as an unsuccessful scenario setup,
never as a pass. A signal goes to a Helm group only when it is proven to be the recorded one (the recorded leader with
its recorded start time on this host and boot: a group id can be reused, so liveness alone authorizes nothing) and
never to the driver's own group, session or parent. Every path ends in the same cleanup: the helper processes are ended
first, then their last launch receipts are read, then each recorded group is ended and must be seen empty within a
bound; finally the process table is searched for anything naming the run's kubeconfig, which is only reported, never
signalled (a command line is not ownership). A journal that cannot be read, a signal that could not be sent, a group
that is not proven empty, an incomplete search or a process it finds is a failed run, whatever the scenario showed. Mutating Helm commands are counted from
the helper's journal and compared with the release's history.

What the driver writes about cluster objects is their identity only (uid, resourceVersion, generation, owners,
container ids and restart counts, image references and the NAMES of environment entries): the objects themselves are
compared in memory and never reach a file. After every scenario the work directory is searched for anything Helm
printed.

Its results are functional smoke evidence, not production evidence: it shows nothing about a lost API response, a
lab cluster's timing or admission webhooks, or the application after an upgrade. A new statistical image built
locally can be used through an owned local registry for development (`REGISTRY_MIRROR`); a qualifying run uses
published digests.

## The Active period of one autoscaler

For a limited time one autoscaler of the demonstration may change the replica count of its Deployment. The release never holds
that permission. It is made of three objects in the demonstration's namespace, all with the name `pa-demo-active`:

| Object | What it is |
|---|---|
| Job ([active/job.yaml](active/job.yaml)) | the time limit. It starts no pod (`parallelism: 0`). It has a deadline (`activeDeadlineSeconds`), and `ttlSecondsAfterFinished: 0`: when the deadline has passed, it has failed and is deleted at once |
| Role and RoleBinding ([active/permission.yaml](active/permission.yaml)) | the permission: `update` on the scale of ONE Deployment, for the operator's ServiceAccount. Both belong to the Job (`ownerReferences`), so the garbage collector deletes them when the Job goes |

So the permission has an end from the moment it exists, and no program has to be there to take it away. Measured on Kubernetes
1.35: gone within a second after the deadline, and within half a second when somebody deletes the Job, or when it is made for a Job that is no
longer there.

```sh
active/grant.sh KUBECONFIG CONTEXT 2027-01-09T00:25:00Z
```

- **[grant.sh](active/grant.sh) makes the permission last**, and each step only when the one before it has succeeded. The deadline counts
  from the Job's `status.startTime`: a Job that no controller has seen yet has no end. And a RoleBinding that names the Role
  `pa-demo-active` already gives its subject the right as soon as the Role is there, so there must be none before. When it ends
  without being sure, it says so, with the command that takes the permission away.
- **To end it at once**, from any host: `kubectl -n demo delete rolebinding,job pa-demo-active`. The RoleBinding is the right itself. Without
  it nothing can be written, also while no controller manager is there to clean up after the Job.
- **Prove it before the autoscaler becomes Active, and again during the period:** `permissions.exact_grant` accepts this one right and nothing
  else, `permissions.verdict` its absence. Compare the Job's start and deadline with the end that you have kept: the deadline and the
  Job's own note can both be patched.
- **While the deadline passes with a steady demand, nothing shows it:** the operator has nothing to write. Its status says so with the first
  write that is refused. So end the period yourself, and let the deadline be the net.
- **Do not delete the Job with `--cascade=orphan`**, or through the API without a propagation policy (for a Job of `batch/v1` that means the
  same): the permission then stays without an end.
- `release.py` refuses to change the release while the RoleBinding is there.

## Before a run: the shared lock directory (`staging/lockdir.py`)

Every helper that changes the cluster takes the one mutation lock in the record's `lock_dir`. A pre-flight looks at
that directory with

    staging/lockdir.py --record R status        # exit 0: clear; exit 3: not clear; read the whole answer

It is read-only: it creates, writes, locks and removes nothing, and follows no symbolic link. Every entry is
classified:

| Entry | Meaning |
|---|---|
| `<uid>-<scope>.lock` | a mutation lock: an execution is running or crashed (the helper's `recover-plan`); reported with what its owner record proves (alive, terminated, unknown) |
| `<uid>-<scope>.lock.recovery` | a recovery in progress or interrupted; the next recovery takes a dead recoverer's guard over |
| `<uid>-<scope>.lock.recovery.flock` | the recoverers' flock file. **Expected and permanent** once a recovery has run. It is never deleted to make the directory look empty: a deleted file would let two recoverers each hold "the" flock |
| a regular file of one of these three forms with another cluster's uid | named, not judged |
| anything else, whichever cluster its name carries | unexpected (an interrupted guard publication, an unknown name, a directory, a symbolic link): explain it before a run |

The lock directory itself must be a real directory: a symbolic link in its place, dangling or not, is reported as a
problem and not followed; only a path that does not exist at all counts as never used.

`clear` means no lock, no recovery guard, nothing unexpected and nothing unreadable. It says nothing about open
intents or obligations: those are each helper's own `status`.

Beside these entries there is the host lock, which is no file: the kernel keeps it under the UID of the cluster, and it ends
with the last process that holds it. `clear` does not speak about it. The helpers of the evaluation scope take it before their
lock file and keep it until that file is dealt with, and so does Helm while it runs. So on one host no helper runs beside that
Helm, whatever directories their records name, and also when the helper that started it was killed: whoever comes second is
refused and has done nothing, and `ss -xap | grep <uid>` shows the PID of the first. Nobody waits for it. A helper that stops a
load (`session.py`, `bounded.py`, `calibrate.py`) takes only its lock file, because another one can hold the host lock for
minutes and a load must not run on for that. (For its turn to write a receipt every helper waits ten seconds at most.)
`bounded.py restore`, which brings the target back as well, takes it like the others, and so does `boundary.py`. A crashed
helper leaves its lock file. The legacy scope, whose readers work for hours, does not take the host lock.

## Restore to the common starting count

```sh
session.py --record R restore-plan                        # read-only: writes the plan file, prints its digest
session.py --record R restore --plan F --plan-digest D    # restore exactly that reviewed plan
session.py --record R recover-plan | recover --plan F --plan-digest D   # after a refusal, timeout or crash
```

`restore-plan` lists every arm whose desired replicas differ from the **common starting count** (or that has not
converged at it), each bound by name, UID (from `targets.json`), generation, resourceVersion and current replicas. The
count is frozen, never a CLI value: every arm's rendered Deployment `spec.replicas` (`render.FIXED_REPLICAS`, 2), the
same for every arm and at most `residency.idle_arm_replicas`; for a confirmation record the arm renderings must equal
the signed run-lock's (`arms.<arm/profile>.rendered_sha256`). The plan refuses while any session is open or unresolved,
any intent or earlier restore is unresolved, or any generator Job or Pod of the run remains (terminating and finished
ones included). Per arm, the writer must be shut down or provably write nothing, otherwise that arm is listed under
`refused` with the reason and left alone:

| Arm | Writer inactive when |
|---|---|
| PA-R, PA-N, PA-E | the writer inventory (HPA, KEDA, both PA API groups, any namespace) is exactly the arm's own PredictiveAutoscaler (the UID `prepare.py` created), its `spec.mode` is `Recommend`, and the operator reports `status.mode: Recommend` at `observedGeneration` >= `generation`. In Recommend the operator decides and records but never writes the target. |
| H-CPU, H-RPS | no writer at all: their HPA/ScaledObject exists only during their session (`session.py` creates it at start and deletes it, and waits for KEDA's generated HPA to go, at stop). An HPA cannot be paused, so any HPA, ScaledObject or `keda-hpa-<target>` refuses the arm. |

`restore` recomputes the plan under the shared evaluation lock and runs only the reviewed digest. Each arm is one
journalled step (intent before, outcome after): the cluster UID re-check, a re-check of the bound Deployment, `PUT
.../deployments/<name>/scale` with the read resourceVersion and the UID (a Scale response without `spec.replicas` means
0), then a bounded wait (record `restore.timeout_s`, default 600) until desired, status and the owned Pod census through
the ReplicaSets (terminating Pods included, the admission's accounting) equal the count with every Pod Running and
Ready, the writer still inactive and the desired count unchanged. The writer and the bound Deployment are re-checked
immediately before each arm's write (after the earlier arms' waits), both before its intent and inside it. The write's
progress is persisted as `restore-write` receipts bound to the step: `not-submitted` when the pre-write check refuses,
`submitting` durably before the request, then applied (with the resulting generation), refused or unknown. Only a
request marked `submitting` can be recovered as a lost response; a change after an unsubmitted or refused write is
someone else's and stays unresolved. A refusal, a timeout or a crash leaves the step unresolved and the lock held;
`recover` accepts only a transition consistent with that intent and receipt, with the writer provably inactive again:
done when the write applied (or a lost response took exactly one generation step to the count) and the arm converged;
not-done, state `applied-convergence-pending`, when it applied but has not converged (admission keeps refusing the arm,
selected or not); not-done, state `not-applied`, when nothing was written and the Deployment is at its planned
generation and replicas; unresolved for anything else (gone, replaced, an unexplained generation change, another count,
an active writer). It then closes the restore record (`restore-closed`, `resolved` true or false, each unfinished arm's
state). A session start refuses while a restore is open.

A restore never touches a writer (mode, min/max bounds), a fault schedule, the quota, the recorder or any history path:
the PredictiveAutoscalers stay in Recommend and keep collecting their forecast and decision history, the ingress and
recorder keep observing every target, and the receipts (`restore-begin`, the per-arm intent/step, `restore-closed`)
record when and why a target's replica count changed, so the replica series around a restore stays attributable.

## Capacity calibration (S5a): `staging/calibrate.py`

```sh
calibrate.py --record R [plan]                            # read-only: plan file + digest (objects, bounds, admission)
calibrate.py --record R apply --plan F --plan-digest D    # create, select work_iterations, search c0, ceiling probe, close
calibrate.py --record R status | verify                   # journal summary | live contract check (closed: offline recompute)
calibrate.py --record R request-stop --reason TEXT        # ask the running executor to stop (arrivals first)
calibrate.py --record R stop-plan | stop --plan F --plan-digest D       # after a crash or refusal
calibrate.py --record R recover-plan | recover --plan F --plan-digest D
calibrate.py reduce --bundle evidence/calibrate/<id>      # offline: recompute c0 from the evidence bundle alone
```

Manifest section 3's capacity calibration at fixed replicas with no autoscaler, never against a confirmation target.
The record's `calibrate` section names a **calibration contract** (`c28-calibration-contract/v3`; v1 contracts, which predate the endpoints-rr ingress and its discovery gate, are refused, while recorded v1 bundles still reduce; v2 contracts, whose dispatch identity omits the ingress's no-ready rejections, are read-only: status, verify, stop and recover of their own calibration and the reduction of their bundles are unchanged, while plan and apply refuse them), frozen independently of
the unfinished params (only their reservation stage is read): cluster and node UIDs, namespace, source commit and the
hash of `load/c28-calibrate.js`, the S1 `images.json` with its fixture and generator digests (taken from the record,
never hardcoded), the candidate (CPU/memory requests and limits, max_inflight, max_queue, queue timeout, GOMAXPROCS,
response size, startup delay), the work_iterations selection, ingress and generator resources, the observer (query API,
the evaluation's 15 s scrape cadence, staleness, scrape kind, the exact queries, and `observer.discovery`: the ingress's synced and stale gauges, its scrape timestamp, its endpoint membership, per-endpoint dispatch and (v3) `no_ready`, the `c28_ingress_no_ready_endpoints_total` of the target), the criteria (the manifest's numbers,
which cannot be changed, the queue rule, the limit bounds, the 1.2 ceiling factor), the search bounds and limits
(maximum trials, total deadline, seed, timeouts), the admission budget and the rollout guard. Placeholders, non-finite
numbers and unknown fields are refused. The calibration ID is `c28cal-<10 hex of the contract digest>`: any change to
the candidate is a new calibration, an ID is used once, and results are never combined across IDs.

Stages, all inside one reviewed plan (it authorizes the algorithm and its limits, never an arbitrary load):

1. **work_iterations selection.** Two fixture variants (`<id>-w0`, `<id>-w1`, one per predeclared value), each alone at
   one replica: idle CPU over `idle_s`, then one trial at the declared rate below saturation. Cost = (fixture CPU in the
   window - idle CPU) / successful requests per second. A value qualifies when its trial passes every criterion and its
   cost is inside the declared range; the cost closest to the target wins, a tie goes to fewer iterations. If neither
   qualifies the calibration stops NOT READY for a revised candidate. The choice is a receipt before any c0 trial, and
   both measurements stay in the evidence.
2. **c0 search** on the selected variant for 1, 2 and 4 replicas: three 15-minute measurements after 5 minutes of
   settling per plateau, a bracket (factor `bracket_factor`) and bisection to <= 5 %, every choice a receipt. A pass at the
   arrival ceiling is an unresolved lower bound, a fail at the floor no qualifying rate; any incomplete, limited or
   stopped trial halts the calibration (never bisected across). c0 = min over counts and repetitions of Q/n, c = 0.875 c0,
   and every repetition's 4-replica/1-replica linearity must be >= 0.90.
3. **Ceiling probe**: one trial at 4 replicas at 1.2 x Q4, inside the authorized maximum, whose arrivals must be
   uncensored (no generator drops beyond the bound, every dispatched arrival received by the ingress, generator and
   ingress throttling within bounds). Generator drops are never attributed to the fixture.

Every trial goes through a pinned calibration ingress on W (offered demand is counted before the fixture can reject
it), one k6 Job on S (`load/c28-calibrate.js`: settle and measure scenarios, its summary in the pod's termination
message, a finite `activeDeadlineSeconds`). Scheduled, dispatched, received and terminal outcomes are reconciled;
missing outcomes are unknown (never successes), any dropped arrival in either scenario is a limit, more arrivals at the ingress than the generator dispatched is
incomplete evidence, and the dispatch reconciliation never hides a missing dispatch: k6's dropped + dispatched must be
the scheduled count or k6's one boundary iteration more (zero dropped arrivals is the criterion; an absent
`dropped_iterations` counts as zero only when every scheduled arrival was dispatched). The observer window is the
measure scenario's actual start as k6 recorded it, never the container start plus the nominal settling. Guest steal
above 5 % for five consecutive one-minute bins on W or S, or a missing steal observation, stops the trial. The
work-selection idle interval must be proven idle (ingress and fixture request counters unchanged, waiting queue and
in-flight 0). **Queue rule** (on the WAITING queue; in-flight work is recorded separately): with the window cut into
60 s bins, END = mean of the last `edge_bins` bins and
INCREASE = END - mean of the first `edge_bins`, a repetition fails when END / replicas > `max_end_backlog_per_replica`, or
when INCREASE > `max_increase` AND the least-squares slope > `max_slope_per_min`; bounded growth below those numbers
passes.

The rollout guard judges OnDelete DaemonSets and StatefulSets (pods deliberately kept on an older template, such as
prod's velero node-agent or the VictoriaMetrics StatefulSets) by observed generation, expected pod count and all their
pods Ready and non-terminating, not by revision lag; RollingUpdate objects keep the strict rules. Each plateau records
the guarded owners' generations and pod UID/revision/restart sets, and any replacement, restart, revision or template
change during it stops the trial. Every expected source (each fixture pod, the ingress, the generator while it runs,
W and S for steal) must show a fresh raw sample (a `timestamp()` query per source, `observer.freshness`) at every
evaluation (every step present, the newest raw sample judged against the gate time), so one pod's missing series cannot
hide inside a sum. New pods get a bounded observer warm-up (`observer.readiness_timeout_s`, safety guards active)
before any idle interval or load begins. The ingress's endpoint discovery is a gate (contract v2): before any load it
must report synced 1 and stale 0 from a fresh scrape and route to exactly the variant's live fixture pods (its
`c28_ingress_endpoint` series from that same scrape), or the trial is refused when the warm-up times out; during the
measurement a stale flag, a missing or old discovery metric, or a membership mismatch stops the trial as incomplete
evidence, and the result re-checks every evaluation of the measurement window from the recorded series (a blip between
two live polls invalidates it too). Each trial records the per-endpoint dispatch (`c28_ingress_dispatched_total` by
`endpoint_pod`): every arrival dispatched exactly once or, with a v3 contract, answered 503 by the ingress because the
target had no READY endpoint (sum + the `no_ready` delta = received, read with the same aligned before/after readings;
v2: sum = received) and only to the trial's fixture pods, with the round-robin's spread reported, never judged. The
no-ready 503s stay inside the failure fraction and latency that k6 measures and are reported in the dispatch detail,
never judged again; an absent `no_ready` counter is 0 only from a successful query of the proven fresh, unchanged
ingress, while a failed or stale reading, a series that disappears or a reset is incomplete evidence, also across
trials (once an earlier trial saw the counter on the same ingress pod identity, a later absence or a lower value is
incomplete, derived from the earlier trials' recorded results, so the reducer replays it). Under v3 every ingress
counter reading and its supporting `up` response must be a successful range response (status `success`, resultType
`matrix`) before it is read, so an error answer is never an absent counter. No discovery, membership or
stray-endpoint check is waived. Dispatched, received and answered arrivals reconcile
with tolerance 0/0. The idle CPU baseline is averaged only after a washout of the 60 s rate window plus one CPU scrape
interval.

The writer census uses fresh discovery every time: a writer API group that a successful discovery does not serve (on
prod today, the new PredictiveAutoscaler group) is recorded as "API discovery-proven absent" in the reviewed plan and
the receipts, a failed or malformed discovery refuses, and any change of that availability during the calibration
stops it. CronHorizontalPodAutoscalers count as replica writers (also in the shared inventory session and
prepare use); a VerticalPodAutoscaler on a calibration object is allowed only in updateMode Off and recorded.

Before and during every trial, and once more before a completed trial is accepted: the measured configuration equal
to the reviewed rendering, compared strictly (owned objects, the trial's Job, every admitted pod: every container and pod
field, a field the rendering omits must be absent unless it is a listed API default, and admission may add only the
not-ready/unreachable NoExecute 300 s tolerations; only the controlled replica count may differ), the observer queries proven to select exactly the live pods
with fresh data, the interference stop, the reservation with this calibration's own objects recognized only through their
journal-recorded UIDs (`reserve.verify(calibration=...)`: the pod's ReplicaSet must exist with exactly the referenced UID
and belong to one of the journal's Deployment UIDs, or the pod's Job must be one of its Job UIDs; no name prefix), the
calibration footprint plus every other live pod within 75 % of each node's live allocatable, no rollout in progress for
any workload with a pod on W or S or for the contract's extra owners (capacity is never measured during platform
rollouts), no writer of the fixture or ingress, the owned objects at their UIDs, no session or run generator active, no
injected sidecar, a fresh observer, no stop request and the total deadline. A violation stops the trial: the Job is
deleted and its pods proven gone before anything else is touched. Mutations hold the shared evaluation lock with
intents and outcomes; an unknown outcome or an unproven cleanup keeps the lock until `recover`. An interrupted
measurement is recorded as interrupted and never resumed.

The evidence bundle (`evidence/calibrate/<id>/`) holds the contract, the rendered objects, per trial the Job, pod
snapshots with their image identities, the raw observer responses and the derived result, then the manifest of hashes,
the certificate (READY or NOT READY with every reason; the 1.2 x Q4 probe is the calibration's own ceiling, and the
experiment's maximum-arrival admission stays PENDING, curves with CPU and throttling, every unsuccessful trial) and the
hash-chained journal. `reduce` recomputes everything from that bundle and refuses any difference. The certificate says
what it does not cover: the CPU HPA target, the startup profiles, the twelve-replica layout and single-pod bursts are not
qualified by it, and no prospective history or confirmation evidence starts during calibration.
