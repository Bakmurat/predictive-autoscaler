# Coexistence with other autoscalers

The replica count of a Deployment or an Argo Rollout must have exactly **one owner**. Kubernetes does not arbitrate between
controllers: if two of them write `spec.replicas` (or the `/scale` subresource) of the same one, each overwrites the other on
its next sync and the workload flaps between their answers.

## What the operator does (this version)
- **It refuses to share the replica count.** On every reconcile, and therefore before every write, the operator reads
  straight from the API server (no cache) every other object that can own the target's replica count. The target is one
  object, by kind, API group and name: an HPA on a Deployment is no conflict for an autoscaler of the Rollout with the same
  name, and the other way round.
  - a HorizontalPodAutoscaler whose `scaleTargetRef` is the target, whatever its name (KEDA's generated HPA is
    `keda-hpa-<scaledobject>` unless the ScaledObject sets a custom name);
  - a KEDA ScaledObject on the target, unless it is paused with `autoscaling.keda.sh/paused: "true"`.
    `autoscaling.keda.sh/paused-replicas` makes KEDA hold that count, so it is a writer; the directional pauses
    (`paused-scale-in`, `paused-scale-out`) are not a pause;
  - another PredictiveAutoscaler in `Active` mode on the same target (both refuse; neither wins);
  - any PredictiveAutoscaler of the legacy API group `autoscaler.example.com` (before v0.1.0) that targets the
    Deployment, in any namespace and whatever its spec says: the legacy operator has no Recommend mode and writes on
    every reconcile. The check runs only while the legacy CRD is installed, and is how the
    [API-group migration](upgrading.md) avoids two operators on one Deployment.

  In `Active` mode, while any of them exists the operator writes nothing. The decision is still computed and published;
  the status shows `ConflictDetected=True` (reason `ReplicaWriter`, the message names the objects) and
  `ScalingActive=False` (reason `Conflict`); one `ConflictDetected` warning event is emitted; and the decision ledger
  records `action: conflict_hold` with the list of conflicts. When the other writer is removed or paused, the next
  reconcile scales again and emits `ConflictResolved`. The scale-down stabilization window starts again after a conflict.
- **A failed check blocks like a conflict.** These all count as a failed check:
  - missing permissions;
  - an API discovery failure;
  - an API that is advertised but cannot be read (a 404 or a 503 included);
  - KEDA or the VPA served only in another version than the one the operator reads (`keda.sh/v1alpha1`,
    `autoscaling.k8s.io/v1`);
  - a check that does not finish within its deadline (10 s for the check, 5 s for the guard below).

  A failed check sets `ConflictDetected=Unknown` and `ScalingActive=False`, both with reason `CheckFailed`, and emits a
  `ConflictCheckFailed` warning. KEDA or the VPA not being installed is not a failure, but the operator accepts absence
  only when a fresh API discovery succeeds and shows the API is not served. KEDA installed later is noticed at the next
  reconcile, without restarting the operator.
- **VerticalPodAutoscaler:** a VPA on the target in any mode except `Off` is reported as `VPAInterference=True` with a
  warning event, and scaling continues. No mode means `Auto`. `Initial` also changes requests (on pods created by
  scale-ups), and the in-place modes change running pods without recreating them. A VPA does not own the replica count,
  but changing requests changes the per-replica capacity that `capacityPerReplica` assumes. Tune the two together, or use `Off` to keep
  only the VPA's recommendations. An autoscaler that [goes by the CPU](cpu.md) follows the requests by itself, as an HPA does, and works
  against a VPA that changes them. One that changes the memory alone (`controlledResources: [memory]` for `containerName: "*"`) is not
  reported for it. When the check could not complete, the condition is `Unknown` (reason `CheckFailed`)
  rather than `False`.
- **Recommend mode** (the default) reports conflicts in the same conditions and writes nothing anyway. A
  PredictiveAutoscaler in Recommend mode can therefore run next to an existing HPA or KEDA object: to compare the two
  before a hand-over, or for good, as the source of one more metric for the HPA. The alert `PredictiveAutoscalerConflict`
  fires only for an autoscaler in `Active` mode. Both ways, step by step:
  [When you have an HPA or KEDA](predictive-scaling.md#8-when-you-have-an-hpa-or-keda).
- **Last-moment guard:** immediately before a write, the operator re-reads the PredictiveAutoscaler and the target
  (uncached). It aborts the write if the PredictiveAutoscaler was deleted, re-created, edited (a new generation) or
  switched out of `Active`, if another operator process has decided for it meanwhile (noticed with
  `behavior.centralForecast`), if the target was replaced, or if a Rollout
  [takes no count any more](configuration.md#an-argo-rollout). The abort is recorded in the decision ledger as
  `action: guard_abort`, and a fresh reconcile follows within about 5 s. The status shows it as `ScalingActive=False` with
  reason `GuardAborted`, but not when the PredictiveAutoscaler itself has changed: then the API server refuses this
  status, too.
- **Same namespace only:** `targetDeployment.namespace` must equal the PredictiveAutoscaler's namespace. Otherwise the
  status shows `Ready=False` with reason `CrossNamespaceTarget`, and nothing is written. A `scaleTargetRef` has no
  namespace: it always means the autoscaler's own.
- **Limits:**
  - The check is not atomic across objects. A scaler created between the check and the write is caught at the next
    reconcile, not before that write; if it has already changed the replica count, the write itself is refused (see
    "Writing" below).
  - HPAs and ScaledObjects are not watched yet, so a new conflict shows in the status at the next reconcile (one
    `updateIntervalSeconds`).
  - Writers of other kinds are not detected: a CI job, someone running `kubectl scale`, or a GitOps tool applying
    `replicas`.
- **Writing:** the replica count is written only through the target's `/scale` subresource; no other field is
  touched. The operator reads a fresh Scale and writes only if its replica count is still the one the decision was
  computed from. The update carries the Scale's resourceVersion, so a change in between is rejected. In both cases
  nothing is written (`action: guard_abort`, `ScalingActive=False` with reason `GuardAborted`), the old decision is
  never retried, and a fresh reconcile, with all checks, follows within about 5 s.
- **GitOps, Helm and `kubectl apply`:** whatever applies a manifest with `replicas` can set the count back to that number, as a rule
  each time: [A manifest with replicas](#a-manifest-with-replicas).
- **Leader election** is on by default (`--leader-elect`, Lease `predictive-autoscaler.autoscaling.devkuban.com` in the operator's
  namespace), so only one pod of an installation reconciles at a time, even during a rolling update. Installations
  whose watched namespaces overlap coordinate only if they share the Lease namespace
  (`--leader-election-namespace`); separate default namespaces do not coordinate them. Outside a cluster, pass
  `--leader-election-namespace`, or `--leader-elect=false` for a single local run. An API server that is away for up to
  40 s, for example during an upgrade, does not restart the operator. After a crash the next pod waits until the Lease of
  the old one runs out, at most a minute; after a normal stop it starts at once.

## A manifest with replicas

Whatever applies a manifest with `replicas` sets the count back to that number, as a rule each time, and a tool that owns the
manifest (Argo CD, Flux) sees a drift on `spec.replicas`. [The check](user-guide.md#ask-before-the-switch-the-check) says who has
set the count, for as long as the cluster knows it. There are two ways out.

**Let the tool ignore the field.** The manifest stays as it is. Argo CD can do that, and needs two settings: `ignoreDifferences` on
`/spec/replicas`, and the sync option `RespectIgnoreDifferences=true`. Without the second one the next sync writes the number all
the same.

**Take `replicas` out of the manifest, in the right order.** Kubernetes gives a Deployment without `replicas` its default, 1, and
Argo's controller does the same for a Rollout. So the first apply of a manifest that no longer has the field leaves one pod, in mode
`Active` until the next decision. For a Deployment, an empty field (`replicas:` or `replicas: null`) does that at each
`kubectl apply`. These orders keep the count:

| The manifest is applied with | Do this |
|---|---|
| `kubectl apply` | Take `replicas` out of the file that you apply today, and change nothing else in it: an older file brings back all else that it has, too. First `kubectl apply set-last-applied -f web.yaml`, then `kubectl apply -f web.yaml` |
| `kubectl apply --server-side` | First scale the target up by one pod with `kubectl scale`. The new number takes the field over from the manifest. Then take `replicas` out of the file and apply it. If you apply it with `replicas` once more in between, the field goes back to the manifest, or the apply stops at a conflict |
| Flux, a Kustomization | It applies by itself, also between your steps, so stop that first: `flux suspend kustomization <name>`. Then as in the row above: one pod more, and the manifest without `replicas` into the repository. `flux resume kustomization <name>` only when its source has that commit |
| Argo CD | Let it ignore the field, as above |
| Helm 3, also through Flux: a Deployment | There is no such order, because Helm compares with its last manifest. Do it at a quiet hour, and set the count again right after the upgrade |
| Helm 3, also through Flux: a Rollout | Leave `replicas` in the chart. For a Rollout, Helm compares only its two manifests, and not what is there. So it writes the number only in a release in which the number changes, and one that takes it out leaves one pod |
| `kubectl replace` | It writes the whole object at each run, and without `replicas` that is one pod each time. Use `kubectl apply` for a target that is scaled |

## Planned
- Watching HPAs and ScaledObjects, so that a new conflict is reported at once.

## The paused-KEDA fallback pattern
Keep a KEDA ScaledObject for the same Deployment, **paused**, as a ready-made reactive fallback:
1. Create it with the annotation `autoscaling.keda.sh/paused: "true"`. While paused, KEDA does not scale the Deployment
   ([KEDA: pause autoscaling](https://keda.sh/docs/latest/concepts/scaling-deployments/#pause-autoscaling)).
2. Give it the same `minReplicaCount`/`maxReplicaCount` as the PredictiveAutoscaler and the same request-rate signal.
3. **Hand-over to KEDA:** first stop the PredictiveAutoscaler from writing:
   - set `mode: Recommend` (or delete the CR);
   - wait one reconcile interval;
   - check that `ScalingActive` shows `RecommendMode` and that nothing is written any more: `status.lastScaleTime` stays, and
     no new event `ScaledUp` or `ScaledDown` appears.

   Then remove the annotation and confirm that KEDA's HPA (`keda-hpa-<scaledobject>`) exists and is active. Had you
   skipped the first step, the operator would have refused to scale once KEDA became active (`ConflictDetected`). It
   would not, however, have undone a write that was already in progress.
4. **Hand-back:** re-add the annotation, then verify the pause took effect:
   - the ScaledObject reports itself paused in its status conditions;
   - the ScaledObject has no `autoscaling.keda.sh/paused-replicas` annotation;
   - **no HPA of any name** targets the Deployment (`kubectl -n <ns> get hpa -o wide`, column REFERENCE). KEDA's HPA is
     `keda-hpa-<scaledobject>` unless the ScaledObject sets a custom name.

   Only then set `mode: Active` again. While such an HPA still exists, the operator refuses to scale, with
   `ConflictDetected=True`. A short period of unchanged replicas is not proof that KEDA stopped.

Never leave both active. The example in `examples/nginx-test/nginx-test-keda-fallback.yaml` follows this pattern; the
`myapptwo` example is a KEDA-only workload (no PredictiveAutoscaler) and is therefore active.

## Checklist before creating a PredictiveAutoscaler
In this order, the commands show an HPA on the Deployment (KEDA creates one too), KEDA's objects with their `paused`
annotation, a VPA (it changes requests and recreates pods), and another PredictiveAutoscaler:

```bash
NS=shop; DEPLOY=web-frontend
kubectl -n $NS get hpa -o wide | grep -w "$DEPLOY"
kubectl -n $NS get scaledobjects.keda.sh -o yaml | grep -B2 -A8 "name: $DEPLOY"
kubectl -n $NS get vpa -o wide 2>/dev/null | grep -w "$DEPLOY"
kubectl get pa -A | grep -w "$DEPLOY"
```
After creating it, `kubectl -n $NS describe pa <name>` shows the operator's own view: the `ConflictDetected` and
`VPAInterference` conditions and their events.
