package controllers

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Startup delay (plan item 4, minimum version; design C2 section 5): how long a scale-out takes to become usable, per
// target. The operator resolves the target's current ReplicaSet (controlled by the target and the one of its present pod
// template, workload.IsCurrent) and reads, uncached, only the pods that ReplicaSet controls. Once per pod it
// records pod creation to Ready for pods it watched start: pods that it sees Ready, without a restart, and that at its look
// before had not been Ready yet, or were not created yet. A pod that was there already when this process first looked gives no
// sample (after an operator restart), because its Ready condition keeps only its latest transition, which may be a recovery;
// neither does a pod known to have lost readiness. Fewer samples only mean that the
// configured budget applies for longer. Only Ready pods count as serving. This is
// not the whole startup: the time from the scale request to the pod's creation (the ReplicaSet controller's work) is not
// in it, and the actuation allowance covers it. With at least startupMinSamples such starts in the last 7 days the
// budget is the 90th percentile of the newest startupMaxSamples of them plus startupMarginPercent; otherwise the configured
// spec.behavior.startup.fallbackDelaySeconds, and without that there is no budget (and so no predictive lead). A pod
// that has never been Ready is a censored start: when it is already older than the budget, its age becomes the budget.
// A pod that was Ready and is not Ready now (a failed readiness probe, a crashed container), a terminal pod (Failed,
// Succeeded: an evicted pod stays listed until pod garbage collection) and a terminating pod are not starts and leave
// the budget alone (classifyNotReady). A new current ReplicaSet (a rollout, a rollback) discards the samples. When the
// current ReplicaSet cannot be identified with certainty, or while a release may still go either way
// (workload.Releasing), nothing is measured and nothing is attributed: the configured budget applies. The samples are
// published with the UIDs of their pods, and another operator process goes on from them: no pod counts twice, and a restart
// changes no budget, and so neither a lead nor the evidence for the central forecast, whose virtual pods take this long to start.
// (There is one exception. The start of a pod that was Ready for a second or two and is not Ready any more has to be among those that are published. When
// 40 newer ones have taken its place, the pod counts as starting after a restart, and the budget is longer than it need be.)
//
// The same observation surfaces scale-outs that cannot complete: pods of the current ReplicaSet (in a release, of every
// one that serves) the scheduler cannot place (Unschedulable) and pods the ReplicaSet cannot create (the target's
// ReplicaFailure condition, for example an exceeded quota). And it counts the target's pods that are Ready and serve, and
// those that lost readiness, for the scale-down hold (scale_down_readiness.go).

const (
	startupMinSamples    = 20
	startupWindow        = 7 * 24 * time.Hour
	startupMaxSamples    = 40 // of status.prediction.startup.starts (its MaxItems)
	startupPercentile    = 90
	startupMarginPercent = 25
	// startupClocks is how far the clock of the API server, which dates a pod's creation, may be behind this process's (createdSince).
	startupClocks = time.Minute
)

// startupListTimeout bounds each read: a stalled API server must not stall the decision.
var startupListTimeout = 3 * time.Second

// lostReadinessMemory: for so long the pods that were lost at the last look count when the pods cannot be read. What takes a
// target out often makes the API server slow too.
const lostReadinessMemory = 5 * time.Minute

// bridgedLooks: for so many looks that cannot read the pods, what these asked for before counts on: enough to add pods, and not to take some away, because a release may have halved it since.
// Without them a list that fails once in five minutes would begin the wait before a removal anew each time, and the count would never go down. For longer nobody knows the amount, and the count is held.
const bridgedLooks = 2

type startupSample struct {
	created time.Time
	seconds int64
}

// startupTracker holds what is known of the starts of one target's pods. A new process begins with the published samples, which also say that
// their pods have been Ready (observePods); what else it has not seen of the pods themselves it learns again.
type startupTracker struct {
	targetUID types.UID
	rsUID     types.UID // the current ReplicaSet the samples belong to
	samples   map[types.UID]startupSample
	// seenReady holds the listed pods of the current ReplicaSet this process has seen Ready, restarted or not (samples
	// leave out restarted pods). It is proof that a pod served, never that another did not: after an operator restart it
	// has only the pods whose start is published.
	seenReady map[types.UID]struct{}
	// starting holds the listed pods this process has seen while they had, by classifyNotReady's inference, never been
	// Ready. Only such a pod's next Ready transition is sampled as a completed start.
	starting map[types.UID]struct{}
	// listed holds all pods of the current ReplicaSet at the last look, which was at listedAt (nil: this process has not looked at them yet).
	listed   map[types.UID]struct{}
	listedAt time.Time
	// served holds the listed pods of all the target's ReplicaSets this process has seen Ready, for lostReadiness: a rollout
	// forgets seenReady, but a pod that it is about to replace is still lost. After an operator restart it begins like seenReady.
	served     map[types.UID]struct{}
	lost       int32 // at the last successful look, which was at lostAt
	lostAt     time.Time
	asks       *podCPU // what they ask for, by the last look that knew it
	askNothing string  // why the last look that could read them did not
	missed     int     // the looks since then that could not
	// active is the version of a blue-green Rollout that has the traffic (workload.Serving), and before the one that had it until switched.
	active, before string
	switched       time.Time
}

// versions is those whose CPU is the demand, each for itself, with the one first that has the traffic now ("": all pods together). For five minutes after a promotion the one before is among them:
// for so long the query keeps the highest value, and the new one has none that counts before its pods have been Ready for two minutes and worked for one.
func (tr *startupTracker) versions(active string, now time.Time) []string {
	if active != tr.active {
		tr.active, tr.before, tr.switched = active, tr.active, now
	}
	if tr.active == "" || tr.before == "" || now.Sub(tr.switched) > 5*time.Minute {
		return []string{active}
	}
	return []string{active, tr.before}
}

// startupObservation is one reconcile's view of the target's startup and of blocked scale-outs.
type startupObservation struct {
	Observable  bool   // the current ReplicaSet was identified and its pods read
	ReadError   string // why not
	Unresolved  bool   // the reads worked, but the current ReplicaSet could not be identified with certainty
	Releasing   bool   // the reads worked, but a release is not finished: there is no one template whose pods start
	SampleCount int
	Starts      []autoscalerv1alpha1.PodStart // the samples of ReplicaSet, oldest first, also while it cannot be identified
	ReplicaSet  types.UID
	Ready       int32  // the target's Ready pods that serve (workload.Serves)
	Lost        int32  // those that were Ready and are not now (lostReadiness)
	P90         *int64 // seconds, with at least startupMinSamples samples
	Pending     *int64 // age of the oldest pod of the current ReplicaSet that has never been Ready, seconds
	// PendingEvidence says how that pod was classified: pendingNeverReady or pendingUncertain ("" without one).
	PendingEvidence string
	PendingPod      string // its name (for the log)
	Blocked         string // Unschedulable, or what the workload says (workload.Blocked)
	BlockedMsg      string
	Asks            *podCPU  // what the pods that serve ask for (podsAsk), and while there are none, what the last ones did; nil: nobody knows it, or
	AskNothing      string   // one of them asks for no CPU, and which
	AskedBefore     bool     // both are of a look before, for this one could not read the pods (bridgedLooks)
	Versions        []string // whose CPU is the demand (startupTracker.versions)
}

func podCondition(p *corev1.Pod, t corev1.PodConditionType) *corev1.PodCondition {
	for i := range p.Status.Conditions {
		if p.Status.Conditions[i].Type == t {
			return &p.Status.Conditions[i]
		}
	}
	return nil
}

func podRestarts(p *corev1.Pod) int32 {
	n := int32(0)
	for _, c := range p.Status.ContainerStatuses {
		n += c.RestartCount
	}
	return n
}

// How a pod of the current ReplicaSet that is not Ready now is classified (classifyNotReady).
const (
	// pendingNeverReady and pendingUncertain are the values of status.prediction.startup.pendingEvidence.
	pendingNeverReady = "neverReady"
	pendingUncertain  = "uncertain"
	// readyFirstReportSlack is how far Ready's lastTransitionTime may be from status.startTime and still be the kubelet's
	// first report. The kubelet stamps both in one call, Ready first, and the API stores whole seconds, so they differ by
	// at most one second, either way. Unless the operator saw it Ready (seen), a pod that became Ready and lost readiness again
	// inside the slack is taken for one that never was Ready: a pending start, the safe side.
	readyFirstReportSlack = 2 * time.Second
)

type notReadyClass int

const (
	notReadyNeverReady notReadyClass = iota // inferred: a start still pending (censored)
	notReadyWasReady                        // inferred or seen: a readiness loss after serving, not a start
	notReadyUncertain                       // no inference either way: counted as a pending start, marked uncertain
)

// classifyNotReady decides whether a pod that is not Ready now (and is neither terminal nor terminating) is still
// starting or served before. Only a pod that has never been Ready is a pending start. The evidence is bound to the pod
// (its UID): what the operator saw of it (seen), and what the kubelet recorded in the pod object, which also holds after an
// operator restart. The pod object is not a readiness history: it holds one transition time per condition, and the
// rows below that read it are a conservative inference from how the kubelet writes them, good for deciding whether a
// pod that is not Ready now has ever been Ready, and for nothing else (in particular not for when a Ready pod first
// became Ready: see recordStartups). The kubelet's status manager stamps status.startTime and every condition's lastTransitionTime at
// its first report of the pod, and afterwards moves a condition's lastTransitionTime only when its status changes; it
// writes Ready as True or False only (Kubernetes 1.35, pkg/kubelet/status/status_manager.go: updateStatusInternal and
// updateLastTransitionTime; the node lifecycle controller's MarkPodsNotReady keeps the time of an unchanged status too).
//
//	evidence                                                              classification       proven?
//	the operator saw the pod Ready (seen: this process did, or the        was Ready            yes (after a restart only
//	  one before it published the pod's start)                                                 with a published start)
//	no Ready condition and no startTime (no kubelet has reported it)      never Ready          yes
//	Ready=False since the first report (|lastTransitionTime - startTime|  never Ready          yes
//	  within readyFirstReportSlack)
//	Ready=False, lastTransitionTime later than the first report, and      was Ready            yes (the status changed
//	  ContainersReady does not contradict it                                                   after the first report,
//	                                                                                           so it was True before)
//	anything else: Ready without a lastTransitionTime or without a        uncertain: counted   no
//	  startTime, Ready=Unknown, a transition before the first report,     as a pending start
//	  or ContainersReady=False since the first report next to a later
//	  Ready transition (Ready needs ContainersReady, so that was not
//	  a kubelet's status)
//
// Not evidence: absence from seen or from the samples (after an operator restart both have only the pods with a published
// start), a restart count (a pod can crash-loop without ever serving, and a pod that served can restart), and the pod's
// creation time (a pod can wait for a node for long before the kubelet's first report). Uncertain counts as pending because that is the
// classification that cannot shorten the lead: at worst the lead is longer than needed, or there is none
// (LeadInsufficient) and the decision is reactive.
func classifyNotReady(p *corev1.Pod, seen bool) notReadyClass {
	if seen {
		return notReadyWasReady
	}
	ready, started := podCondition(p, corev1.PodReady), p.Status.StartTime
	if ready == nil {
		if started == nil {
			return notReadyNeverReady
		}
		return notReadyUncertain
	}
	if ready.Status != corev1.ConditionFalse || ready.LastTransitionTime.IsZero() || started == nil || started.IsZero() {
		return notReadyUncertain
	}
	sinceFirstReport := func(c *corev1.PodCondition) time.Duration { return c.LastTransitionTime.Sub(started.Time) }
	switch d := sinceFirstReport(ready); {
	case d < -readyFirstReportSlack:
		return notReadyUncertain
	case d <= readyFirstReportSlack:
		return notReadyNeverReady
	}
	if cr := podCondition(p, corev1.ContainersReady); cr != nil && cr.Status != corev1.ConditionTrue &&
		(cr.LastTransitionTime.IsZero() || sinceFirstReport(cr) <= readyFirstReportSlack) {
		return notReadyUncertain
	}
	return notReadyWasReady
}

// controlledBy reports whether obj's controller owner reference is the object with this UID.
func controlledBy(obj metav1.Object, uid types.UID) bool {
	ref := metav1.GetControllerOf(obj)
	return ref != nil && ref.UID == uid
}

// currentReplicaSet is the target's ReplicaSet for its present pod template (workload.IsCurrent). Exactly one must match;
// otherwise it is nil (uncertain). serving holds the UIDs of all the target's ReplicaSets whose pods users reach, whatever
// matches, and ready is how many of these pods are Ready, of each ReplicaSet no more than it needs (workload.Serves): what one
// of them lacks is missing, however many idle pods another one has.
func currentReplicaSet(ctx context.Context, api client.Reader, target *workload) (found *appsv1.ReplicaSet, serving map[types.UID]bool, ready int32, err error) {
	var list appsv1.ReplicaSetList
	lctx, cancel := context.WithTimeout(ctx, startupListTimeout)
	err = api.List(lctx, &list, client.InNamespace(target.Namespace), client.MatchingLabelsSelector{Selector: target.Selector})
	cancel()
	if err != nil {
		return nil, nil, 0, err
	}
	fits, serves := 0, 0.0
	serving = map[types.UID]bool{}
	for i := range list.Items {
		rs := &list.Items[i]
		if !controlledBy(rs, target.UID) {
			continue
		}
		needs := math.Inf(1)
		if target.Serves != nil {
			needs = target.Serves(rs)
		}
		if needs > 0 {
			serving[rs.UID] = true
			serves += min(float64(rs.Status.ReadyReplicas), needs)
		}
		if rs.DeletionTimestamp != nil || !target.IsCurrent(rs) {
			continue
		}
		fits++
		found = rs
	}
	if fits != 1 { // none, or two candidates: uncertain
		found = nil
	}
	return found, serving, int32(serves), nil // whole pods
}

// observePods updates the target's samples from its current ReplicaSet's pods and reports the startup budget inputs
// and blockers.
// published is what was published last: a new process goes on from the samples in it. They belong to one ReplicaSet, and with another
// current one they are dropped below like those in memory.
//
// A published sample is taken over under the UID of its pod. So the pod gives no second one, and it is known to have been Ready, whatever its
// status says now. That holds in every case: a sample is only made at a look that finds the pod Ready, and no other pod ever gets its UID.
// A sample without a UID, from an operator that did not publish them yet, is left out, because nobody can say whose it is. The CRD lets it in
// all the same. If the UID were required there, the API server would refuse such an operator its whole status. As the key of the list it would
// also stop every change of an autoscaler that has such a sample stored.
func (r *PredictiveAutoscalerReconciler) observePods(ctx context.Context, key string, target *workload,
	published *autoscalerv1alpha1.PredictionStatus, now time.Time) startupObservation {
	m := r.of(key)
	tr := m.startup
	if tr == nil || tr.targetUID != target.UID {
		tr = &startupTracker{targetUID: target.UID, samples: map[types.UID]startupSample{}}
		if published != nil && published.Startup != nil {
			tr.rsUID = published.Startup.ReplicaSetUID
			seen := map[types.UID]struct{}{}
			for _, s := range published.Startup.Starts {
				if s.UID != "" {
					tr.samples[s.UID] = startupSample{created: s.CreatedAt.Time, seconds: int64(s.Seconds)}
					seen[s.UID] = struct{}{}
				}
			}
			tr.seenReady, tr.served = seen, seen // each look replaces them, and nothing changes them
		}
		m.startup = tr
	}
	obs := startupObservation{Ready: target.Ready, Blocked: target.Blocked, BlockedMsg: target.BlockedMsg, Versions: tr.versions(target.Serving, now)}
	err := target.SelectorErr
	var rs *appsv1.ReplicaSet
	var serving map[types.UID]bool
	if err == nil {
		var ready int32
		rs, serving, ready, err = currentReplicaSet(ctx, r.reader(), target)
		if err == nil && target.Serves != nil { // its status may count the pods of a preview too, and it stands still when its controller does
			obs.Ready = ready
		}
	}
	var pods corev1.PodList
	if err == nil && len(serving) > 0 {
		lctx, cancel := context.WithTimeout(ctx, startupListTimeout)
		err = r.reader().List(lctx, &pods, client.InNamespace(target.Namespace), client.MatchingLabelsSelector{Selector: target.Selector})
		cancel()
	}
	served := tr.served // the pods that were Ready before this look
	// The pods that stopped serving are looked for by their owner alone: between a change of the template and its ReplicaSet no
	// start can be attributed, but an outage does not end there.
	if err == nil {
		tr.lost, tr.served = lostReadiness(pods.Items, serving, served)
		tr.lostAt = now
		var template *corev1.PodTemplateSpec
		if rs != nil {
			template = &rs.Spec.Template
		}
		asks, nothing := podsAsk(atWork(pods.Items, serving, template), tr.asks)
		if tr.askNothing, tr.missed = nothing, 0; asks != nil { // while there are no pods, what the last ones asked for: the template lacks what is put into them
			tr.asks = asks
		}
	} else {
		tr.missed++
	}
	if tr.missed <= bridgedLooks {
		obs.AskNothing, obs.AskedBefore = tr.askNothing, tr.missed > 0
		if tr.askNothing == "" {
			obs.Asks = tr.asks
		}
	}
	if now.Sub(tr.lostAt) <= lostReadinessMemory {
		obs.Lost = tr.lost
	}
	switch {
	case err != nil:
		obs.ReadError = err.Error()
	case target.Releasing:
		obs.Releasing = true
		tr.starting, tr.listed = nil, nil // nobody watches these pods until the release is over
		for i := range pods.Items {
			if owner := metav1.GetControllerOf(&pods.Items[i]); owner != nil && serving[owner.UID] {
				obs.unschedulable(&pods.Items[i])
			}
		}
	case rs == nil:
		obs.Unresolved = true
		obs.ReadError = "the " + target.Kind + "'s current ReplicaSet could not be identified (none or several at its revision and template)"
	default:
		obs.Observable = true
		if tr.rsUID != rs.UID { // a rollout or rollback: per-replica startup may have changed with the template
			tr.rsUID, tr.samples, tr.seenReady, tr.starting, tr.listed = rs.UID, map[types.UID]startupSample{}, nil, nil, nil
		}
		r.recordStartups(tr, rs.UID, pods.Items, served, now, &obs)
	}
	for uid, s := range tr.samples {
		if now.Sub(s.created) > startupWindow {
			delete(tr.samples, uid)
		}
	}
	// Oldest first. The pods of one scale-out are often created in the same second, and there the UID decides, which has nothing to do with how
	// long a pod took. Otherwise it would be the order of a Go map, which is another one at every look: chance would say which samples are dropped
	// at the limit, and the status would be written again and again only because its list has another order.
	uids := slices.SortedFunc(maps.Keys(tr.samples), func(a, b types.UID) int {
		return cmp.Or(tr.samples[a].created.Compare(tr.samples[b].created), cmp.Compare(a, b))
	})
	for ; len(uids) > startupMaxSamples; uids = uids[1:] {
		delete(tr.samples, uids[0])
	}
	obs.ReplicaSet = tr.rsUID
	for _, uid := range uids {
		s := tr.samples[uid]
		obs.Starts = append(obs.Starts, autoscalerv1alpha1.PodStart{UID: uid, CreatedAt: metav1.NewTime(s.created), Seconds: *int32Ptr(s.seconds)})
	}
	obs.SampleCount = len(tr.samples)
	if !obs.Observable {
		obs.SampleCount = 0 // nothing attributable this time: the configured budget applies
		return obs
	}
	if obs.SampleCount >= startupMinSamples {
		vals := make([]int64, 0, len(tr.samples))
		for _, s := range tr.samples {
			vals = append(vals, s.seconds)
		}
		sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
		p := vals[int(math.Ceil(float64(startupPercentile)/100*float64(len(vals))))-1] // nearest rank
		obs.P90 = &p
	}
	return obs
}

// recordStartups adds the completed starts of the current ReplicaSet's pods and finds its pending and unschedulable pods.
// Pods of other owners that share the selector, and of older ReplicaSets, are ignored, and so are terminating and
// terminal pods (Failed, Succeeded): they are no longer starting, whatever their Ready condition says.
//
// A completed start is sampled only for a pod this process watched: at the last look it had never been Ready (tr.starting) or
// did not exist (createdSince: a pod that starts in a few seconds is never seen starting), it was never seen Ready before
// (tr.seenReady, or served: that one also knows the pods of a time in which nothing was measured, a release or another current ReplicaSet), and
// it has no restart. Ready's lastTransitionTime is then its first readiness, or at worst a recovery since that look, so the sample is never too short, and
// too long by less than the time between two looks. Only a pod that is Ready for a second or two between two looks, and then no more, looks as if it had
// never been: its recovery is sampled. Without that evidence there is no sample: a Ready pod's lastTransitionTime alone is its latest transition, and after a
// readiness loss and recovery it is far from the first (a pod that started in 20 s would be sampled as 1200 s).
func (r *PredictiveAutoscalerReconciler) recordStartups(tr *startupTracker, rsUID types.UID, pods []corev1.Pod, served map[types.UID]struct{}, now time.Time,
	obs *startupObservation) {
	// The sets are rebuilt from the listed pods, so they never outgrow the ReplicaSet.
	seenReady, starting, listed := map[types.UID]struct{}{}, map[types.UID]struct{}{}, map[types.UID]struct{}{}
	for i := range pods {
		p := &pods[i]
		if controlledBy(p, rsUID) {
			listed[p.UID] = struct{}{}
		}
		created := p.CreationTimestamp.Time
		if p.DeletionTimestamp != nil || !controlledBy(p, rsUID) || created.IsZero() || now.Sub(created) > startupWindow ||
			p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		ready := podCondition(p, corev1.PodReady)
		_, wasSeenReady := tr.seenReady[p.UID]
		if _, ok := served[p.UID]; ok {
			wasSeenReady = true
		}
		if ready != nil && ready.Status == corev1.ConditionTrue {
			seenReady[p.UID] = struct{}{}
			d := ready.LastTransitionTime.Sub(created)
			_, watched := tr.starting[p.UID]
			watched = watched || tr.createdSince(p, d, now)
			if _, sampled := tr.samples[p.UID]; watched && !wasSeenReady && !sampled && podRestarts(p) == 0 && !ready.LastTransitionTime.IsZero() && d >= 0 {
				tr.samples[p.UID] = startupSample{created: created, seconds: int64(math.Ceil(d.Seconds()))}
			}
			continue
		}
		class := classifyNotReady(p, wasSeenReady)
		if class == notReadyWasReady {
			seenReady[p.UID] = struct{}{} // a readiness loss: not a start, so neither pending nor a blocked scale-out
			continue
		}
		if class == notReadyNeverReady {
			starting[p.UID] = struct{}{}
		}
		age := int64(math.Ceil(now.Sub(created).Seconds()))
		if age < 0 {
			age = 0
		}
		if obs.Pending == nil || age > *obs.Pending {
			obs.Pending, obs.PendingEvidence, obs.PendingPod = &age, pendingNeverReady, p.Name
			if class == notReadyUncertain {
				obs.PendingEvidence = pendingUncertain
			}
		}
		obs.unschedulable(p)
	}
	tr.seenReady, tr.starting, tr.listed, tr.listedAt = seenReady, starting, listed, now
}

// createdSince reports whether the pod, which took d to become Ready, was created after the last look at the ReplicaSet's pods. That it was not listed then
// is no proof: a pod whose labels somebody changed for a while comes back with the same UID, and perhaps after another recovery. So it must not be older
// than that look, where the two clocks may differ by startupClocks. And it must not have taken longer than the time since then, whatever this process's
// clock says: the API server and the node date the two ends of d. (now is the time before this look's two reads.)
func (tr *startupTracker) createdSince(p *corev1.Pod, d time.Duration, now time.Time) bool {
	_, there := tr.listed[p.UID]
	return tr.listed != nil && !there && !p.CreationTimestamp.Time.Before(tr.listedAt.Add(-startupClocks)) &&
		d <= now.Sub(tr.listedAt)+2*startupListTimeout+readyFirstReportSlack // times in the API are whole seconds
}

// unschedulable notes a pod that the scheduler cannot place: the scale-out that it belongs to is blocked.
func (obs *startupObservation) unschedulable(p *corev1.Pod) {
	if sc := podCondition(p, corev1.PodScheduled); sc != nil && sc.Status == corev1.ConditionFalse && sc.Reason == corev1.PodReasonUnschedulable {
		obs.Blocked, obs.BlockedMsg = "Unschedulable", fmt.Sprintf("pod %s: %s", p.Name, sc.Message)
	}
}

// startupConfig is spec.behavior.startup with its defaults.
type startupConfig struct {
	Fallback  *int64
	Minimum   int64
	Allowance int64
}

func startupConfigOf(spec autoscalerv1alpha1.PredictiveAutoscalerSpec) startupConfig {
	c := startupConfig{Allowance: v2DefaultActuationSecs}
	if spec.Behavior == nil || spec.Behavior.Startup == nil {
		return c
	}
	s := spec.Behavior.Startup
	if s.FallbackDelaySeconds != nil {
		v := int64(*s.FallbackDelaySeconds)
		c.Fallback = &v
	}
	if s.MinimumDelaySeconds != nil {
		c.Minimum = int64(*s.MinimumDelaySeconds)
	}
	if s.ActuationAllowanceSeconds != nil {
		c.Allowance = int64(*s.ActuationAllowanceSeconds)
	}
	return c
}

// startupBudget is the budget D and how it was chosen: measured (p90 + margin of enough samples), configured (the
// fallback), or none. Either is raised to the configured minimum and to a censored pending start older than it. The
// pending start is never cut to fit the horizon: a budget whose lead exceeds it leaves no lead (prepareV2).
func startupBudget(obs startupObservation, cfg startupConfig) (int64, string, bool) {
	var d int64
	method := "configured"
	switch {
	case obs.P90 != nil:
		d = (*obs.P90*(100+startupMarginPercent) + 99) / 100
		method = "measured"
	case cfg.Fallback != nil:
		d = *cfg.Fallback
	default:
		return 0, "none", false
	}
	if cfg.Minimum > d {
		d = cfg.Minimum
	}
	if obs.Pending != nil && *obs.Pending > d {
		d = *obs.Pending
	}
	return d, method, true
}

func int32Ptr(v int64) *int32 {
	if v > math.MaxInt32 {
		v = math.MaxInt32
	}
	x := int32(v)
	return &x
}

// status is the startup part of status.prediction.
func (obs startupObservation) status(delay int64, method string, ok bool) *autoscalerv1alpha1.StartupStatus {
	st := &autoscalerv1alpha1.StartupStatus{Method: method, SampleCount: int32(obs.SampleCount), Observable: obs.Observable,
		Measures: "podCreationToReady", ReplicaSetUID: obs.ReplicaSet, Starts: obs.Starts}
	if ok {
		st.DelaySeconds = int32Ptr(delay)
	}
	if obs.P90 != nil {
		st.MeasuredP90Seconds = int32Ptr(*obs.P90)
	}
	if obs.Pending != nil {
		st.PendingSeconds, st.PendingEvidence = int32Ptr(*obs.Pending), obs.PendingEvidence
	}
	return st
}
