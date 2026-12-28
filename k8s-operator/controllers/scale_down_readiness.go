package controllers

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// The readiness of the target (condition ScaleDownReadiness). A request rate counted at the pods collapses when they lose
// readiness (a failed dependency, a crash loop): it then says what the few ready pods could serve, not that demand fell.

// lostReadiness counts the pods of these ReplicaSets that were Ready and are not now (classifyNotReady). They need not be
// recent, nor of the current ReplicaSet: an outage takes a fleet of any age, and it can stop a rollout half way. Terminating
// and terminal pods are no longer part of the fleet. served: the pods that the operator has seen Ready (startupTracker); seen is
// that set after this look, of the listed pods only.
func lostReadiness(pods []corev1.Pod, sets map[types.UID]bool, served map[types.UID]struct{}) (lost int32, seen map[types.UID]struct{}) {
	seen = map[types.UID]struct{}{}
	for i := range pods {
		p := &pods[i]
		owner := metav1.GetControllerOf(p)
		if owner == nil || !sets[owner.UID] || p.DeletionTimestamp != nil ||
			p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		if c := podCondition(p, corev1.PodReady); c != nil && c.Status == corev1.ConditionTrue {
			seen[p.UID] = struct{}{}
			continue
		}
		if _, wasSeen := served[p.UID]; classifyNotReady(p, wasSeen) == notReadyWasReady {
			seen[p.UID] = struct{}{}
			lost++
		}
	}
	return lost, seen
}

// inOutage says that so many pods stopped serving, a quarter of the count or more, that the rate is no measure of the demand:
// the pods that are left often serve less than usual, and their low rate would look like spare capacity.
func inOutage(ready, lost, current int32) bool { return ready < current && 4*lost >= current }

// readinessFloor is the smallest count a scale-down may reach while the target cannot serve: the current count in an outage
// (inOutage), and when some pods are not Ready and the Ready ones are no more than the measured rate needs, which includes no
// Ready pod and a rate of 0. Otherwise more Ready pods than the need show spare capacity: the others, pending or stuck, hide
// no demand (0, no floor). Never above maxReplicas, so a lowered maximum still takes effect.
func readinessFloor(ready, lost, reactive, current, maxReplicas int32) int32 {
	if ready >= current || (ready > reactive && !inOutage(ready, lost, current)) {
		return 0
	}
	return min(current, maxReplicas)
}
