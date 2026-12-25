package controllers

// The readiness of the target (condition ScaleDownReadiness). A request rate counted at the pods collapses when they lose
// readiness (a failed dependency, a crash loop): it then says what the few ready pods could serve, not that demand fell.

// readinessFloor is the smallest count a scale-down may reach while the target cannot serve: the current count when some
// pods are not Ready and the Ready ones are no more than the measured rate needs, which includes no Ready pod and a rate
// of 0. More Ready pods than the need show spare capacity: the others, pending or stuck, hide no demand (0, no floor).
// Never above maxReplicas, so a lowered maximum still takes effect.
func readinessFloor(ready, reactive, current, maxReplicas int32) int32 {
	if ready >= current || ready > reactive {
		return 0
	}
	return min(current, maxReplicas)
}
