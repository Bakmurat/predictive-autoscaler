package controllers

import (
	"time"

	"k8s.io/apimachinery/pkg/types"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// memory is what the operator remembers of one autoscaler from one reconcile to the next. Several autoscalers are reconciled at
// the same time (Workers), but controller-runtime never reconciles one of them twice at once. So a memory belongs to the
// reconcile of its autoscaler and needs no lock; only the map of all memories has one (of, forget).
//
// What else the reconciles share has a lock of its own: the wait allowances (forecast_wait.go), the ledger, the clients of the
// two services, the metrics.
type memory struct {
	uid            types.UID // the object that it is about ("": none has been looked at)
	lastReconcile  time.Time // when the last decision began (zero: the next one need not wait for the interval)
	v2LastOrigin   int64     // the grid origin of the last v2 decision (0: none; scheduling, see Reconcile)
	retryAt        time.Time // when to decide again before the usual time (failedWriteRetry, missingRateLook; zero: then)
	askAgain       string    // the query of the rate, when retryAt is for want of it ("": after a failed write)
	usualAt        time.Time // ... and the usual time of the next decision
	limitedEventAt time.Time // the last ScalingLimited event (limitedEventEvery)
	prediction     *cachedPrediction
	v2             *v2CachedForecast
	scale          *scaleState
	startup        *startupTracker
	central        *centralEvidence
}

// of is the memory of an autoscaler, an empty one when nothing is remembered of it.
func (r *PredictiveAutoscalerReconciler) of(key string) *memory {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.memories[key]
	if m == nil {
		m = &memory{}
		if r.memories == nil {
			r.memories = map[string]*memory{}
		}
		r.memories[key] = m
	}
	return m
}

// ofObject is the memory of this very object. An autoscaler that was deleted and created again under its name before a reconcile saw that it was gone is another one: what is
// remembered of the former, and every series that it has left, says nothing about it.
func (r *PredictiveAutoscalerReconciler) ofObject(key string, a *autoscalerv1alpha1.PredictiveAutoscaler) *memory {
	m := r.of(key)
	if m.uid != "" && m.uid != a.UID {
		forgetConditionMetrics(a.Namespace, a.Name)
		r.forget(key)
		m = r.of(key)
	}
	m.uid = a.UID
	return m
}

// forget drops the memory of an autoscaler that is gone. Where they come and go, with a preview environment for each branch,
// what stays of each would add up.
func (r *PredictiveAutoscalerReconciler) forget(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.memories, key)
}
