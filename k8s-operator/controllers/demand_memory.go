package controllers

import (
	"fmt"
	"math"
	"time"
)

// The demand memory (spec.behavior.scaleDown.demandMemorySeconds): a scale-down respects the highest rate measured in
// the last window, not only the current one. ml-engine/forecasting/policy_sim.py ports it (testdata parity cases).

// demandMemory holds the measured rates that can still be the window's maximum: times ascending, rates descending, so
// the first sample is the peak and the size stays small.
type demandMemory struct {
	samples []demandSample
	since   time.Time     // measured without a gap from here on
	window  time.Duration // the window the samples were kept for
}

type demandSample struct {
	at  time.Time
	rpm float64
}

// demandGap is the longest time between two measurements that is no gap: two and a half decision intervals, which is
// 150 s, 300 s and 750 s for decisions 60 s, 120 s and 300 s apart. One missing measurement is tolerated and two in a row
// are not; the half absorbs what single decisions take, so that chance does not decide.
func demandGap(decisionInterval time.Duration) time.Duration { return decisionInterval * 5 / 2 }

// remember adds a measured rate and drops what is older than the window. A window of 0 clears the memory. After a gap the
// memory has to span its window again, because the rate inside the gap is not known; older rates still in the window stay.
func (m *demandMemory) remember(now time.Time, rpm float64, window, decisionInterval time.Duration) {
	if window <= 0 {
		*m = demandMemory{}
		return
	}
	// The newest sample is never dropped before the next one, so it dates the last measurement.
	if n := len(m.samples); n == 0 || now.Sub(m.samples[n-1].at) > demandGap(decisionInterval) {
		m.since = now
	}
	// A longer window than before: rates older than the previous one are already gone.
	if m.window > 0 && window > m.window && now.Sub(m.since) > m.window {
		m.since = now.Add(-m.window)
	}
	m.window = window
	for len(m.samples) > 0 && now.Sub(m.samples[0].at) >= window {
		m.samples = m.samples[1:]
	}
	for n := len(m.samples); n > 0 && m.samples[n-1].rpm <= rpm; n = len(m.samples) {
		m.samples = m.samples[:n-1]
	}
	m.samples = append(m.samples, demandSample{now, rpm})
}

// peak is the highest remembered rate, and whether the memory spans its whole window yet.
func (m *demandMemory) peak(now time.Time) (rpm float64, complete bool) {
	if len(m.samples) == 0 {
		return 0, false
	}
	return m.samples[0].rpm, now.Sub(m.since) >= m.window
}

// scaleDownFloor is the smallest count a scale-down may reach at the measured rate: the headroom floor, taken at the
// remembered peak when the demand memory is on (with headroom 0, the plain need at that peak). While the memory does not
// span its window yet, a higher recent rate cannot be ruled out: the floor is the current count. Never above
// maxReplicas, so a lowered maximum still takes effect. Shared by Reconcile and the replay harness. The caller has
// remembered the measured rate of this decision already.
func scaleDownFloor(m *demandMemory, now time.Time, rpm, perPodRPM float64, headroomPercent, current, maxReplicas int32) int32 {
	if m.window <= 0 {
		return headroomFloor(rpm, perPodRPM, headroomPercent, maxReplicas)
	}
	peak, complete := m.peak(now)
	floor := current
	if complete {
		if headroomPercent > 0 {
			return headroomFloor(peak, perPodRPM, headroomPercent, maxReplicas)
		}
		floor = boundedReplicas(math.Ceil(peak / perPodRPM))
	}
	if floor > maxReplicas {
		floor = maxReplicas
	}
	return floor
}

// headroomRate names the rate the scale-down floor was taken at, for the ScaleDownHeadroom condition.
func headroomRate(memorySeconds int32) string {
	if memorySeconds <= 0 {
		return "the measured rate"
	}
	return fmt.Sprintf("the highest rate of the last %d s (or that time is not yet observed)", memorySeconds)
}
