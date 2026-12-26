package controllers

import (
	"fmt"
	"math"
	"os"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The central forecast (spec.behavior.centralForecast): the forecast window's point peak (base_window_max_rps) as the
// predictive term, instead of the calibrated upper bound, behind evidence of its own.
//
// The upper bound is trusted for its coverage. A central forecast has no coverage to check, so it is judged by what it
// does: the operator runs two virtual fleets beside the real target, on the measured demand, through its own decision
// policy (policyStep). One never uses a forecast, the other always uses the central one under the same predictive-extra
// cap. Per UTC day it records the shortage the second one saved and the replica-time it added. On a day the forecast may
// raise the decision only if, over the three completed days before it, shortageCost x (shortage saved) exceeds the extra
// replica-time. The virtual fleets are hypothetical: they never write and never read the real target's replicas after
// their start, so the evidence keeps accumulating whether or not the forecast is in use, and in Recommend mode too.
//
// This bounds the harm of a bad forecast (a day after its costs exceed its savings it is out); it does not prove a
// forecast right. Shortage is a capacity proxy (demand above ready capacity), not latency.

const (
	centralEvidenceDays = 3
	// centralMinMeasured is the measured time a completed day needs to count as evidence.
	centralMinMeasured = 0.9 * 86400
	// centralMaxStep is the longest time between two decisions the rate measured at the later one may stand for.
	centralMaxStep = 150 * time.Second

	// CentralForecastUseEnv releases the central forecast for decisions. Unset (the default) the evidence is collected
	// and published, and no decision uses it.
	CentralForecastUseEnv = "CENTRAL_FORECAST_USE"
)

// CentralForecastUseFromEnv is true only for the exact value "enabled"; any other non-empty value is an error.
func CentralForecastUseFromEnv() (bool, error) {
	switch v := os.Getenv(CentralForecastUseEnv); v {
	case "":
		return false, nil
	case "enabled":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be unset or \"enabled\", got %q", CentralForecastUseEnv, v)
	}
}

type startingPods struct {
	readyAt time.Time
	n       int32
}

// shadowFleet is one virtual target: the policy's state, the count it asked for and which of its pods are ready. Pods
// become ready the startup delay after the scale-up; a scale-down removes starting pods first, the newest first.
// ml-engine/forecasting/policy_sim.py (_Pods, window_costs) is the same model; TestCentralEvidenceParityFixture holds
// the two together.
type shadowFleet struct {
	state    scaleState
	count    int32
	ready    int32
	starting []startingPods
}

func newShadowFleet(now time.Time, count int32) shadowFleet {
	return shadowFleet{state: scaleState{lastScaleUp: now, lastScaleDown: now}, count: count, ready: count}
}

// advance integrates [from, to): replica-seconds asked for, and replica-seconds of demand (need, in replicas) above the
// ready ones. need < 0: the demand is unknown and no shortage is counted.
func (f *shadowFleet) advance(from, to time.Time, need float64) (shortage, replicaTime float64) {
	replicaTime = float64(f.count) * to.Sub(from).Seconds()
	for from.Before(to) {
		for len(f.starting) > 0 && !f.starting[0].readyAt.After(from) {
			f.ready += f.starting[0].n
			f.starting = f.starting[1:]
		}
		end := to
		if len(f.starting) > 0 && f.starting[0].readyAt.Before(to) {
			end = f.starting[0].readyAt
		}
		if need > float64(f.ready) {
			shortage += (need - float64(f.ready)) * end.Sub(from).Seconds()
		}
		from = end
	}
	return shortage, replicaTime
}

func (f *shadowFleet) scale(now time.Time, target int32, startup time.Duration) {
	switch diff := target - f.count; {
	case diff > 0 && startup <= 0:
		f.ready += diff
	case diff > 0:
		f.starting = append(f.starting, startingPods{now.Add(startup), diff})
	case diff < 0:
		remove := -diff
		for n := len(f.starting); remove > 0 && n > 0; n = len(f.starting) {
			last := &f.starting[n-1]
			take := min(remove, last.n)
			last.n -= take
			remove -= take
			if last.n == 0 {
				f.starting = f.starting[:n-1]
			}
		}
		f.ready -= remove
	}
	f.count = target
}

// centralDay is one UTC day's evidence, in replica-seconds (saved < 0: the forecast's fleet was short of more).
type centralDay struct {
	date                      string
	saved, extra              float64
	measured, forecastPresent float64 // seconds
}

// centralEvidence is the running comparison for one autoscaler and one basis.
type centralEvidence struct {
	basis          string
	without, with  shadowFleet
	last           time.Time // the previous step (zero: none yet)
	lastHadCentral bool
	days           []centralDay // ascending; at most the evidence days and the current one
}

func utcDate(t time.Time) string { return t.UTC().Format("2006-01-02") }

func (e *centralEvidence) day(date string) *centralDay {
	if n := len(e.days); n > 0 && e.days[n-1].date == date {
		return &e.days[n-1]
	}
	e.days = append(e.days, centralDay{date: date})
	if len(e.days) > centralEvidenceDays+1 {
		e.days = e.days[len(e.days)-centralEvidenceDays-1:]
	}
	return &e.days[len(e.days)-1]
}

// step scores the time since the previous decision with the rate measured now (it covers that time), then lets both
// fleets decide. The day is the one the scored time began in.
func (e *centralEvidence) step(r *PredictiveAutoscalerReconciler, p policyParams, startup time.Duration, rpm, central *float64) {
	now := r.now()
	if !e.last.IsZero() && now.After(e.last) {
		need, dt := -1.0, now.Sub(e.last)
		known := rpm != nil && dt <= centralMaxStep
		if known {
			need = *rpm / p.CapacityRPM
		}
		s0, t0 := e.without.advance(e.last, now, need)
		s1, t1 := e.with.advance(e.last, now, need)
		if known {
			d := e.day(utcDate(e.last))
			d.saved += s0 - s1
			d.extra += t1 - t0
			d.measured += dt.Seconds()
			if e.lastHadCentral {
				d.forecastPresent += dt.Seconds()
			}
		}
	}
	e.without.scale(now, r.policyStep(&e.without.state, p, e.without.count, rpm, nil).Applied, startup)
	e.with.scale(now, r.policyStep(&e.with.state, p, e.with.count, rpm, central).Applied, startup)
	e.last, e.lastHadCentral = now, central != nil
}

// verdict says whether the central forecast may be used on the UTC day of now.
func (e *centralEvidence) verdict(now time.Time, shortageCost int32) (use bool, reason, detail string) {
	var saved, extra float64
	have := 0
	for i := 1; i <= centralEvidenceDays; i++ {
		date := utcDate(now.AddDate(0, 0, -i))
		for _, d := range e.days {
			if d.date == date && d.measured >= centralMinMeasured {
				saved, extra, have = saved+d.saved, extra+d.extra, have+1
			}
		}
	}
	if have < centralEvidenceDays {
		return false, "EvidenceCollecting", fmt.Sprintf("%d of the last %d UTC days are measured for at least 90 %%", have, centralEvidenceDays)
	}
	detail = fmt.Sprintf("last %d days: %.0f replica-minutes of shortage saved at shortageCost %d, %.0f extra replica-minutes",
		centralEvidenceDays, saved/60, shortageCost, extra/60)
	if float64(shortageCost)*saved > extra {
		return true, "NetBenefit", detail
	}
	return false, "NoNetBenefit", detail
}

func (e *centralEvidence) status(use bool, reason, detail string) *autoscalerv1alpha1.CentralForecastStatus {
	st := &autoscalerv1alpha1.CentralForecastStatus{Basis: e.basis, InUse: use, Reason: reason, Message: detail}
	for _, d := range e.days {
		st.Days = append(st.Days, autoscalerv1alpha1.CentralForecastDay{Date: d.date,
			ShortageSavedSeconds: int64(math.Round(d.saved)), ExtraReplicaSeconds: int64(math.Round(d.extra)),
			MeasuredSeconds: int64(math.Round(d.measured)), ForecastSeconds: int64(math.Round(d.forecastPresent))})
	}
	return st
}

// centralBasis fingerprints what the evidence is about: the target, its query, the resolved forecast settings (families
// and caps included), the lead and every policy input. Evidence of another basis is never reused. shortageCost is not
// part of it: it is only the price the same evidence is judged at.
func centralBasis(out *v2Outcome, targetUID, querySHA string, p policyParams) string {
	lead := int64(0)
	if out.published.Lead != nil {
		lead = int64(out.published.Lead.Seconds)
	}
	return v2Hash(map[string]interface{}{"schema": "central-forecast-evidence/v1", "target_uid": targetUID, "query_sha256": querySHA,
		"settings_sha256": out.published.SettingsSHA256, "lead_seconds": lead, "min": int64(p.Min), "max": int64(p.Max),
		"capacity_rpm": v2FormatRPS(p.CapacityRPM), "headroom_percent": int64(p.HeadroomPercent),
		"demand_memory_seconds": int64(p.DemandMemorySeconds), "max_extra_replicas": p.MaxExtraReplicas,
		"max_extra_percent": p.MaxExtraPercent})
}

// centralOutcome is one reconcile's central forecast: whether it may raise the decision, and why.
type centralOutcome struct {
	Use            bool
	Reason, Detail string
	BaseRPS        *float64         // the usable central forecast of this decision
	evidence       *centralEvidence // nil: not evaluated in this reconcile
}

// usableCentral is the central forecast of a verified answer that can still be acted on: the operator's own clock
// checks of verdict(), without the coverage evidence, which is about the bound.
func usableCentral(out *v2Outcome, now time.Time) (*float64, string) {
	resp := out.Response
	switch {
	case resp == nil:
		return nil, "no verified answer from the forecasting service"
	case resp.IssuedAtMs > now.UnixMilli()+v2IssueClockSkew.Milliseconds():
		return nil, "the issuance is ahead of the operator's clock"
	case !resp.actionable(now):
		return nil, "the forecast's window can no longer be acted on"
	}
	base := resp.BaseWindowMaxRPS
	return &base, ""
}

// runCentral advances the evidence by this decision and says whether the central forecast may be used in it.
func (r *PredictiveAutoscalerReconciler) runCentral(key string, a *autoscalerv1alpha1.PredictiveAutoscaler, out *v2Outcome,
	targetUID string, p policyParams, current int32, rpm *float64) *centralOutcome {
	now := r.now()
	basis := centralBasis(out, targetUID, a.Status.MetricSource.SHA256, p)
	e := r.central[key]
	if e == nil || e.basis != basis {
		e = &centralEvidence{basis: basis, without: newShadowFleet(now, current), with: newShadowFleet(now, current)}
		// After a restart the published days of the same basis continue; the virtual fleets start again.
		if st := a.Status.CentralForecast; st != nil && st.Basis == basis {
			for _, d := range st.Days {
				e.days = append(e.days, centralDay{date: d.Date, saved: float64(d.ShortageSavedSeconds),
					extra: float64(d.ExtraReplicaSeconds), measured: float64(d.MeasuredSeconds), forecastPresent: float64(d.ForecastSeconds)})
			}
		}
		if r.central == nil {
			r.central = map[string]*centralEvidence{}
		}
		r.central[key] = e
	}
	c := &centralOutcome{evidence: e}
	base, why := usableCentral(out, now)
	startup := time.Duration(0)
	if l := out.published.Lead; l != nil {
		startup = time.Duration(l.StartupDelaySeconds) * time.Second
	}
	e.step(r, p, startup, rpm, base)
	c.Use, c.Reason, c.Detail = e.verdict(now, a.Spec.Behavior.CentralForecast.ShortageCost)
	switch {
	case !c.Use:
	case !r.CentralForecastUse:
		c.Use, c.Reason, c.Detail = false, "NotReleased", "the evidence is positive, but this operator does not use central forecasts ("+c.Detail+")"
	case base == nil:
		c.Use, c.Reason, c.Detail = false, "ForecastMissing", why
	case rpm == nil:
		c.Use, c.Reason, c.Detail = false, "RateUnavailable", "without a measured rate the decision holds"
	}
	if c.Use {
		c.BaseRPS = base
	}
	return c
}
