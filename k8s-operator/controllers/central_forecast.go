package controllers

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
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
// raise the decision only if, over the completed days of the week before it, shortageCost x (shortage saved) exceeds the
// extra replica-time, and yesterday alone did not lose. The virtual fleets are hypothetical: they never write and never
// read the real target's replicas after their start, so the evidence keeps accumulating whether or not the forecast is in
// use, and in Recommend mode too.
// Days the metrics store recorded before the operator could measure them are replayed the same way (central_history.go).
//
// This bounds the harm of a bad forecast (a day after its costs exceed its savings it is out); it does not prove a
// forecast right. Shortage is a capacity proxy (demand above ready capacity), not latency.

const (
	// centralWindowDays are judged together: one of each weekday, so that a quiet weekend, for which a daily forecast is
	// wrong, does not keep the forecast out for the days after it.
	centralWindowDays = 7
	// centralEvidenceDays of them must be evidence (centralDay.counts) before the forecast is judged at all.
	centralEvidenceDays = 3
	// centralMaxDayLoss is the share of the replica-time without the forecast that yesterday alone may have lost. Above it
	// the forecast stays out for a day whatever the week says: a forecast that turns bad is not carried by its good days.
	centralMaxDayLoss = 0.01
	// centralMinMeasured is the measured time a completed day needs to count as evidence.
	centralMinMeasured = 0.9 * 86400
	// centralMaxStep is the longest time between two decisions the rate measured at the later one may stand for.
	centralMaxStep = 150 * time.Second

	// CentralForecastUseEnv releases the central forecast for decisions. Unset (the default) the evidence is collected
	// and published, and no decision uses it.
	CentralForecastUseEnv = "CENTRAL_FORECAST_USE"
	// centralNotReleased ends every detail while it is unset, so that this is known on the first day and not only after
	// three good ones.
	centralNotReleased = "; this operator does not use central forecasts in decisions: the chart value operator.useCentralForecast is not true"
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
// become ready the startup delay after the scale-up; a scale-down removes starting pods first, the last to be ready first.
// ml-engine/forecasting/policy_sim.py (_Pods, window_costs) is the same model; TestCentralEvidenceParityFixture holds
// the two together.
type shadowFleet struct {
	state    scaleState
	count    int32
	ready    int32
	starting []startingPods // by readyAt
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
		// Not always at the end: the startup delay is shorter again once a slow start is over.
		i, readyAt := len(f.starting), now.Add(startup)
		for i > 0 && f.starting[i-1].readyAt.After(readyAt) {
			i--
		}
		f.starting = slices.Insert(f.starting, i, startingPods{readyAt, diff})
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
	shortage, replicaTime     float64 // of the fleet without a forecast
	history                   float64 // the replayed part of measured
}

// counts says whether a completed day is evidence: it was measured, and there were forecasts for at least half of that time.
// Without them (the first day of a new workload, an outage of the forecasting service) it says nothing about the forecast.
func (d centralDay) counts() bool {
	return d.measured >= centralMinMeasured && 2*d.forecastPresent >= d.measured
}

// centralEvidence is the running comparison for one autoscaler and one basis.
type centralEvidence struct {
	basis          string
	report         *autoscalerv1alpha1.CentralForecastHistory
	asked          time.Time     // the last request for the history
	retry          time.Duration // how long to wait after it when it was a failure (centralHistoryRetry)
	note           string        // why there is no replay yet, or when it comes ("" when none is due)
	without, with  shadowFleet
	last           time.Time // the previous step (zero: none yet, or the comparison was interrupted since)
	lastHadCentral bool
	days           []centralDay // ascending dates; at most the week and the current day
}

func utcDate(t time.Time) string { return t.UTC().Format("2006-01-02") }

// entry is what is listed for a UTC date, nil when it is not.
func (e *centralEvidence) entry(date string) *centralDay {
	for i := range e.days {
		if e.days[i].date == date {
			return &e.days[i]
		}
	}
	return nil
}

// day is the entry a UTC date is scored in, added in its place for a new date. nil: the clock went back to a date from before
// the evidence, and it is not scored. status.centralForecast.days is a map by date: the API server rejects the whole status
// when a date is in it twice.
func (e *centralEvidence) day(date string) *centralDay {
	i, listed := slices.BinarySearchFunc(e.days, date, func(d centralDay, date string) int { return strings.Compare(d.date, date) })
	switch {
	case listed:
		return &e.days[i]
	case i == 0 && slices.ContainsFunc(e.days, centralDay.counts):
		return nil
	}
	e.days = slices.Insert(e.days, i, centralDay{date: date})
	if n := len(e.days); n > centralWindowDays+1 && i < n-1 {
		e.days = e.days[:n-1] // a later date is listed: it is from a clock that was ahead
	} else if n > centralWindowDays+1 {
		e.days, i = e.days[1:], i-1
	}
	return &e.days[i]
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
			if d := e.day(utcDate(e.last)); d != nil {
				d.saved += s0 - s1
				d.extra += t1 - t0
				d.measured += dt.Seconds()
				d.shortage += s0
				d.replicaTime += t0
				if e.lastHadCentral {
					d.forecastPresent += dt.Seconds()
				}
			}
		}
	}
	e.without.scale(now, r.policyStep(&e.without.state, p, e.without.count, rpm, nil).Applied, startup)
	e.with.scale(now, r.policyStep(&e.with.state, p, e.with.count, rpm, central).Applied, startup)
	e.last, e.lastHadCentral = now, central != nil
}

// centralWindow is what the verdict of a UTC day is formed from: the days of the week before it that count, together, and the
// day before it alone.
type centralWindow struct {
	sum, yesterday centralDay
	measuredDays   int
	shares         []string // how much of each of the last centralEvidenceDays days was measured, and what it lacks to count
	noForecast     bool     // one of them lacks forecasts
}

func (e *centralEvidence) window(now time.Time) (w centralWindow) {
	for i := centralWindowDays; i >= 1; i-- {
		day := centralDay{date: utcDate(now.UTC().AddDate(0, 0, -i))}
		if listed := e.entry(day.date); listed != nil {
			day = *listed
		}
		if i <= centralEvidenceDays {
			share := fmt.Sprintf("%s %d %%", day.date, int(day.measured/864)) // rounded down: 90 % is the bar
			if day.measured < centralMinMeasured {
				share += fmt.Sprintf(" (%.1f h missing)", (86400-day.measured)/3600)
			} else if !day.counts() {
				share += fmt.Sprintf(" (no forecast for %.1f h)", (day.measured-day.forecastPresent)/3600)
				w.noForecast = true
			}
			w.shares = append(w.shares, share)
		}
		if day.counts() {
			w.measuredDays++
			w.sum.saved, w.sum.extra = w.sum.saved+day.saved, w.sum.extra+day.extra
		}
		w.yesterday = day
	}
	return w
}

// verdict says whether the central forecast may be used on the UTC day of now.
func (e *centralEvidence) verdict(now time.Time, shortageCost int32) (use bool, reason, detail string) {
	w := e.window(now)
	sum, day, have, shares := w.sum, w.yesterday, w.measuredDays, w.shares
	if have < centralEvidenceDays {
		detail = fmt.Sprintf("%d of the last %d UTC days are measured for at least 90 %% and had a forecast for at least half of that time, "+
			"%d are needed; the last %d: %s; missing is the time without a measured request rate or a lead, with the target paused or a "+
			"quarter of its pods out of service, or before the autoscaler ran",
			have, centralWindowDays, centralEvidenceDays, centralEvidenceDays, strings.Join(shares, ", "))
		if w.noForecast {
			detail += "; there is no forecast when the day before has no data at that time, or the forecasting service does not answer"
		}
		return false, "EvidenceCollecting", detail
	}
	detail = fmt.Sprintf("%d measured days of the last %d: %.0f replica-minutes of shortage saved at shortageCost %d, %.0f extra replica-minutes",
		have, centralWindowDays, sum.saved/60, shortageCost, sum.extra/60)
	if float64(shortageCost)*sum.saved <= sum.extra {
		return false, "NoNetBenefit", detail
	}
	if day.extra-float64(shortageCost)*day.saved > centralMaxDayLoss*day.replicaTime {
		return false, "NoNetBenefit", detail + fmt.Sprintf("; together they pay, but yesterday alone did not (%.0f saved, %.0f extra), so the "+
			"forecast stays out today", day.saved/60, day.extra/60)
	}
	return true, "NetBenefit", detail
}

func (e *centralEvidence) status(use bool, reason, detail string) *autoscalerv1alpha1.CentralForecastStatus {
	st := &autoscalerv1alpha1.CentralForecastStatus{Basis: e.basis, InUse: use, Reason: reason, Message: detail,
		History: e.report.DeepCopy()} // a copy: a status update decodes the server's answer into the object
	for _, d := range e.days {
		st.Days = append(st.Days, autoscalerv1alpha1.CentralForecastDay{Date: d.date,
			ShortageSavedSeconds: int64(math.Round(d.saved)), ExtraReplicaSeconds: int64(math.Round(d.extra)),
			MeasuredSeconds: int64(math.Round(d.measured)), ForecastSeconds: int64(math.Round(d.forecastPresent)),
			ReplicaSeconds: int64(math.Round(d.replicaTime)), HistorySeconds: int64(math.Round(d.history))})
	}
	return st
}

// centralBasis fingerprints what the evidence is about: the target, its query, the resolved forecast settings (families
// and caps included), what the lead is chosen from (status.prediction.leadBasis) and every policy input. Evidence of
// another basis is never reused. The lead itself is not part of it: a slow start raises it a grid step at a time, and that
// must not erase the evidence in the middle of a scale-out. Neither is shortageCost: it is only the price the same evidence
// is judged at.
func centralBasis(out *v2Outcome, targetUID, querySHA string, p policyParams) string {
	return v2Hash(map[string]interface{}{"schema": "central-forecast-evidence/v1", "target_uid": targetUID, "query_sha256": querySHA,
		"settings_sha256": out.published.SettingsSHA256, "lead_basis": out.published.LeadBasis, "min": int64(p.Min), "max": int64(p.Max),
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
	policy         policyParams     // what the evidence was evaluated with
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

// centralGap says why a decision takes no part in the comparison, as a reason and its detail ("": it takes part).
func centralGap(out *v2Outcome, configured, paused bool) (reason, detail string) {
	s := out.Settings
	interval := v2DecisionInterval(time.Duration(s.UpdateIntervalSeconds)*time.Second, s.SampleIntervalSeconds)
	switch {
	case !configured || out.SettingsErr != nil:
		return "NotEvaluated", "the configuration is incomplete"
	case time.Duration(interval)*time.Second > centralMaxStep: // the CRD's rule on spec refuses the same settings
		return "CadenceTooSlow", fmt.Sprintf("one decision every %d s is too slow for the evidence (the forecast grid is %d s, the update "+
			"interval %d s): set spec.prediction.sampleIntervalSeconds to 60 or 120 and spec.prediction.updateIntervalSeconds to at most 120",
			interval, s.SampleIntervalSeconds, s.UpdateIntervalSeconds)
	case paused:
		return "NotEvaluated", "the target is paused"
	case out.published.Lead == nil:
		return "NotEvaluated", out.leadProblem
	}
	return "", ""
}

// interruptCentral leaves a decision out of the comparison. Nothing is erased: the days stay, in memory and published. The
// time from the previous decision to the next one that takes part is not compared.
func (r *PredictiveAutoscalerReconciler) interruptCentral(key, reason, detail string) *centralOutcome {
	if e := r.central[key]; e != nil {
		e.last = time.Time{}
	}
	return &centralOutcome{Reason: reason, Detail: detail + "; the evidence so far is kept"}
}

// runCentral advances the evidence by this decision, which has a lead (centralGap), and says whether the central forecast
// may be used in it. In an outage of the target (inOutage) the evidence gets no rate: what the pods that are left could serve
// is not the demand, so both virtual fleets hold, as the real one does, and the time is not compared.
func (r *PredictiveAutoscalerReconciler) runCentral(key string, a *autoscalerv1alpha1.PredictiveAutoscaler, out *v2Outcome,
	targetUID string, p policyParams, current int32, rpm *float64, outage bool) *centralOutcome {
	now := r.now()
	basis := centralBasis(out, targetUID, a.Status.MetricSource.SHA256, p)
	e := r.central[key]
	if e == nil || e.basis != basis {
		e = &centralEvidence{basis: basis, without: newShadowFleet(now, current), with: newShadowFleet(now, current)}
		// After a restart the published days of the same basis continue; the virtual fleets start again.
		if st := a.Status.CentralForecast; st != nil && st.Basis == basis {
			e.report = st.History
			for _, d := range st.Days {
				e.days = append(e.days, centralDay{date: d.Date, saved: float64(d.ShortageSavedSeconds),
					extra: float64(d.ExtraReplicaSeconds), measured: float64(d.MeasuredSeconds), forecastPresent: float64(d.ForecastSeconds),
					replicaTime: float64(d.ReplicaSeconds), history: float64(d.HistorySeconds)})
			}
		}
		if e.report == nil && replayRefusal(out.Settings, a.Status.MetricSource.Query) == "" {
			e.note = "the recorded demand is replayed with the next forecast"
			// The replay for another basis does not delay this one. Only a request that failed is not repeated sooner.
			if old := r.central[key]; old != nil && old.retry > 0 && now.Sub(old.asked) < old.retry {
				e.asked, e.retry, e.note = old.asked, old.retry, "the recorded demand is replayed after "+nextHistoryTry(old.asked, old.retry)
			}
		}
		if r.central == nil {
			r.central = map[string]*centralEvidence{}
		}
		r.central[key] = e
	}
	c := &centralOutcome{evidence: e, policy: p}
	base, why := usableCentral(out, now)
	demand := rpm
	if outage {
		demand = nil
	}
	e.step(r, p, time.Duration(out.published.Lead.StartupDelaySeconds)*time.Second, demand, base)
	c.Use, c.Reason, c.Detail = e.verdict(now, a.Spec.Behavior.CentralForecast.ShortageCost)
	switch {
	case !c.Use:
	case !r.CentralForecastUse:
		c.Use, c.Reason, c.Detail = false, "NotReleased", "the evidence is positive ("+c.Detail+")"
	case base == nil:
		c.Use, c.Reason, c.Detail = false, "ForecastMissing", why
	case rpm == nil:
		c.Use, c.Reason, c.Detail = false, "RateUnavailable", "without a measured rate the decision holds"
	}
	if c.Reason == "EvidenceCollecting" && e.note != "" {
		c.Detail += "; " + e.note
	}
	if c.Use {
		c.BaseRPS = base
	}
	return c
}
