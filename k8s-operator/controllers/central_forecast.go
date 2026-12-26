package controllers

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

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
// extra replica-time, and yesterday is known (centralDay.known) and alone did not lose. The virtual fleets are hypothetical: they
// never write and never read the real target's replicas after their start, so the evidence keeps accumulating whether or not the
// forecast is in use, and in Recommend mode too.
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
	// centralMinMeasured is the measured time a completed day needs to be known, and so to count as evidence.
	centralMinMeasured = 0.9 * 86400
	// centralMaxStep is the longest time between two decisions the rate measured at the later one may stand for. With more
	// between them the operator was away.
	centralMaxStep = 150 * time.Second
	// centralMaxBack is the longest the evidence waits for a clock that went back. One that went back further had been ahead.
	centralMaxBack = time.Hour
	// centralMaxHidden is how many seconds of a day (1 %) may be hidden: an outage for its recorded rate to be its demand, or
	// time that the store has and the operator did not compare for the operator's own numbers to stand alone.
	centralMaxHidden = 864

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
	observed, outage          float64 // seconds in which the operator decided, and in which it saw an outage (inOutage)
	recorded                  centralRecording
}

// centralRecording is what the replay of a whole day shows, beside what the operator measured on it itself (window).
type centralRecording struct{ saved, extra, measured float64 }

// counts says whether a completed day is evidence: it is known, and there were forecasts for at least half of that time.
// Without them (the first day of a new workload, an outage of the forecasting service) it says nothing about the forecast.
func (d centralDay) counts() bool { return d.known() && 2*d.forecastPresent >= d.measured }

// known says whether a completed day tells what the forecast did on it: it was measured, by the operator or in a replay, and no
// outage hides it.
func (d centralDay) known() bool { return d.measured >= centralMinMeasured && !d.spoiled() }

// spoiled says that there was an outage on this day while this evidence was not collected: it began later (onlyOutages), or it
// stood still (idleCentral). A replay of the day takes what the pods that were left could serve for the demand, so what the
// forecast seems to have saved on it does not count, and what it seems to have lost does (window). Its observed stays 0, which
// tells it from a day whose outage this evidence has seen.
func (d centralDay) spoiled() bool { return d.outage > centralMaxHidden && d.observed == 0 }

// live says that the operator watched the day, or a part of it, itself. Nothing is counted as observed on a spoiled day, but what was
// compared then is known.
func (d centralDay) live() bool { return d.observed > 0 || d.measured > d.history }

// whole is the day as it is published and judged: in whole numbers, rounded against the forecast. A restart continues from
// them, so it changes no verdict. Time is counted in whole seconds anyway (wallClock): only the shortage has fractions, and
// counts() compares two exact numbers.
func (d centralDay) whole() centralDay {
	d.saved, d.extra, d.replicaTime = math.Floor(d.saved), math.Ceil(d.extra), math.Floor(d.replicaTime)
	d.measured, d.forecastPresent = math.Floor(d.measured), math.Floor(d.forecastPresent)
	d.recorded.saved, d.recorded.extra = math.Floor(d.recorded.saved), math.Ceil(d.recorded.extra)
	return d
}

// add puts a replayed part of the day to it.
func (d *centralDay) add(part centralDay) {
	d.saved, d.extra = d.saved+part.saved, d.extra+part.extra
	d.measured, d.forecastPresent = d.measured+part.measured, d.forecastPresent+part.forecastPresent
	d.shortage, d.replicaTime = d.shortage+part.shortage, d.replicaTime+part.replicaTime
	d.history += part.history
}

// centralEvidence is the running comparison for one autoscaler and one basis. A restart may cost a minute of the comparison
// and nothing else: what is not published here must not matter (TestWhatTheEvidenceRemembersIsPublished).
type centralEvidence struct {
	uid            types.UID // the autoscaler's: another object of the same name has evidence of its own
	basis          string    // "" before the first usable lead: nothing is compared yet, but the outages are written down
	report         *autoscalerv1alpha1.CentralForecastHistory
	asked          time.Time     // the last request for the history
	retry          time.Duration // how long to wait after it when it was a failure (centralHistoryRetry)
	note           string        // why there is no replay yet, or when it comes ("" when none is due)
	without, with  shadowFleet
	begin          time.Time // the first decision, or the one from which the present day started again (observe)
	last           time.Time // the previous look (zero: none yet)
	lastHadCentral bool
	interrupted    bool          // the previous look was a decision that took no part in the comparison (interruptCentral)
	idle           bool          // the previous look decided nothing (idleCentral), or was another process's
	outage         bool          // the target is in an outage at this look
	until          time.Time     // the time up to which the days were compared or observed
	behind         time.Duration // for how long the clock has been more than centralMaxBack behind until
	days           []centralDay  // ascending dates; at most the week and the current day
}

func utcDate(t time.Time) string { return t.UTC().Format("2006-01-02") }

// wallClock is the time as the evidence counts it: whole seconds of UTC, without the monotonic reading, which would hide that
// the clock was corrected.
func (r *PredictiveAutoscalerReconciler) wallClock() time.Time {
	return r.now().UTC().Truncate(time.Second)
}

// entry is what is listed for a UTC date, nil when it is not.
func (e *centralEvidence) entry(date string) *centralDay {
	for i := range e.days {
		if e.days[i].date == date {
			return &e.days[i]
		}
	}
	return nil
}

// day is the entry of a UTC date, made in its place when there is none: a date that is listed twice makes the API server
// refuse the whole status. The oldest go by their number, for on a wrong clock every date may look old.
func (e *centralEvidence) day(date string) *centralDay {
	if d := e.entry(date); d != nil {
		return d
	}
	i := 0
	for i < len(e.days) && e.days[i].date < date {
		i++
	}
	e.days = slices.Insert(e.days, i, centralDay{date: date})
	e.days = e.days[max(0, len(e.days)-centralWindowDays-1):]
	if d := e.entry(date); d != nil {
		return d
	}
	return &centralDay{} // older than all of them
}

// onlyOutages leaves of the days from first on what the operator saw of an outage: the replay has only the rate that was served in
// it. A date after today is from a clock that was ahead. What was seen on it was seen before now, so it goes to today.
func (e *centralEvidence) onlyOutages(first string, now time.Time) {
	var days []centralDay
	for _, d := range e.days {
		if d.date >= first {
			d = centralDay{date: min(d.date, utcDate(now)), outage: d.outage}
		}
		if n := len(days); n > 0 && days[n-1].date == d.date {
			days[n-1].outage = min(days[n-1].outage+d.outage, 86400)
		} else if d != (centralDay{date: d.date}) {
			days = append(days, d)
		}
	}
	e.days = days
}

// observe accounts for the time since the previous look. It returns the day that this time belongs to and from when on it may
// be compared, or a blank day and now when there is nothing to compare.
//   - A rate says nothing about the day before the one it was measured on. The part of the time before midnight is left out,
//     so a day is final with its last decision.
//   - An outage counts from the previous look on, whatever the clock says and whoever looked. It can only keep the forecast
//     out: counted twice after a clock that went back it does no harm, and nothing hides it.
//   - Observed is the time between two decisions of one process, and only that is compared: not a gap, and nothing before or
//     after a look that decided nothing (idleCentral). A day without any is left to the replay.
//   - No other time is accounted for twice. After a clock that went back it goes on where the days end (until). When that is
//     too far ahead, one of the two clocks is wrong. A clock that says so for as long is taken for the right one: the present
//     day and later ones go, for nobody knows since when the other one was wrong, and only their outages stay (onlyOutages).
//     Until then nothing is compared or lost.
func (e *centralEvidence) observe(now time.Time, deciding bool) (day *centralDay, from time.Time) {
	from, today, observed := e.last, utcDate(now), deciding && !e.idle
	since := now.Sub(from)
	seen := since <= centralMaxStep // not the first look, and not after a gap; when the clock went back from is not before now
	e.last, e.idle = now, !deciding
	if since < 0 { // what the virtual pods and the holds wait for is dated on the clock from before
		e.without, e.with = newShadowFleet(now, e.without.count), newShadowFleet(now, e.with.count)
	}
	if midnight := now.Truncate(24 * time.Hour); from.Before(midnight) {
		from = midnight
	}
	if seen && e.outage && from.Before(now) {
		out := e.day(today)
		out.outage = min(out.outage+now.Sub(from).Seconds(), 86400)
	}
	switch {
	case e.until.Sub(now) <= centralMaxBack || since < 0 || since > centralMaxBack: // also when the clock has just been set
		e.behind = 0
	default:
		if e.behind += since; e.behind >= centralMaxBack {
			e.onlyOutages(today, now)
			e.begin, e.until = now, now
		}
	}
	if from.Before(e.until) {
		from = e.until
	}
	if !seen || !observed || !from.Before(now) {
		return &centralDay{}, now
	}
	e.until, day = now, e.day(today)
	if !day.spoiled() {
		day.observed += now.Sub(from).Seconds()
	}
	return day, from
}

// step compares the time since the previous decision at the rate measured now, which covers that time, then lets both fleets
// decide.
func (e *centralEvidence) step(r *PredictiveAutoscalerReconciler, p policyParams, startup time.Duration, rpm, central *float64) {
	now := r.wallClock()
	day, from := e.observe(now, true)
	need, known := -1.0, rpm != nil && !e.interrupted
	if known {
		need = *rpm / p.CapacityRPM
	}
	s0, t0 := e.without.advance(from, now, need)
	s1, t1 := e.with.advance(from, now, need)
	if known {
		seconds := now.Sub(from).Seconds()
		day.saved += s0 - s1
		day.extra += t1 - t0
		day.measured += seconds
		day.shortage += s0
		day.replicaTime += t0
		if e.lastHadCentral {
			day.forecastPresent += seconds
		}
	}
	e.without.scale(now, r.policyStep(&e.without.state, p, e.without.count, rpm, nil).Applied, startup)
	e.with.scale(now, r.policyStep(&e.with.state, p, e.with.count, rpm, central).Applied, startup)
	e.lastHadCentral, e.interrupted = central != nil, false
}

// centralWindow is what the verdict of a UTC day is formed from: the days of the week before it, together, and the day before
// it alone. Nothing that takes time out of the comparison, be it an outage, a pause or an absence, lets the forecast in:
//   - A loss counts, whoever saw it and however little of its day it comes from. What the forecast saved counts only on a day
//     that is evidence.
//   - What the operator compared itself comes first. The recording of the whole day is asked where more than centralMaxHidden
//     of it was hidden from the operator, and it is judged instead when the forecast did worse in it. A day that was watched
//     whole hides nothing, and the recording may be wrong about it: it is replayed with the startup delay of the next
//     morning.
type centralWindow struct {
	sum, yesterday centralDay
	measuredDays   int
	otherLosses    int      // days that are no evidence, but in the sum for what the forecast lost on them
	shares         []string // how much of each of the last centralEvidenceDays days was measured, and what it lacks to count
	noForecast     bool     // one of them lacks forecasts
}

func (e *centralEvidence) window(now time.Time, shortageCost int32) (w centralWindow) {
	for i := centralWindowDays; i >= 1; i-- {
		day := centralDay{date: utcDate(now.UTC().AddDate(0, 0, -i))}
		if listed := e.entry(day.date); listed != nil {
			day = listed.whole()
		}
		if i <= centralEvidenceDays {
			percent := int(day.measured / 864) // rounded down: 90 % is the bar
			if day.measured >= 86400-centralMaxStep.Seconds() {
				percent = 100 // the last decision before midnight is the last one that is compared
			}
			share := fmt.Sprintf("%s %d %%", day.date, percent)
			switch {
			case day.spoiled():
				share += fmt.Sprintf(" (%.1f h of outage while this evidence was not collected)", day.outage/3600)
			case day.measured < centralMinMeasured:
				share += fmt.Sprintf(" (%.1f h missing)", (86400-day.measured)/3600)
			case !day.counts():
				share += fmt.Sprintf(" (no forecast for %.1f h)", (day.measured-day.forecastPresent)/3600)
				w.noForecast = true
			}
			w.shares = append(w.shares, share)
		}
		gain := func(saved, extra float64) float64 { return float64(shortageCost)*saved - extra }
		if r := day.recorded; r.measured-day.measured > centralMaxHidden && gain(r.saved, r.extra) < gain(day.saved, day.extra) {
			day.saved, day.extra = r.saved, r.extra
		}
		counts, lost := day.counts(), gain(day.saved, day.extra) < 0
		if counts {
			w.measuredDays++
		} else if lost {
			w.otherLosses++
		}
		if counts || lost {
			w.sum.saved, w.sum.extra = w.sum.saved+day.saved, w.sum.extra+day.extra
		}
		w.yesterday = day
	}
	return w
}

// verdict says whether the central forecast may be used on the UTC day of now.
func (e *centralEvidence) verdict(now time.Time, shortageCost int32) (use bool, reason, detail string) {
	w := e.window(now, shortageCost)
	sum, day, have, shares := w.sum, w.yesterday, w.measuredDays, w.shares
	if have < centralEvidenceDays {
		detail = fmt.Sprintf("%d of the last %d UTC days are measured for at least 90 %% and had a forecast for at least half of that time, "+
			"%d are needed; the last %d: %s; missing is the time without a measured request rate or a lead, with the target paused or a "+
			"quarter of its pods out of service, before the autoscaler ran or while the operator was away",
			have, centralWindowDays, centralEvidenceDays, centralEvidenceDays, strings.Join(shares, ", "))
		if w.noForecast {
			detail += "; there is no forecast when the day before has no data at that time, or the forecasting service does not answer"
		}
		return false, "EvidenceCollecting", detail
	}
	detail = fmt.Sprintf("%d measured days of the last %d", have, centralWindowDays)
	if w.otherLosses > 0 {
		detail += fmt.Sprintf(" and a loss on %d more", w.otherLosses)
	}
	detail += fmt.Sprintf(": %.0f replica-minutes of shortage saved at shortageCost %d, %.0f extra replica-minutes", sum.saved/60, shortageCost, sum.extra/60)
	if float64(shortageCost)*sum.saved <= sum.extra {
		return false, "NoNetBenefit", detail
	}
	if !day.known() { // yet: a day that was missed whole is replayed after this decision (seedCentral)
		return false, "EvidenceCollecting", detail + "; together they pay, but nobody can say whether the forecast lost yesterday, so it stays " +
			"out until that is known, at most today; measured: " + shares[len(shares)-1]
	}
	if day.extra-float64(shortageCost)*day.saved > centralMaxDayLoss*day.replicaTime {
		return false, "NoNetBenefit", detail + fmt.Sprintf("; together they pay, but yesterday alone did not (%.0f saved, %.0f extra), so the "+
			"forecast stays out today", day.saved/60, day.extra/60)
	}
	return true, "NetBenefit", detail
}

// seenUntil is what another process has to know: the last look, or where the days end while the clock is behind that.
func (e *centralEvidence) seenUntil() time.Time {
	if e.last.After(e.until) {
		return e.last
	}
	return e.until
}

func (e *centralEvidence) status(use bool, reason, detail string) *autoscalerv1alpha1.CentralForecastStatus {
	st := &autoscalerv1alpha1.CentralForecastStatus{Basis: e.basis, InUse: use, Reason: reason, Message: detail,
		VirtualReplicas: e.without.count, VirtualReplicasWithForecast: e.with.count,
		History: e.report.DeepCopy()} // a copy: a status update decodes the server's answer into the object
	if !e.begin.IsZero() {
		st.ObservedFrom = &metav1.Time{Time: e.begin}
	}
	if until := e.seenUntil(); !until.IsZero() {
		st.ObservedUntil = &metav1.Time{Time: until}
	}
	for _, d := range e.days {
		d = d.whole()
		day := autoscalerv1alpha1.CentralForecastDay{Date: d.date,
			ShortageSavedSeconds: int64(d.saved), ExtraReplicaSeconds: int64(d.extra),
			MeasuredSeconds: int64(d.measured), ForecastSeconds: int64(d.forecastPresent),
			ReplicaSeconds: int64(d.replicaTime), HistorySeconds: int64(d.history),
			ObservedSeconds: int64(d.observed), OutageSeconds: int64(d.outage)}
		if r := d.recorded; r != (centralRecording{}) {
			day.Recorded = &autoscalerv1alpha1.CentralForecastRecording{ShortageSavedSeconds: int64(r.saved), ExtraReplicaSeconds: int64(r.extra),
				MeasuredSeconds: int64(r.measured)}
		}
		st.Days = append(st.Days, day)
	}
	return st
}

// publishedEvidence continues at now from what status published. ObservedUntil is the last look of the process before: an
// outage counts from there on. The time since then is neither compared, for which virtual pods were starting is unknown, nor
// observed.
func publishedEvidence(st *autoscalerv1alpha1.CentralForecastStatus, now time.Time) *centralEvidence {
	e := &centralEvidence{basis: st.Basis, report: st.History, idle: true,
		without: newShadowFleet(now, st.VirtualReplicas), with: newShadowFleet(now, st.VirtualReplicasWithForecast)}
	if st.ObservedFrom != nil {
		e.begin = st.ObservedFrom.Time
	}
	if st.ObservedUntil != nil {
		e.until, e.last = st.ObservedUntil.Time, st.ObservedUntil.Time
	}
	for _, d := range st.Days {
		day := centralDay{date: d.Date, saved: float64(d.ShortageSavedSeconds), extra: float64(d.ExtraReplicaSeconds),
			measured: float64(d.MeasuredSeconds), forecastPresent: float64(d.ForecastSeconds), replicaTime: float64(d.ReplicaSeconds),
			history: float64(d.HistorySeconds), observed: float64(d.ObservedSeconds), outage: float64(d.OutageSeconds)}
		if r := d.Recorded; r != nil {
			day.recorded = centralRecording{float64(r.ShortageSavedSeconds), float64(r.ExtraReplicaSeconds), float64(r.MeasuredSeconds)}
		}
		e.days = append(e.days, day)
	}
	return e
}

// centralBasis fingerprints what the evidence is about: the target, its query, the resolved forecast settings (families
// and caps included), what the lead is chosen from (status.prediction.leadBasis), the decision rule (v2PolicySchema) and every
// input of it. Evidence of another basis is never reused. The lead itself is not part of it: a slow start raises it a grid step
// at a time, and that must not erase the evidence in the middle of a scale-out. Neither is shortageCost: it is only the price
// the same evidence is judged at.
func centralBasis(out *v2Outcome, targetUID, querySHA string, p policyParams) string {
	return v2Hash(map[string]interface{}{"schema": "central-forecast-evidence/v3", "policy_schema": v2PolicySchema,
		"target_uid": targetUID, "query_sha256": querySHA,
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
	evidence       *centralEvidence // never nil
	policy         policyParams     // what the evidence was evaluated with
}

// status is what status.centralForecast publishes of it (nil without spec.behavior.centralForecast).
func (c *centralOutcome) status() *autoscalerv1alpha1.CentralForecastStatus {
	if c == nil {
		return nil
	}
	return c.evidence.status(c.Use, c.Reason, c.Detail)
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

// evidenceOf is the evidence of an autoscaler: in memory or, after a restart, as published. When there is neither, it begins
// now, without a basis: an outage is written down from the first decision on, whatever is still missing for a comparison. The
// evidence of another object of the same name, which was deleted and created again while nobody looked, is forgotten whole.
func (r *PredictiveAutoscalerReconciler) evidenceOf(key string, a *autoscalerv1alpha1.PredictiveAutoscaler) *centralEvidence {
	if r.central == nil {
		r.central = map[string]*centralEvidence{}
	}
	e := r.central[key]
	if e == nil || e.uid != a.UID {
		now := r.wallClock()
		if st := a.Status.CentralForecast; st != nil && st.ObservedFrom != nil {
			e = publishedEvidence(st, now)
		} else {
			e = &centralEvidence{begin: now, until: now}
		}
		e.uid, r.central[key] = a.UID, e
	}
	return e
}

// startAgain is the evidence for another basis, or for the first one, from now on: the replay is to fill the days. It keeps the
// outages, also those of another target or query. Nobody compares which recording they are in: they can only keep the forecast out
// (spoiled).
func (old *centralEvidence) startAgain(basis string, now time.Time, outage bool) *centralEvidence {
	old.outage = outage
	old.observe(now, true)
	old.onlyOutages("", now)
	e := &centralEvidence{uid: old.uid, basis: basis, begin: now, until: now, days: old.days}
	// The replay for the old basis does not delay this one. Only a request that failed is not repeated sooner.
	if old.retry > 0 && now.Sub(old.asked) < old.retry {
		e.asked, e.retry = old.asked, old.retry
	}
	return e
}

// centralDetail is a detail as it is published: with centralNotReleased where that is so.
func (r *PredictiveAutoscalerReconciler) centralDetail(detail string) string {
	if r.CentralForecastUse {
		return detail
	}
	return detail + centralNotReleased
}

// interruptCentral leaves a decision out of the comparison. Nothing is erased: the days stay, in memory and published. The
// time from the previous decision to the next one that takes part is observed, not compared.
func (r *PredictiveAutoscalerReconciler) interruptCentral(key string, a *autoscalerv1alpha1.PredictiveAutoscaler, reason, detail string,
	outage bool) *centralOutcome {
	e := r.evidenceOf(key, a)
	e.outage = outage
	e.observe(r.wallClock(), true)
	e.interrupted = true
	return &centralOutcome{Reason: reason, Detail: r.centralDetail(detail + "; the evidence so far is kept"), evidence: e}
}

// idleCentral is a reconcile that is not about the forecast: the query is invalid, or forecasting is switched off. Nothing is
// observed or compared, as when the operator is away, and a day that is missing whole is replayed later. But the recording
// does not know that the pods were out, so an outage is written down all the same.
func (r *PredictiveAutoscalerReconciler) idleCentral(key string, a *autoscalerv1alpha1.PredictiveAutoscaler, why string, outage bool) *centralOutcome {
	e := r.evidenceOf(key, a)
	e.outage = outage
	e.observe(r.wallClock(), false)
	return &centralOutcome{Reason: "NotEvaluated", Detail: r.centralDetail(why + "; the evidence so far is kept"), evidence: e}
}

// runCentral advances the evidence by this decision, which has a lead (centralGap), and says whether the central forecast
// may be used in it. In an outage of the target (inOutage) the evidence gets no rate: what the pods that are left could serve
// is not the demand, so both virtual fleets hold, as the real one does, and the time is not compared.
func (r *PredictiveAutoscalerReconciler) runCentral(key string, a *autoscalerv1alpha1.PredictiveAutoscaler, out *v2Outcome,
	targetUID string, p policyParams, current int32, rpm *float64, outage bool) *centralOutcome {
	now := r.now()
	basis := centralBasis(out, targetUID, a.Status.MetricSource.SHA256, p)
	e := r.evidenceOf(key, a)
	if e.basis != basis {
		e = e.startAgain(basis, r.wallClock(), outage)
		r.central[key] = e
	}
	if e.without.count == 0 { // new: the virtual fleets start at the target's count
		e.without, e.with = newShadowFleet(now, current), newShadowFleet(now, current)
	}
	if e.report == nil && e.note == "" && replayRefusal(out.Settings, a.Status.MetricSource.Query) == "" {
		e.note = "the recorded demand is replayed with the next forecast"
		if e.retry > 0 {
			e.note = "the recorded demand is replayed after " + nextHistoryTry(e.asked, e.retry)
		}
	}
	c := &centralOutcome{evidence: e, policy: p}
	base, why := usableCentral(out, now)
	demand := rpm
	if outage {
		demand = nil
	}
	e.outage = outage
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
	c.Detail = r.centralDetail(c.Detail)
	if c.Use {
		c.BaseRPS = base
	}
	return c
}
