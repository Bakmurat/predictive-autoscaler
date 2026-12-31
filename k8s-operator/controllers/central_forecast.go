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
	"k8s.io/apimachinery/pkg/util/uuid"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The central forecast (spec.behavior.centralForecast): the forecast window's point peak (base_window_max_rps) as the
// predictive term, instead of the calibrated upper bound, behind evidence of its own.
//
// The upper bound is trusted for its coverage. A central forecast has no coverage to check, so it is judged by what it
// does: after every UTC midnight the demand that the metrics store has recorded is replayed for two virtual fleets, through
// the operator's own decision policy (policyStep; central_history.go). One never uses a forecast, the other always uses the
// central one under the same predictive-extra cap. Per UTC day this shows the shortage the second one saved and the
// replica-time it added. On a day the forecast may raise the decision only if, over the complete days of the week before it,
// shortageCost x (shortage saved) exceeds the extra replica-time, and yesterday is known and alone did not lose.
// The recording is the only source of this. So the evidence is the same whether or not the forecast is in use, in Recommend
// mode too, and an operator that was away or restarted has the evidence of one that was not. (One that ended while it asked for
// the recording leaves none until the next replay, and so it is when the clock went back.) What the recording does not know the
// operator adds: the times in which it saw the target in an outage (look).
// The operator compares two such fleets live as well, with the forecasts that it really got (step). The two comparisons are
// never mixed. The live one cannot let a forecast in: it only keeps it out, on the day after one that it saw and that lost,
// and today while the forecast has cost much more than it saved since midnight (overspent).
//
// While the evidence keeps the forecast out, the target gives back what a forecast has added: the scale-down headroom keeps no more pods
// than the target would have then without forecasts (centralOutcome.leave, tell). The fleet of the evidence uses every forecast, so this
// changes nothing in the evidence.
//
// The days are those of the operator's clock. When that jumps, the operator does not know what the forecast has cost today or yesterday. So its own comparison
// begins anew then, and the forecast stays out until the operator knows a day from it again (centralEvidence.jumped).
//
// This limits the harm of a bad forecast, within a day and from one day to the next; it does not prove a forecast right. Within a day it is a limit
// on the two virtual fleets: they go on with every forecast while it is out, and what it saves them then is no saving of the target.
// Shortage is a capacity proxy (demand above ready capacity), not latency.

const (
	// centralWindowDays are judged together: one of each weekday, so that a quiet weekend, for which a daily forecast is
	// wrong, does not keep the forecast out for the days after it.
	centralWindowDays = 7
	// centralEvidenceDays of them must be evidence (centralRecord.evidence) before the forecast is judged at all.
	centralEvidenceDays = 3
	// centralMaxDayLoss is the share of the replica-time without the forecast that yesterday alone may have lost. Above it
	// the forecast stays out for a day whatever the week says: a forecast that turns bad is not carried by its good days.
	centralMaxDayLoss = 0.01
	// centralMaxDayCostPercent of yesterday's replica-time without the forecast is what the forecast may have cost today beyond what it saved. Above it
	// the forecast is out: the cap limits what it adds at a time, and this what that adds up to.
	centralMaxDayCostPercent = 5
	// centralMinMeasured is the measured time a completed day needs to be known.
	centralMinMeasured = 0.9 * 86400
	// centralMinForecast is the part of it with a forecast that a known day needs to be evidence. It is no share of the measured time:
	// an outage in hours without a forecast would raise that.
	centralMinForecast = 0.5 * 86400
	// centralVerdictHolds is for how long after the beginning of its UTC day a verdict holds: until the replay of the next night, and for
	// an hour in which that can be repeated when it fails.
	centralVerdictHolds = 25 * time.Hour
	// centralMaxGap is the longest time without a rate after which the virtual fleets go on as if nothing had been (shadowPair.resume).
	centralMaxGap = 5 * time.Minute
	// centralMaxStep is the longest time between two decisions the rate measured at the later one may stand for. A slower cadence cannot be
	// judged (centralGap).
	centralMaxStep = 150 * time.Second
	// centralMaxOutages are listed.
	centralMaxOutages = 50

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
// ready ones.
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

// shadowPair are the two virtual targets that are compared: the policy without a forecast and the one with it. There is a pair in every replay,
// and the live one beside the real target: what the rule asks for without a forecast is in the ledger at the moment of each decision.
type shadowPair struct {
	without, with shadowFleet
	hadForecast   bool      // at the previous decision
	measured      time.Time // the last decision with a rate (zero: none that these pods are from)
	leave         bool      // in the next decision the one with the forecast stands for a target that the evidence allows none (centralOutcome.leave)
}

// resume goes on after a time without a rate, for nobody knows what the two would have done in it, and live after a restart or a clock that
// was set (measured is zero), for which of their pods were starting is unknown. The pods that the one with the forecast has more begin to start
// only now: they cost, but what they would serve would look like something that the forecast saved. Both wait a new window before they remove a pod,
// as the target does with a demand memory.
func (s *shadowPair) resume(now time.Time, startup time.Duration) {
	if now.Sub(s.measured) <= centralMaxGap {
		return
	}
	s.without.state.belowCurrentSince, s.with.state.belowCurrentSince = time.Time{}, time.Time{}
	if more := s.with.count - s.without.count; more > 0 {
		s.with.ready, s.with.starting = s.without.ready, append(slices.Clone(s.without.starting), startingPods{now.Add(startup), more})
		slices.SortStableFunc(s.with.starting, func(a, b startingPods) int { return a.readyAt.Compare(b.readyAt) })
	}
}

// pass lets the time from one moment to another go by at a rate, and returns what it cost with and without the forecast. Without a rate
// nothing is compared.
func (s *shadowPair) pass(from, until time.Time, rpm *float64, p policyParams) (part centralRecord) {
	if rpm == nil {
		return part
	}
	need := min(*rpm/p.CapacityRPM, math.MaxInt32) // of a rate that is absurd the difference would be lost in the rounding, or no number at all
	s0, t0 := s.without.advance(from, until, need)
	s1, t1 := s.with.advance(from, until, need)
	part = centralRecord{saved: s0 - s1, extra: t1 - t0, measured: until.Sub(from).Seconds(), shortage: s0, replicaTime: t0}
	if s.hadForecast {
		part.forecast = part.measured
	}
	return part
}

// decide lets both fleets decide. Without a rate both hold.
func (s *shadowPair) decide(r *PredictiveAutoscalerReconciler, p policyParams, startup time.Duration, rpm, forecast *float64) {
	now := wallClock(r.now())
	if rpm != nil {
		s.measured = now
	}
	s.without.scale(now, r.policyStep(&s.without.state, p, s.without.count, rpm, nil, nil).Applied, startup)
	var without *int32
	if s.leave {
		without = &s.without.count
	}
	s.with.scale(now, r.policyStep(&s.with.state, p, s.with.count, rpm, forecast, without).Applied, startup)
	s.hadForecast = forecast != nil
}

// centralRecord is what the comparison of the two fleets showed, in replica-seconds (saved < 0: the forecast's fleet was short of
// more).
type centralRecord struct {
	saved, extra          float64
	measured, forecast    float64 // seconds: those compared, and those of them with a forecast
	shortage, replicaTime float64 // of the fleet without a forecast
}

func (c *centralRecord) add(part centralRecord) {
	c.saved, c.extra = c.saved+part.saved, c.extra+part.extra
	c.measured, c.forecast = c.measured+part.measured, c.forecast+part.forecast
	c.shortage, c.replicaTime = c.shortage+part.shortage, c.replicaTime+part.replicaTime
}

// known says that so much of the day was measured that it hides no great loss.
func (c centralRecord) known() bool { return c.measured >= centralMinMeasured }

// evidence says whether a completed day says something about the forecast: it is known, and there was a forecast for at least half of
// the day. There is none on the day after one without data, such as the first of a new workload.
func (c centralRecord) evidence() bool { return c.known() && c.forecast >= centralMinForecast }

func (c centralRecord) gain(shortageCost int32) float64 {
	return float64(shortageCost)*c.saved - c.extra
}

// whole is the record as it is judged and published: in whole numbers, rounded against the forecast. A restart continues from
// them, so it changes no verdict. Time is counted in whole seconds anyway: only the shortage has fractions.
func (c centralRecord) whole() centralRecord {
	c.saved, c.extra, c.replicaTime = math.Floor(c.saved), math.Ceil(c.extra), math.Floor(c.replicaTime)
	c.measured, c.forecast = math.Floor(c.measured), math.Floor(c.forecast)
	return c
}

// lost says whether the forecast lost too much on a day: it cost more than it saved, by a share of the replica-time without it.
func (c centralRecord) lost(shortageCost int32) bool {
	return -c.gain(shortageCost) > centralMaxDayLoss*c.replicaTime
}

// overspent says whether the forecast has cost too much on the day so far, beyond what it saved: more than a share of the replica-time that the day
// before took without it. All of these are whole numbers.
func (c centralRecord) overspent(shortageCost int32, replicaTime float64) bool {
	return -100*c.gain(shortageCost) > centralMaxDayCostPercent*replicaTime
}

// centralDay is one UTC day of a comparison.
type centralDay struct {
	date string
	centralRecord
}

type timeSpan struct{ from, until time.Time }

// timeSpans are times by their order, none touching another.
type timeSpans []timeSpan

// with adds a time, if it is one: two looks can fall into the same second.
func (t timeSpans) with(from, until time.Time) timeSpans {
	if !from.Before(until) {
		return t
	}
	all := slices.Clone(t)
	i := len(all)
	for i > 0 && all[i-1].from.After(from) {
		i--
	}
	all = slices.Insert(all, i, timeSpan{from, until})
	for i := 0; i+1 < len(all); {
		if all[i+1].from.After(all[i].until) {
			i++
		} else {
			all = all.joined(i)
		}
	}
	return all
}

// joined makes one of the time i and the next one, with what is between them.
func (t timeSpans) joined(i int) timeSpans {
	all := slices.Clone(t)
	if all[i+1].until.After(all[i].until) {
		all[i].until = all[i+1].until
	}
	return slices.Delete(all, i+1, i+2)
}

// centralEvidence is what the operator knows about the central forecast of one autoscaler: what the last replay showed, the outages that it
// saw itself, and its live comparison. What is not published here is lost with a restart, and must not matter then (TestWhatTheEvidenceRemembersIsPublished).
type centralEvidence struct {
	uid     types.UID                                  // the autoscaler's: another object of the same name has evidence of its own
	basis   string                                     // what the days are about; "" before the first usable lead: nothing is replayed yet, but the outages are written down
	report  *autoscalerv1alpha1.CentralForecastHistory // of the last replay (nil: none yet); To is the end of its recording
	days    []centralDay                               // the complete ones of the week before that, as this replay shows them
	live    []centralDay                               // the present UTC day and the one before it, as the operator compared them itself (step)
	outages timeSpans                                  // the times in which it saw the target in one, at most centralMaxOutages: the rate in them is no measure of the demand
	jumped  time.Time                                  // when the clock last jumped, until live has a day again that is known (zero: it has) (look)
	asked   time.Time                                  // the last request for the recording
	retry   time.Duration                              // how long to wait after it when it was a failure (centralHistoryRetry)
	note    string                                     // why there is no replay, or when it comes ("" when none is due)
	fleets  shadowPair                                 // the live ones
	last    time.Time                                  // the previous look (zero: none yet)
	process string                                     // the one that remembers this (processID)
	clock   time.Time                                  // the time of this process's previous look, with its monotonic reading (zero: none yet)
	served  int32                                      // the pods that would be Ready at it if none had gone: the most that were at one, but no more than the count
	outage  bool                                       // the target was in an outage at it
	decided bool                                       // it was a decision of this process that the live comparison has (step)
}

func utcDate(t time.Time) string { return t.UTC().Format("2006-01-02") }

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// wallClock is a time as the evidence counts it: whole seconds of UTC, without the monotonic reading, which would hide that the clock
// was set.
func wallClock(t time.Time) time.Time { return t.UTC().Truncate(time.Second) }

// podCount are the target's pods at a look: the Ready ones, those that were Ready and are not now (lostReadiness), and its count. All
// are 0 when there is no such target (absent), or when it could not be read (unknown): then nobody looked.
type podCount struct {
	ready, lost, current int32
	absent, unknown      bool
}

// outage says whether the target is in an outage, after a look that found one or not (before). One begins when a quarter of the count
// or more stopped serving, or is gone: a pod that is deleted is never seen without readiness, but served pods would be Ready if none had
// gone. It lasts until fewer than that are missing, whatever became of them: the pods of a dead node are deleted after some minutes, and
// their successors still have to start. The new pods of a scale-out are not gone. Nor does a target serve that is at 0, or that
// is gone. But one that was never seen with a pod is a wrong name, and the right target may serve.
func (p podCount) outage(before bool, served int32) bool {
	quarter := func(n int32) bool { return 4*n >= p.current }
	switch {
	case p.absent:
		return before || served > 0
	case p.current == 0:
		return true
	}
	return p.ready < p.current && (quarter(p.lost) || quarter(min(served, p.current)-p.ready) || before && quarter(p.current-p.ready))
}

// look is the operator's look at the target, whatever it decides then. It says since when the live comparison may count a decision (the time of
// this look: it may not): only the time between two decisions of one process counts, and none next to a look that found an outage.
// An outage is written down from the look before it to the look after it, whoever looked. After an absence that may be too much, but what is
// recorded in an outage can only keep the forecast out (replay). Of more than centralMaxOutages the oldest is dropped when it ended a day or more before
// the week that counts. Otherwise the two oldest become one, so what was seen in the last days stays as it was.
// When the clock has gone back by more than centralHistoryMargin, or to a time before the end of the last replay, that replay is forgotten: the clock was wrong
// then or is wrong now, and nobody knows which. On a clock that was ahead a day that was not over may pass for a complete one, and the verdict may be for a day that
// has not begun: when that comes, it would pass for the replay that is due then. The next forecast brings another one, whatever failed before.
// When it jumps by more than centralHistoryMargin, ahead or back, somebody has set it, or its machine was asleep, and the operator cannot tell which time was right.
// So it does not know what in its own comparison is of today or of yesterday. That begins anew, and the forecast stays out until yesterday is known from it again
// (verdict). A new process does not see a jump, but when the last look was later than now, by so much, there was one. When it was earlier, the operator was away, as
// far as a new process can tell.
func (e *centralEvidence) look(clock time.Time, pods podCount, decides bool) (now, from time.Time) {
	now = wallClock(clock)
	var set time.Duration // somebody has set the clock by so much: it went on by another time than the monotonic reading beside it
	if !e.clock.IsZero() {
		set = clock.Round(0).Sub(e.clock.Round(0)) - clock.Sub(e.clock)
	}
	last, before, counts := e.last, e.outage, decides && e.decided
	e.last, e.clock, e.outage, e.decided = now, clock, pods.outage(before, e.served), decides
	e.served = min(max(e.served, pods.ready), pods.current)
	if before || e.outage {
		since, reach := last, now.AddDate(0, 0, -centralWindowDays-1)
		if since.Before(reach) {
			since = reach
		}
		if last.IsZero() || last.After(now) { // no look before this one, or its clock was ahead
			since = now.Add(-centralMaxStep)
		}
		if e.outages = e.outages.with(since, now); len(e.outages) > centralMaxOutages {
			if e.outages[0].until.Before(reach.AddDate(0, 0, -1)) {
				e.outages = e.outages[1:]
			} else {
				e.outages = e.outages.joined(0)
			}
		}
		counts = false
	}
	if set.Abs() > time.Second || now.Before(last) { // what the virtual pods and the holds wait for is dated on the clock from before, and so is the next request
		e.fleets = shadowPair{without: newShadowFleet(now, e.fleets.without.count), with: newShadowFleet(now, e.fleets.with.count)}
		e.asked = earlier(e.asked, now)
		counts = false
	}
	if max(set.Abs(), last.Sub(now)) > centralHistoryMargin {
		e.jumped, e.live = now, nil
	} else if recordOf(e.live, utcDate(now.AddDate(0, 0, -1))).whole().known() {
		e.jumped = time.Time{}
	}
	if e.report != nil && (max(-set, last.Sub(now)) > centralHistoryMargin || now.Before(e.report.To.Time)) {
		e.note = fmt.Sprintf("the last replay (up to %s) is forgotten because the operator's clock went back, and the recorded demand is asked for again with the next "+
			"forecast", e.report.To.UTC().Format("2006-01-02 15:04 UTC"))
		e.report, e.days, e.asked, e.retry = nil, nil, time.Time{}, 0
	}
	if !counts || now.Sub(last) > centralMaxStep {
		return now, now
	}
	return now, last
}

// step is a decision in the live comparison. In an outage of the target it gets no rate: what the pods that are left could serve is not the
// demand, so both virtual fleets hold, as the real one does. A rate says nothing about the day before the one it was measured on, so the part of
// the time before midnight is left out, and a day is final with its last decision. What the operator misses is missing here: no replay fills it in.
func (e *centralEvidence) step(r *PredictiveAutoscalerReconciler, clock time.Time, p policyParams, startup time.Duration, pods podCount, rpm, central *float64) {
	now, from := e.look(clock, pods, true)
	if e.report != nil { // as in the replay: while a pod does not start, the lead plans with its age, which says nothing about the others
		startup = time.Duration(e.report.StartupDelaySeconds) * time.Second
	}
	if e.outage {
		rpm = nil
	}
	if rpm != nil {
		e.fleets.resume(now, startup)
	}
	if midnight := now.Truncate(24 * time.Hour); from.Before(midnight) {
		from = midnight
	}
	if rpm != nil && from.Before(now) {
		today, yesterday := utcDate(now), utcDate(now.AddDate(0, 0, -1))
		e.live = slices.DeleteFunc(e.live, func(d centralDay) bool { return d.date != today && d.date != yesterday })
		if n := len(e.live); n == 0 || e.live[n-1].date != today {
			e.live = append(e.live, centralDay{date: today})
		}
		e.live[len(e.live)-1].add(e.fleets.pass(from, now, rpm, p))
	}
	e.fleets.decide(r, p, startup, rpm, central)
}

// centralWindow is what the verdict of a UTC day is formed from: the days of the week before it, together, and the day before
// it alone.
type centralWindow struct {
	sum, yesterday centralRecord
	evidenceDays   int
	otherLosses    int      // days that are no evidence, but in the sum for what the forecast lost on them
	shares         []string // how much of each of the last centralEvidenceDays days was measured, and what it lacks to be evidence
	noForecast     bool     // one of them lacks forecasts
}

// recordOf is what is listed for a UTC date.
func recordOf(days []centralDay, date string) (c centralRecord) {
	if n := slices.IndexFunc(days, func(d centralDay) bool { return d.date == date }); n >= 0 {
		c = days[n].centralRecord
	}
	return c
}

// window is the week before the UTC day of at, as the last replay shows it.
func (e *centralEvidence) window(at time.Time, shortageCost int32) (w centralWindow) {
	for i := centralWindowDays; i >= 1; i-- {
		date := utcDate(at.UTC().AddDate(0, 0, -i))
		day := recordOf(e.days, date)
		if i <= centralEvidenceDays {
			percent := int(day.measured / 864) // rounded down: 90 % is the bar
			if day.measured >= 86400-centralMaxStep.Seconds() {
				percent = 100 // the last step before midnight belongs to nobody (centralHistory.run)
			}
			share := fmt.Sprintf("%s %d %%", date, percent)
			switch {
			case !day.known():
				share += fmt.Sprintf(" (%.1f h missing)", (86400-day.measured)/3600)
			case !day.evidence():
				share += fmt.Sprintf(" (no forecast for %.1f h)", (day.measured-day.forecast)/3600)
				w.noForecast = true
			}
			w.shares = append(w.shares, share)
		}
		// Nobody knows what the rest of a day hides that is no evidence: what was saved on it does not count, but what was lost does.
		switch lost := day.gain(shortageCost) < 0; {
		case day.evidence():
			w.evidenceDays++
			w.sum.add(day)
		case lost:
			w.otherLosses++
			w.sum.add(day)
		}
		w.yesterday = day
	}
	return w
}

// outageTime is how much of the week before the UTC day of at is listed as an outage, at least.
func (e *centralEvidence) outageTime(at time.Time) (sum time.Duration) {
	midnight, outages := at.UTC().Truncate(24*time.Hour), e.outages
	if len(outages) == centralMaxOutages {
		outages = outages[1:] // the first one may be many, with the time between them (look)
	}
	for _, o := range outages {
		from := midnight.AddDate(0, 0, -centralWindowDays)
		if o.from.After(from) {
			from = o.from
		}
		sum += max(0, earlier(o.until, midnight).Sub(from))
	}
	return sum
}

// verdict says whether the central forecast may be used now. It is the one of the last replay, for the UTC day in which its recording ends, at
// the present price. It holds from that end on (look) until the next replay, but no longer than an hour into the next day. And it does not hold when
// the operator itself saw the forecast lose yesterday, with the forecasts that it really got, on the rates as they were then: the recording may look
// better. Nor while the operator sees that the forecast has cost too much today (overspent). The virtual fleet with the forecast goes on then, so the
// forecast is in use again when it has saved enough. After a jump of the clock the operator knows nothing of this until it has compared a day anew (look).
func (e *centralEvidence) verdict(now time.Time, shortageCost int32) (use bool, reason, detail string) {
	if !e.jumped.IsZero() {
		return false, "EvidenceCollecting", fmt.Sprintf("the operator's clock jumped by more than %.0f minutes, to %s: somebody has set it, its machine was asleep, or the operator "+
			"is on another node now. So it does not know what the forecast has cost today and yesterday, and the forecast stays out until it has watched a UTC day itself for at "+
			"least 90 %%, as a rule until the second midnight after that", centralHistoryMargin.Minutes(), e.jumped.UTC().Format("2006-01-02 15:04 UTC"))
	}
	if e.report == nil {
		return false, "EvidenceCollecting", "there is no evidence yet"
	}
	to := e.report.To.UTC()
	if ends := to.Truncate(24 * time.Hour).Add(centralVerdictHolds); !now.Before(ends) {
		return false, "EvidenceCollecting", fmt.Sprintf("the last replay of the recorded demand is of %s, and its verdict held until %s; the next one "+
			"comes with a forecast", to.Format("2006-01-02 15:04 UTC"), ends.Format("2006-01-02 15:04 UTC"))
	}
	if use, reason, detail = e.judge(to, shortageCost); !use {
		return false, reason, detail
	}
	yesterday, judged := utcDate(now.UTC().AddDate(0, 0, -1)), utcDate(to.AddDate(0, 0, -1))
	if day := recordOf(e.live, yesterday).whole(); day.known() && day.lost(shortageCost) {
		return false, "NoNetBenefit", detail + fmt.Sprintf("; but on %s it lost in the operator's own comparison, with the forecasts that came "+
			"(%.0f saved, %.0f extra), so it stays out on %s", yesterday, replicaMinutes(day.saved), replicaMinutes(day.extra), utcDate(now))
	}
	if day, most := recordOf(e.live, utcDate(now)).whole(), recordOf(e.days, judged).replicaTime; day.overspent(shortageCost, most) {
		return false, "NoNetBenefit", detail + fmt.Sprintf("; but on %s it has cost too much so far in the operator's own comparison (%.0f saved, "+
			"%.0f extra; the limit is %d %% of the %.0f replica-minutes of %s), so it stays out until it has saved enough or the day is over",
			utcDate(now), replicaMinutes(day.saved), replicaMinutes(day.extra), centralMaxDayCostPercent, replicaMinutes(most), judged)
	}
	return use, reason, detail
}

// replicaMinutes are for a text, which does not say "-0".
func replicaMinutes(replicaSeconds float64) float64 { return math.Round(replicaSeconds/60) + 0 }

// judge is the verdict for the UTC day of at, from the week before it. Its text names the dates, for it stands for some minutes of the next day, too.
func (e *centralEvidence) judge(at time.Time, shortageCost int32) (use bool, reason, detail string) {
	w := e.window(at, shortageCost)
	const missing = "; missing is time without a recorded request rate, and time in which the operator saw a quarter of the pods or more out of " +
		"service, or 0 replicas"
	if w.evidenceDays < centralEvidenceDays {
		detail = fmt.Sprintf("%d of the last %d UTC days are measured for at least 90 %% and had a forecast for at least half of the day, "+
			"%d are needed; the last %d: %s", w.evidenceDays, centralWindowDays, centralEvidenceDays, centralEvidenceDays,
			strings.Join(w.shares, ", ")) + missing
		if w.noForecast {
			detail += "; there is no forecast when the day before has no data at that time"
		}
		return false, "EvidenceCollecting", detail
	}
	detail = fmt.Sprintf("%d days of evidence in the last %d", w.evidenceDays, centralWindowDays)
	if w.otherLosses > 0 {
		detail += fmt.Sprintf(" and a loss on %d more", w.otherLosses)
	}
	detail += fmt.Sprintf(": %.0f replica-minutes of shortage saved at shortageCost %d, %.0f extra replica-minutes",
		replicaMinutes(w.sum.saved), shortageCost, replicaMinutes(w.sum.extra))
	switch day := w.yesterday; {
	case !day.known():
		return false, "EvidenceCollecting", detail + "; but the day before is not known, so the forecast stays out on " + utcDate(at) +
			"; measured: " + w.shares[len(w.shares)-1] + missing
	case w.sum.gain(shortageCost) <= 0:
	case day.lost(shortageCost):
		detail += fmt.Sprintf("; together they pay, but %s alone did not (%.0f saved, %.0f extra), so the forecast stays out on %s",
			utcDate(at.UTC().AddDate(0, 0, -1)), replicaMinutes(day.saved), replicaMinutes(day.extra), utcDate(at))
	default:
		return true, "NetBenefit", detail
	}
	if out := e.outageTime(at) / time.Minute; out > 0 {
		detail += fmt.Sprintf("; at least %d minutes of the last %d days are listed as outages (a quarter of the pods or more out of service, or "+
			"0 replicas), and what a forecast saves in them does not count", out, centralWindowDays)
	}
	return false, "NoNetBenefit", detail
}

func (e *centralEvidence) status(use bool, reason, detail string) *autoscalerv1alpha1.CentralForecastStatus {
	st := &autoscalerv1alpha1.CentralForecastStatus{Basis: e.basis, InUse: use, Reason: reason, Message: detail, PublishedBy: e.process,
		VirtualReplicas: e.fleets.without.count, VirtualReplicasWithForecast: e.fleets.with.count,
		History: e.report.DeepCopy()} // a copy: a status update decodes the server's answer into the object
	if !e.last.IsZero() {
		st.LastLook = &metav1.Time{Time: e.last}
	}
	st.InOutage, st.ServedReplicas = e.outage, e.served
	st.Days, st.Live = publishedDays(e.days), publishedDays(e.live)
	if !e.jumped.IsZero() {
		st.ClockJumped = &metav1.Time{Time: e.jumped}
	}
	for _, t := range e.outages {
		st.Outages = append(st.Outages, autoscalerv1alpha1.CentralForecastSpan{From: metav1.NewTime(t.from), Until: metav1.NewTime(t.until)})
	}
	return st
}

func publishedDays(days []centralDay) (out []autoscalerv1alpha1.CentralForecastDay) {
	for _, d := range days {
		c := d.whole()
		out = append(out, autoscalerv1alpha1.CentralForecastDay{Date: d.date, ShortageSavedSeconds: int64(c.saved),
			ExtraReplicaSeconds: int64(c.extra), MeasuredSeconds: int64(c.measured), ForecastSeconds: int64(c.forecast), ReplicaSeconds: int64(c.replicaTime)})
	}
	return out
}

func knownDays(days []autoscalerv1alpha1.CentralForecastDay) (out []centralDay) {
	for _, d := range days {
		out = append(out, centralDay{d.Date, centralRecord{saved: float64(d.ShortageSavedSeconds), extra: float64(d.ExtraReplicaSeconds),
			measured: float64(d.MeasuredSeconds), forecast: float64(d.ForecastSeconds), replicaTime: float64(d.ReplicaSeconds)}})
	}
	return out
}

// publishedEvidence continues at now from what status published.
func publishedEvidence(st *autoscalerv1alpha1.CentralForecastStatus, now time.Time) *centralEvidence {
	e := &centralEvidence{basis: st.Basis, report: st.History, days: knownDays(st.Days), live: knownDays(st.Live), last: st.LastLook.Time,
		served: st.ServedReplicas, outage: st.InOutage,
		fleets: shadowPair{without: newShadowFleet(now, st.VirtualReplicas), with: newShadowFleet(now, st.VirtualReplicasWithForecast)}}
	if st.ClockJumped != nil {
		e.jumped = st.ClockJumped.Time
	}
	for _, t := range st.Outages {
		e.outages = e.outages.with(t.From.Time, t.Until.Time)
	}
	return e
}

// centralBasis fingerprints what the evidence is about: the target, its query, the resolved forecast settings (families
// and caps included), what the lead is chosen from (status.prediction.leadBasis), the decision rule (v2PolicySchema) and every
// input of it. Evidence of another basis is never reused. The lead itself is not part of it: a slow start raises it a grid step
// at a time, and that must not erase the evidence in the middle of a scale-out. Neither is shortageCost: it is only the price
// the same evidence is judged at.
func centralBasis(out *v2Outcome, targetUID, querySHA string, p policyParams) string {
	return v2Hash(map[string]interface{}{"schema": "central-forecast-evidence/v5", "policy_schema": v2PolicySchema,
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
	leave          bool             // the pods of a forecast are to leave (tell): the operator may use forecasts, the evidence allows none now, and there is no outage
	evidence       *centralEvidence // never nil
	policy         *policyParams    // what the recorded demand is to be replayed with
	shortageCost   int32            // the price that the evidence was judged at
	asking         bool             // it is asked for as soon as this decision is published (seedCentral)
}

// stands says whether a forecast that this decision has used may still be used at now, and why not: its window can have ended since, and the verdict of the
// evidence with an hour or a day.
func (c *centralOutcome) stands(out *v2Outcome, now time.Time) (bool, string) {
	if base, why := usableCentral(out, now); base == nil {
		return false, why
	}
	use, _, why := c.evidence.verdict(now, c.shortageCost)
	return use, why
}

// status is what status.centralForecast publishes of it (nil without spec.behavior.centralForecast). While the recorded demand is asked for, there
// are no days in it and no report: only they carry the verdict, and all else stays. So whatever becomes of this process then, no other one goes on with
// a verdict that the answer has replaced.
func (c *centralOutcome) status() *autoscalerv1alpha1.CentralForecastStatus {
	if c == nil {
		return nil
	}
	st := c.evidence.status(c.Use, c.Reason, c.Detail)
	if c.asking {
		st.Days, st.History = nil, nil
	}
	return st
}

// readiness is the PredictionReady condition with spec.behavior.centralForecast, when nothing else stands in the way of a forecast.
func (c *centralOutcome) readiness(mode string) (bool, string, string) {
	switch {
	case !c.Use:
		return false, c.Reason, c.Detail
	case mode != autoscalerv1alpha1.ModeActive:
		return true, c.Reason, "ready to activate: " + c.Detail + "; Recommend mode still makes no writes"
	}
	return true, c.Reason, "the central forecast may raise the decision: " + c.Detail
}

// usableCentral is the central forecast of a verified answer that can still be acted on: the operator's own clock
// checks of verdict(), without the coverage evidence, which is about the bound.
func usableCentral(out *v2Outcome, now time.Time) (*float64, string) {
	resp := out.Response
	switch {
	case resp == nil:
		return nil, "no verified answer from the forecasting service"
	case resp.ahead(now):
		return nil, "the issuance is ahead of the operator's clock"
	case !resp.actionable(now):
		return nil, "the forecast's window can no longer be acted on: it was valid until " + v2FormatTS(resp.ValidUntil)
	}
	base := resp.BaseWindowMaxRPS
	return &base, ""
}

// centralGap says why the forecast is not judged in a decision, as a reason and its detail ("": it is).
func centralGap(out *v2Outcome, configured, paused bool) (reason, detail string) {
	s := out.Settings
	interval := v2DecisionInterval(time.Duration(s.UpdateIntervalSeconds)*time.Second, s.SampleIntervalSeconds)
	switch {
	case !configured || out.SettingsErr != nil:
		return "NotEvaluated", "it is not known what one replica can take, or the settings are not valid (see CapacityConfigured and PredictionReady)"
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

// processID names this process and no other one, nor this one after a restart.
func (r *PredictiveAutoscalerReconciler) processID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.process == "" {
		r.process = string(uuid.NewUUID())
	}
	return r.process
}

// knowsEvidence says whether what this process has in memory goes on from the published status: whether that is its own. A process publishes before it asks for the
// recording, and a status is only taken when it is based on the last one. So while the last one is its own, no other process has asked since this one has read or
// published it, and nobody knows a newer replay. When there is none, nobody has published yet, or somebody has removed it: then nothing is known.
func (r *PredictiveAutoscalerReconciler) knowsEvidence(key string, a *autoscalerv1alpha1.PredictiveAutoscaler) bool {
	e, st := r.of(key).central, a.Status.CentralForecast
	return e != nil && e.uid == a.UID && st != nil && st.PublishedBy == e.process
}

// evidenceOf is the evidence of an autoscaler: in memory or, when that does not go on from the status, as published. When there is neither, it begins
// now, without a basis: an outage is written down from the first look on, whatever is still missing for a replay. The
// evidence of another object of the same name, which was deleted and created again while nobody looked, is forgotten whole.
func (r *PredictiveAutoscalerReconciler) evidenceOf(key string, a *autoscalerv1alpha1.PredictiveAutoscaler) *centralEvidence {
	m, st := r.of(key), a.Status.CentralForecast
	if !r.knowsEvidence(key, a) {
		e := &centralEvidence{}
		if st != nil && st.LastLook != nil {
			e = publishedEvidence(st, wallClock(r.now()))
		}
		e.uid, e.process, m.central = a.UID, r.processID(), e
	}
	return m.central
}

// startAgain is the evidence for another basis, or for the first one: the replay is to fill the days. The outages stay, also those of
// another target or query. Nobody compares which recording they are in: they can only keep the forecast out (replay).
func (old *centralEvidence) startAgain(basis string, now time.Time) *centralEvidence {
	e := &centralEvidence{uid: old.uid, process: old.process, basis: basis, last: old.last, served: old.served, outage: old.outage, outages: old.outages}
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

// skipCentral is a reconcile in which the forecast is not judged: no lead, a target that is paused, not there, not readable or in another namespace, an
// invalid query, or forecasting that is switched off. Nothing is erased, but for a replay that a clock which went back takes along (look). The recording
// does not know that the pods were out, so an outage is written down all the same. Without spec.behavior.centralForecast there is nothing to say (nil).
func (r *PredictiveAutoscalerReconciler) skipCentral(key string, a *autoscalerv1alpha1.PredictiveAutoscaler, reason, detail string,
	pods podCount) *centralOutcome {
	if a.Spec.CentralForecast() == nil {
		return nil
	}
	e := r.evidenceOf(key, a)
	if !pods.unknown {
		e.look(r.now(), pods, false)
	}
	if e.report != nil {
		detail += "; the evidence so far is kept"
	} else if e.note != "" {
		detail += "; " + e.note
	}
	return &centralOutcome{Reason: reason, Detail: r.centralDetail(detail), evidence: e}
}

// runCentral is a decision that has a lead (centralGap). It says whether the central forecast may be used in it.
func (r *PredictiveAutoscalerReconciler) runCentral(key string, a *autoscalerv1alpha1.PredictiveAutoscaler, out *v2Outcome,
	targetUID string, p policyParams, pods podCount, rpm *float64) *centralOutcome {
	now := r.now() // one reading for all of it, and what the last check before a write compares the clock with
	out.judged = now
	basis := centralBasis(out, targetUID, a.Status.MetricSource.SHA256, p)
	e := r.evidenceOf(key, a)
	if e.basis != basis {
		e = e.startAgain(basis, now)
		r.of(key).central = e
	}
	if e.fleets.without.count == 0 { // new: the virtual fleets start at the target's count
		e.fleets.without, e.fleets.with = newShadowFleet(now, pods.current), newShadowFleet(now, pods.current)
	}
	cost, refusal := a.Spec.Behavior.CentralForecast.ShortageCost, replayRefusal(out.Settings, a.Status.MetricSource.Query)
	switch {
	case refusal != "":
		e.note = centralNoReplay + refusal
	case e.report != nil || e.note != "":
	case e.retry > 0:
		e.note = "the recorded demand is replayed after " + nextHistoryTry(e.asked, e.retry)
	default:
		e.note = "the recorded demand is replayed with the next forecast"
	}
	c := &centralOutcome{evidence: e, policy: &p, shortageCost: cost}
	base, why := usableCentral(out, now)
	e.step(r, now, p, time.Duration(out.published.Lead.StartupDelaySeconds)*time.Second, pods, rpm, base)
	c.Use, c.Reason, c.Detail = e.verdict(now, cost)
	// A forecast that is only missing says nothing against the pods of the last one, and in an outage the rate says nothing about the demand.
	c.leave = !c.Use && r.CentralForecastUse && !e.outage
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
	c.asking = refusal == "" && e.replayDue(now, out, cost)
	return c
}
