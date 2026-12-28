package controllers

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The rules of the evidence for the central forecast, stated second by second and as plainly as possible, and random worlds in which the
// operator has to agree with them after every look and after every replay. They are written from the text of the rules and not from the
// operator's code. Only the decision policy (policyStep) is the operator's own.

const (
	ruledDaySeconds = 86400
	ruledStep       = 150 // the longest time between two decisions that the operator compares itself
	ruledGap        = 300 // the longest time without a rate after which no pod starts anew
	ruledListed     = 50  // outages
	ruledWeek       = 7   // days
)

// ruledHappened checks that all of this happened so many times at least, when no fewer worlds were tried than usual.
func ruledHappened(t *testing.T, worlds int64, seen, least map[string]int) {
	t.Helper()
	if int64(len(twinSeeds(worlds))) < worlds {
		return
	}
	for what, times := range least {
		if seen[what] < times {
			t.Errorf("setup: %s: %d times; %v", what, seen[what], seen)
		}
	}
}

// ruledRecord is what some seconds showed.
type ruledRecord struct{ saved, extra, measured, forecast, replicaTime float64 }

func (r *ruledRecord) add(o ruledRecord) {
	r.saved, r.extra, r.measured = r.saved+o.saved, r.extra+o.extra, r.measured+o.measured
	r.forecast, r.replicaTime = r.forecast+o.forecast, r.replicaTime+o.replicaTime
}

// whole is the record in whole numbers, rounded against the forecast.
func (r ruledRecord) whole() ruledRecord {
	r.saved, r.extra, r.replicaTime = math.Floor(r.saved), math.Ceil(r.extra), math.Floor(r.replicaTime)
	return r
}

func (r ruledRecord) known() bool                { return r.measured >= 77760 }
func (r ruledRecord) evidence() bool             { return r.known() && r.forecast >= 43200 }
func (r ruledRecord) lost(price float64) float64 { return r.extra - price*r.saved }
func (r ruledRecord) lostMuch(price float64) bool {
	return r.lost(price) > r.replicaTime/100
}

// ruledTimes are seconds, listed as the runs of them that nothing interrupts: from, until.
type ruledTimes [][2]int64

// with adds the seconds from one time to another.
func (s ruledTimes) with(from, until int64) (all ruledTimes) {
	if from >= until {
		return s
	}
	runs := append(slices.Clone(s), [2]int64{from, until})
	slices.SortFunc(runs, func(a, b [2]int64) int { return int(a[0] - b[0]) })
	for _, r := range runs {
		if n := len(all); n > 0 && r[0] <= all[n-1][1] { // nothing interrupts them
			all[n-1][1] = max(all[n-1][1], r[1])
		} else {
			all = append(all, r)
		}
	}
	return all
}

// before are the seconds before a time.
func (s ruledTimes) before(until int64) (some ruledTimes) {
	for _, r := range s {
		some = some.with(r[0], min(r[1], until))
	}
	return some
}

// ruledSpans are the operator's times.
func ruledSpans(spans timeSpans) (times ruledTimes) {
	for _, o := range spans {
		times = append(times, [2]int64{o.from.Unix(), o.until.Unix()})
	}
	return times
}

// ruledFleets are the two virtual targets, the one without a forecast first. A pod is the second from which on it is ready.
type ruledFleets struct {
	pods     [2][]int64
	state    [2]scaleState
	forecast bool  // the last decision had one
	rateAt   int64 // the last decision with a rate; 0: none since they started
}

// start is the beginning of both fleets: every pod is ready, and the holds of the policy begin.
func (f *ruledFleets) start(now time.Time, without, with int) {
	for i, n := range []int{without, with} {
		f.pods[i], f.state[i] = make([]int64, n), scaleState{lastScaleUp: now, lastScaleDown: now}
	}
	f.rateAt = 0
}

// second is what one second shows when so many pods are needed in it.
func (f *ruledFleets) second(sec int64, need float64) ruledRecord {
	var short [2]float64
	for i, pods := range f.pods {
		ready := len(pods)
		for ready > 0 && pods[ready-1] > sec { // the last ones to be ready are at the end
			ready--
		}
		short[i] = max(need-float64(ready), 0)
	}
	r := ruledRecord{saved: short[0] - short[1], extra: float64(len(f.pods[1]) - len(f.pods[0])), measured: 1,
		replicaTime: float64(len(f.pods[0]))}
	if f.forecast {
		r.forecast = 1
	}
	return r
}

// anew is rule 3: with the first rate after more than five minutes, or since they started, the pods that the fleet with the forecast has
// more begin to start. The others are those of the one without: what is starting there is starting here. Both wait a new window before they
// remove a pod.
func (f *ruledFleets) anew(now time.Time, startup int64) (more bool) {
	if now.Unix()-f.rateAt <= ruledGap {
		return false
	}
	f.state[0].belowCurrentSince, f.state[1].belowCurrentSince = time.Time{}, time.Time{}
	if n := len(f.pods[1]) - len(f.pods[0]); n > 0 {
		f.pods[1], more = append(slices.Clone(f.pods[0]), slices.Repeat([]int64{now.Unix() + startup}, n)...), true
		slices.Sort(f.pods[1])
	}
	return more
}

func (f *ruledFleets) decide(r *PredictiveAutoscalerReconciler, p policyParams, startup int64, rpm, forecast *float64) {
	now := r.now().Unix()
	for i, forecast := range []*float64{nil, forecast} {
		n := int(r.policyStep(&f.state[i], p, int32(len(f.pods[i])), rpm, forecast, nil).Applied)
		for len(f.pods[i]) < n {
			f.pods[i] = append(f.pods[i], now+startup)
		}
		slices.Sort(f.pods[i]) // the last ones to be ready go first
		f.pods[i] = f.pods[i][:n]
	}
	if f.forecast = forecast != nil; rpm != nil {
		f.rateAt = now
	}
}

// ruledEvidence is what the operator should know.
type ruledEvidence struct {
	days     map[int64]ruledRecord // what the last replay shows, by the number of the day since 1970
	replayed int64                 // the last decision in it; 0: there was no replay
	startup  int64                 // its pod start time
	price    int32                 // the shortageCost that it was made for
	live     map[int64]ruledRecord // what the operator compared itself
	outages  ruledTimes
	inOutage bool
	looks    []podCount // since the last one that found all pods Ready, that one included
	last     int64      // the look before; 0: none
	tookPart bool       // it was a decision of this process with a lead
	another  bool       // it was another process's
	fleets   ruledFleets
	jumped   int64 // when the clock last did, as it showed then; 0: never, or it does not matter any more
	anew     bool  // no look since the settings changed
	seen     map[string]int
}

func newRuledEvidence(seen map[string]int) *ruledEvidence {
	return &ruledEvidence{days: map[int64]ruledRecord{}, live: map[int64]ruledRecord{}, seen: seen}
}

// served are the pods that would be Ready at a count if none had gone: the most that were Ready at a look, but no more than the count at that
// look or at any since.
func (s *ruledEvidence) served(count int32) (most int32) {
	for i := len(s.looks) - 1; i >= 0; i-- {
		count = min(count, s.looks[i].current)
		most = max(most, min(s.looks[i].ready, count))
	}
	return most
}

// ruledLook is one look of the operator at the target, which is a decision with a lead or not.
type ruledLook struct {
	pods          podCount
	decision      bool
	rpm, forecast *float64
	set           bool  // somebody has set the clock since the look before, which was the same process's
	back          int64 // by so many seconds back (negative: ahead)
	p             policyParams
	startup       int64 // the pod start time of now
}

// clock is rule 7, at a look: the clock went back by so many seconds since the last one (negative: ahead), as far as this process knows. When that is more than
// three minutes, the operator forgets what it compared itself, and the forecast is out until it knows yesterday from that again. Another process only sees a last look
// that is later than now by so much.
func (s *ruledEvidence) clock(t, back int64) {
	if s.anew { // the settings are others, and nothing was compared for them yet
		back, s.anew = 0, false
	}
	switch {
	case max(back, -back) > 180:
		s.seen["the clock has jumped"]++
	case s.last-t > 180:
		s.seen["a process that begins on a clock from before the last look"]++
	default:
		if s.jumped > 0 && s.live[t/ruledDaySeconds-1].whole().known() {
			s.seen["a day is known again after a jump"]++
			s.jumped = 0
		}
		return
	}
	s.jumped, s.live = t, map[int64]ruledRecord{}
}

func (s *ruledEvidence) look(r *PredictiveAutoscalerReconciler, l ruledLook) {
	now, t, before := r.now(), r.now().Unix(), s.inOutage
	s.clock(t, l.back)

	// Rule 4. No replay ends in the future, and none outlives a clock that goes back by more than three minutes: it may have been made on a wrong one.
	switch future, back := s.replayed > t, l.back > 180 || s.last-t > 180; {
	case s.replayed == 0:
	case future:
		s.seen[fmt.Sprintf("a replay that ends in the future, of another day %v", s.replayed/ruledDaySeconds > t/ruledDaySeconds)]++
		s.days, s.replayed = map[int64]ruledRecord{}, 0
	case back:
		s.seen[fmt.Sprintf("a clock that goes back behind a replay, seen by the same process %v", l.back > 180)]++
		s.days, s.replayed = map[int64]ruledRecord{}, 0
	case l.set || t < s.last:
		s.seen["a clock that is set, and the replay stays"]++
	}

	// Rule 2. An outage begins when a quarter of the count or more were Ready and are not now, or are gone, and lasts until fewer are missing.
	// A target without pods is in one, too, but not when only its name is wrong from the beginning.
	missing, gone := l.pods.current-l.pods.ready, s.served(l.pods.current)-l.pods.ready
	outage := missing > 0 && (4*l.pods.lost >= l.pods.current || 4*gone >= l.pods.current || before && 4*missing >= l.pods.current)
	if l.pods.current == 0 {
		if outage = !l.pods.absent || before || s.served(math.MaxInt32) > 0; !outage {
			s.seen["a name that is wrong from the beginning"]++
		}
	}
	if s.looks = append(s.looks, l.pods); missing <= 0 {
		s.looks = []podCount{l.pods}
	}
	// It is written down from the look before, or from 150 s before when there is none on this clock, and for eight days at most.
	if outage || before {
		from := s.last
		if from == 0 || from > t {
			from = t - ruledStep
		}
		if from == t {
			s.seen["an outage at two looks in the same second"]++
		}
		if from < t-8*ruledDaySeconds {
			s.seen["an outage of more than eight days"]++
		}
		switch absent := t-from > ruledStep; {
		case absent && !before:
			s.seen["an absence that ended in an outage"]++
		case absent:
			s.seen["an absence that began in an outage"]++
		}
		s.outages = s.outages.with(max(from, t-8*ruledDaySeconds), t)
		switch {
		case len(s.outages) <= ruledListed:
		case s.outages[0][1] < t-9*ruledDaySeconds: // the oldest is dropped
			s.outages = s.outages[1:]
			s.seen["more than fifty outages, one of them old"]++
		default: // the two oldest become one
			s.outages = append(ruledTimes{{s.outages[0][0], s.outages[1][1]}}, s.outages[2:]...)
			s.seen["more than fifty outages"]++
		}
	}
	if outage && 4*l.pods.lost < l.pods.current {
		s.seen[map[bool]string{true: "an outage whose pods were deleted", false: "an outage of deleted pods"}[before]]++
	}
	if outage && !l.decision {
		s.seen["an outage without a decision"]++
	}

	// Rule 5. The operator lets two fleets decide beside the target. They begin at its count, and like in a replay they get no rate in an outage.
	today, set := t/ruledDaySeconds, l.set || t < s.last
	if set || s.another { // nobody knows which of the pods were starting
		s.fleets.start(now, len(s.fleets.pods[0]), len(s.fleets.pods[1]))
		s.another = false
	}
	if l.decision {
		if len(s.fleets.pods[0]) == 0 {
			s.fleets.start(now, int(l.pods.current), int(l.pods.current))
		}
		startup, rpm := l.startup, l.rpm
		if s.replayed > 0 {
			startup = s.startup
		}
		if outage {
			rpm = nil
		}
		if rpm != nil {
			after := map[bool]string{true: "a restart or a clock that was set", false: "a gap"}[s.fleets.rateAt == 0]
			if s.fleets.anew(now, startup) {
				s.seen["pods that start anew after "+after]++
			}
		}
		switch counts := s.tookPart && !set && !before && !outage && rpm != nil; {
		case counts && t-s.last > ruledStep:
			s.seen["two decisions too far apart"]++
		case counts:
			from, day := max(s.last, today*ruledDaySeconds), s.live[today] // the rate says nothing about the day before
			for sec := from; sec < t; sec++ {
				day.add(s.fleets.second(sec, *rpm/l.p.CapacityRPM))
			}
			if s.last < today*ruledDaySeconds {
				s.seen["two decisions with midnight between them"]++
			}
			if from < t { // only the day before is kept beside it
				maps.DeleteFunc(s.live, func(n int64, _ ruledRecord) bool { return n != today-1 })
				s.live[today] = day
			}
		}
		s.fleets.decide(r, l.p, startup, rpm, l.forecast)
	}
	s.last, s.tookPart, s.inOutage = t, l.decision, outage
}

// restart keeps what is published: whole numbers, and the counts of the fleets.
func (s *ruledEvidence) restart() {
	for n, d := range s.live {
		s.live[n] = d.whole()
	}
	s.another, s.tookPart = true, false
}

// due is rule 1c: whether the recording is asked for after a decision, when nobody has asked for it in the ten minutes before.
func (s *ruledEvidence) due(at int64, price int32, forecast bool) bool {
	return forecast && (s.replayed == 0 || s.price != price || s.replayed/ruledDaySeconds < (at-180)/ruledDaySeconds)
}

// endsWhileItAsks is rule 6: while the recording is asked for, neither the days nor the replay are published. So the next process has no verdict until
// its own replay.
func (s *ruledEvidence) endsWhileItAsks() {
	s.restart()
	s.days, s.replayed = map[int64]ruledRecord{}, 0
}

// change is another target, another query or other settings: only the outages are still known, and what tells one.
func (s *ruledEvidence) change() {
	again := newRuledEvidence(s.seen)
	again.outages, again.inOutage, again.looks, again.last, again.anew = s.outages, s.inOutage, s.looks, s.last, true
	*s = *again
}

// ruledDays is rule 1: what the two fleets show of every day when they decide on the recording h, without the rates of these outages.
func (s *ruledEvidence) ruledDays(h *centralHistory, p policyParams, startup, period int64, outages ruledTimes) map[int64]ruledRecord {
	var now time.Time
	var f ruledFleets
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	days := map[int64]ruledRecord{}
	midnight, end := (h.Start+ruledDaySeconds-1)/ruledDaySeconds*ruledDaySeconds, h.Start+int64(len(h.RPS)-1)*h.Interval
	for t := midnight; t <= end; t += period {
		if now = time.Unix(t, 0).UTC(); t == midnight { // the first one of the recording
			f.start(now, int(p.Min), int(p.Min))
		}
		i := (t - h.Start) / h.Interval
		var rpm *float64
		// The looks at both ends of an outage did not find it.
		if rps := h.RPS[i]; rps != nil && !slices.ContainsFunc(outages, func(o [2]int64) bool { return o[0] < t && t < o[1] }) {
			rpm = f64(*rps * 60)
			if f.rateAt > 0 && f.anew(now, startup) {
				s.seen["pods that start anew in a replay"]++
			}
		}
		// The rate at midnight says nothing about the day before. A step that touches an outage does not count at all.
		if rpm != nil && t%ruledDaySeconds != 0 &&
			!slices.ContainsFunc(outages, func(o [2]int64) bool { return o[0] < t && t-period < o[1] }) {
			day := days[t/ruledDaySeconds]
			for sec := t - period; sec < t; sec++ {
				day.add(f.second(sec, *rpm/p.CapacityRPM))
			}
			days[t/ruledDaySeconds] = day
		}
		forecast := h.Base[i]
		if t < midnight+ruledDaySeconds { // on the first day there is none
			forecast = nil
		}
		f.decide(r, p, startup, rpm, forecast)
	}
	return days
}

// replay is what is known after one: the complete days of the week before the end of its recording, and nothing of the replay before. By rule 2
// the worse of two numbers counts, without the rates of the outages and with them.
func (s *ruledEvidence) replay(h *centralHistory, p policyParams, startup, period int64, price int32) {
	before, end := s.days, h.Start+int64(len(h.RPS)-1)*h.Interval
	s.price = price
	s.days, s.startup, s.replayed = map[int64]ruledRecord{}, startup, end-end%period
	with := s.ruledDays(h, p, startup, period, nil)
	without := with
	if len(s.outages) > 0 {
		without = s.ruledDays(h, p, startup, period, s.outages)
	}
	for n := s.replayed/ruledDaySeconds - ruledWeek; n < s.replayed/ruledDaySeconds; n++ {
		d, all := without[n], with[n]
		if all.saved < d.saved {
			s.seen["an outage that hides what the forecast was short of"]++
		}
		if all.extra > d.extra {
			s.seen["an outage that hides what the forecast cost"]++
		}
		if all.replicaTime < d.replicaTime {
			s.seen["an outage that makes the fleets smaller"]++
		}
		d.saved, d.extra, d.replicaTime = min(d.saved, all.saved), max(d.extra, all.extra), min(d.replicaTime, all.replicaTime)
		s.days[n] = d.whole()
		if was, listed := before[n]; listed && was.known() && !d.known() {
			s.seen["a day that the store has lost"]++
		} else if listed && !was.known() && d.known() {
			s.seen["a day that the store has got"]++
		} else if listed && was.saved != s.days[n].saved {
			s.seen["a day that is another one in the next replay"]++
		}
	}
}

// ownLoss is what the operator's own comparison adds (rule 5): it saw yesterday, and the forecast lost much on it.
func (s *ruledEvidence) ownLoss(at int64, price float64) bool {
	yesterday := s.live[at/ruledDaySeconds-1].whole()
	return yesterday.known() && yesterday.lostMuch(price)
}

// overspent is rule 6: since midnight the forecast has cost more than it saved in the operator's own comparison, by more than a twentieth of the
// replica-time without it on the day before the verdict's.
func (s *ruledEvidence) overspent(at int64, price float64) bool {
	return s.replayed > 0 && 20*s.live[at/ruledDaySeconds].whole().lost(price) > s.days[s.replayed/ruledDaySeconds-1].replicaTime
}

// verdict is rule 4: what the last replay says at a time, and at a price.
func (s *ruledEvidence) verdict(at int64, price float64) string {
	day := s.replayed / ruledDaySeconds // the verdict is about this one
	switch {
	case s.jumped > 0, s.replayed == 0:
		return "EvidenceCollecting"
	case at >= (day+1)*ruledDaySeconds+3600:
		s.seen["a verdict that does not hold any more"]++
		return "EvidenceCollecting"
	case at >= (day+1)*ruledDaySeconds:
		s.seen["a verdict of the day before"]++
	}
	var evidence, others float64 // what was lost on the days of evidence, and on every other day on which something was
	days, unforeseen, yesterday := 0, 0, s.days[day-1]
	for n := day - ruledWeek; n < day; n++ {
		if d := s.days[n]; d.evidence() {
			days++
			evidence += d.lost(price)
		} else {
			if others += max(d.lost(price), 0); d.known() {
				unforeseen++
			}
		}
	}
	switch {
	case days < 3:
		if days+unforeseen >= 3 {
			s.seen["too few days with a forecast"]++
		}
		return "EvidenceCollecting"
	case !yesterday.known():
		s.seen["a yesterday that is not known"]++
		return "EvidenceCollecting"
	case evidence+others >= 0:
		if evidence < 0 {
			s.seen["a loss on a day that is no evidence"]++
		} else if evidence+others == 0 {
			s.seen["a draw"]++
		}
		return "NoNetBenefit"
	case yesterday.lostMuch(price):
		s.seen["a yesterday that alone lost"]++
		return "NoNetBenefit"
	}
	return "NetBenefit"
}

// turns are the prices at which the verdict changes: where the week turns, or yesterday, or the operator's own comparison. Between two prices at
// which one of the days turns, that happens once.
func (s *ruledEvidence) turns(at int64) []int32 {
	tried := []int32{1, 5, 20, 60, 400, 100000}
	for _, days := range []map[int64]ruledRecord{s.days, s.live} {
		for _, d := range days {
			if turn := d.extra / d.saved; turn > 1 && turn < 99999 {
				tried = append(tried, int32(turn), int32(turn)+1)
			}
		}
	}
	return ruledTurns(tried, func(price int32) string {
		return fmt.Sprint(s.verdict(at, float64(price)), s.ownLoss(at, float64(price)), s.overspent(at, float64(price)))
	})
}

// listed are the minutes of the week before the day in which the recording ends that are listed as outages. When the list is full, its first entry
// may be many outages, with the time between them.
func (s *ruledEvidence) listed() int64 {
	seconds := int64(0)
	end := s.replayed / ruledDaySeconds * ruledDaySeconds
	for i, o := range s.outages {
		if i > 0 || len(s.outages) < ruledListed {
			seconds += max(0, min(o[1], end)-max(o[0], end-ruledWeek*ruledDaySeconds))
		}
	}
	return seconds / 60
}

// ruledTurns are the prices that were tried, and where a verdict changes between two of them the last price before that and the first one after it.
func ruledTurns(tried []int32, verdict func(price int32) string) (prices []int32) {
	slices.Sort(tried)
	for i, high := range tried {
		if prices = append(prices, high); i == 0 || verdict(tried[i-1]) == verdict(high) {
			continue
		}
		low := tried[i-1]
		for before := verdict(low); high-low > 1; {
			if middle := low + (high-low)/2; verdict(middle) == before {
				low = middle
			} else {
				high = middle
			}
		}
		prices = append(prices, low, high)
	}
	slices.Sort(prices)
	return slices.Compact(prices)
}

// ruledWorld is a workload and what happens to it, minute by minute of the right time. The metrics store records its rate, and the
// forecasting service foresees it more or less well.
type ruledWorld struct {
	rng  *rand.Rand
	h    *centralHistory // from days before the first decision
	calm bool
	what map[string][]bool // by minute
	bad  []float64         // by day: the forecast is so many times what comes
	left float64           // of the demand is served in an outage
	lost [][2]int64        // at the first of these times the store loses all that it has, and at the second one it has it again
	lag  int64             // what is foreseen late is known to the service so many seconds later
	need func(ts int64) float64
}

const ruledPast, ruledLive = 8, 6 // days before the first decision, and after it

func newRuledWorld(seed int64) *ruledWorld {
	rng := rand.New(rand.NewSource(seed))
	w := &ruledWorld{rng: rng, calm: seed%4 == 0, what: map[string][]bool{}, left: []float64{0.3, 0.3, 1}[rng.Intn(3)]}
	start, days := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC).Unix(), ruledPast+ruledLive+1
	some := func(name string, perDay float64, minutes ...int) {
		on := make([]bool, days*1440)
		if w.calm {
			perDay /= 8
		}
		for i := range on {
			if rng.Float64() < perDay/1440 {
				for n, end := i, i+minutes[rng.Intn(len(minutes))]; n < min(end, len(on)); n++ {
					on[n] = true
				}
			}
		}
		w.what[name] = on
	}
	flaps := []float64{0.2, 0.2, 0.2, 1}[seed%4]
	some("an invalid query", 0.5, 1, 5, 60, 400)
	some("a pause", 0.5, 1, 5, 90, 400)
	some("an absence", 0.8, 1, 2, 4, 30, 300, 1500, 2880)
	some("no forecast", 1, 1, 1, 3, 5, 6, 7, 40, 400, 1440)
	some("a wrong forecast", 0.3, 700, 2000) // what comes is far too high, and it is not what the recording says
	some("no rate", 4, 1, 1, 1, 4, 5, 6, 30)
	some("an outage", []float64{0, 0.5, 2}[rng.Intn(3)], 1, 2, 5, 14, 40, 200, 1440)
	some("deleted", 5, 20, 60) // the pods that an outage has cost are gone, and their successors are not Ready
	some("smaller", 3, 1, 5, 20)
	some("a scale-out", 2, 3, 10)       // so many are not Ready yet, and none is missing
	some("a gap", 1, 1, 2, 5, 90)       // of the recording
	some("a restart", 4, 1)             // before the look of this minute
	some("flaky", 0.15, 130, 300)       // the rate of every second decision is missing
	some("flapping", flaps, 200, 500)   // an outage every eight minutes
	some("to zero", 3, 400)             // a target that is paused has no pods
	some("no Deployment", 2, 700)       // it is not even there
	some("unforeseen", 0.3, 1000, 2900) // there is no forecast, neither now nor in the recording
	some("late", 1, 60, 300, 900)       // there is one in the recording, but only some hours later
	outage, away := w.what["an outage"], w.what["an absence"]
	for i := range outage {
		outage[i] = outage[i] || w.what["flapping"][i] && i%8 < 2
		// The operator goes, or comes back, while the pods are out. Others are back at midnight.
		if ends := i > 0 && away[i] != away[i-1]; (ends || i%1440 == 0) && rng.Intn(3) == 0 {
			for n := max(0, i-30); n < min(i+30, len(outage)) && (ends || n < i); n++ {
				outage[n] = true
			}
		}
	}
	for range days {
		w.bad = append(w.bad, []float64{1, 1, 1, 1, 0.5, 3}[rng.Intn(6)])
	}
	if seed%16 == 12 { // it never asks for more than what is needed now: a draw
		for i := range w.bad {
			w.bad[i] = 0.1
		}
	}
	phase, burst, shift := rng.Float64(), 1.5+rng.Float64(), rng.Int63n(10800)
	w.need = func(ts int64) float64 { // pods, in eighths: so all sums are exact
		need := 3 + 2*math.Sin(2*math.Pi*(phase+float64(ts%ruledDaySeconds)/ruledDaySeconds))
		if (ts+shift)%10800 < 1500 {
			need *= burst
		}
		return math.Round(8*need) / 8
	}
	w.h = &centralHistory{Start: start, Interval: 60 * int64(1+rng.Intn(4)/3), LeadSeconds: 600}
	w.lag = w.one(2, 10, 30, 60) * 3600
	losses := rand.New(rand.NewSource(-seed)) // the rest of the world does not depend on them
	for ts := start; ts < start+int64(days)*ruledDaySeconds; ts += w.h.Interval {
		if seed%4 == 2 && ts > start+ruledPast*ruledDaySeconds && losses.Float64() < 0.5*float64(w.h.Interval)/ruledDaySeconds {
			w.lost = append(w.lost, [2]int64{ts, ts + []int64{3, 20, 50}[losses.Intn(3)]*3600})
		}
		var rps *float64
		if !w.is("a gap", ts) {
			rps = f64(w.rpm(ts) / 60)
		}
		w.h.RPS, w.h.Base = append(w.h.RPS, rps), append(w.h.Base, w.forecast(ts))
	}
	return w
}

func (w *ruledWorld) is(what string, ts int64) bool { return w.what[what][(ts-w.h.Start)/60] }

func (w *ruledWorld) one(of ...int64) int64 { return of[w.rng.Intn(len(of))] }

// chance is true so many times in a day of decisions a minute apart.
func (w *ruledWorld) chance(perDay float64) bool {
	if w.calm {
		perDay /= 8
	}
	return w.rng.Float64() < perDay/1440
}

// rpm is what the pods serve: in an outage often less than the demand.
func (w *ruledWorld) rpm(ts int64) float64 {
	need := w.need(ts)
	if w.is("an outage", ts) {
		need = math.Floor(8*w.left*need) / 8
	}
	return 600 * need
}

// forecast is the highest rate of the next ten minutes, in requests per second. There is none on the first day.
func (w *ruledWorld) forecast(ts int64) *float64 {
	if ts < w.h.Start+ruledDaySeconds || w.is("unforeseen", ts) {
		return nil
	}
	peak := 0.0
	for ahead := int64(0); ahead <= w.h.LeadSeconds; ahead += 60 {
		peak = max(peak, w.need(ts+ahead))
	}
	return f64(peak * 10 * w.bad[(ts-w.h.Start)/ruledDaySeconds])
}

// recording is what the store has at ts of so many days. Some answers have a hole that the others have not, and some lack forecasts, for their store
// had the hole on the day before. In some just as much is missing as a day may lack to be known, or to be evidence, or one step more.
func (w *ruledWorld) recording(ts int64, days int, period int64) *centralHistory {
	to := ts - 60 - w.h.Interval
	to -= to % w.h.Interval
	from := max(w.h.Start, to-int64(days)*ruledDaySeconds)
	for _, lost := range w.lost {
		if lost[0] <= ts && ts < lost[1] {
			from = min(to, max(from, lost[0]))
		}
	}
	h := between(w.h, from, to)
	h.RPS = slices.Clone(h.RPS)
	for i := range h.Base {
		if at := h.Start + int64(i)*h.Interval; w.is("late", at) && ts < at+w.lag {
			h.Base[i] = nil
		}
	}
	lacks := func(values []*float64, from, seconds int64) {
		at := func(ts int64) int64 { return min(max(0, (ts-h.Start)/h.Interval), int64(len(values))) }
		clear(values[at(from):at(from+seconds)])
	}
	midnight := (to/ruledDaySeconds - w.rng.Int63n(ruledWeek) - 1) * ruledDaySeconds
	switch w.rng.Intn(8) {
	case 0, 1:
		lacks(h.Base, midnight+w.rng.Int63n(ruledDaySeconds), w.rng.Int63n(24000))
	case 2:
		lacks(h.Base, midnight, 43200-w.one(0, period))
	}
	switch w.rng.Intn(8) {
	case 0, 1, 2, 3:
		lacks(h.RPS, midnight+w.rng.Int63n(ruledDaySeconds), w.rng.Int63n(18000))
	case 4:
		lacks(h.RPS, midnight+w.rng.Int63n(20)*3600, 8640-w.one(0, period))
	}
	return h
}

// ruledRun is the operator in such a world, and what the rules say about it.
type ruledRun struct {
	*evidenceRun
	t       *testing.T
	w       *ruledWorld
	s       *ruledEvidence
	seed    int64
	period  int64
	ahead   int64           // the operator's clock
	all     bool            // so are the service's and the store's
	evening bool            // it is one of the evenings on which they are
	looked  int64           // the same at the look before
	judged  int64           // the last day that was judged at many prices
	asking  *centralOutcome // the last look was a decision after which the recording is asked for
	trace   []string
}

func (u *ruledRun) price() int32 { return u.a.Spec.Behavior.CentralForecast.ShortageCost }

func (u *ruledRun) differ(when, what string, got, want any) {
	u.t.Helper()
	u.t.Fatalf("seed %d at %s, %s: %s\n%+v, by the rules\n%+v\nafter\n%s", u.seed, u.now.UTC().Format(time.DateTime), when, what, got, want,
		strings.Join(u.trace[max(0, len(u.trace)-15):], "\n"))
}

// agree compares an evidence with the rules.
func (u *ruledRun) agree(e *centralEvidence, when string) {
	u.t.Helper()
	if outages := ruledSpans(e.outages); !slices.Equal(outages, u.s.outages) {
		u.differ(when, "outages", outages, u.s.outages)
	}
	if e.outage != u.s.inOutage {
		u.differ(when, "in an outage", e.outage, u.s.inOutage)
	}
	if jumped := max(e.jumped.Unix(), 0); jumped != u.s.jumped {
		u.differ(when, "when the clock has jumped", e.jumped, time.Unix(u.s.jumped, 0).UTC())
	}
	if e.last.Unix() != u.s.last {
		u.differ(when, "the last look", e.last, time.Unix(u.s.last, 0))
	}
	if most := u.s.served(math.MaxInt32); e.served != most {
		u.differ(when, "the pods that would be Ready", e.served, most)
	}
	counts := [2]int{len(u.s.fleets.pods[0]), len(u.s.fleets.pods[1])}
	if got := [2]int{int(e.fleets.without.count), int(e.fleets.with.count)}; got != counts {
		u.differ(when, "virtual replicas", got, counts)
	}
	replayed := int64(0)
	if e.report != nil {
		replayed = e.report.To.Unix()
	}
	if replayed != u.s.replayed {
		u.differ(when, "the end of the last replay", time.Unix(replayed, 0).UTC(), time.Unix(u.s.replayed, 0).UTC())
	}
	u.agreeOnDays(when, "days", e.days, u.s.days)
	// What is published can be of a clock that was ahead. The next look forgets it.
	at, today := max(u.now.Unix(), replayed), u.now.Unix()/ruledDaySeconds
	if len(e.live) > 2 { // the API server refuses it
		u.differ(when, "the operator's own comparison", e.live, u.s.live)
	}
	// Only the present day and the one before it say something. An older one may still be listed until something of a new day is compared.
	own, ruled := slices.Clone(e.live), maps.Clone(u.s.live)
	own = slices.DeleteFunc(own, func(d centralDay) bool { return d.date != utcDate(u.now) && d.date != utcDate(u.now.AddDate(0, 0, -1)) })
	maps.DeleteFunc(ruled, func(n int64, _ ruledRecord) bool { return n != today && n != today-1 })
	u.agreeOnDays(when, "the operator's own comparison", own, ruled)

	times, prices := []int64{at}, []int32{u.price()}
	if when != "after a look" || u.judged != today { // otherwise no day before today has changed
		prices, u.judged = append(prices, u.s.turns(at)...), today
		if u.s.replayed > 0 { // up to an hour after the next midnight the verdict holds
			until := (u.s.replayed/ruledDaySeconds+1)*ruledDaySeconds + 3600
			times = append(times, until-1, until)
		}
	}
	for _, at := range times {
		for _, price := range prices {
			if what, got, want := u.s.differs(e, at, price); what != "" {
				u.differ(when, what, got, want)
			}
		}
	}
}

// differs says what the operator's verdict at a time and at a price has that is against the rules ("": nothing).
func (s *ruledEvidence) differs(e *centralEvidence, at int64, price int32) (what string, got, want any) {
	use, reason, detail := e.verdict(time.Unix(at, 0).UTC(), price)
	s.seen[reason]++
	what = fmt.Sprintf("the verdict at %s and a price of %d (%s)", time.Unix(at, 0).UTC().Format(time.DateTime), price, detail)
	replay := s.verdict(at, float64(price))
	reasons := []string{replay}
	own, today := s.ownLoss(at, float64(price)), s.overspent(at, float64(price))
	if own {
		s.seen["the operator's own comparison keeps the forecast out, the replay says "+replay]++
	}
	if today {
		s.seen["the forecast has cost too much today, the replay says "+replay]++
	}
	if s.jumped > 0 { // whatever is known of the days
		without := *s
		without.jumped, without.seen = 0, map[string]int{}
		if s.seen["the clock has jumped, and without that the replay says "+without.verdict(at, float64(price))]++; !strings.HasPrefix(detail, "the operator's clock jumped") {
			return what, "the reason", "the clock has jumped"
		}
	} else if own || today { // when the replay keeps the forecast out as well, its reason is as good
		if reasons = []string{"NoNetBenefit"}; replay == "EvidenceCollecting" {
			reasons = append(reasons, replay)
		}
	}
	if !slices.Contains(reasons, reason) || use != (reason == "NetBenefit") {
		return what, reason, reasons
	}
	// When the week does not pay, the message says how much of it is listed as an outage.
	if minutes := fmt.Sprintf(" %d minutes of", s.listed()); replay == "NoNetBenefit" && strings.Contains(detail, minutes) != (s.listed() > 0) {
		return what, "the outages of the week", minutes
	}
	return "", nil, nil
}

// agreeOnDays compares two lists of days.
func (u *ruledRun) agreeOnDays(when, what string, got []centralDay, want map[int64]ruledRecord) {
	u.t.Helper()
	if date, day, ruled := ruledDiffer(got, want); date != "" {
		u.differ(when, what+": "+date, day, ruled)
	}
}

// ruledDiffer is the first date on which two lists of days differ, and what they say about it. A day of which nothing is known may be missing.
func ruledDiffer(got []centralDay, want map[int64]ruledRecord) (date string, day, ruled ruledRecord) {
	left, before := maps.Clone(want), ""
	for _, d := range got {
		midnight, err := time.Parse(time.DateOnly, d.date)
		n, c := midnight.Unix()/ruledDaySeconds, d.whole()
		day, ruled = ruledRecord{c.saved, c.extra, c.measured, c.forecast, c.replicaTime}, want[n].whole()
		if err != nil || d.date <= before || day != ruled {
			return d.date, day, ruled
		}
		before = d.date
		delete(left, n)
	}
	for n, ruled := range left {
		if ruled != (ruledRecord{}) {
			return utcDate(time.Unix(n*ruledDaySeconds, 0)), ruledRecord{}, ruled
		}
	}
	return "", ruledRecord{}, ruledRecord{}
}

// published is the evidence of another process, which knows what the API server has stored.
func (u *ruledRun) published() *centralEvidence {
	raw, err := json.Marshal(u.a.Status.CentralForecast)
	if err != nil {
		u.t.Fatal(err)
	}
	u.a.Status.CentralForecast = &autoscalerv1alpha1.CentralForecastStatus{}
	if err := json.Unmarshal(raw, u.a.Status.CentralForecast); err != nil {
		u.t.Fatal(err)
	}
	return publishedEvidence(u.a.Status.CentralForecast, wallClock(u.now))
}

// look is one reconcile of the operator and by the rules. It says whether that decided.
func (u *ruledRun) look(ts int64) bool {
	w, quarter, same := u.w, (u.current+3)/4, u.evidence() != nil && u.evidence().uid == u.a.UID // the look before was of the same process and autoscaler
	l := ruledLook{pods: podCount{ready: u.current, current: u.current}, decision: !w.is("an invalid query", ts) && !w.is("a pause", ts),
		p: u.p, startup: int64(u.startup), set: max(u.ahead-u.looked, u.looked-u.ahead) > 1 && same}
	if same {
		l.back = u.looked - u.ahead
	}
	u.looked = u.ahead
	switch {
	case w.is("a pause", ts) && w.is("to zero", ts):
		l.pods = podCount{absent: w.is("no Deployment", ts)}
		u.s.seen[map[bool]string{false: "a target at 0", true: "a Deployment that is not there"}[l.pods.absent]]++
	case w.is("an outage", ts) && w.is("deleted", ts):
		l.pods.ready -= quarter
	case w.is("an outage", ts):
		if l.pods.lost = quarter; w.rng.Intn(2) == 0 {
			l.pods.lost += w.rng.Int31n(u.current - quarter + 1)
		}
		l.pods.ready -= l.pods.lost
	case w.is("a scale-out", ts):
		l.pods.current *= 2
		u.s.seen["a scale-out"]++
	case w.is("smaller", ts):
		if l.pods.current = max(2, u.current/2+1); w.rng.Intn(4) == 0 {
			l.pods.ready = l.pods.current - 1
		}
		u.s.seen["a smaller count"]++
	case w.rng.Intn(50) == 0: // one fewer than a quarter
		l.pods.lost = quarter - 1
		l.pods.ready -= l.pods.lost
	case w.rng.Intn(50) == 0: // the same, and they are gone
		l.pods.ready -= quarter - 1
	case w.rng.Intn(50) == 0: // a rollout: there is one more than the count, and the old ones stop
		l.pods.ready, l.pods.lost = u.current+w.rng.Int31n(2), quarter
	}
	if !w.is("no rate", ts) && !(w.is("flaky", ts) && ts/u.period%2 == 0) {
		l.rpm = f64(w.rpm(ts) + 75*float64(w.rng.Intn(3)))
	}
	if !w.is("no forecast", ts) && !w.is("late", ts) {
		if l.forecast = w.forecast(ts); l.forecast != nil && w.is("a wrong forecast", ts) {
			l.forecast = f64(5 * *l.forecast)
		}
	}
	for _, what := range []string{"an invalid query", "a pause", "no rate", "no forecast", "a wrong forecast", "unforeseen", "late"} {
		if w.is(what, ts) {
			u.s.seen[what]++
		}
	}
	show := func(v *float64) string {
		if v == nil {
			return "none"
		}
		return fmt.Sprint(*v)
	}
	u.trace = append(u.trace, fmt.Sprintf("%s (%+d s): decision %v, rate %s, forecast %s, pods %+v", u.now.UTC().Format(time.DateTime), u.ahead,
		l.decision, show(l.rpm), show(l.forecast), l.pods))
	switch {
	case w.is("an invalid query", ts):
		u.a.Status.MetricSource = nil
		fallthrough
	case w.is("a pause", ts):
		u.publish(u.r.skipCentral("shop/web", u.a, "NotEvaluated", "", l.pods))
		u.asking = nil
	default:
		out := &v2Outcome{Settings: v2Settings{Families: []string{"seasonalNaive"}, HistoryDays: 14}, startup: &autoscalerv1alpha1.StartupStatus{}}
		out.published.Lead = &autoscalerv1alpha1.PredictionLead{StartupDelaySeconds: u.startup}
		if l.forecast != nil {
			out.Response = &v2Response{BaseWindowMaxRPS: *l.forecast, DecisionOrigin: u.now.Unix(), SampleIntervalSeconds: 3600, LeadSeconds: 1e6}
		} else if w.rng.Intn(2) == 0 { // it does not matter what the service says instead
			out.Err = errNoYesterday
		}
		u.a.Status.MetricSource = &autoscalerv1alpha1.MetricSourceStatus{TargetUID: u.target, SHA256: u.query, Query: u.query}
		if u.asking = u.publish(u.r.runCentral("shop/web", u.a, out, u.target, u.p, l.pods, l.rpm)); !u.asking.asking {
			u.asking = nil
		}
	}
	if now := u.now.Unix(); u.s.replayed > now {
		if s := *u.s; true { // what the verdict would be if this replay were not forgotten, and if the clock had not jumped
			if s.seen, s.jumped = map[string]int{}, 0; s.verdict(now, float64(u.price())) == "NetBenefit" {
				u.s.seen["a forgotten replay that would let the forecast in"]++
			}
		}
	}
	u.s.look(u.r, l)
	if asks, due := u.asking != nil, l.decision && u.s.due(u.now.Unix(), u.price(), l.forecast != nil); asks != due {
		u.differ("after a look", "the recording is asked for", asks, due)
	}
	u.agree(u.evidence(), "after a look")
	return l.decision
}

// replay is what follows a decision when the service has answered with the recorded demand.
func (u *ruledRun) replay(ts int64) {
	h, startup, e := u.w.recording(ts+u.ahead, int(u.w.one(4, 5, 6, 8, 9)), u.period), u.w.one(int64(u.startup), 120), u.evidence()
	u.trace = append(u.trace, fmt.Sprintf("a replay from %s, a start in %d s", time.Unix(h.Start, 0).UTC().Format(time.DateTime), startup))
	e.takeReplay(h.replay(centralRun{p: u.p, startup: time.Duration(startup) * time.Second, period: u.period, outages: e.outages}, u.price()))
	u.publish(&centralOutcome{evidence: e})
	u.s.replay(h, u.p, startup, u.period, u.price())
	u.agree(e, "after a replay")
}

// A replay and its verdict against the rules, on recordings in which more happens than in the worlds below: rates and forecasts change and are
// missing every few minutes, and there are outages of minutes and of hours, at whole minutes and between them. With what is recorded in some of
// them the forecast was short of more, or cost more, or both fleets were smaller.
func TestAReplayKeepsTheRules(t *testing.T) {
	calculates(t)
	const recordings = 150
	seen := map[string]int{}
	for _, seed := range twinSeeds(recordings) {
		rng := rand.New(rand.NewSource(seed))
		one := func(of ...int64) int64 { return of[rng.Intn(len(of))] }
		h := &centralHistory{Interval: one(60, 60, 120), LeadSeconds: 600}
		h.Start = historyT0 + rng.Int63n(ruledDaySeconds/h.Interval)*h.Interval*one(0, 1)
		need, forecast, missing, pace := 4.0, f64(40), 0, int(one(8, 30, 120)) // minutes until something else is needed, and foreseen
		for range (one(2, 3, 5, 8)*ruledDaySeconds + one(0, 3600)) / h.Interval {
			if rng.Intn(pace) == 0 { // few pods, and sometimes many
				need = float64(rng.Intn(int(one(20, 20, 20, 90)))) / 8
			}
			if rng.Intn(pace) == 0 {
				if forecast = nil; rng.Intn(2) == 0 {
					forecast = f64(10 * float64(rng.Intn(14)))
				}
			}
			if missing--; rng.Intn(200) == 0 {
				missing = 1 + rng.Intn(8)
			}
			rps := f64(10 * need)
			if missing > 0 {
				rps = nil
			}
			h.RPS, h.Base = append(h.RPS, rps), append(h.Base, forecast)
		}
		var outages timeSpans
		for range one(1, 2, 3, 8) {
			from, lasts := h.Start+rng.Int63n(int64(len(h.RPS)))*h.Interval+one(0, 0, 1, 30, 59), one(1, 2, 3, 4, 6, 10, 40, 300, 1500)*60
			for range one(1, 30, 30) { // one, or the readiness flaps for hours
				if outages = outages.with(time.Unix(from, 0).UTC(), time.Unix(from+lasts+one(0, 0, -1, -30), 0).UTC()); len(outages) > ruledListed {
					outages = append(timeSpans{{outages[0].from, outages[1].until}}, outages[2:]...)
				}
				from, lasts = from+lasts+one(3, 4, 5)*60, one(1, 2)*60
			}
		}
		p := newEvidenceRun(time.Time{}, 1).p
		p.Min, p.DemandMemorySeconds, p.HeadroomPercent = int32(one(1, 1, 3)), int32(one(0, 0, 600)), int32(one(0, 0, 20))
		period, startup := max(h.Interval, one(60, 120)), one(0, 1, 45, 90, 300, 600)
		p.DecisionIntervalSeconds = int32(period)

		e, s := &centralEvidence{outages: outages}, newRuledEvidence(seen)
		s.outages = ruledSpans(outages)
		e.takeReplay(h.replay(centralRun{p: p, startup: time.Duration(startup) * time.Second, period: period, outages: e.outages}, 1))
		s.replay(h, p, startup, period, 1)
		if date, got, want := ruledDiffer(e.days, s.days); date != "" {
			t.Fatalf("seed %d, %s, a decision every %d s and a start in %d s: %+v, by the rules %+v; outages %v", seed, date, period, startup, got, want,
				s.outages)
		}
		for _, price := range s.turns(s.replayed) {
			if what, got, want := s.differs(e, s.replayed, price); what != "" {
				t.Fatalf("seed %d, %s: %v, by the rules %v; outages %v", seed, what, got, want, s.outages)
			}
		}
		if len(outages) == ruledListed && s.listed() > 0 {
			seen["a full list"]++
		}
	}
	ruledHappened(t, recordings, seen, map[string]int{"NetBenefit": 20, "NoNetBenefit": 50, "EvidenceCollecting": 50, "a full list": 10,
		"pods that start anew in a replay": 100, "an outage that hides what the forecast cost": 20,
		"an outage that hides what the forecast was short of": 1, "an outage that makes the fleets smaller": 1})
}

// The evidence of an operator that is away, restarted and reconfigured, on a clock that is wrong at times, for a target that is paused
// and breaks down, against the rules.
func TestTheEvidenceKeepsTheRules(t *testing.T) {
	calculates(t)
	const worlds = 24
	seen := map[string]int{}
	for _, seed := range twinSeeds(worlds) {
		w := newRuledWorld(seed)
		start := w.h.Start + ruledPast*ruledDaySeconds + w.rng.Int63n(ruledDaySeconds)
		u := &ruledRun{evidenceRun: newEvidenceRun(time.Unix(start, 0).UTC(), int32(w.one(8, 20, 60))), t: t, w: w, seed: seed,
			s: newRuledEvidence(seen), period: max(w.h.Interval, w.one(60, 60, 120))}
		u.p.DecisionIntervalSeconds, u.p.DemandMemorySeconds = int32(u.period), int32(w.one(0, 600))
		u.startup, u.current = int32(w.one(0, 90, 300, 600)), int32(w.one(2, 3, 4, 7, 8, 10))
		seen[fmt.Sprintf("a decision every %d s", u.period)]++
		if w.rng.Intn(3) == 0 { // there is no lead yet, and the pods are out
			for i := range 30 {
				w.what["a pause"][(start-w.h.Start)/60+int64(i)] = true
				w.what["an outage"][(start-w.h.Start)/60+int64(i)] = i < 20
			}
		}
		offset, due, of, previous := w.rng.Int63n(60), start, "", start
		// The rest of the world does not depend on these. In two of three worlds all clocks go ahead over midnight on some evenings, for some minutes.
		others := rand.New(rand.NewSource(seed << 20))
		evening := func(ts int64) (by int64) {
			minute, of := (ts%ruledDaySeconds)/60, rand.New(rand.NewSource(seed<<20+ts/ruledDaySeconds))
			if from := 1380 + of.Int63n(45); seed%3 > 0 && of.Intn(4) == 0 && minute >= from && minute < from+1+of.Int63n(1439-from) {
				by = (1440-from)*60 + 360 + of.Int63n(1200)
			}
			return by
		}
		for ts, end := start, start+ruledLive*ruledDaySeconds-7200; ts < end; {
			// The monotonic reading of the clock goes on when somebody sets it.
			if u.now = withMonotonic(time.Unix(ts+u.ahead, 0), time.Duration(ts-start)*time.Second); !w.is("an absence", ts) {
				switch absent := ts - previous; {
				case absent > ruledDaySeconds:
					seen["an absence of a day or more"]++
				case absent > 3600:
					seen["an absence of hours"]++
				case absent > ruledStep:
					seen["an absence of minutes"]++
				}
				previous = ts
				if by := evening(ts); (by > 0) != u.evening {
					if u.evening, u.ahead, u.all = by > 0, by, by > 0; u.all {
						due = ts
						seen["an evening on which all clocks go ahead over midnight"]++
					}
					u.now = withMonotonic(time.Unix(ts+u.ahead, 0), time.Duration(ts-start)*time.Second)
				}
				if (w.is("a restart", ts) || u.evening && others.Intn(4) == 0 || u.ahead != u.looked && others.Intn(4) == 0) && u.evidence() != nil {
					u.agree(u.published(), "as it is published")
					u.restart()
					u.s.restart()
					u.trace = append(u.trace, "a restart")
					seen["a restart"]++
				}
				if w.chance(1.5) || w.is("an outage", ts) && !u.s.inOutage && w.rng.Intn(4) == 0 { // it may be what stops the pods
					switch w.rng.Intn(6) {
					case 0:
						u.target += "_again"
					case 1:
						u.query += "_again"
					case 2:
						u.p.Max++
					case 3:
						u.a.Spec.Behavior.CentralForecast.ShortageCost++
						due = ts
						seen["another price"]++
					case 4: // another autoscaler of the same name
						a := &autoscalerv1alpha1.PredictiveAutoscaler{Spec: u.a.Spec}
						a.UID, u.a = u.a.UID+types.UID("_again"), a
						u.s, of = newRuledEvidence(seen), ""
						seen["another autoscaler"]++
						u.trace = append(u.trace, "another autoscaler")
					case 5: // the same one from a backup
						if u.evidence() != nil {
							a := &autoscalerv1alpha1.PredictiveAutoscaler{Spec: u.a.Spec, Status: u.a.Status}
							a.UID, u.a = u.a.UID+types.UID("_again"), a
							u.s.restart()
							seen["an autoscaler with its status from a backup"]++
							u.trace = append(u.trace, "an autoscaler with its status from a backup")
						}
					}
				}
				if w.chance(3) { // somebody scales the target
					u.current = int32(w.one(2, 3, 4, 7, 8, 10))
				}
				if is := fmt.Sprint(u.target, u.query, u.p.Max); is != of && !w.is("an invalid query", ts) && !w.is("a pause", ts) {
					u.s.change()
					of, due = is, ts
					seen["another target, another query or other settings"]++
					u.trace = append(u.trace, "another target, another query or other settings")
				}
				// A replay that was forgotten because of the clock is due again at once.
				had := u.s.replayed > 0
				decided := u.look(ts)
				if had && u.s.replayed == 0 {
					due = ts
				}
				// The service answers when its clock and the operator's agree, for a time that this world has. It may fail, and then it is asked again.
				at, end := ts+u.ahead, w.h.Start+int64(len(w.h.RPS))*w.h.Interval
				agree := max(u.ahead, -u.ahead) <= 40 || u.all && at > w.h.Start+3*ruledDaySeconds && at < end
				if u.asking != nil && others.Intn(60) == 0 { // the operator ends before there is an answer
					u.trace = append(u.trace, "the operator ends while it asks")
					u.s.endsWhileItAsks()
					u.agree(u.published(), "as it is published while the recording is asked for")
					u.restart()
					due = ts
					seen["an operator that ends while it asks"]++
				} else if decided && ts >= due && agree {
					if ts-due > 3600 {
						seen["a late replay"]++
					}
					if due = ts + 600; w.rng.Intn(4) == 0 {
						seen["a failed replay"]++
					} else {
						u.replay(ts)
						due = ts - ts%ruledDaySeconds + ruledDaySeconds + 300 + w.rng.Int63n(300)
						if u.asking = nil; max(u.ahead, -u.ahead) > 40 {
							seen["a replay while all clocks are wrong"]++
						}
						seen["a replay"]++
					}
				}
				if u.asking != nil && u.evidence() != nil { // no answer: what was published before is there again
					u.noAnswer(u.asking)
					u.agree(u.published(), "as it is published without an answer")
				}
			}
			next := (ts+u.ahead)/u.period*u.period + u.period + offset - u.ahead // the next one is due by the operator's clock
			if w.chance(10) {
				next = ts + w.one(0, 1, 30, 149, 150, 151, 170)
			}
			wrong := 1.5
			if seed%3 == 0 && !u.all && u.ahead == 0 { // seldom after the second day in a third of the worlds, for the forecast stays out for long after it
				if wrong = 0.1; ts < start+2*ruledDaySeconds {
					wrong = 1
				}
			} else if u.ahead > 0 && w.is("no rate", ts) { // a gap that began on this clock goes on after it
				wrong = 400
			} else if u.all { // for some hours
				wrong = 6
			}
			if ts = max(ts, next); w.chance(wrong) {
				before := u.ahead
				if u.ahead = 0; before == 0 || w.rng.Intn(4) == 0 {
					u.ahead = w.one(-1, 1) * w.one(1, 2, 40, 100, 200, 300, 1800, 3000, 3600, 3700, 7200, 40000, 86400, 200000, 900000)
				}
				if u.all = u.ahead != 0 && w.rng.Intn(2) == 0; u.all { // and a replay is due by it, or somebody has changed the price
					due = ts
				}
				switch by := u.ahead - before; {
				case by > 60:
					seen["a clock that goes ahead"]++
				case by > 0:
					seen["a clock that goes ahead by seconds"]++
				case by >= -60:
					seen["a clock that goes back by seconds"]++
				case by >= -3600:
					seen["a clock that goes back by up to an hour"]++
				case by > -ruledDaySeconds:
					seen["a clock that goes back by hours"]++
				default:
					seen["a clock that goes back by days"]++
				}
			}
		}
	}
	least := map[string]int{}
	for _, what := range []string{"NetBenefit", "NoNetBenefit", "EvidenceCollecting", "a yesterday that is not known", "a yesterday that alone lost",
		"too few days with a forecast", "a draw", "a loss on a day that is no evidence", "a verdict of the day before",
		"a verdict that does not hold any more", "a replay while all clocks are wrong", "a replay that ends in the future, of another day true",
		"a replay that ends in the future, of another day false", "a forgotten replay that would let the forecast in",
		"an evening on which all clocks go ahead over midnight", "an operator that ends while it asks",
		"a clock that goes back behind a replay, seen by the same process true", "a clock that is set, and the replay stays",
		"the operator's own comparison keeps the forecast out, the replay says NetBenefit",
		"the operator's own comparison keeps the forecast out, the replay says NoNetBenefit",
		"the operator's own comparison keeps the forecast out, the replay says EvidenceCollecting", "the forecast has cost too much today, the replay says NetBenefit",
		"the forecast has cost too much today, the replay says NoNetBenefit", "the forecast has cost too much today, the replay says EvidenceCollecting",
		"a replay", "a late replay", "a failed replay",
		"a day that the store has lost", "a day that the store has got", "a day that is another one in the next replay", "late", "unforeseen",
		"no forecast", "a wrong forecast", "no rate", "an invalid query", "a pause", "a restart", "an absence of minutes", "an absence of hours",
		"an absence of a day or more", "two decisions too far apart", "two decisions with midnight between them", "an outage without a decision",
		"an outage whose pods were deleted", "an outage of deleted pods", "a scale-out", "a smaller count", "a target at 0",
		"a Deployment that is not there", "a name that is wrong from the beginning", "an absence that began in an outage",
		"an absence that ended in an outage", "an outage at two looks in the same second", "an outage that hides what the forecast cost",
		"more than fifty outages", "pods that start anew after a gap", "pods that start anew after a restart or a clock that was set",
		"pods that start anew in a replay",
		"another target, another query or other settings", "another price", "another autoscaler", "an autoscaler with its status from a backup",
		"a clock that goes ahead", "a clock that goes ahead by seconds", "a clock that goes back by seconds", "a clock that goes back by up to an hour",
		"a clock that goes back by hours", "a clock that goes back by days", "a decision every 60 s", "a decision every 120 s",
		"the clock has jumped", "a process that begins on a clock from before the last look", "a day is known again after a jump",
		"the clock has jumped, and without that the replay says NetBenefit", "the clock has jumped, and without that the replay says NoNetBenefit"} {
		least[what] = 3
	}
	least["a day is known again after a jump"] = 1 // a whole UTC day with its pods, its rate and no other jump is rare in these worlds
	ruledHappened(t, worlds, seen, least)
}
