package controllers

import (
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Twins: two operators that watch the same workload, with the same recording of it. One of them is restarted now and then, or sees
// outages that the other one does not see. What they may use tells what these events do to the evidence.

// twinWorld is what happens to a workload: its demand, the forecasts of it, and what somebody does to its autoscaler and its operator.
type twinWorld struct {
	h       *centralHistory
	cost    int32
	install int                     // the minute of h with the first decision
	idle    []bool                  // by minute: the query is invalid, or forecasting is switched off
	paused  []bool                  // the target is
	away    []bool                  // the operator is
	outage  []bool                  // a quarter of the pods is out
	restart []bool                  // another operator process makes this decision
	replays map[[2]int64]twinReplay // by their end and the first decision: the twins ask for the same ones
}

type twinReplay struct {
	evidence *centralEvidence
	report   *autoscalerv1alpha1.CentralForecastHistory
}

const twinPast, twinDays = 9, 6 // the days recorded before the first decision, and those after it

// twinSeeds are the worlds that are tried. CENTRAL_TWINS=N tries N of them, from CENTRAL_TWINS_FROM on.
func twinSeeds(n int64) (seeds []int64) {
	from := int64(1)
	if v, err := strconv.ParseInt(os.Getenv("CENTRAL_TWINS"), 10, 64); err == nil {
		n = v
	}
	if v, err := strconv.ParseInt(os.Getenv("CENTRAL_TWINS_FROM"), 10, 64); err == nil {
		from = v
	}
	for i := range n {
		seeds = append(seeds, from+i)
	}
	return seeds
}

func newTwinWorld(seed int64) *twinWorld {
	rng := rand.New(rand.NewSource(seed))
	turn := []int{never, twinPast + 1 + rng.Intn(4)}[rng.Intn(4)/3]
	w := &twinWorld{h: recordedDemand(historyT0, twinPast+twinDays, turn, false), cost: []int32{15, 25, 60, 120}[rng.Intn(4)],
		install: twinPast*1440 + rng.Intn(1440), replays: map[[2]int64]twinReplay{}}
	for day := 1; day < twinPast+twinDays; day++ { // on some days the forecast is far too high, for some hours or all day
		if from, hours := rng.Intn(24), []int{0, 0, 0, 0, 0, 3, 8, 24}[rng.Intn(8)]; hours > 0 {
			for i := day*1440 + from*60%(1441-60*hours+1); i < day*1440+1440 && hours > 0; i++ {
				if v := w.h.Base[i]; v != nil && i < day*1440+from*60%(1441-60*hours+1)+60*hours {
					w.h.Base[i] = f64(*v*4 + 200)
				}
			}
		}
	}
	some := func(perDay float64, lengths ...int) []bool {
		on := make([]bool, len(w.h.RPS))
		for i := range on {
			if rng.Float64() < perDay/1440 {
				for n, k := i, lengths[rng.Intn(len(lengths))]; n < min(i+k, len(on)); n++ {
					on[n] = true
				}
			}
		}
		return on
	}
	rate := []float64{0.1, 0.3, 1}[rng.Intn(3)]
	w.idle, w.paused, w.away = some(rate, 5, 60, 700, 1440, 2000), some(rate, 5, 60, 300), some(rate, 2, 30, 600, 1500)
	w.outage, w.restart = some(1, 1, 6, 14, 15, 40, 200, 400), some(3, 1)
	return w
}

// undisturbed is the same world without any of these events.
func (w *twinWorld) undisturbed() *twinWorld {
	calm, never := *w, make([]bool, len(w.h.RPS))
	calm.idle, calm.paused, calm.away, calm.outage, calm.restart = never, never, never, never, never
	return &calm
}

type twin struct {
	*evidenceRun
	w         *twinWorld
	restarted int
}

func (w *twinWorld) twin() *twin {
	t := &twin{newEvidenceRun(time.Unix(w.h.Start+int64(w.install)*60, 0).UTC(), w.cost), w, 0}
	t.p, t.startup, t.current = historyPolicy, int32(historyStartup/time.Second), 5
	return t
}

// minute is the reconcile of minute i of the recording, with the replay that follows a decision (seedCentral).
func (t *twin) minute(i int) {
	w, ts := t.w, t.w.h.Start+int64(i)*60
	if t.now = time.Unix(ts, 0).UTC(); w.away[i] {
		return
	}
	if w.restart[i] {
		t.restart()
		t.restarted++
	}
	switch outage := w.outage[i]; {
	case w.idle[i]:
		t.idle(outage)
		return
	case w.paused[i]:
		t.skip(outage)
		return
	default:
		t.decide(f64(*w.h.RPS[i]*60), w.h.Base[i], outage)
	}
	e := t.evidence()
	if e.report != nil && utcDate(e.report.To.Time) == utcDate(t.now) || e.report != nil && ts%86400 < 300 {
		return
	}
	begin := time.Time{}
	if d := e.entry(utcDate(e.begin)); d != nil && d.live() {
		begin = e.begin
	}
	key := [2]int64{ts, begin.Unix()}
	r, known := w.replays[key]
	if !known {
		c := between(w.h, w.h.Start, ts-120)
		c.begin = begin
		r.evidence, r.report = c.replay("b", t.p, historyStartup, 60, w.cost)
		w.replays[key] = r
	}
	e.report = r.report
	past := *r.evidence // its fleets go on in the one that takes them
	past.without.starting, past.with.starting = slices.Clone(past.without.starting), slices.Clone(past.with.starting)
	e.takeHistory(&past, t.now)
	t.publish(&centralOutcome{evidence: e})
}

// allows says whether the forecast may be used now, and whether it may at a price that is a few percent higher or lower as well.
func (t *twin) allows() (now, clearly bool) {
	at := func(cost int32) bool { use, _, _ := t.evidence().verdict(t.now, cost); return use }
	now = at(t.w.cost)
	return now, at(t.w.cost*11/10+1) == now && at(t.w.cost*9/10-1) == now
}

// A restart hides no second of an outage and makes none, and it does not change which day was watched. The minute over it is neither
// observed nor compared, and that alone never decides, unless it was close.
func TestARestartChangesNothingButOneMinute(t *testing.T) {
	seen := map[string]int{}
	for _, seed := range twinSeeds(8) {
		w := newTwinWorld(seed)
		without := *w
		without.restart = make([]bool, len(w.h.RPS))
		one, other := without.twin(), w.twin()
		for i := w.install; i < len(w.h.RPS); i++ {
			one.minute(i)
			other.minute(i)
			if w.away[i] {
				continue
			}
			a, b := one.evidence(), other.evidence()
			if len(a.days) != len(b.days) || !a.begin.Equal(b.begin) || !a.seenUntil().Equal(b.seenUntil()) {
				t.Fatalf("seed %d at %s: %+v, with restarts %+v", seed, one.now, a, b)
			}
			if i%5 > 0 {
				continue
			}
			for n, d := range a.days {
				r, over := b.days[n], float64(60*other.restarted)
				if d.date != r.date || d.outage != r.outage || d.history != r.history || d.recorded.measured != r.recorded.measured ||
					r.observed > d.observed || r.observed < d.observed-over || r.measured > d.measured || r.measured < d.measured-over {
					t.Fatalf("seed %d at %s: %+v, with restarts %+v", seed, one.now, d, r)
				}
			}
			if now, clearly := one.allows(); clearly {
				if again, _ := other.allows(); again != now {
					if y := utcDate(one.now.AddDate(0, 0, -1)); a.entry(y) != nil && a.entry(y).known() != b.entry(y).known() {
						continue // the minutes over the restarts were missing to 90 %
					}
					t.Fatalf("seed %d at %s: allowed %v, with restarts %v:\n%+v\n%+v", seed, one.now, now, again, a.days, b.days)
				}
				seen[fmt.Sprint(now)]++
			}
		}
		seen["restarts"] += other.restarted
	}
	if seen["true"] < 500 || seen["false"] < 500 || seen["restarts"] < 50 {
		t.Errorf("setup: %v", seen)
	}
}

// Nothing that takes time out of the comparison lets the forecast in. One operator watches the workload all the time, the other one sees
// outages, or has the target paused, an invalid query or absences. Whenever the evidence of the second allows the forecast, at whatever
// price, so does that of the first, at a price 10 % higher at the latest. The recording is only asked where more than 864 seconds of a
// day were hidden: a week with a day of which less was hidden is left out here.
func TestNoDisturbanceLetsTheForecastIn(t *testing.T) {
	seen := map[string]int{}
	for _, seed := range twinSeeds(16) {
		w, rng := newTwinWorld(seed), rand.New(rand.NewSource(seed))
		hidden := make([]bool, len(w.h.RPS))
		for range 5 {
			from, minutes := w.install+rng.Intn(len(hidden)-w.install), []int{20, 60, 140, 400, 1500}[rng.Intn(5)]
			for i := from; i < min(from+minutes, len(hidden)); i++ {
				hidden[i] = true
			}
		}
		disturbed := w.undisturbed()
		*[]*[]bool{&disturbed.idle, &disturbed.paused, &disturbed.away, &disturbed.outage}[seed%4] = hidden
		one, other := w.undisturbed().twin(), disturbed.twin()
		for i := w.install; i < len(w.h.RPS); i++ {
			one.minute(i)
			if other.minute(i); i%360 != 6 || other.w.away[i] || other.w.paused[i] || other.w.idle[i] { // from five past midnight on yesterday's recording is there
				continue
			}
			if slices.ContainsFunc(other.evidence().days, func(d centralDay) bool {
				return d.recorded.measured > d.measured && d.recorded.measured-d.measured <= centralMaxHidden
			}) {
				continue
			}
			for price := int32(1); price < 2000; price += price/5 + 1 {
				with, _, _ := other.evidence().verdict(other.now, price)
				without, _, _ := one.evidence().verdict(one.now, price)
				if higher, _, _ := one.evidence().verdict(one.now, price*11/10+1); with && !without && !higher {
					t.Fatalf("seed %d at %s, price %d: only what the operator missed allows the forecast:\n%+v\nwithout that\n%+v", seed, one.now, price, other.evidence().days, one.evidence().days)
				}
				seen[fmt.Sprintf("%d: without %v, with %v", seed%4, without, with)]++
			}
		}
	}
	for kind := range 4 {
		for _, what := range []string{"without true, with true", "without true, with false", "without false, with false"} {
			if key := fmt.Sprintf("%d: %s", kind, what); seen[key] < 3 { // few with an invalid query: such a day is replayed
				t.Errorf("setup: %s %d times: %v", key, seen[key], seen)
			}
		}
	}
}

// What the operator keeps under an autoscaler's name has to know whose it is, for another object may have that name by now. A map that is
// not listed here needs an answer to that question first: the evidence for the central forecast had none.
func TestWhatIsKeptUnderANameKnowsWhoseItIs(t *testing.T) {
	kept := map[string]string{
		"central":          "begins again for another autoscaler (evidenceOf)",
		"scaleStates":      "begins again for another autoscaler or target",
		"predictionCache":  "is bound to the autoscaler, the target and the signal (forecastBinding)",
		"v2Cache":          "is bound to the request, which names the autoscaler and the target (v2Binding.key)",
		"startupTrackers":  "is about the target's pods, whoever scales it, and begins again for another target",
		"lastReconcileMap": "only spaces reconciles",
		"v2LastOrigin":     "only spaces reconciles",
		"writeRetryAt":     "only spaces reconciles",
		"limitedEventAt":   "only spaces events",
	}
	typ := reflect.TypeFor[PredictiveAutoscalerReconciler]()
	for i := 0; i < typ.NumField(); i++ {
		if f := typ.Field(i); f.Type.Kind() == reflect.Map && kept[f.Name] == "" {
			t.Errorf("%s: what does it do when another object has the name?", f.Name)
		} else if f.Type.Kind() == reflect.Map {
			delete(kept, f.Name)
		}
	}
	if len(kept) > 0 {
		t.Errorf("not there any more: %v", kept)
	}
}

// What an evidence remembers is either published, or a restart may lose it, for the reason that is given here. A field that is in neither
// list needs an answer to that question first: twice a restart had changed a verdict through one that nobody had asked it of.
func TestWhatTheEvidenceRemembersIsPublished(t *testing.T) {
	published := []string{"basis", "report", "begin", "until", "days", "without", "with"} // of the virtual fleets the counts
	lost := map[string]string{
		"uid":            "it is the object's own",
		"asked":          "a restart may ask for the recorded demand once more",
		"retry":          "so it may after a failure",
		"note":           "it is said again with the next decision",
		"last":           "it is until: the later of the two is published",
		"idle":           "it is true after a restart",
		"lastHadCentral": "the time over a restart is not compared",
		"interrupted":    "the time over a restart is not compared, whatever the decision before it was",
		"outage":         "it is looked at in every reconcile",
		"behind":         "the operator waits for the clock anew, and compares nothing meanwhile",
	}
	for i, typ := 0, reflect.TypeFor[centralEvidence](); i < typ.NumField(); i++ {
		if name := typ.Field(i).Name; slices.Contains(published, name) == (lost[name] != "") {
			t.Errorf("%s: is it published, or why may a restart lose it?", name)
		}
	}
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	day := centralDay{date: "2026-12-24", saved: 1, extra: 2, measured: 3, forecastPresent: 4, replicaTime: 5, history: 6, observed: 7, outage: 8,
		recorded: centralRecording{9, 10, 11}}
	e := &centralEvidence{basis: "b", report: &autoscalerv1alpha1.CentralForecastHistory{Summary: "s"}, begin: now.Add(-time.Hour), until: now,
		without: newShadowFleet(now, 3), with: newShadowFleet(now, 4), days: []centralDay{day, {date: "2026-12-25", outage: 60}}}
	again := publishedEvidence(e.status(false, "", ""), now)
	if again.basis != e.basis || !reflect.DeepEqual(again.report, e.report) || !again.begin.Equal(e.begin) || !again.until.Equal(e.until) || !again.last.Equal(e.until) ||
		!slices.Equal(again.days, e.days) || again.without.count != 3 || again.with.count != 4 || !again.idle {
		t.Errorf("%+v, after a restart %+v", e, again)
	}
	if e.last = now.Add(time.Minute); !publishedEvidence(e.status(false, "", ""), now).last.Equal(e.last) {
		t.Errorf("the last look, which accounted for nothing, is not known to another process: %+v", e.status(false, "", ""))
	}
	typ, value := reflect.TypeFor[centralDay](), reflect.ValueOf(day)
	for i := 0; i < typ.NumField(); i++ {
		if name := typ.Field(i).Name; value.Field(i).IsZero() != (name == "shortage") { // which is the report's
			t.Errorf("a day's %s is not in this test: is it published?", name)
		}
	}
}
