package controllers

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/jsonpath"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Twins: two operators that watch the same workload, with the same recording of it. Something happens to one of them only. What they may use tells
// what that does to the evidence: nothing, to the second and at every price, as long as both saw the same outages.

// replayedToday says that this morning's replay is there: what was missing of yesterday is known.
func (t *twin) replayedToday() bool {
	r := t.evidence().report
	return r != nil && utcDate(r.To.Time) == utcDate(t.now)
}

// table prints two evidences of the same days beside each other: saved, extra, measured.
func table(a, b *centralEvidence) (text string) {
	for _, d := range a.days {
		text += "\n" + d.date
		for _, e := range []*centralEvidence{a, b} {
			c := recordOf(e.days, d.date)
			text += fmt.Sprintf(" | %6.0f %7.0f %6.0f", c.saved, c.extra, c.measured)
		}
	}
	return text
}

// ruledReplayed is an evidence without the operator's own comparison, and whose clock has not jumped: what is left comes from the recording and the outages.
func ruledReplayed(e *centralEvidence) *centralEvidence {
	c := *e
	c.live, c.jumped = nil, time.Time{}
	return &c
}

// ruledPrices are the prices at which it matters what two evidences say at a time: some, and those at which one of them turns.
func ruledPrices(now time.Time, evidences ...*centralEvidence) (prices []int32) {
	for _, e := range evidences {
		prices = append(prices, ruledTurns([]int32{1, 2, 4, 7, 12, 20, 35, 60, 120, 250, 600, 2000, 100000}, func(price int32) string {
			_, reason, _ := e.verdict(now, price)
			return reason
		})...)
	}
	slices.Sort(prices)
	return slices.Compact(prices)
}

// A restart changes nothing in the evidence: what is published of the outages and of the days stays the same to the second, and so does the verdict,
// at every price. Only the operator's own comparison lacks the minute over it, and that comparison lets no forecast in.
func TestARestartChangesNothingButOneMinute(t *testing.T) {
	calculates(t)
	const worlds = 8
	seen := map[string]int{}
	published := func(v *twin) string { // but for the operator's own comparison
		st := v.evidence().status(false, "", "")
		st.Live, st.VirtualReplicas, st.VirtualReplicasWithForecast = nil, 0, 0
		text, _ := json.Marshal(st)
		return string(text)
	}
	for _, seed := range twinSeeds(worlds) {
		w := newTwinWorld(seed)
		for i := 2; i < len(w.restart); i += 2 { // often just when an outage begins, or is over
			w.restart[i] = w.restart[i] || w.outage[i] != w.outage[i-1]
		}
		without := *w
		without.restart = make([]bool, len(w.h.RPS))
		one, other := without.twin(), w.twin()
		compared, missing := map[string]float64{}, map[string]float64{} // by date: the seconds of the first operator, and those of them over the restarts
		for i := w.install; i < len(w.h.RPS); i++ {
			one.minute(i)
			if other.minute(i); w.away[i] {
				continue
			}
			a, b, date := one.evidence(), other.evidence(), utcDate(one.now)
			now := recordOf(a.live, date).measured
			if w.restart[i] {
				missing[date] += now - compared[date]
				seen["restarts"]++
			}
			compared[date] = now
			for _, d := range a.live {
				if got := recordOf(b.live, d.date).measured; got != d.measured-missing[d.date] {
					t.Fatalf("seed %d at %s: %.0f s of %s compared, %.0f s with restarts, %.0f s over them", seed, one.now, d.measured, d.date, got,
						missing[d.date])
				}
			}
			if i%5 == 0 || w.restart[i] {
				if x, y := published(one), published(other); x != y {
					t.Fatalf("seed %d at %s:\n%s, with restarts\n%s", seed, one.now, x, y)
				}
			}
			if i%60 > 0 {
				continue
			}
			for _, price := range append(ruledPrices(one.now, a, b), w.cost) {
				use, reason, detail := ruledReplayed(a).verdict(one.now, price)
				if again, reason2, detail2 := ruledReplayed(b).verdict(other.now, price); again != use || reason2 != reason || detail2 != detail {
					t.Fatalf("seed %d at %s, price %d: %s (%s), with restarts %s (%s)", seed, one.now, price, reason, detail, reason2, detail2)
				}
				for _, v := range []*twin{one, other} {
					now, _, _ := v.evidence().verdict(v.now, price)
					if now && !use {
						t.Fatalf("seed %d at %s, price %d: only the operator's own comparison allows it: %+v", seed, v.now, price, v.evidence().live)
					}
					seen[fmt.Sprintf("the replay allows it %v, all together %v", use, now)]++
				}
			}
		}
	}
	ruledHappened(t, worlds, seen, map[string]int{"restarts": 50, "the replay allows it true, all together true": 1000,
		"the replay allows it false, all together false": 1000, "the replay allows it true, all together false": 10})
}

// Hours that the operator misses decide nothing. One operator compares all the time. The other one has an invalid query, no lead, absences, a
// forecasting service that does not answer, restarts, and a clock that is wrong for hours; and it forgets everything, as a new one does. After the
// next replay both know the same days, to the second, and say the same at every price, for they replay the same recording.
// Only what they saw of the outages can differ. When an absence of the second operator begins or ends in an outage, all of it is taken for one: then the
// forecast may only be kept out, but for a tenth of the price. (Pods that a fleet holds because of a short outage cost nothing in a longer one.) An
// outage that begins and ends in an absence is not known to the second operator, and its low rate is low demand to it: that is the limit of all this.
func TestHoursThatTheOperatorMissesDecideNothing(t *testing.T) {
	calculates(t)
	const worlds = 12
	seen := map[string]int{}
	for _, seed := range twinSeeds(worlds) {
		w, rng := newTwinWorld(seed), rand.New(rand.NewSource(seed))
		if seed%8 > 5 {
			w.h = recordedDemand(historyT0, twinPast+twinDays, never, false) // nothing is missing from the rate in an outage
		}
		hours := func(n int, lengths ...int) []bool {
			on := make([]bool, len(w.h.RPS))
			for range n {
				from, minutes := w.install+rng.Intn(len(on)-w.install), lengths[rng.Intn(len(lengths))]
				for i := from; i < min(from+minutes, len(on)); i++ {
					on[i] = true
				}
			}
			return on
		}
		disturbed := w.undisturbed()
		disturbed.idle, disturbed.paused = hours(2, 20, 60, 400, 1500), hours(2, 20, 60, 140)
		disturbed.away, disturbed.silent, disturbed.restart = hours(2, 20, 60, 140, 400, 1500), hours(2, 20, 60, 400, 1500), w.restart
		first := slices.Index(w.outage[w.install:], true)
		if seed%2 == 0 && first >= 0 { // an absence that begins in an outage
			for i := w.install + first + 1; i < min(w.install+first+200, len(w.h.RPS)); i++ {
				disturbed.away[i] = true
			}
			disturbed.idle[w.install+first], disturbed.away[w.install+first] = true, false
		}
		wrong, forgets := make([]bool, len(w.h.RPS)), make([]bool, len(w.h.RPS))
		if first < 0 { // an outage would be written down at a wrong time, or forgotten
			wrong, forgets = hours(3, 1, 30, 300, 1500), hours(4, 1)
			for i, is := range wrong { // the service answers no clock that is wrong
				disturbed.silent[i] = disturbed.silent[i] || is
			}
		}
		one, other := w.undisturbed().twin(), disturbed.twin()
		ahead, i := time.Duration(0), 0
		other.r.Clock = func() time.Time { return withMonotonic(other.now.Add(ahead), time.Duration(i)*time.Minute) }
		for i = w.install; i < len(w.h.RPS); i++ {
			if !wrong[i] {
				ahead = 0
			} else if ahead == 0 {
				ahead = time.Duration([]int{-3000, -200, -20, 20, 200, 3000}[rng.Intn(6)]) * time.Minute
				seen["a wrong clock"]++
			}
			if forgets[i] {
				other.r.of("shop/web").central, other.a.Status.CentralForecast = nil, nil
				seen["everything forgotten"]++
			}
			one.minute(i)
			if other.minute(i); i%360 != 10 || disturbed.away[i] || wrong[i] || !other.replayedToday() {
				continue
			}
			a, b, midnight := ruledReplayed(one.evidence()), ruledReplayed(other.evidence()), one.now.Truncate(24*time.Hour).Unix()
			saw, knows := ruledSpans(a.outages).before(midnight), ruledSpans(b.outages).before(midnight)
			outages, same := "the same outages", slices.Equal(saw, knows)
			if !same {
				outages = "an absence that is taken for an outage"
			}
			if slices.ContainsFunc(saw, func(o [2]int64) bool { return !slices.Equal(knows, knows.with(o[0], o[1])) }) {
				seen["an outage that it did not see"]++
				continue
			}
			if same && !slices.Equal(publishedDays(a.days), publishedDays(b.days)) {
				t.Fatalf("seed %d at %s, saved, extra and measured, and with the hours missed:%s", seed, one.now, table(a, b))
			}
			for _, price := range ruledPrices(one.now, a, b) {
				use, reason, detail := a.verdict(one.now, price)
				nearly, _, _ := a.verdict(one.now, price+price/10+1)
				with, reason2, detail2 := b.verdict(other.now, price)
				if with && !use && !nearly || same && (reason != reason2 || detail != detail2) {
					t.Fatalf("seed %d at %s, price %d, %s: %s (%s), with the hours missed %s (%s):%s", seed, one.now, price, outages, reason, detail, reason2,
						detail2, table(a, b))
				}
				seen[fmt.Sprintf("%s: allowed %v, with the hours missed %v", outages, use, with)]++
			}
		}
	}
	ruledHappened(t, worlds, seen, map[string]int{"a wrong clock": 10, "everything forgotten": 10, "an outage that it did not see": 1,
		"the same outages: allowed true, with the hours missed true": 300, "the same outages: allowed false, with the hours missed false": 300,
		"an absence that is taken for an outage: allowed true, with the hours missed true":   50,
		"an absence that is taken for an outage: allowed true, with the hours missed false":  20,
		"an absence that is taken for an outage: allowed false, with the hours missed false": 50})
}

// To know of its outages can only keep the forecast out. Two operators watch the same workload with the same recording, and only one of them sees
// them: some have a low rate, in others the pods that were left serve everything. To the one that sees them each number of each day is the same or
// worse, and whenever it allows the forecast, at whatever price, so does the other.
func TestAnOutageCanOnlyKeepTheForecastOut(t *testing.T) {
	calculates(t)
	const worlds = 8
	seen := map[string]int{}
	for _, seed := range twinSeeds(worlds) {
		w := newTwinWorld(seed/4*8 + 4 + seed%4) // one of those with outages
		if seed%2 == 0 {
			w.h = recordedDemand(historyT0, twinPast+twinDays, []int{twinPast + 2, never}[seed/2%2], false)
		}
		seeing := w.undisturbed()
		blind := *seeing
		blind.outage = make([]bool, len(w.h.RPS))
		one, other := blind.twin(), seeing.twin()
		for i := w.install; i < len(w.h.RPS); i++ {
			one.minute(i)
			if other.minute(i); i%1440 != 30 || !other.replayedToday() {
				continue
			}
			a, b := ruledReplayed(one.evidence()), ruledReplayed(other.evidence())
			for _, d := range a.days {
				if r := recordOf(b.days, d.date); r.saved > d.saved || r.extra < d.extra || r.measured > d.measured || r.forecast > d.forecast ||
					r.replicaTime > d.replicaTime {
					t.Fatalf("seed %d at %s, %s: %+v, with its outages %+v", seed, one.now, d.date, d.centralRecord, r)
				} else if r.measured < d.measured {
					seen["a day with an outage"]++
				}
			}
			for _, price := range ruledPrices(one.now, a, b) {
				without, _, _ := a.verdict(one.now, price)
				with, _, _ := b.verdict(other.now, price)
				if with && !without {
					t.Fatalf("seed %d at %s, price %d: only the outages allow the forecast (without them, with them):%s", seed, one.now, price, table(a, b))
				}
				seen[fmt.Sprintf("a low rate %v: without %v, with %v", seed%2 == 1, without, with)]++
			}
		}
	}
	for _, low := range []string{"a low rate true: ", "a low rate false: "} {
		ruledHappened(t, worlds, seen, map[string]int{"a day with an outage": 50, low + "without true, with true": 30, low + "without true, with false": 20,
			low + "without false, with false": 30})
	}
}

// Section 5 of docs/predictive-scaling.md prints the days with one command, yesterday and today as the operator saw them itself with the same one for
// "live", and says in words how to add them up. Whoever does that when the replay of today is there finds what the operator decides, whatever happened to these
// days, and at every price: nothing else of the status is needed.
func TestTheSumInTheGuideIsTheVerdict(t *testing.T) {
	calculates(t)
	guide, err := os.ReadFile("../../docs/predictive-scaling.md")
	if err != nil {
		t.Fatal(err)
	}
	command := regexp.MustCompile(`(?m) -o jsonpath='(\{range \.status\.centralForecast\.days.*)'$`).FindSubmatch(guide)
	if command == nil {
		t.Fatal("no command in the guide prints the days")
	}
	printed := regexp.MustCompile(`^(\S+) saved=(-?\d+) extra=(-?\d+) measured=(\d+) forecast=(\d+) pods=(\d+)$`)
	print := func(st *autoscalerv1alpha1.CentralForecastStatus, list string) (lines [][]string) {
		var object map[string]any
		raw, _ := json.Marshal(autoscalerv1alpha1.PredictiveAutoscaler{Status: autoscalerv1alpha1.PredictiveAutoscalerStatus{CentralForecast: st}})
		var out bytes.Buffer
		path := jsonpath.New(list).AllowMissingKeys(true) // as kubectl does; it can be executed once
		if err := errors.Join(json.Unmarshal(raw, &object), path.Parse(strings.Replace(string(command[1]), ".days[", "."+list+"[", 1)),
			path.Execute(&out, object)); err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.FieldsFunc(out.String(), func(r rune) bool { return r == '\n' }) {
			m := printed.FindStringSubmatch(line)
			if m == nil {
				t.Fatalf("%q", line)
			}
			lines = append(lines, m)
		}
		return lines
	}
	seen := map[string]int{}
	sum := func(days, live [][]string, yesterday, today string, price float64) string {
		n := func(m []string, i int) float64 { v, _ := strconv.ParseFloat(m[i], 64); return v }
		tooMuch := func(m []string) bool { return n(m, 3)-price*n(m, 2) > n(m, 6)/100 }
		saved, extra, evidence, known, much, itself, soFar, pods := 0.0, 0.0, 0, false, false, false, 0.0, 0.0
		for _, m := range days {
			counts, lost := n(m, 4) >= 77760 && n(m, 5) >= 43200, n(m, 3) > price*n(m, 2)
			if counts {
				evidence++
			}
			if counts || lost {
				saved, extra = saved+n(m, 2), extra+n(m, 3)
			}
			if lost && !counts {
				seen["a loss on a day that does not count otherwise"]++
			}
			if m[1] == yesterday {
				known, much, pods = n(m, 4) >= 77760, tooMuch(m), n(m, 6)
			}
		}
		for _, m := range live {
			itself = itself || m[1] == yesterday && n(m, 4) >= 77760 && tooMuch(m)
			if m[1] == today {
				soFar = n(m, 3) - price*n(m, 2)
			}
		}
		switch {
		case evidence < 3 || !known:
			return "EvidenceCollecting"
		case price*saved <= extra || much:
			return "NoNetBenefit"
		case itself:
			seen["only what the operator saw itself keeps the forecast out"]++
			return "NoNetBenefit"
		case 100*soFar > 5*pods:
			seen["only what today has cost keeps the forecast out"]++
			return "NoNetBenefit"
		}
		return "NetBenefit"
	}
	const worlds = 8
	for _, seed := range twinSeeds(worlds) {
		w := newTwinWorld(seed/4*8 + 4 + seed%4) // one of those with outages
		v := w.twin()
		for i := w.install; i < len(w.h.RPS); i++ {
			if v.minute(i); w.away[i] || i%120 != 30 || !v.replayedToday() {
				continue
			}
			yesterday, today, own, much := utcDate(v.now.AddDate(0, 0, -1)), utcDate(v.now), *v.evidence(), *v.evidence()
			own.live = []centralDay{{yesterday, centralRecord{extra: 4321, measured: 77760, forecast: 77760, replicaTime: 432000}}} // just more than 1 %
			much.live = []centralDay{{today, centralRecord{extra: math.Floor(recordOf(much.days, yesterday).replicaTime/20) + float64(i/120%2), measured: 3600}}}
			for _, e := range []*centralEvidence{v.evidence(), &own, &much} {
				st := e.status(false, "", "")
				days, live := print(st, "days"), print(st, "live")
				for _, price := range ruledPrices(v.now, ruledReplayed(e)) {
					_, want, _ := e.verdict(v.now, price)
					if got := sum(days, live, yesterday, today, float64(price)); got != want {
						t.Fatalf("seed %d at %s, price %d: by the guide %s, the operator says %s: %+v, live %+v", seed, v.now, price, got, want, e.days, e.live)
					}
					seen[want]++
				}
			}
		}
	}
	ruledHappened(t, worlds, seen, map[string]int{"NetBenefit": 1000, "NoNetBenefit": 1000, "EvidenceCollecting": 100,
		"a loss on a day that does not count otherwise": 1000, "only what the operator saw itself keeps the forecast out": 1000,
		"only what today has cost keeps the forecast out": 1000})
}

// What the operator keeps under an autoscaler's name has to know whose it is, for another object may have that name by now. A map that is
// not listed here needs an answer to that question first: the evidence for the central forecast had none.
func TestWhatIsKeptUnderANameKnowsWhoseItIs(t *testing.T) {
	kept := map[string]string{
		"memories":                "see its fields",
		"memories.uid":            "says whose all of these are: with another one they are forgotten (ofObject)",
		"memories.central":        "begins again for another autoscaler (evidenceOf)",
		"memories.scale":          "begins again for another autoscaler or target",
		"memories.prediction":     "is bound to the autoscaler, the target and the signal (forecastBinding)",
		"memories.v2":             "is bound to the request, which names the autoscaler and the target (v2Binding.key)",
		"memories.startup":        "is about the pods of one ReplicaSet, whoever scales it, and begins again for another one",
		"memories.lastReconcile":  "only spaces reconciles",
		"memories.v2LastOrigin":   "only spaces reconciles",
		"memories.retryAt":        "only spaces reconciles",
		"memories.askAgain":       "is asked only to hear whether the store answers",
		"memories.usualAt":        "only spaces reconciles",
		"memories.limitedEventAt": "only spaces events",
		"forecastWait.keys":       "only spaces requests",
		"metricsWait.keys":        "only spaces requests",
		"historyWait.keys":        "only spaces requests",
		"busy.since":              "is there only while a reconcile for the name runs, and never two of them run",
	}
	var walk func(prefix string, typ reflect.Type)
	walk = func(prefix string, typ reflect.Type) {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			switch name := prefix + f.Name; {
			case (f.Type.Kind() == reflect.Map || typ == reflect.TypeFor[memory]()) && kept[name] == "":
				t.Errorf("%s: what does it do when another object has the name?", name)
			case typ == reflect.TypeFor[memory]():
				delete(kept, name)
			case f.Type.Kind() == reflect.Map:
				delete(kept, name)
				if f.Type.Elem() == reflect.TypeFor[*memory]() {
					walk(name+".", reflect.TypeFor[memory]())
				}
			case f.Type.Kind() == reflect.Struct && f.Type.PkgPath() == typ.PkgPath():
				walk(name+".", f.Type)
			}
		}
	}
	walk("", reflect.TypeFor[PredictiveAutoscalerReconciler]())
	if len(kept) > 0 {
		t.Errorf("not there any more: %v", kept)
	}
}

// What an evidence remembers is either published, or a restart may lose it, for the reason that is given here. A field that is in neither
// list needs an answer to that question first: twice a restart had changed a verdict through one that nobody had asked it of.
// And what is published is there again after a restart: another process publishes the same.
func TestWhatTheEvidenceRemembersIsPublished(t *testing.T) {
	published := map[reflect.Type][]string{
		reflect.TypeFor[centralEvidence](): {"basis", "report", "days", "live", "outages", "jumped", "fleets", "last", "served", "outage"},
		reflect.TypeFor[centralDay]():      {"date", "centralRecord"},
		reflect.TypeFor[centralRecord]():   {"saved", "extra", "measured", "forecast", "replicaTime"},
		reflect.TypeFor[shadowPair]():      {"without", "with"},
		reflect.TypeFor[shadowFleet]():     {"count"},
		reflect.TypeFor[timeSpan]():        {"from", "until"},
	}
	lost := map[string]string{
		"centralEvidence.uid":     "it is the object's own",
		"centralEvidence.asked":   "a restart may ask for the recorded demand once more",
		"centralEvidence.retry":   "so it may after a failure",
		"centralEvidence.note":    "the next decision says what is due then",
		"centralEvidence.process": "another process is another one: the status names the one that has published it",
		"centralEvidence.clock":   "after a restart the pods start anew as they do on a clock that was set, and one far behind the last look has jumped",
		"centralEvidence.decided": "the time over a restart is not compared",
		"centralRecord.shortage":  "it is the report's",
		"shadowPair.hadForecast":  "the time over a restart is not compared",
		"shadowPair.leave":        "it is the report's: live the target itself is there",
		"shadowPair.measured":     "nobody knows which pods of the two were starting, as after a long time without a rate",
		"shadowFleet.ready":       "all pods are, but for those that the fleet with the forecast has more: they start anew",
		"shadowFleet.starting":    "the same",
		"shadowFleet.state":       "both fleets wait a new window before they remove a pod",
	}
	for typ, names := range published {
		for i := 0; i < typ.NumField(); i++ {
			name := typ.Name() + "." + typ.Field(i).Name
			if slices.Contains(names, typ.Field(i).Name) == (lost[name] != "") {
				t.Errorf("%s: is it published, or why may a restart lose it?", name)
			}
			delete(lost, name)
		}
	}
	if len(lost) > 0 {
		t.Errorf("not there any more: %v", lost)
	}

	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	at := func(minutes int) time.Time { return now.Add(time.Duration(minutes) * time.Minute) }
	e := &centralEvidence{process: "p", basis: "b", report: &autoscalerv1alpha1.CentralForecastHistory{From: metav1.NewTime(at(-9 * 1440)), To: metav1.NewTime(at(-700)),
		ShortageCost: 7, StartupDelaySeconds: 90, Summary: "s"}, last: at(1), served: 5, outage: true,
		fleets:  shadowPair{without: newShadowFleet(now, 3), with: newShadowFleet(now, 4)},
		outages: timeSpans{{at(-200), at(-190)}, {at(-20), at(1)}},
		jumped:  at(700),
		days:    []centralDay{{"2026-12-24", centralRecord{saved: -1, extra: 2, measured: 3, forecast: 4, replicaTime: 5}}},
		live:    []centralDay{{date: "2026-12-25", centralRecord: centralRecord{saved: 11.5, extra: -12.5, measured: 13, forecast: 14, replicaTime: 15.5}}}}
	first := e.status(true, "NetBenefit", "why")
	for i, v := 0, reflect.ValueOf(*first); i < v.NumField(); i++ {
		if v.Field(i).IsZero() {
			t.Errorf("%s says nothing", v.Type().Field(i).Name)
		}
	}
	// In whole numbers, rounded against the forecast.
	if got, want := first.Live, []autoscalerv1alpha1.CentralForecastDay{{Date: "2026-12-25", ShortageSavedSeconds: 11, ExtraReplicaSeconds: -12,
		MeasuredSeconds: 13, ForecastSeconds: 14, ReplicaSeconds: 15}}; !slices.Equal(got, want) {
		t.Errorf("%+v, want %+v", got, want)
	}
	var stored autoscalerv1alpha1.CentralForecastStatus
	text, err := json.Marshal(first)
	if err := errors.Join(err, json.Unmarshal(text, &stored)); err != nil {
		t.Fatal(err)
	}
	restarted := publishedEvidence(&stored, at(2))
	restarted.process = e.process // its own name is all that is new
	if again, _ := json.Marshal(restarted.status(true, "NetBenefit", "why")); !bytes.Equal(again, text) {
		t.Errorf("%s, after a restart\n%s", text, again)
	}
}

// A shop with the settings of docs/predictive-scaling.md needs 4.6 pods at night, and 9.3 from 06:00 to 22:00. Yesterday's rise foresees today's, and that
// pays on every day. On Sunday, 2026-12-06, a campaign brings a peak of twelve pods from 08:00 to 08:10. So on Monday from 07:50 on the forecast asks for two
// pods that nobody needs. One of them stays for the rest of the day: eleven pods are not reduced to ten while the demand is above nine tenths of ten.
func campaign() *centralHistory {
	h := &centralHistory{Start: historyT0, Interval: 60, LeadSeconds: 600} // Tuesday, 2026-12-01
	for i := range 7*1440 + 30 {
		pods, m := 4.6, i%1440
		if m >= 360 && m < 1320 {
			pods = 9.3
		}
		if i/1440 == 5 && m >= 480 && m < 490 {
			pods = 12
		}
		h.RPS = append(h.RPS, f64(pods*40))
	}
	h.Base = naiveBase(h, 120)
	return h
}

// Whatever keeps the operator from comparing the forty minutes in which the forecast asks for these pods, the recording has them, and the forecast is out on
// Tuesday. An operator that compared the rest of the day itself knew nothing of the pod that stayed.
func TestNoInterruptionHidesWhatAWrongForecastCost(t *testing.T) {
	const cost = 60 // a missing pod for a minute is as bad as a spare one for an hour
	h := campaign()
	for _, what := range []string{"", "the operator is away until midnight", "the operator is away", "the query is invalid", "there is no lead",
		"the metrics store does not answer the operator", "the forecasting service does not answer", "the operator restarts every minute"} {
		v := newEvidenceRun(time.Unix(h.Start, 0).UTC(), cost)
		v.p = policyParams{Min: 2, Max: 20, CapacityRPM: 2400, HeadroomPercent: 10, MaxExtraReplicas: 4, MaxExtraPercent: 100, DemandMemorySeconds: 600}
		v.startup, v.current = 120, 5
		for i := range h.RPS {
			v.now = time.Unix(h.Start+int64(i)*60, 0).UTC()
			v.podsNow = &podCount{ready: 5, current: 5} // Recommend mode: the target is what it is, and all of its pods are Ready
			rate, base := f64(*h.RPS[i]*60), h.Base[i]
			if m := i - 6*1440; m >= 465 && (m < 505 || what == "the operator is away until midnight" && m < 1440) {
				switch what {
				case "the operator is away", "the operator is away until midnight":
					continue
				case "the query is invalid":
					v.idle(false)
					continue
				case "there is no lead":
					v.skip(false)
					continue
				case "the metrics store does not answer the operator":
					rate = nil
				case "the forecasting service does not answer":
					base = nil
				case "the operator restarts every minute":
					v.restart()
				}
			}
			v.decide(rate, base, false)
			if e := v.evidence(); base != nil && (e.report == nil || utcDate(e.report.To.Time) != utcDate(v.now) && v.now.Unix()%86400 >= 300) {
				e.takeReplay(between(h, h.Start, v.now.Unix()-120).replay(centralRun{p: v.p, startup: 2 * time.Minute, period: 60, outages: e.outages}, cost))
			}
		}
		monday, own := recordOf(v.evidence().days, "2026-12-07"), recordOf(v.evidence().live, "2026-12-07")
		if got := v.verdict(); got != "NoNetBenefit" || monday.extra != 55320 || monday.saved != 540 {
			t.Errorf("%q: Monday is %+v, and Tuesday says %s", what, monday, got)
		}
		t.Logf("%q: Tuesday %s; the operator itself saw %.0f s of Monday: saved %.0f, extra %.0f", what, v.verdict(), own.measured, own.saved, own.extra)
	}
}
