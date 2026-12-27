package controllers

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Evidence from the recorded demand. The metrics store holds days of the workload's demand, often from before anybody asked for a
// central forecast. The forecasting service returns the recorded rates and, for every past grid origin, the central forecast it
// would have issued then (POST /v2/history). Nothing is decided there: replay lets two virtual fleets decide on both, on the
// recorded times, with the operator's own policy. A replayed day is what the operator would have measured had it been running.
//
// A replay cannot show failed or late requests, operator downtime or samples that had not settled yet, and it applies
// today's capacity, bounds and startup delay to every past day. The recorded demand is served traffic, selected by the
// query, so by the workload's name and not its UID. The low rate of an outage is recorded as low demand: the store does not
// say how many pods were Ready. Of the outages that the operator saw itself (centralEvidence.outages) replay takes account.

const (
	centralHistorySchema = "central-history/v1"
	// centralHistoryMinDays covers the current day, the week that is judged and the day before it: the seasonal-naive
	// forecast of a day is the demand of the day before it.
	centralHistoryMinDays = centralWindowDays + 2
	// Between two requests: ten minutes, doubled by every further failure in a row up to two hours.
	centralHistoryRetry    = 10 * time.Minute
	centralHistoryMaxRetry = 2 * time.Hour
	// centralHistoryMargin after the settlement time of midnight's sample every answer ends in the new day, on any grid.
	centralHistoryMargin = 3 * time.Minute
	centralHistoryBytes  = 4 << 20 // 28 days at 60 s stay below 2 MiB

	centralNoReplay = "no replay of the recorded demand: " // begins every reason
)

// centralHistory is a POST /v2/history answer (ForecastService.history in ml-engine/forecasting/service.py). Point i is
// the grid time Start + i*Interval: RPS is the rate recorded for it, Base the central forecast issued at it (nil: none).
type centralHistory struct {
	Schema         string     `json:"schema"`
	AutoscalerUID  string     `json:"autoscaler_uid"`
	Generation     int64      `json:"autoscaler_generation"`
	TargetUID      string     `json:"target_uid"`
	QuerySHA256    string     `json:"metric_query_sha256"`
	SettingsSHA256 string     `json:"settings_sha256"`
	LeadSeconds    int64      `json:"lead_seconds"`
	Interval       int64      `json:"sample_interval_seconds"`
	ModelRecipe    string     `json:"model_recipe"`
	Start          int64      `json:"start"`
	RPS            []*float64 `json:"rps"`
	Base           []*float64 `json:"base_window_max_rps"`
}

// decodeCentralHistory accepts only the history that was asked for: the request's identity, settings and lead, forecasts
// of the model (its recipe) whose live forecast the evidence is about, on the grid, historyDays long and ending at the
// newest settled point.
func decodeCentralHistory(raw []byte, b v2Binding, recipe string) (*centralHistory, error) {
	h := &centralHistory{}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(h); err != nil {
		return nil, fmt.Errorf("%w: %v", errV2Refused, err)
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: data after the history", errV2Refused)
	}
	s, n := b.Settings, int64(len(h.RPS))
	if h.Schema != centralHistorySchema || h.ModelRecipe != recipe || h.AutoscalerUID != b.AutoscalerUID ||
		h.Generation != b.Generation || h.TargetUID != b.TargetUID || h.QuerySHA256 != b.QuerySHA ||
		h.SettingsSHA256 != b.SettingsSHA || h.LeadSeconds != int64(b.Lead.Seconds) || h.Interval != s.SampleIntervalSeconds {
		return nil, fmt.Errorf("%w: the history does not echo the request", errV2Refused)
	}
	end := h.Start + (n-1)*h.Interval
	if n != s.HistoryDays*86400/h.Interval || int64(len(h.Base)) != n || h.Start%h.Interval != 0 || end > b.Origin ||
		end < b.Origin-s.SettlementSeconds-2*h.Interval {
		return nil, fmt.Errorf("%w: the history is not the grid of the last %d days", errV2Refused, s.HistoryDays)
	}
	for i := range h.RPS {
		if (h.RPS[i] != nil && *h.RPS[i] < 0) || (h.Base[i] != nil && *h.Base[i] < 0) {
			return nil, fmt.Errorf("%w: a negative rate", errV2Refused)
		}
	}
	return h, nil
}

// centralRun is one way to replay a recording: with this policy, and without a rate in the outages. For the evidence each forecast is used
// (allowed is nil). In the report the fleet with the forecast stands for the target: allowed says whether the decision at a point of the recording
// may use its forecast, and without one the pods that a forecast has added leave.
type centralRun struct {
	p       policyParams
	startup time.Duration
	period  int64 // seconds between two decisions
	outages timeSpans
	allowed func(point int, at time.Time) bool
}

// run lets both fleets decide on the recorded times as they do live (step). It returns the UTC days of their comparison and, for the decision at each
// point of the recording, what is known then of the day that has begun. The fleets start at the first
// midnight of the recording, with minReplicas, and there is a forecast from the second one on. The day before the first midnight is recorded only from
// the minute on in which the recording was asked for. Forecasts from it would make the evidence depend on that minute, for a pod that one of them adds
// can stay for good (headroomPercent). In nine days or more (centralHistoryMinDays) the first day is over before the week that is judged begins.
func (h *centralHistory) run(c centralRun) (days []centralDay, today []centralRecord) {
	now := time.Unix((h.Start+86399)/86400*86400, 0).UTC()
	first := now.Unix()
	second := first + 86400
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	fleets := shadowPair{without: newShadowFleet(now, c.p.Min), with: newShadowFleet(now, c.p.Min), asTarget: c.allowed != nil}
	today = make([]centralRecord, len(h.RPS))
	for i := range h.RPS {
		t := h.Start + int64(i)*h.Interval
		if t < first || t%c.period != 0 {
			continue
		}
		last := now
		now = time.Unix(t, 0).UTC()
		var rpm, forecast *float64
		if h.RPS[i] != nil {
			v := *h.RPS[i] * 60
			rpm = &v
		}
		counts := rpm != nil
		for _, o := range c.outages {
			if o.from.Before(now) && o.until.After(last) {
				if counts = false; o.until.After(now) {
					rpm = nil
				}
			}
		}
		if rpm != nil {
			fleets.resume(now, c.startup)
		}
		if counts && last.Before(now) && t%86400 != 0 { // the rate at midnight says nothing about the day before (step)
			if n := len(days); n == 0 || days[n-1].date != utcDate(now) {
				days = append(days, centralDay{date: utcDate(now)})
			}
			days[len(days)-1].add(fleets.pass(last, now, rpm, c.p))
		}
		today[i] = recordOf(days, utcDate(now))
		if (c.allowed == nil || c.allowed(i, now)) && t >= second { // asked for the first day, too: the report has its verdict
			forecast = h.Base[i]
		}
		fleets.decide(r, c.p, c.startup, rpm, forecast)
	}
	return days, today
}

// worse is the record of a day as it was replayed without its outages, beside that of the same day with them: the smaller saving and the
// larger cost.
func (c centralRecord) worse(all centralRecord) centralRecord {
	c.saved, c.extra, c.replicaTime = min(c.saved, all.saved), max(c.extra, all.extra), min(c.replicaTime, all.replicaTime)
	return c
}

// replay is what the operator would have compared had it run since the beginning of the recording, per UTC day and in whole numbers, and the
// report: the policy without a forecast beside the target with it. That one uses the forecast only on the days the verdict, taken from earlier
// days alone, allows, and on these not while it has cost too much since midnight (overspent).
// What is recorded in an outage that the operator saw can only keep the forecast out. The low rate may hide what the forecast lost, and
// the fleets that it shrinks are short when the pods are back, which looks like something that the forecast saved. So the days are
// replayed without and with the rates of the outages, and of each day the smaller saving and the larger cost of the two count.
func (h *centralHistory) replay(c centralRun, cost int32) ([]centralDay, *autoscalerv1alpha1.CentralForecastHistory) {
	c.allowed = nil
	days, today := h.run(c) // the operator's own comparison has no rate in an outage either
	if len(c.outages) > 0 {
		left, all := days, c
		all.outages = nil
		days, _ = h.run(all)
		for i, d := range days { // nothing is left of a day that was an outage from its beginning to its end
			days[i].centralRecord = recordOf(left, d.date).worse(d.centralRecord)
		}
	}
	for i, d := range days {
		days[i].centralRecord = d.whole()
	}
	past := &centralEvidence{days: days}
	reasons := map[string]string{} // per UTC day
	c.allowed = func(point int, at time.Time) bool {
		date, yesterday := utcDate(at), recordOf(days, utcDate(at.AddDate(0, 0, -1)))
		if reasons[date] == "" {
			_, reasons[date], _ = past.judge(at, cost)
		}
		return reasons[date] == "NetBenefit" && !today[point].whole().overspent(cost, yesterday.replicaTime)
	}
	gated, _ := h.run(c)

	rep := &autoscalerv1alpha1.CentralForecastHistory{ShortageCost: cost, StartupDelaySeconds: int32(c.startup / time.Second)}
	for i := range h.RPS {
		t := h.Start + int64(i)*h.Interval
		if t%c.period != 0 {
			continue
		}
		if rep.To = metav1.NewTime(time.Unix(t, 0).UTC()); h.RPS[i] != nil && rep.From.IsZero() {
			rep.From = rep.To
		}
	}
	if rep.From.IsZero() { // no rate at all; the API server refuses a report without it
		rep.From = rep.To
	}
	last, known := utcDate(rep.To.Time), 0 // the recording ends in it: it is not over
	for _, d := range days {
		if d.date != last && d.known() {
			known++
		}
	}
	round := func(v float64) int64 { return int64(math.Round(v)) }
	var judged []judgedDay
	for _, d := range gated {
		g := d.centralRecord
		if d.date != last {
			judged = append(judged, judgedDay{d.date, reasons[d.date], recordOf(days, d.date), g})
		}
		rep.Days = append(rep.Days, autoscalerv1alpha1.CentralForecastHistoryDay{Date: d.date, Reason: reasons[d.date],
			MeasuredSeconds: round(g.measured), ForecastUsedSeconds: round(g.forecast),
			ShortageSeconds: round(g.shortage), ShortageWithForecastSeconds: round(g.shortage - g.saved),
			ReplicaSeconds: round(g.replicaTime), ReplicaWithForecastSeconds: round(g.replicaTime + g.extra)})
	}
	rep.Summary = historySummary(judged, known, int64(len(h.RPS))*h.Interval/86400)
	return days, rep
}

// judgedDay is one UTC day of the report: the evidence, whose second fleet always uses the forecast, the target, which uses
// it only while the evidence and the limit of the day allow it, and the verdict that held on the day.
type judgedDay struct {
	date, reason    string
	evidence, gated centralRecord
}

// historySummary adds up the days that were judged, of the days that are over. known counts the known ones among the last
// window days. The break-even price is the evidence's, whose fleet used the forecast on every day: it does not depend on the
// shortageCost the days were judged at.
func historySummary(days []judgedDay, known int, window int64) string {
	var gated, always centralRecord
	judged, allowed, last := 0, 0, ""
	for _, d := range days {
		if d.reason == "EvidenceCollecting" || !d.gated.known() {
			continue
		}
		judged++
		if d.reason == "NetBenefit" {
			allowed++
		}
		last = d.date
		gated.add(d.gated)
		always.add(d.evidence)
	}
	if judged == 0 {
		return fmt.Sprintf("too little to judge: %d of the last %d UTC days were measured for at least 90 %%, without the outages; a day "+
			"is judged after %d as evidence, each with a forecast for at least half of it, which comes from the same hours of the day before",
			known, window, centralEvidenceDays)
	}
	text := fmt.Sprintf("%d judged day%s up to %s: the forecast would have been allowed on %d; shortage %.0f -> %.0f "+
		"replica-minutes, replica-time %+.1f %%", judged, map[bool]string{false: "s"}[judged == 1], last, allowed,
		gated.shortage/60, (gated.shortage-gated.saved)/60, 100*gated.extra/gated.replicaTime)
	if always.saved > 0 {
		// The smallest price the verdict's strict comparison accepts.
		text += fmt.Sprintf("; used on every judged day it would have paid from a shortageCost of %.0f on",
			math.Max(1, math.Floor(always.extra/always.saved)+1))
	}
	return text
}

// takeReplay makes the complete days of the week before the end of a replay the evidence. Nothing of an earlier one stays.
func (e *centralEvidence) takeReplay(days []centralDay, report *autoscalerv1alpha1.CentralForecastHistory) {
	to := report.To.UTC()
	today, week := utcDate(to), utcDate(to.AddDate(0, 0, -centralWindowDays))
	e.report = report
	e.days = slices.DeleteFunc(slices.Clone(days), func(d centralDay) bool { return d.date < week || d.date >= today })
}

// --- the query ------------------------------------------------------------------------------------------------------

// A replay needs a query that, asked for a range, gives at each step what an instant query at that step gave. In both
// stores that excludes later samples ("@", a negative offset, smoothed, the range_* functions, an aggregate that ranks
// series over the whole range) and what depends on the range query's step (rate(m), [5i], [1h:]). VictoriaMetrics alone
// takes three more of the latter: an offset of a whole expression, a window without a step behind one (rate(m[1m])[1h]),
// and a window of only a part of what a function over time is asked for (rate(m[1m] + n)). Stores and versions keep adding
// functions and modifiers, so these lists say what is known to hold in Prometheus and VictoriaMetrics alike, and everything
// else is refused. scalar() is not on them: VictoriaMetrics drops it when any later step has a second series. Neither are
// delta() and idelta(): they are for gauges, and take the restart of a counter for a fall. lifetime() is VictoriaMetrics'
// alone, for the documented query; Prometheus refuses it.
//
// One difference stays, whatever the query is: while a gap in the samples lies in a window, VictoriaMetrics may take another
// sample from before it for a range than for an instant query. So for a minute or two after a gap rate(m[2m]) is another
// number. Prometheus answers both alike. (increase() would have the whole change of a long gap on the first steps after it
// if the service did not ask with max_lookback: forecasting/history.py.)
var (
	promAtOnce = []string{"sum", "avg", "min", "max", "count", "group", "stddev", "stdvar", "quantile", "topk", "bottomk",
		"label_replace", "label_join", "round", "abs", "ceil", "floor", "clamp", "clamp_min", "clamp_max",
		"histogram_quantile", "vector"}
	promOverTime = []string{"rate", "irate", "increase", "resets", "changes", "sum_over_time", "avg_over_time",
		"min_over_time", "max_over_time", "last_over_time", "count_over_time", "quantile_over_time", "present_over_time",
		"lifetime"}
	promSetOperator = []string{"or", "and", "unless"}
)

const (
	promString = `"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|` + "`[^`]*`"
	promLabels = `\s*\([\w\s,.:]*\)`
	promSpan   = `(?:[0-9.]+(?:ms|[smhdwy])?)+`
	promAgo    = `(?:\s*\boffset\s+` + promSpan + `\b)?`
)

var (
	// The groups: 1 ends an expression (a string, label matchers, a number, an aggregate's grouping), 2 needs one after it
	// (an operator, a vector matching clause), 3 a window, 4 a parenthesis, 5 a word. An offset into the past belongs to the
	// selector or window before it.
	promToken = regexp.MustCompile(`(?is)^\s*(?:` +
		`(` + promString + `|\{(?:` + promString + `|[^"'{}#` + "`" + `])*\}` + promAgo + `|[0-9.]+(?:e[-+]?[0-9]+)?|(?:by|without)` + promLabels + `)` +
		`|((?:on|ignoring)` + promLabels + `(?:\s*group_(?:left|right)\b(?:` + promLabels + `)?)?|[-+*/%^=!<>,](?:\s*bool\b)?)` +
		`|(\[[^\]]*\])` + promAgo + `|([()])|([a-z_:][\w:.]*)` + promAgo + `)`)
	promWindow = regexp.MustCompile(`^\[\s*` + promSpan + `\s*(?::\s*` + promSpan + `\s*)?\]$`)
	promCall   = regexp.MustCompile(`(?is)^\s*(?:by\s*|without\s*)?\(`)
)

// notReplayable is the first word of the query that is not known to be replayable, "" when there is none.
func notReplayable(q string) string {
	type call struct {
		overTime string // the function over time whose parenthesis it is, or ""
		window   bool   // its window has come
	}
	var open []call
	overTime, ended, selector := "", false, false // selector: the last token was a bare one, and a window may follow without a step
	for strings.TrimSpace(q) != "" {
		m := promToken.FindStringSubmatch(q)
		if m == nil {
			return string([]rune(strings.TrimSpace(q))[0])
		}
		q = q[len(m[0]):]
		token, word, n, in, bare := strings.TrimSpace(m[0]), strings.ToLower(m[5]), len(open), call{}, selector
		if selector = false; n > 0 {
			in = open[n-1]
		}
		switch {
		case in.overTime != "" && (m[2] != "" && (m[2] != "," || in.window) || ended && slices.Contains(promSetOperator, word)):
			return token + " inside " + in.overTime + "()" // the window is then one operand's
		case m[1] != "" || m[2] != "":
			ended, selector = m[1] != "", strings.HasSuffix(m[1], "}")
		case m[3] != "":
			if in.overTime == "" || in.window || !promWindow.MatchString(m[3]) || !bare && !strings.Contains(m[3], ":") {
				return m[3]
			}
			open[n-1].window, ended = true, true
		case m[4] == "(":
			open, overTime, ended = append(open, call{overTime: overTime}), "", false
		case m[4] == ")" && n > 0 && (in.overTime == "" || in.window):
			open, ended = open[:n-1], true
		case m[4] == ")" && n > 0:
			return in.overTime + "() without a range"
		case m[4] == ")":
			return ")"
		case ended && slices.Contains(promSetOperator, word):
			ended = false
		case ended: // a word right after an expression modifies it
			return m[5]
		case promCall.MatchString(q):
			if slices.Contains(promOverTime, word) {
				overTime = word
			} else if !slices.Contains(promAtOnce, word) {
				return m[5]
			}
		default: // a metric
			ended, selector = true, token == m[5]
		}
	}
	return ""
}

// --- asking ---------------------------------------------------------------------------------------------------------

// replayRefusal is why no history is asked for with these settings and this query, "" when it is. Asking could only
// repeat the answer, so the text says what to change.
func replayRefusal(s v2Settings, query string) string {
	switch word := notReplayable(query); {
	case !slices.Equal(s.Families, []string{"seasonalNaive"}): // a fitted model would need the fits of the past days
		return "only the seasonal-naive forecast can be replayed: set spec.prediction.families to [seasonalNaive]"
	case s.HistoryDays < centralHistoryMinDays:
		return fmt.Sprintf("spec.prediction.historyDays is %d and a replay needs at least %d: the week that is judged, the day before "+
			"it and the current one", s.HistoryDays, centralHistoryMinDays)
	case word != "":
		return fmt.Sprintf("the query uses %q, which is not known to give for a past time what it gave then", word)
	}
	return ""
}

// historyProblem names a failed request by its class: the service's own text never reaches the status.
func historyProblem(err error) string {
	var refused *forecastRefusedError
	switch {
	case stderrors.As(err, &refused) && refused.status == http.StatusNotFound:
		return "the forecasting service is older than the operator"
	case stderrors.Is(err, errNotAsked):
		return "the time a decision may wait for the forecasting service was used up"
	case timeoutError(err):
		return "the forecasting service did not answer in time"
	}
	return v2FailureReason(err)
}

// nextHistoryTry is when a request that failed at asked is repeated, for the message.
func nextHistoryTry(asked time.Time, retry time.Duration) string {
	return asked.Add(retry).UTC().Format("15:04") + " UTC"
}

// replayDue says whether the recorded demand is asked for after this decision: for new evidence, once every UTC day (from 00:05 on with the default
// settlement: a recorded day is complete then) and for a new shortageCost, when there is a forecast.
func (e *centralEvidence) replayDue(now time.Time, out *v2Outcome, cost int32) bool {
	fresh := false
	if e.report != nil && e.report.ShortageCost == cost {
		to := utcDate(e.report.To.Time)
		fresh = to == utcDate(now) || to == utcDate(now.Add(-time.Duration(out.Settings.SettlementSeconds)*time.Second-centralHistoryMargin))
	}
	if fresh || out.Response == nil || now.Unix() < out.Response.DecisionOrigin || now.Sub(e.asked) < max(e.retry, centralHistoryRetry) {
		return false // not before the origin either: the clock went back since this decision began, and the recording would end after it
	}
	if p := out.startup.PendingSeconds; p != nil && *p >= out.Binding.Lead.StartupDelaySeconds {
		// The startup budget is the age of one slow start. It is no measure for the past days.
		e.note = fmt.Sprintf("the recorded demand is replayed when the pod that has been starting for %d s is Ready or gone", *p)
		return false
	}
	return true
}

// seedCentral asks for the recorded demand when it is due (replayDue) and replays it. It runs after the decision was applied, or its write has
// failed, and published, so that decision does not wait for it, and it draws on a wait allowance of its own, so it takes nothing from the one for
// forecasts. (The autoscalers behind it in the queue wait until it ends.) Whatever fails changes only the message, as long as the last verdict holds.
//
// The status that was published before has no days (centralOutcome.status). They come back here, the new ones or, without an answer, the old ones,
// beside the reason and the message of the last decision. The error is the one of this write, when it has something new. A process that is told to stop
// still publishes an answer that it has. One that ends while it asks leaves no days, however it ends, and the next process has no verdict until its own
// replay.
func (r *PredictiveAutoscalerReconciler) seedCentral(ctx context.Context, key string, a *autoscalerv1alpha1.PredictiveAutoscaler, out *v2Outcome) error {
	if out == nil || out.central == nil || !out.central.asking {
		return nil
	}
	s, e, now := out.Settings, out.central.evidence, r.now()
	h, err := r.fetchCentralHistory(ctx, key, *out.Binding, out.Response.ModelRecipe)
	if err != nil && ctx.Err() != nil {
		return nil // told to stop: nobody knows what the service would have said
	}
	again := "the next decision tries again" // nothing was sent
	switch {
	case err == nil:
		e.asked, e.retry = now, 0
	case !stderrors.Is(err, errNotAsked):
		e.asked, e.retry = now, min(max(2*e.retry, centralHistoryRetry), centralHistoryMaxRetry)
		again = "the next try is after " + nextHistoryTry(now, e.retry)
	}
	if err != nil {
		e.note = centralNoReplay + historyProblem(err) + "; " + again
		r.Log.Info("No replay of the recorded demand", "predictiveautoscaler", key, "error", conditionMessage(err.Error()))
	} else {
		e.takeReplay(h.replay(centralRun{p: *out.central.policy, startup: time.Duration(out.Binding.Lead.StartupDelaySeconds) * time.Second,
			period: v2DecisionInterval(time.Duration(s.UpdateIntervalSeconds)*time.Second, s.SampleIntervalSeconds), outages: e.outages},
			a.Spec.Behavior.CentralForecast.ShortageCost))
		e.note = ""
	}
	out.central.asking = false
	a.Status.CentralForecast = out.central.status()
	if refused := r.writeStatus(context.WithoutCancel(ctx), a); err == nil {
		return refused
	}
	return nil // the next decision publishes the old days, and that has time
}

func (r *PredictiveAutoscalerReconciler) fetchCentralHistory(ctx context.Context, key string, b v2Binding, recipe string) (*centralHistory, error) {
	body, err := json.Marshal(b.request())
	if err != nil {
		return nil, err
	}
	if r.historyWait.policy == nil {
		r.historyWait.policy = &historyWaitPolicy
	}
	fctx, answered, err := r.historyWait.bounded(ctx, key, "the forecasting service")
	if err != nil {
		return nil, err
	}
	raw, err := r.postV2(fctx, "/v2/history", body, centralHistoryBytes)
	if err = answered(err); err != nil {
		return nil, err
	}
	return decodeCentralHistory(raw, b, recipe)
}
