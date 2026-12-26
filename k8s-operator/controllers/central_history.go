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

// Evidence from history. The metrics store often holds days of the workload's demand before anybody asks for a central
// forecast, so its evidence (central_forecast.go) need not wait for days of its own. The forecasting service returns the
// recorded rates and, for every past grid origin, the central forecast it would have issued then (POST /v2/history).
// Nothing is decided there: replay feeds both through the live evidence's own step() and verdict() on the recorded
// times, so a replayed day is what the operator would have measured had it been running.
//
// A replay cannot show failed or late requests, operator downtime or samples that had not settled yet, and it applies
// today's capacity, bounds and startup delay to every past day. The recorded demand is served traffic, selected by the
// query, so by the workload's name and not its UID. The low rate of an outage is replayed as low demand: the store does not
// say how many pods were Ready, by which the live evidence leaves that time out (runCentral). So what the operator observed
// itself always comes first (takeHistory).

const (
	centralHistorySchema = "central-history/v1"
	// centralHistoryMinDays covers the current day, the evidence days that are needed and the day before those: the
	// seasonal-naive forecast of a day is the demand of the day before it.
	centralHistoryMinDays = centralEvidenceDays + 2
	// Between two requests: ten minutes, doubled by every further failure in a row up to two hours.
	centralHistoryRetry    = 10 * time.Minute
	centralHistoryMaxRetry = 2 * time.Hour
	// centralHistoryMargin after the settlement time of midnight's sample every answer ends in the new day, on any grid.
	centralHistoryMargin = 3 * time.Minute
	centralHistoryBytes  = 4 << 20 // 28 days at 60 s stay below 2 MiB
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

	begin time.Time // from when on the operator observed that day itself (zero: it did not), not a part of the answer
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

// replayedDay is one UTC day of a replay: the evidence, whose second fleet always uses the forecast, the policy that uses
// it only while the evidence allows it, and the verdict that held on the day.
type replayedDay struct {
	reason          string
	evidence, gated centralDay
}

// replay is the evidence an operator deciding every period seconds would hold had it run since the first recorded rate,
// and the report: per UTC day the policy without a forecast beside the one that uses it only on the days the verdict,
// taken from earlier days alone, allows.
func (h *centralHistory) replay(basis string, p policyParams, startup time.Duration, period int64, cost int32) (*centralEvidence, *autoscalerv1alpha1.CentralForecastHistory) {
	now := time.Unix(h.Start, 0).UTC()
	r := &PredictiveAutoscalerReconciler{Clock: func() time.Time { return now }}
	fresh := func() *centralEvidence {
		return &centralEvidence{basis: basis, without: newShadowFleet(now, p.Min), with: newShadowFleet(now, p.Min)}
	}
	e, gated := fresh(), fresh()
	var days []replayedDay // all of them: an evidence keeps the last eight
	recorded := map[string]int64{}
	first := centralDay{date: utcDate(h.begin)} // that day up to the first decision of the evidence
	from, warm, held := now, int64(math.MaxInt64), ""
	for i := range h.RPS {
		t := h.Start + int64(i)*h.Interval
		if t%period != 0 {
			continue
		}
		now = time.Unix(t, 0).UTC()
		var rpm, forecast *float64
		if h.RPS[i] != nil {
			v := *h.RPS[i] * 60
			rpm = &v
			recorded[utcDate(time.Unix(t-period, 0))] += period
			if warm == math.MaxInt64 {
				from, warm = now, t+86400
			}
		}
		e.step(r, p, startup, rpm, h.Base[i])
		allowed, reason, _ := e.verdict(now, cost)
		if allowed && rpm != nil {
			forecast = h.Base[i]
		}
		gated.step(r, p, startup, rpm, forecast)
		if t-period < warm {
			// The first recorded day has no day before it to forecast from: it is no evidence, it only brings the
			// virtual fleets into step with the demand, whatever count they started at.
			e.days, gated.days = nil, nil
		} else if n := len(e.days); rpm != nil && n > 0 { // the time since the last decision was scored: held was its verdict
			d := replayedDay{held, e.days[n-1], gated.days[n-1]}
			if k := len(days); k > 0 && days[k-1].gated.date == d.gated.date {
				days = days[:k-1]
			}
			days = append(days, d)
		}
		if d := e.entry(first.date); d != nil && !now.After(h.begin) {
			first = *d
		}
		held = reason
	}
	for i := range e.days {
		d := &e.days[i]
		whole := centralRecording{d.saved, d.extra, d.measured}
		if d.date == first.date {
			*d = first
		}
		d.history, d.recorded = d.measured, whole
	}
	rep := &autoscalerv1alpha1.CentralForecastHistory{From: metav1.NewTime(from), To: metav1.NewTime(now), ShortageCost: cost,
		StartupDelaySeconds: int32(startup / time.Second)}
	round := func(v float64) int64 { return int64(math.Round(v)) }
	for _, d := range days {
		g := d.gated
		rep.Days = append(rep.Days, autoscalerv1alpha1.CentralForecastHistoryDay{Date: g.date, Reason: d.reason,
			MeasuredSeconds: round(g.measured), ForecastUsedSeconds: round(g.forecastPresent),
			ShortageSeconds: round(g.shortage), ShortageWithForecastSeconds: round(g.shortage - g.saved),
			ReplicaSeconds: round(g.replicaTime), ReplicaWithForecastSeconds: round(g.replicaTime + g.extra)})
	}
	complete := 0
	for _, s := range recorded {
		if s >= centralMinMeasured {
			complete++
		}
	}
	rep.Summary = historySummary(days, complete, int64(len(h.RPS))*h.Interval/86400)
	return e, rep
}

// historySummary adds up the complete days that were judged. complete counts the complete recorded days among the last
// window ones. The break-even price is the evidence's, whose fleet used the forecast on every day: it does not depend on
// the shortageCost the days were judged at.
func historySummary(days []replayedDay, complete int, window int64) string {
	var gated, always centralDay
	judged, allowed := 0, 0
	for _, d := range days {
		if d.reason == "EvidenceCollecting" || d.gated.measured < centralMinMeasured {
			continue
		}
		judged++
		if d.reason == "NetBenefit" {
			allowed++
		}
		gated.date = d.gated.date
		gated.shortage, gated.saved = gated.shortage+d.gated.shortage, gated.saved+d.gated.saved
		gated.replicaTime, gated.extra = gated.replicaTime+d.gated.replicaTime, gated.extra+d.gated.extra
		e := d.evidence.whole() // as it is judged
		always.saved, always.extra = always.saved+e.saved, always.extra+e.extra
	}
	if judged == 0 {
		return fmt.Sprintf("too little recorded traffic: %d complete UTC days with data in the last %d days, and a day is judged from "+
			"%d on: one to look back on, %d as evidence, each with a forecast for at least half of it, and the day itself",
			complete, window, centralHistoryMinDays, centralEvidenceDays)
	}
	text := fmt.Sprintf("%d judged day%s up to %s: the forecast would have been allowed on %d; shortage %.0f -> %.0f "+
		"replica-minutes, replica-time %+.1f %%", judged, map[bool]string{false: "s"}[judged == 1], gated.date, allowed,
		gated.shortage/60, (gated.shortage-gated.saved)/60, 100*gated.extra/gated.replicaTime)
	if always.saved > 0 {
		// The smallest price the verdict's strict comparison accepts.
		text += fmt.Sprintf("; used on every judged day it would have paid from a shortageCost of %.0f on",
			math.Max(1, math.Floor(always.extra/always.saved)+1))
	}
	return text
}

// takeHistory puts the replayed days of s where the operator has no record of its own. What it observed stays, whether the day
// counts or not: the recording does not know that the forecast lost, that the pods were out or that nobody decided. So a day
// comes from the replay when nothing of it is live, and the day the evidence began on gets the part before that. Beside a live
// day that is over stands what the whole of it was in the first complete replay, for what was hidden from the operator (window).
// Replayed time is accounted for like observed time: until moves over it, and never back. Otherwise a clock that goes back into
// a replayed day would add to it.
func (e *centralEvidence) takeHistory(s *centralEvidence, now time.Time) {
	var days []centralDay
	for i := centralWindowDays; i >= 0; i-- {
		midnight := now.UTC().Truncate(24*time.Hour).AddDate(0, 0, -i)
		day := centralDay{date: utcDate(midnight)}
		if listed := e.entry(day.date); listed != nil {
			day = *listed
		}
		if replayed := s.entry(day.date); replayed != nil {
			switch {
			case !day.live() && replayed.measured > day.measured: // not listed, or a shorter replay
				day = centralDay{date: day.date, outage: day.outage}
				day.add(*replayed)
				// A day that is over is final, also when the replay ends within it.
				until := midnight.AddDate(0, 0, 1)
				if i == 0 { // the operator has just begun: its virtual fleets go on from the replayed ones
					e.without, e.with, until = s.without, s.with, s.until
				}
				if until.After(e.until) {
					e.until = until
				}
			case day.live() && day.history == 0 && day.date == utcDate(e.begin):
				day.add(*replayed)
			}
			if i > 0 && day.live() && replayed.recorded.measured > day.recorded.measured {
				day.recorded = replayed.recorded
			}
		}
		if day != (centralDay{date: day.date}) {
			days = append(days, day)
		}
	}
	e.days = days
}

// --- the query ------------------------------------------------------------------------------------------------------

// A replay needs a query that, asked for a range, gives at each step what an instant query at that step gave. In both
// stores that excludes later samples ("@", offset, smoothed, the range_* functions, an aggregate that ranks series over
// the whole range) and windows that depend on the range query's step (rate(m), [5i], [1h:]). Stores and versions keep
// adding functions and modifiers, so these lists say what is known to hold in Prometheus and VictoriaMetrics alike, and
// everything else is refused. scalar() is not on them: VictoriaMetrics drops it when any later step has a second series.
// Neither are delta() and idelta(): next to a gap in the samples VictoriaMetrics answers them differently for a range.
// increase() is on them because the service asks with max_lookback (forecasting/history.py): without it the whole change of a
// gap falls on the first steps after it. lifetime() is VictoriaMetrics' alone, for the documented query; Prometheus refuses it.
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
)

var (
	// The groups: 1 ends an expression (a string, label matchers, a number, an aggregate's grouping), 2 needs one after it
	// (an operator, a vector matching clause), 3 a window, 4 a parenthesis, 5 a word.
	promToken = regexp.MustCompile(`(?is)^\s*(?:` +
		`(` + promString + `|\{(?:` + promString + `|[^"'{}#` + "`" + `])*\}|[0-9.]+(?:e[-+]?[0-9]+)?|(?:by|without)` + promLabels + `)` +
		`|((?:on|ignoring)` + promLabels + `(?:\s*group_(?:left|right)\b(?:` + promLabels + `)?)?|[-+*/%^=!<>,])` +
		`|(\[[^\]]*\])|([()])|([a-z_:][\w:.]*))`)
	promWindow = regexp.MustCompile(`^\[\s*` + promSpan + `\s*(?::\s*` + promSpan + `\s*)?\]$`)
	promCall   = regexp.MustCompile(`(?is)^\s*(?:by\s*|without\s*)?\(`)
)

// notReplayable is the first word of the query that is not known to be replayable, "" when there is none.
func notReplayable(q string) string {
	var calls []string // per open parenthesis: the function whose window has not come yet, or ""
	call, ended := "", false
	for strings.TrimSpace(q) != "" {
		m := promToken.FindStringSubmatch(q)
		if m == nil {
			return string([]rune(strings.TrimSpace(q))[0])
		}
		q = q[len(m[0]):]
		n, word := len(calls), strings.ToLower(m[5])
		switch {
		case m[1] != "" || m[2] != "":
			ended = m[1] != ""
		case m[3] != "":
			if n == 0 || calls[n-1] == "" || !promWindow.MatchString(m[3]) {
				return m[3]
			}
			calls[n-1], ended = "", true
		case m[4] == "(":
			calls, call, ended = append(calls, call), "", false
		case m[4] == ")" && n > 0 && calls[n-1] == "":
			calls, ended = calls[:n-1], true
		case m[4] == ")" && n > 0:
			return calls[n-1] + "() without a range"
		case m[4] == ")":
			return ")"
		case ended && slices.Contains(promSetOperator, word):
			ended = false
		case ended: // a word right after an expression modifies it
			return m[5]
		case promCall.MatchString(q):
			if slices.Contains(promOverTime, word) {
				call = word
			} else if !slices.Contains(promAtOnce, word) {
				return m[5]
			}
		default: // a metric
			ended = true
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
		return fmt.Sprintf("spec.prediction.historyDays is %d and a replay needs at least %d: %d days of evidence, the day before "+
			"them and the current one", s.HistoryDays, centralHistoryMinDays, centralEvidenceDays)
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

// seedCentral asks for the history and replays it: for new evidence, once every UTC day (from 00:05 on with the default
// settlement: a recorded day is complete then, also one the operator missed) and for a new shortageCost. It runs after the
// decision was applied, or its write has failed, and published, so that decision does not wait for it, and it draws on a wait
// allowance of its own, so no other autoscaler's forecast does either. Whatever fails changes only the message; the live
// evidence goes on as before. Only after a day that the operator missed whole does the forecast wait for it (verdict).
func (r *PredictiveAutoscalerReconciler) seedCentral(ctx context.Context, key string, a *autoscalerv1alpha1.PredictiveAutoscaler, out *v2Outcome) {
	if out == nil || out.central == nil || out.Response == nil {
		return
	}
	s, e := out.Settings, out.central.evidence
	if e.interrupted || e.until.After(r.now()) {
		return // the decision takes no part in the comparison, or the clock went back and the days reach further than now
	}
	period := v2DecisionInterval(time.Duration(s.UpdateIntervalSeconds)*time.Second, s.SampleIntervalSeconds)
	if time.Duration(period)*time.Second > centralMaxStep {
		return // step() would compare nothing
	}
	const none = "no replay of the recorded demand: "
	if why := replayRefusal(s, a.Status.MetricSource.Query); why != "" {
		e.note = none + why
		return
	}
	now, cost := r.now(), a.Spec.Behavior.CentralForecast.ShortageCost
	fresh := false
	if e.report != nil && e.report.ShortageCost == cost {
		to := utcDate(e.report.To.Time)
		fresh = to == utcDate(now) || to == utcDate(now.Add(-time.Duration(s.SettlementSeconds)*time.Second-centralHistoryMargin))
	}
	if fresh || now.Sub(e.asked) < max(e.retry, centralHistoryRetry) {
		return
	}
	if p := out.startup.PendingSeconds; p != nil && *p >= out.Binding.Lead.StartupDelaySeconds {
		// The startup budget is the age of one slow start. It is no measure for the past days, and a replayed day stays a week.
		e.note = fmt.Sprintf("the recorded demand is replayed when the pod that has been starting for %d s is Ready or gone", *p)
		return
	}
	h, err := r.fetchCentralHistory(ctx, key, *out.Binding, out.Response.ModelRecipe)
	again := "the next decision tries again" // nothing was sent
	switch {
	case err == nil:
		e.asked, e.retry = now, 0
	case !stderrors.Is(err, errNotAsked):
		e.asked, e.retry = now, min(max(2*e.retry, centralHistoryRetry), centralHistoryMaxRetry)
		again = "the next try is after " + nextHistoryTry(now, e.retry)
	}
	if err != nil {
		e.note = none + historyProblem(err) + "; " + again
		r.Log.Info("No replay of the recorded demand", "predictiveautoscaler", key, "error", conditionMessage(err.Error()))
		return
	}
	if d := e.entry(utcDate(e.begin)); d != nil && d.live() {
		h.begin = e.begin
	}
	replayed, report := h.replay(e.basis, out.central.policy, time.Duration(out.Binding.Lead.StartupDelaySeconds)*time.Second,
		period, cost)
	e.report, e.note = report, ""
	e.takeHistory(replayed, now)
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
