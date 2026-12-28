package controllers

import (
	"context"
	stderrors "errors"
	"fmt"
	"sync"
	"time"
)

// What a reconcile may wait for the two services it calls before it decides (R3-01): the forecasting service and the
// metrics backend. Both are called inside Reconcile, and a few workers reconcile all autoscalers (workers.go), so
// whatever one request waits holds up one of them. A forecasting service that accepted the connection and never answered
// used to hold each reconcile for the HTTP client's 120 s, and a hung metrics backend for 10 s, per autoscaler, every round.
//
// The wait is accounted cumulatively, per service (waitAllowance): every request draws its deadline from an allowance,
// and the time it really waited is charged back, whatever came of it: an answer, an error status, a refusal or a
// timeout. A slow success costs what a timeout costs.
//
//	one request waits at most                       waitPolicy.Request   5 s (its context deadline: connect, headers, body)
//	the fleet allowance holds at most               waitPolicy.Request   5 s for each worker
//	  and refills completely in                     waitPolicy.Fleet    30 s (the shortest decision cadence)
//	each autoscaler's own allowance holds at most   waitPolicy.Request   5 s
//	  and refills completely in                     waitPolicy.Key      60 s
//	after a timeout it leaves the others at least   waitPolicy.Reserve   1 s of the fleet allowance for each worker
//	a request is sent only with at least            waitPolicy.Minimum   250 ms of both allowances left
//
// A request's deadline is the smaller of the autoscaler's own allowance and its worker's share of the fleet's: what is left,
// divided among the workers that have no request under way. That much is booked before the request is sent, and what it did
// not need is given back, so requests that are under way at the same time cannot spend the same seconds. All requests to one
// service together wait, in any window of T seconds, at most 5 s + T/6 for each worker (10 s in a 30 s round that starts with
// a full allowance, 5 s per 30 s sustained), plus at most each worker's overrun of one deadline, which is charged too and
// repaid before the next request is sent. That holds for any number of autoscalers and any mix of answers. A request for the
// recorded demand (central_history.go) has a third allowance: it may take seconds every day, and no forecast shall pay for that.
// Beside all this, and only while nobody hears from the metrics store, one worker waits for half a second in five (answersAgain).
//
// The autoscaler's own allowance and the reserve are for fairness: one whose requests hang can take the whole fleet
// allowance once. Its own allowance alone does not stop it after that: at one decision a minute it is full again every
// time. So after a request that ran out of its deadline an autoscaler gets no more than the fleet allowance less the
// reserve, until one of its requests ends in time. One second, because a query that hung and now needs up to 4 s still
// comes back by itself; with two seconds one that needs more than 3 s never would. The seconds that are booked meanwhile
// count as there, when they are booked by autoscalers that were answered last time: almost all of them come back. Without that
// one late answer would cost an autoscaler its next ones too, round after round, whenever the others ask at the same time.
// Otherwise recovery needs no special state: answers that come quickly cost little, both allowances refill with time, and
// the next request gets a full deadline again.
//
// The figures are sized, not guaranteed: 20 answers of 250 ms each are one round's refill for one worker, 160 for eight. With
// more autoscalers, or slower answers, some requests of a round are not sent; that is the price of the bound. More workers
// send more requests, and a service that computes one answer after the other gets no faster by it. Nothing here limits the other waits of a reconcile (the Kubernetes API: the autoscaler past the cache, 5 s;
// the startup lists, 3 s each; the coexistence check, 10 s; the identity guard, 5 s; the scale write, 10 s; every status, 10 s),
// which are bounded per reconcile only.
//
// When a request is not sent, or runs out of its deadline (it is then cancelled), the reconcile continues as after any
// failed request. Forecast: a v1 cached forecast under predictionStaleMax may stand in, otherwise the decision is
// reactive. Metrics: the rate is unavailable, never zero, and the decision holds. Nothing runs outside the reconcile,
// so there is still one writer per autoscaler and one decision per interval, and a cancelled request leaves nothing
// behind that a later decision could use.
//
// Three things stay distinct, here and in the ledger:
//
//  1. The forecasting service issued an answer. It journals an issuance when it has computed one, whether or not the
//     operator is still listening. The operator cannot know this for a request it cancelled: a cancelled request may
//     have left a committed issuance on the service. That is not a fault, and it is never evidence of delivery or use.
//  2. The operator received an answer before its deadline, complete and verified. v1: the attempt's outcome is
//     decoded_response and the lookup's resolution fresh_response. v2: the ledger's v2.request is "answered" and
//     v2.issuance_id is set. Whether it is eligible is the verdict (v2.service_eligible, v2.verdict).
//  3. The operator used it in a decision: forecast_status "used" (v2.accepted true).
//
// A request that ran out of its deadline is outcome "timeout" (v1) or v2.request "timeout"; one that was not sent is
// "not_sent". Neither says anything about 1.
//
// The deadline decides, not the result: a request that returns a complete, valid answer after its deadline has passed
// (the transport delivered it although the context had expired, or the last byte and the deadline raced) ran out of its
// deadline like any other. It is a timeout in both records, it is not cached and never used: 2 did not happen. Only a
// late success is turned into a timeout; a late error stays the error it is (a refusal is still a refusal).
type waitPolicy struct {
	Request time.Duration // the longest one request waits, and what each allowance holds when full
	Fleet   time.Duration // the fleet allowance refills completely in this time
	Key     time.Duration // an autoscaler's own allowance refills completely in this time
	Reserve time.Duration // what an autoscaler whose last request ran out of its deadline leaves of the fleet allowance
	Minimum time.Duration // with less than this left, no request is sent
}

// Variables so that tests can shorten them; production never changes them.
var (
	forecastWaitPolicy = waitPolicy{Request: 5 * time.Second, Fleet: time.Duration(minReconcileSeconds) * time.Second,
		Key: time.Minute, Reserve: time.Second, Minimum: 250 * time.Millisecond}
	metricsWaitPolicy = forecastWaitPolicy
	// The recorded demand takes the longest of all, and a failed request already waits ten minutes and longer: no reserve.
	historyWaitPolicy = waitPolicy{Request: 5 * time.Second, Fleet: time.Duration(minReconcileSeconds) * time.Second,
		Key: time.Minute, Minimum: 250 * time.Millisecond}
)

// waitBucket is one allowance: what is left, as of at. Negative after an overrun: it is repaid before more is granted.
type waitBucket struct {
	left time.Duration
	at   time.Time
	late bool // an autoscaler's own: its last request ran out of its deadline (see grant)
}

func (b *waitBucket) refill(now time.Time, full, period time.Duration) {
	if b.at.IsZero() {
		b.left, b.at = full, now
		return
	}
	if d := now.Sub(b.at); d > 0 {
		// d/period of a full allowance, computed in float64: d * full overflows int64 after a long idle time.
		b.left += time.Duration(float64(full) * (float64(d) / float64(period)))
		if b.left > full || d >= 2*period {
			b.left = full
		}
		b.at = now
	}
}

// waitAllowance accounts the waits for one service, of all reconciles together: it has a lock.
type waitAllowance struct {
	policy  *waitPolicy
	label   string           // the request in decisionRequestsTotal (empty: not counted)
	workers int              // how many requests can be under way at the same time (0: one)
	now     func() time.Time // nil: time.Now (the wall clock: a wait is real time, not r.Clock)

	mu      sync.Mutex
	fleet   waitBucket
	asking  int           // requests under way: their deadlines are booked
	returns time.Duration // of these, the deadlines of autoscalers that were answered last time: they need little of them
	keys    map[string]*waitBucket
	answers bool      // the last request that has ended had an answer, whoever sent it
	tried   time.Time // when somebody last asked only to hear whether the service answers again (mayTry)
	// waited is everything charged so far (tests assert the bound on it).
	waited time.Duration
}

func (a *waitAllowance) count(outcome string) {
	if a.label != "" {
		decisionRequestsTotal.WithLabelValues(a.label, outcome).Inc()
	}
}

// full is what the fleet allowance holds.
func (a *waitAllowance) full() time.Duration {
	return time.Duration(max(1, a.workers)) * a.policy.Request
}

func (a *waitAllowance) clock() time.Time {
	if a.now != nil {
		return a.now()
	}
	return time.Now()
}

func (a *waitAllowance) bucket(key string, now time.Time) *waitBucket {
	if a.keys == nil {
		a.keys = map[string]*waitBucket{}
	}
	b := a.keys[key]
	if b == nil {
		if len(a.keys) >= 1024 { // deleted autoscalers: an allowance that is full again is the same as none
			for k, old := range a.keys {
				if old.refill(now, a.policy.Request, a.policy.Key); old.left >= a.policy.Request {
					delete(a.keys, k)
				}
			}
		}
		b = &waitBucket{}
		a.keys[key] = b
	}
	b.refill(now, a.policy.Request, a.policy.Key)
	return b
}

// grant is the deadline one request of the autoscaler key may have now: the smaller of its own allowance and one free worker's
// share of the fleet's. When its last request ran out of its deadline, it leaves the reserve twice: for each free worker of its
// share now, and for every worker of what will be left when the requests under way have given back theirs. ok is false when
// that is below the minimum: the request is then not sent.
func (a *waitAllowance) grant(key string) (time.Duration, bool) {
	now := a.clock()
	a.fleet.refill(now, a.full(), a.policy.Fleet)
	own, workers := a.bucket(key, now), max(1, a.workers)
	share := a.fleet.left / time.Duration(max(1, workers-a.asking))
	if own.late {
		share = min(share-a.policy.Reserve, a.fleet.left+a.returns-time.Duration(workers)*a.policy.Reserve)
	}
	d := min(own.left, share)
	return d, d >= a.policy.Minimum
}

// book takes a request's deadline from both allowances before it is sent. What it returns gives it back.
func (a *waitAllowance) book(key string, budget time.Duration) (settle func()) {
	own, returns := a.bucket(key, a.clock()), budget
	if own.late {
		returns = 0
	}
	a.asking, a.returns = a.asking+1, a.returns+returns
	a.fleet.left -= budget
	own.left -= budget
	return func() {
		a.asking, a.returns = a.asking-1, a.returns-returns
		a.fleet.left = min(a.fleet.left+budget, a.full())
		own.left = min(own.left+budget, a.policy.Request)
	}
}

// charge books what a request really waited against both allowances, whatever its result.
func (a *waitAllowance) charge(key string, waited time.Duration) {
	if waited < 0 {
		waited = 0
	}
	now := a.clock()
	a.fleet.refill(now, a.full(), a.policy.Fleet)
	a.fleet.left -= waited
	a.bucket(key, now).left -= waited
	a.waited += waited
}

// errNotAsked marks a request that was not sent because the wait allowance did not cover the minimum deadline.
var errNotAsked = stderrors.New("not asked: the wait allowance is used up")

// bounded gives one request of the autoscaler key to a service its deadline. The caller passes the request's error to
// done when it returns (also nil): done releases the context, charges the time waited, and names the deadline in the
// error of a request that ran out of it. That includes a request that returned without an error after its deadline:
// done(nil) is then an error that wraps context.DeadlineExceeded, and the caller must drop the answer. Without enough
// allowance no context is returned and the error wraps errNotAsked.
func (a *waitAllowance) bounded(ctx context.Context, key, service string) (context.Context, func(error) error, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	budget, ok := a.grant(key)
	if !ok {
		a.count("not_sent")
		return nil, nil, fmt.Errorf("%s was %w (%s left, at least %s needed); the decision does not wait for it",
			service, errNotAsked, budget.Round(time.Millisecond), a.policy.Minimum)
	}
	if until, has := ctx.Deadline(); has {
		budget = min(budget, time.Until(until)) // it cannot wait longer
	}
	settle, start := a.book(key, budget), a.clock()
	bctx, cancel := context.WithTimeout(ctx, budget)
	return bctx, func(err error) error {
		// Read before the context is released: after cancel() its error no longer says whether the deadline had passed.
		// The deadline itself is compared too, for the moment between its passing and its timer firing.
		late := stderrors.Is(bctx.Err(), context.DeadlineExceeded)
		if deadline, has := bctx.Deadline(); has && !time.Now().Before(deadline) {
			late = true
		}
		cancel()
		a.mu.Lock()
		defer a.mu.Unlock()
		settle()
		// Hardly more than the deadline: what goes beyond it is time in which this process stood still (a frozen node, no CPU).
		a.charge(key, min(a.clock().Sub(start), budget+time.Second))
		if err == nil && late {
			err = context.DeadlineExceeded // completed, but after the deadline: a timeout, not a delivery
		}
		timedOut := timeoutError(err)
		a.bucket(key, a.clock()).late = timedOut
		a.answers = answered(err)
		if !timedOut { // answered (also with an error status) or failed at once; the time it took is charged all the same
			if err == nil {
				a.count("answered")
			} else {
				a.count("failed")
			}
			return err
		}
		a.count("timeout")
		return fmt.Errorf("%s did not answer within %s; the decision does not wait longer: %w", service,
			budget.Round(time.Millisecond), err)
	}, nil
}

// forecastContext bounds one request to the forecasting service (see the top of this file).
func (r *PredictiveAutoscalerReconciler) forecastContext(ctx context.Context, key string) (context.Context, func(error) error, error) {
	return r.allowance(&r.forecastWait, &forecastWaitPolicy, "forecast").bounded(ctx, key, "the forecasting service")
}

// allowance gives a, on its first use, its figures: the policy p for as many workers as there are.
func (r *PredictiveAutoscalerReconciler) allowance(a *waitAllowance, p *waitPolicy, label string) *waitAllowance {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.policy == nil {
		a.policy, a.workers, a.label = p, r.Workers, label
	}
	return a
}

const (
	secondQuestion = 2 * time.Second        // the longest that a second question waits (missingRateLook)
	againKey       = " again"               // no name of an object has a space
	shortTry       = 500 * time.Millisecond // the longest that a question waits which asks only whether the store answers again
)

func answered(err error) bool {
	return err == nil || stderrors.As(err, new(settledError))
}

// answersAgain says whether a second question may be sent, rest before the autoscaler's next usual decision: the store answers, and it takes nothing from
// anybody's first question (room). The last request that has ended tells whether it answers, whoever sent it. When that had no answer, one autoscaler asks
// for all of them (mayTry), and for a moment only. That is on nobody's account.
func (r *PredictiveAutoscalerReconciler) answersAgain(ctx context.Context, key, query string, rest time.Duration) bool {
	a := &r.metricsWait
	if a.mayTry() {
		tctx, cancel := context.WithTimeout(ctx, shortTry)
		defer cancel()
		if _, err := r.queryCurrentRPM(tctx, query); answered(err) {
			a.answersNow()
		}
	}
	return a.room(key, rest)
}

// mayTry: once in missingRateLook, for as long as the service does not answer.
func (a *waitAllowance) mayTry() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.policy == nil || a.answers || a.clock().Sub(a.tried) < missingRateLook {
		return false
	}
	a.tried = a.clock()
	return true
}

func (a *waitAllowance) answersNow() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answers = true
}

// room says whether the service answers, and whether the allowance bears a second question of this autoscaler: it has a deadline for it, and is full again
// when the next interval begins, after rest. A service that is too slow for so many autoscalers never leaves that much.
func (a *waitAllowance) room(key string, rest time.Duration) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.policy == nil || !a.answers {
		return false
	}
	_, ok := a.grant(key + againKey)
	refill := time.Duration(float64(a.full()) * float64(rest) / float64(a.policy.Fleet))
	return ok && a.fleet.left+a.returns-secondQuestion+refill >= a.full()
}

// settledError is a whole answer that is no measurement, or a refusal of the question itself. The question is not repeated before the next interval then. That
// is a rule and no knowledge: no series, or several, can be another answer after the next scrape, but the store is not what the decision waits for.
type settledError struct{ error }

func (e settledError) Unwrap() error { return e.error }

// measureRPM is queryCurrentRPM under the metrics wait allowance. Whatever goes wrong (not asked, no answer in time,
// an unusable answer) is an error: the rate is then unavailable and the decision holds. It is never zero traffic.
//
// again: the second question of an interval. It has an account of its own beside the autoscaler's. On the same one it would shorten the
// next deadline, and a query that hung and now needs 4 s would never come back.
func (r *PredictiveAutoscalerReconciler) measureRPM(ctx context.Context, key, query string, again bool) (float64, error) {
	if again {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, secondQuestion)
		defer cancel()
		key += againKey
	}
	mctx, done, err := r.allowance(&r.metricsWait, &metricsWaitPolicy, "rate").bounded(ctx, key, "the metrics backend")
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errMetricsUnavailable, err)
	}
	rpm, err := r.queryCurrentRPM(mctx, query)
	if timeoutError(err) { // dropped packets look like a slow store; said before the error itself, whose long URL ends an event
		err = fmt.Errorf("if it never answers, check the port in prometheus.url, and that the NetworkPolicy allows the store "+
			"(chart value networkPolicy.prometheus: its pods and their own port): %w", err)
	}
	if err = done(err); err != nil {
		return 0, err // also a sample that arrived after the deadline: it is not a measurement of this decision
	}
	return rpm, nil
}
