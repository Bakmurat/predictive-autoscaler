package controllers

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// B3 — replicas are written only through /scale, and only while the count the decision was computed from is current.

func lastDecision(t *testing.T, path string) decisionRecord {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var last decisionRecord
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var d decisionRecord
		if err := json.Unmarshal([]byte(line), &d); err != nil {
			t.Fatal(err)
		}
		if d.Event == "decision" {
			last = d
		}
	}
	return last
}

func reconcileOnce(t *testing.T, r *PredictiveAutoscalerReconciler, req ctrl.Request) ctrl.Result {
	t.Helper()
	r.of(req.NamespacedName.String()).lastReconcile = time.Time{}
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// wrapClient puts an interceptor around the reconciler's client (the cached client in production); the coexistence
// reader falls back to it as well.
func wrapClient(r *PredictiveAutoscalerReconciler, f interceptor.Funcs) {
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), f)
}

func TestScalingWritesOnlyTheScaleSubresource(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000") // 1 → 5
	var scaleWrites int
	wrapClient(r, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				t.Errorf("full Deployment update of %s: replicas must go through /scale", obj.GetName())
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				t.Errorf("Deployment patch of %s", obj.GetName())
			}
			return c.Patch(ctx, obj, p, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "scale" {
				scaleWrites++
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	if d := runRPMReconcile(t, r, req, path); d.Action != "scale_up" || d.AppliedReplicas != 5 {
		t.Fatalf("scale up: %+v", d)
	}
	if scaleWrites != 1 {
		t.Fatalf("scale subresource writes = %d, want 1", scaleWrites)
	}
}

// Another writer changed the count after the operator read the Deployment (cache) and decided: the write is aborted,
// not applied over the newer count, and a fresh reconcile follows within seconds.
func TestAStaleDecisionIsNotWrittenAndIsRetriedSoon(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	var scaleWrites int
	wrapClient(r, interceptor.Funcs{
		SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj client.Object, out client.Object, opts ...client.SubResourceGetOption) error {
			if err := c.SubResource(sub).Get(ctx, obj, out, opts...); err != nil {
				return err
			}
			if s, ok := out.(*autoscalingv1.Scale); ok && sub == "scale" {
				s.Spec.Replicas = 3 // set by someone else after our read
			}
			return nil
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "scale" {
				scaleWrites++
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	res := reconcileOnce(t, r, req)
	d := lastDecision(t, path)
	if d.Action != "guard_abort" || d.AppliedReplicas != 1 || scaleWrites != 0 {
		t.Fatalf("a stale decision must not be written: %+v (writes %d)", d, scaleWrites)
	}
	if res.RequeueAfter != staleDecisionRetry {
		t.Fatalf("requeue after %v, want %v", res.RequeueAfter, staleDecisionRetry)
	}
	if throttled := !r.of(req.NamespacedName.String()).lastReconcile.IsZero(); throttled {
		t.Fatal("the retry must not be throttled to the reconcile interval")
	}
	if c := condition(t, r, req.NamespacedName, "ScalingActive"); c.Reason != "GuardAborted" || !strings.Contains(c.Message, "decided from 1, now 3") {
		t.Fatalf("ScalingActive: %+v", c)
	}
}

func TestAWriteConflictIsNotRetriedWithTheOldDecision(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	attempts := 0
	wrapClient(r, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "scale" {
				attempts++
				return apierrors.NewConflict(schema.GroupResource{Group: "apps", Resource: "deployments"}, obj.GetName(), nil)
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	res := reconcileOnce(t, r, req)
	if d := lastDecision(t, path); d.Action != "guard_abort" || attempts != 1 {
		t.Fatalf("a conflict must abort after one attempt: %+v (attempts %d)", d, attempts)
	}
	if res.RequeueAfter != staleDecisionRetry {
		t.Fatalf("requeue after %v", res.RequeueAfter)
	}
	if n := replicasOf(t, r, req.NamespacedName); n != 1 {
		t.Fatalf("replicas %d", n)
	}
}

// Other write errors stay scale_error (a real failure, not a stale decision).
func TestAForbiddenScaleWriteIsAScalingError(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	wrapClient(r, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "scale" {
				return apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: "deployments/scale"}, obj.GetName(), nil)
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	reconcileOnce(t, r, req)
	if d := lastDecision(t, path); d.Action != "scale_error" {
		t.Fatalf("decision: %+v", d)
	}
	if c := condition(t, r, req.NamespacedName, "Ready"); c.Reason != "ScalingError" {
		t.Fatalf("Ready: %+v", c)
	}
}

// freshScale accepts the Scale only for the same object at the decided count, with a resourceVersion (Codex r07).
func TestFreshScaleAcceptsOnlyTheDecidedObjectAndCount(t *testing.T) {
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	stored := &appsv1.Deployment{}
	if err := r.Get(context.Background(), req.NamespacedName, stored); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		uid    string
		from   int32
		mutate func(*autoscalingv1.Scale)
		ok     bool
	}{
		{"same_object_same_count", string(stored.UID), 1, nil, true},
		{"replaced_object", "the-old-uid", 1, nil, false},
		{"decided_without_uid", "", 1, nil, false},
		{"count_changed", string(stored.UID), 2, nil, false},
		{"scale_without_uid", string(stored.UID), 1, func(s *autoscalingv1.Scale) { s.UID = "" }, false},
		{"scale_without_resource_version", string(stored.UID), 1, func(s *autoscalingv1.Scale) { s.ResourceVersion = "" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := &PredictiveAutoscalerReconciler{Client: interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj client.Object, out client.Object, opts ...client.SubResourceGetOption) error {
					if err := c.SubResource(sub).Get(ctx, obj, out, opts...); err != nil {
						return err
					}
					if s, ok := out.(*autoscalingv1.Scale); ok && tc.mutate != nil {
						tc.mutate(s)
					}
					return nil
				},
			})}
			dep := stored.DeepCopy()
			dep.UID = types.UID(tc.uid)
			_, err := rr.freshScale(context.Background(), dep, tc.from)
			if tc.ok != (err == nil) || (err != nil && !stderrors.Is(err, errStaleDecision)) {
				t.Fatalf("err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// A stalled /scale read or update ends at scaleWriteTimeout: nothing is written and the reconcile returns (Codex r08).
func TestAStalledScaleRequestEndsAtTheDeadline(t *testing.T) {
	old := scaleWriteTimeout
	scaleWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { scaleWriteTimeout = old })
	for _, stall := range []string{"get", "update"} {
		t.Run(stall, func(t *testing.T) {
			r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
			wrapClient(r, interceptor.Funcs{
				SubResourceGet: func(ctx context.Context, c client.Client, sub string, obj client.Object, out client.Object, opts ...client.SubResourceGetOption) error {
					if sub == "scale" && stall == "get" {
						<-ctx.Done()
						return ctx.Err()
					}
					return c.SubResource(sub).Get(ctx, obj, out, opts...)
				},
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if sub == "scale" && stall == "update" {
						<-ctx.Done()
						return ctx.Err()
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			})
			start := time.Now()
			reconcileOnce(t, r, req)
			if el := time.Since(start); el > 5*time.Second {
				t.Fatalf("the reconcile took %v", el)
			}
			if d := lastDecision(t, path); d.Action != "scale_error" || replicasOf(t, r, req.NamespacedName) != 1 {
				t.Fatalf("a stalled %s must end without a write: %+v", stall, d)
			}
		})
	}
}

// So does the status write that follows a failed one: there is one for every retry, and there are only a few workers.
func TestAStalledStatusWriteAfterAFailedOneEndsAtTheDeadline(t *testing.T) {
	old := scaleWriteTimeout
	scaleWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { scaleWriteTimeout = old })
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	failed, stalled := false, 0
	wrapClient(r, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			switch {
			case sub == "scale":
				failed = true
				return apierrors.NewInternalError(stderrors.New("etcd: request timed out"))
			case failed:
				stalled++
				<-ctx.Done()
				return ctx.Err()
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second) // the end of the test when there is no other
	defer cancel()
	start := time.Now()
	_, err := r.Reconcile(ctx, req)
	if el := time.Since(start); !stderrors.Is(err, context.DeadlineExceeded) || stalled != 1 || el > 3*time.Second {
		t.Fatalf("%d status writes, the reconcile took %v: %v", stalled, el, err)
	}
}

// failingScaleWrites makes the next n /scale updates fail with a server error (n < 0: every one) and counts the attempts.
func failingScaleWrites(r *PredictiveAutoscalerReconciler, n int) *int {
	attempts := 0
	wrapClient(r, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "scale" {
				attempts++
				if n < 0 || attempts <= n {
					return apierrors.NewInternalError(stderrors.New("etcd: request timed out"))
				}
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	return &attempts
}

// A write that failed is tried again within seconds, not at the next decision: on a 300 s grid that is up to five
// minutes away. The retry is a new decision on what is measured then, and the ordinary schedule follows it.
func TestAFailedScaleWriteIsRetriedWithinSeconds(t *testing.T) {
	for _, engine := range []string{autoscalerv1alpha1.EngineStatistical, autoscalerv1alpha1.EngineLegacyLSTM} {
		t.Run(engine, func(t *testing.T) {
			f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000") // needs 5
			a := f.pa(t)
			a.Spec.Prediction.Engine = engine
			if err := f.r.Update(context.Background(), a); err != nil {
				t.Fatal(err)
			}
			if engine == autoscalerv1alpha1.EngineLegacyLSTM {
				ml := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
				t.Cleanup(ml.Close)
				t.Setenv("ML_API_URL", ml.URL)
			}
			attempts := failingScaleWrites(f.r, 1)
			reconcile := func(at int) ctrl.Result {
				t.Helper()
				f.at(at)
				res, err := f.r.Reconcile(context.Background(), f.req)
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			if res := reconcile(1); res.RequeueAfter != failedWriteRetry || *attempts != 1 || lastDecision(t, f.path).Action != "scale_error" {
				t.Fatalf("the failed write: requeue %v, %d attempts, %+v", res.RequeueAfter, *attempts, lastDecision(t, f.path))
			}
			vmServer(t, rateBody(t, "4200"), 200) // needs 7 by the time of the retry
			// The status update of the failure triggers a reconcile at once: it waits for the retry.
			if res := reconcile(6); res.RequeueAfter != 10*time.Second || *attempts != 1 {
				t.Fatalf("before the retry: requeue %v, %d attempts", res.RequeueAfter, *attempts)
			}
			res := reconcile(16)
			if d := lastDecision(t, f.path); d.Action != "scale_up" || d.AppliedReplicas != 7 || *attempts != 2 {
				t.Fatalf("the retry decides anew: %+v, %d attempts", d, *attempts)
			}
			if c := condition(t, f.r, f.req.NamespacedName, "Ready"); c.Status != "True" {
				t.Fatalf("Ready after the retry: %+v", c)
			}
			if engine == autoscalerv1alpha1.EngineStatistical && res.RequeueAfter != 285*time.Second {
				t.Fatalf("after the retry the grid schedule applies again: requeue %v", res.RequeueAfter)
			}
		})
	}
}

// An API that keeps refusing the write is asked every failedWriteRetry, whatever triggers a reconcile in between.
func TestAWriteThatKeepsFailingIsNotHammered(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	attempts := failingScaleWrites(f.r, -1)
	var at []int
	for s := 1; s <= 120; s++ {
		f.at(s)
		before := *attempts
		if _, err := f.r.Reconcile(context.Background(), f.req); err != nil {
			t.Fatal(err)
		}
		if *attempts != before {
			at = append(at, s)
		}
	}
	if want := []int{1, 16, 31, 46, 61, 76, 91, 106}; !reflect.DeepEqual(at, want) {
		t.Fatalf("attempts at %v s, want %v", at, want)
	}
}

// The API server is down for the status as well: the reconcile returns the error, and the immediate repeat it causes
// still waits for the retry.
func TestAFailedWriteWithAFailedStatusUpdateIsNotRepeatedAtOnce(t *testing.T) {
	f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
	f.reconcile(t)
	attempts := failingScaleWrites(f.r, -1)
	wrapClient(f.r, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "status" {
				return apierrors.NewServiceUnavailable("down")
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	scaleTo(t, f, 1)
	f.at(301)
	if _, err := f.r.Reconcile(context.Background(), f.req); err == nil || *attempts != 1 {
		t.Fatalf("precondition: a failed write and a failed status update: %v, %d attempts", err, *attempts)
	}
	f.at(302)
	if res, err := f.r.Reconcile(context.Background(), f.req); err != nil || res.RequeueAfter != failedWriteRetry-time.Second || *attempts != 1 {
		t.Fatalf("the repeat: requeue %v, %v, %d attempts", res.RequeueAfter, err, *attempts)
	}
}

// When an API server is slow, publishing the status of a failed write takes seconds, too. They are part of the wait for the retry, and do not come on top of it.
func TestASlowStatusUpdateDoesNotPutOffTheRetry(t *testing.T) {
	for took, wait := range map[time.Duration]time.Duration{0: failedWriteRetry, 8 * time.Second: failedWriteRetry - 8*time.Second, 20 * time.Second: time.Millisecond} {
		f := v2Harness(t, autoscalerv1alpha1.ModeActive, "3000")
		attempts, published := failingScaleWrites(f.r, 1), 0
		wrapClient(f.r, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if sub == "status" && *attempts == 1 { // the one that says that the write has failed
					published, f.now = published+1, f.now.Add(took)
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		})
		f.at(1)
		res, err := f.r.Reconcile(context.Background(), f.req)
		if err != nil || res.RequeueAfter != wait || *attempts != 1 || published != 1 {
			t.Fatalf("the status took %s: the next look after %v (%v), %d attempts, %d updates of the status", took, res.RequeueAfter, err, *attempts, published)
		}
		if f.now = f.now.Add(res.RequeueAfter); reconcileOnce(t, f.r, f.req).RequeueAfter <= 0 || *attempts != 2 {
			t.Fatalf("the status took %s: %d attempts by the time of the retry", took, *attempts)
		}
	}
}

// The next decision still comes within seconds, but a scale-down whose outcome is not known keeps its cooldown
// (TestAWriteWhoseAnswerWasLostStartsItsTimers has the refused write, which is repeated at once).
func TestAFailedScaleDownIsDecidedAgainWithinSeconds(t *testing.T) {
	f := readinessHarness(t)
	vmServer(t, rateBody(t, "600"), 200)
	f.state().belowCurrentSince, f.state().asked = f.now.Add(-time.Hour), nil
	attempts := failingScaleWrites(f.r, 1) // the API server is unavailable
	f.now = f.now.Add(time.Minute)
	if res := reconcileOnce(t, f.r, f.req); res.RequeueAfter != failedWriteRetry || lastDecision(t, f.path).Action != "scale_error" {
		t.Fatalf("the failed write: requeue %v, %+v", res.RequeueAfter, lastDecision(t, f.path))
	}
	for _, step := range []struct {
		after    time.Duration
		action   string
		applied  int32
		attempts int
	}{{failedWriteRetry, "hold_cooldown", 10, 1}, {scaleDownCooldown, "scale_down", 8, 2}} {
		f.now = f.now.Add(step.after)
		f.r.of(f.req.NamespacedName.String()).lastReconcile = time.Time{}
		if _, err := f.r.Reconcile(context.Background(), f.req); err != nil {
			t.Fatal(err)
		}
		if d := lastDecision(t, f.path); d.Action != step.action || d.AppliedReplicas != step.applied || *attempts != step.attempts {
			t.Fatalf("%s later: %+v, %d attempts, want %+v", step.after, d, *attempts, step)
		}
	}
}

type countChange struct {
	at       time.Duration // since the first write was sent
	from, to int32
}

// changesOf drives an Active autoscaler by its own requeues for an hour and returns every change of the count. The measured
// rate needs one pod for the first ten minutes, then it is rates, by the minute since the first write (the last entry
// stays). The first write gets answer; applied says whether the API server applied it all the same.
func changesOf(t *testing.T, replicas int32, rates []string, answer error, applied bool) (out []countChange) {
	t.Helper()
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "60")
	setReplicas(t, r, req, replicas)
	start := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	now := start
	r.Clock = func() time.Time { return now }
	first, written, count := time.Time{}, false, replicas
	wrapClient(r, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub != "scale" || written || answer == nil {
				return c.SubResource(sub).Update(ctx, obj, opts...)
			}
			written = true
			if applied {
				if err := c.SubResource(sub).Update(ctx, obj, opts...); err != nil {
					t.Fatal(err)
				}
			}
			return answer
		},
	})
	for now.Before(start.Add(time.Hour)) {
		if !first.IsZero() {
			vmServer(t, rateBody(t, rates[min(len(rates)-1, int(now.Sub(first).Minutes()))]), 200)
		} else if now.Sub(start) >= 10*time.Minute {
			vmServer(t, rateBody(t, rates[0]), 200)
		}
		var dep appsv1.Deployment // every pod is Ready by the next decision
		if err := r.Get(context.Background(), req.NamespacedName, &dep); err != nil {
			t.Fatal(err)
		}
		dep.Status.ReadyReplicas = *dep.Spec.Replicas
		if err := r.Status().Update(context.Background(), &dep); err != nil {
			t.Fatal(err)
		}
		res := reconcileOnce(t, r, req) // without the throttle, which reads the wall clock
		if res.RequeueAfter <= 0 {
			t.Fatal(res)
		}
		if n := replicasOf(t, r, req.NamespacedName); n != count || (written && first.IsZero()) {
			if first.IsZero() {
				first = now
			}
			if n != count {
				out = append(out, countChange{now.Sub(first), count, n})
			}
			count = n
		}
		now = now.Add(res.RequeueAfter)
	}
	return out
}

// A timeout, a broken connection or a server's error says nothing about a write: it may have been applied. Its timers start
// as if it was. Without that, the decision 15 seconds later found the smaller count and took the next pods at once.
func TestAWriteWhoseAnswerWasLostStartsItsTimers(t *testing.T) {
	first := func(what string, got []countChange, want ...countChange) {
		t.Helper()
		if len(got) < len(want) || !slices.Equal(got[:len(want)], want) {
			t.Errorf("%s: %v, want %v first", what, got, want)
		}
	}
	const next = failedWriteRetry + 2*time.Minute // the first decision after the cooldown; there is one a minute
	confirmed := changesOf(t, 1, []string{"3000", "60"}, nil, true)
	for name, answer := range map[string]error{"timeout": context.DeadlineExceeded, "connection": fmt.Errorf("write: connection reset by peer"),
		"server error": apierrors.NewInternalError(fmt.Errorf("etcdserver: request timed out"))} {
		// Down: ten pods, and the rate needs one. The step after the lost one keeps the cooldown.
		first(name+", applied", changesOf(t, 10, []string{"60"}, answer, true), countChange{0, 10, 8}, countChange{next, 8, 6})
		first(name+", not applied", changesOf(t, 10, []string{"60"}, answer, false), countChange{next, 10, 8})
		// Up: the pods stay as long as after a write that was confirmed.
		up := changesOf(t, 1, []string{"3000", "60"}, answer, true)
		if len(up) != len(confirmed) || !slices.EqualFunc(up, confirmed, func(a, b countChange) bool {
			return a.from == b.from && a.to == b.to && a.at >= b.at && a.at <= b.at+failedWriteRetry
		}) {
			t.Errorf("%s, up: %v, and with an answer %v", name, up, confirmed)
		}
		first(name+", up, not applied", changesOf(t, 1, []string{"3000"}, answer, false), countChange{failedWriteRetry, 1, 5})
	}
	// An answer that refuses the write: nothing was written, so the next decision may, 15 seconds later.
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: "deployments/scale"}, "web", nil)
	first("refused", changesOf(t, 10, []string{"60"}, forbidden, false), countChange{failedWriteRetry, 10, 8})
}
