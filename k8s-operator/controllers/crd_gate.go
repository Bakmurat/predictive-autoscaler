package controllers

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The CRD revision gate (DESIGN-B5, Codex task-08 r24): Helm installs crds/ once and never upgrades it, and Argo CD
// applies it on its own schedule, so a new operator can start against an older CRD whose schema lacks fields it writes.
// The installed CRD carries a revision label. Before the manager starts (before it campaigns for leadership or starts
// a controller), the operator waits until that revision is at least the one it needs.
const (
	// CRDRevisionLabel is the label on the CRD that numbers its schema revision (a kubebuilder marker on the type).
	CRDRevisionLabel = "autoscaling.devkuban.com/crd-revision"
	// RequiredCRDRevision is the lowest CRD revision this operator works with.
	RequiredCRDRevision = 12 // 2: spec.behavior.scaleDown.headroomPercent; 3: spec.metrics.requests.capacityPerReplica;
	// 4: the forecast contract v2 settings (spec.prediction), spec.behavior.startup and status.prediction;
	// 5: spec.prediction.families (an older CRD would prune it, silently widening a naive-only autoscaler);
	// 6: spec.behavior.scaleDown.demandMemorySeconds (an older CRD would prune it, silently switching it off);
	// 10: spec.behavior.centralForecast and status.centralForecast (an older CRD would prune them: the evidence is in the status, and
	// a restart would forget it, the outages too). 7 to 9 were steps of it that were never released;
	// 11: the default engine is statistical, and one decision every 60 s on a grid of 60 s (an older CRD writes 300 s into
	// every new autoscaler and refuses spec.behavior.centralForecast without the fields that now have defaults), and
	// status.prediction.decisionIntervalSeconds, and startup.replicaSetUID and starts in it (an older CRD would prune them, and a
	// restart would forget the measured starts);
	// 12: spec.scaleTargetRef, status.targetKind and status.targetName (an older CRD refuses an autoscaler that names its target there), the
	// uid of a pod in status.prediction.startup.starts (an older CRD would prune it, and a restart would forget the measured starts), and
	// status.centralForecast.clockJumped (an older CRD would prune it, and a restart would forget that the clock has jumped)
)

// applyCRD is what to do about an older CRD. --force-conflicts, because Helm created the CRD as another field manager:
// without it the apply stops on a conflict and changes nothing.
const applyCRD = "read in docs/upgrading.md what has to be done before the new CRD, then apply this release's CRD, and the " +
	"operator starts by itself: kubectl apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/ (without the repository: " +
	"helm show crds <chart> --version <version> | kubectl apply --server-side --force-conflicts -f -)"

// CRDName is the operator's own CRD.
var CRDName = "predictiveautoscalers." + autoscalerv1alpha1.GroupVersion.Group

// crdGateCheckTimeout bounds one read of the CRD.
var crdGateCheckTimeout = 10 * time.Second

// CheckCRDRevision reads the installed CRD's metadata through rd (uncached), returns its revision, and fails unless its revision
// label is a positive integer at least required. A missing CRD, a missing or malformed label and a failed read all fail.
func CheckCRDRevision(ctx context.Context, rd client.Reader, required int) (int, error) {
	crd := &metav1.PartialObjectMetadata{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := rd.Get(ctx, client.ObjectKey{Name: CRDName}, crd); err != nil {
		if unreachable(err) {
			return 0, fmt.Errorf("the Kubernetes API cannot be reached (the CRD was not checked): %w; if the API server's address "+
				"changed, a NetworkPolicy may still allow only the old one (chart value networkPolicy.kubeAPI.cidrs; compare "+
				"kubectl get endpointslices -n default -l kubernetes.io/service-name=kubernetes)", err)
		}
		return 0, fmt.Errorf("read CRD %s: %w", CRDName, err)
	}
	raw, ok := crd.GetLabels()[CRDRevisionLabel]
	if !ok {
		return 0, fmt.Errorf("CRD %s has no %s label: %s", CRDName, CRDRevisionLabel, applyCRD)
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("CRD %s has a malformed %s label %q", CRDName, CRDRevisionLabel, raw)
	}
	if n < required {
		return n, fmt.Errorf("CRD %s is revision %d and this operator needs %d: %s", CRDName, n, required, applyCRD)
	}
	return n, nil
}

// unreachable reports whether err is a failure to reach the API server (no route, a refused or timed-out connection, the
// check's own deadline), as opposed to an answer from it.
func unreachable(err error) bool {
	var n net.Error
	return apierrors.ReasonForError(err) == metav1.StatusReasonUnknown && errors.As(err, &n)
}

// WaitForCRDRevision retries CheckCRDRevision with backoff (1 s doubling to 30 s) until it passes or ctx ends. While it
// waits, a probe server on probeAddr answers /healthz 200 (the pod stays alive) and /readyz 503 with the reason (the
// pod stays unready). It closes that server before returning, so the manager can bind the same address. An empty
// probeAddr or "0" runs no probe server.
func WaitForCRDRevision(ctx context.Context, rd client.Reader, required int, probeAddr string, log logr.Logger) error {
	var reason atomic.Value
	reason.Store("checking the CRD revision")
	if probeAddr != "" && probeAddr != "0" {
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(w, "ok") })
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, reason.Load())
		})
		ln, err := net.Listen("tcp", probeAddr)
		if err != nil {
			return fmt.Errorf("probe server for the CRD gate: %w", err)
		}
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error(err, "CRD gate probe server")
			}
		}()
		defer func() {
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdown)
			<-done
		}()
	}
	delay := time.Second
	for {
		checkCtx, cancel := context.WithTimeout(ctx, crdGateCheckTimeout)
		found, err := CheckCRDRevision(checkCtx, rd, required)
		cancel()
		if err == nil {
			log.Info("CRD revision", "found", found, "required", required)
			return nil
		}
		reason.Store(err.Error())
		msg := "Waiting for a compatible CRD before starting (not ready, no controller running)"
		if unreachable(err) {
			msg = "Waiting for the Kubernetes API before starting (not ready, no controller running)"
		}
		log.Info(msg, "reason", err.Error())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		if delay *= 2; delay > 30*time.Second {
			delay = 30 * time.Second
		}
	}
}
