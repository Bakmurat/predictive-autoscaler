package controllers

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func crdObj(labels map[string]string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]interface{}{"name": CRDName},
	}}
	if labels != nil {
		u.SetLabels(labels)
	}
	return u
}

func TestCheckCRDRevision(t *testing.T) {
	for _, tc := range []struct {
		name     string
		crd      client.Object
		required int
		wantErr  string
	}{
		{"current", crdObj(map[string]string{CRDRevisionLabel: "1"}), 1, ""},
		{"newer", crdObj(map[string]string{CRDRevisionLabel: "3"}), 1, ""},
		{"older", crdObj(map[string]string{CRDRevisionLabel: "1"}), 2, "is revision 1 and this operator needs 2"},
		{"no_label", crdObj(nil), 1, "has no " + CRDRevisionLabel},
		{"malformed", crdObj(map[string]string{CRDRevisionLabel: "one"}), 1, "malformed"},
		{"zero", crdObj(map[string]string{CRDRevisionLabel: "0"}), 1, "malformed"},
		{"missing", nil, 1, "read CRD"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := fake.NewClientBuilder().WithScheme(runtime.NewScheme())
			if tc.crd != nil {
				b = b.WithObjects(tc.crd)
			}
			found, err := CheckCRDRevision(context.Background(), b.Build(), tc.required)
			if want := map[string]int{"current": 1, "newer": 3, "older": 1}[tc.name]; found != want {
				t.Errorf("revision %d, want %d", found, want)
			}
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

// The message is a command to copy. Where Helm installed the CRD, kubectl apply without --force-conflicts stops on a conflict
// with the field manager "helm" and leaves the old revision; somebody who installed the released chart has no charts/ folder, so
// the command for that chart comes first.
// Whoever reads it is about to apply the CRD, and some revisions have something to do before that.
func TestTheGateNamesACommandThatWorks(t *testing.T) {
	for name, labels := range map[string]map[string]string{"older": {CRDRevisionLabel: "1"}, "without a label": nil} {
		_, err := CheckCRDRevision(context.Background(), fake.NewClientBuilder().WithScheme(runtime.NewScheme()).WithObjects(crdObj(labels)).Build(), 2)
		if err == nil {
			t.Fatal(name, "passes the gate")
		}
		for _, want := range []string{"kubectl apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/",
			"helm show crds <chart> --version <version> | kubectl apply --server-side --force-conflicts -f -"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: %v, want the command %q", name, err, want)
			}
		}
		if strings.Count(err.Error(), "kubectl apply") != strings.Count(err.Error(), "--force-conflicts") {
			t.Errorf("%s: a command without --force-conflicts: %v", name, err)
		}
		if before, _, _ := strings.Cut(err.Error(), "kubectl apply"); !strings.Contains(before, "docs/upgrading.md") || !strings.Contains(before, "helm show crds <chart>") {
			t.Errorf("%s: first the page that says what to do before, then the command for the released chart: %v", name, err)
		}
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func probe(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// While the CRD is incompatible the operator is alive and unready and starts nothing; once the CRD is applied the gate
// returns and frees the probe address for the manager.
func TestWaitForCRDRevisionHoldsUnreadyUntilTheCRDIsCompatible(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(runtime.NewScheme()).WithObjects(crdObj(map[string]string{CRDRevisionLabel: "1"})).Build()
	addr := freeAddr(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	var said []string
	log := funcr.New(func(_, args string) { said = append(said, args) }, funcr.Options{})
	go func() { done <- WaitForCRDRevision(ctx, c, 2, addr, log) }()

	deadline := time.Now().Add(5 * time.Second)
	var code int
	var body string
	for time.Now().Before(deadline) {
		if code, body = probe(t, "http://"+addr+"/readyz"); code == http.StatusServiceUnavailable && strings.Contains(body, "needs 2") {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "is revision 1 and this operator needs 2") {
		t.Fatalf("readyz while waiting: %d %q", code, body)
	}
	if code, _ := probe(t, "http://"+addr+"/healthz"); code != http.StatusOK {
		t.Fatalf("healthz while waiting: %d (the pod must stay alive)", code)
	}
	select {
	case err := <-done:
		t.Fatalf("the gate returned before the CRD was compatible: %v", err)
	default:
	}

	newer := crdObj(nil)
	if err := c.Get(ctx, client.ObjectKey{Name: CRDName}, newer); err != nil {
		t.Fatal(err)
	}
	newer.SetLabels(map[string]string{CRDRevisionLabel: "2"})
	if err := c.Update(ctx, newer); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the gate did not pass after the CRD was applied")
	}
	if last := said[len(said)-1]; !strings.Contains(last, `"found"=2 "required"=2`) {
		t.Errorf("the log does not say which revision was found: %s", last)
	}
	ln, err := net.Listen("tcp", addr) // the manager can bind the probe address now
	if err != nil {
		t.Fatalf("the probe address is still taken: %v", err)
	}
	_ = ln.Close()
}

func TestWaitForCRDRevisionStopsWithItsContext(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(runtime.NewScheme()).Build() // no CRD at all
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := WaitForCRDRevision(ctx, c, 1, "", logr.Discard()); err == nil {
		t.Fatal("a cancelled gate must return an error, not start the manager")
	}
}

// An API server that cannot be reached is not a CRD problem: an operator behind a NetworkPolicy with the API server's old
// address once waited ten days "for a compatible CRD" (the soak cluster, 2026-12-14 to 12-24).
func TestAnUnreachableAPIIsNamedAsSuch(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	refused := gone.URL
	gone.Close()
	block := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-block }))
	t.Cleanup(func() { close(block); slow.Close() })
	answers := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`))
	}))
	t.Cleanup(answers.Close)
	for name, tc := range map[string]struct {
		url  string
		want bool
	}{"refused": {refused, true}, "no answer in time": {slow.URL, true}, "an answer that refuses": {answers.URL, false}} {
		c, err := client.New(&rest.Config{Host: tc.url, Timeout: 300 * time.Millisecond}, client.Options{Scheme: runtime.NewScheme()})
		if err != nil {
			t.Fatal(name, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, err = CheckCRDRevision(ctx, c, 1)
		cancel()
		if err == nil || strings.Contains(err.Error(), "cannot be reached") != tc.want || strings.Contains(err.Error(), "kubeAPI.cidrs") != tc.want {
			t.Errorf("%s: %v", name, err)
		}
	}
}
