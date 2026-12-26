package controllers

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	stderrors "errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// How the operator reaches a metrics store that needs credentials, a tenant header or a private CA (metrics_store.go).

const metricsStoreParityFile = "testdata/metrics-store-parity.json"

type metricsStoreParity struct {
	NotUsable          string            `json:"not_usable"`
	Refused            map[string]string `json:"refused"`
	MaxCredentialBytes int               `json:"max_credential_bytes"`
	TooLong            string            `json:"too_long"`
	CAMissing          string            `json:"ca_missing"`
	CAInvalid          string            `json:"ca_invalid"`
	CAWithoutHTTPS     string            `json:"ca_without_https"`
	UserInformation    string            `json:"user_information"`
	HeadersTwice       string            `json:"headers_twice"`
	HeadersNotAMap     string            `json:"headers_not_a_map"`
	URLs               []struct {
		Name string `json:"name"`
		URL  string `json:"url"`  // what follows the store's host and port in prometheus.url
		Base string `json:"base"` // the path the query API is asked under
	} `json:"urls"`
	Credentials []struct {
		Name          string            `json:"name"`
		Files         map[string]string `json:"files"`
		Authorization string            `json:"authorization"`
		Error         string            `json:"error"`
	} `json:"credentials"`
	Headers []struct {
		Name    string          `json:"name"`
		Headers json.RawMessage `json:"headers"`
		Error   string          `json:"error"`
	} `json:"headers"`
	Echoes   []storeEcho `json:"echoes"`
	Failures []struct {
		Name     string `json:"name"`
		Timeout  bool   `json:"timeout"`
		Operator string `json:"operator"`
	} `json:"failures"`
}

// storeEcho is an answer that gives the request's headers back; the table explains it (echoes_about).
type storeEcho struct {
	Name     string          `json:"name"`
	Answer   *string         `json:"answer"`
	Status   int             `json:"status"`
	Body     string          `json:"body"`
	Sample   string          `json:"sample"`
	Says     json.RawMessage `json:"says"`
	Accepted bool            `json:"accepted"`
}

func readMetricsStoreParity(t *testing.T) metricsStoreParity {
	t.Helper()
	raw, err := os.ReadFile(metricsStoreParityFile)
	if err != nil {
		t.Fatal(err)
	}
	var p metricsStoreParity
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	if len(p.Credentials) < 20 || len(p.Headers) < 30 || len(p.URLs) < 5 || len(p.Echoes) < 50 || len(p.Failures) < 13 || p.NotUsable == "" {
		t.Fatalf("the parity table is incomplete: %d credentials, %d headers, %d urls, %d echoes, %d failures", len(p.Credentials),
			len(p.Headers), len(p.URLs), len(p.Echoes), len(p.Failures))
	}
	return p
}

// storeSeen records the requests a loopback store received.
type storeSeen struct {
	mu   sync.Mutex
	reqs []*http.Request
}

func (s *storeSeen) add(r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reqs = append(s.reqs, r.Clone(context.Background()))
}

func (s *storeSeen) headers(name string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []string{}
	for _, r := range s.reqs {
		out = append(out, strings.Join(r.Header.Values(name), "&"))
	}
	return out
}

const oneRPS = `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"1"]}]}}`

func measuring(seen *storeSeen) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.add(r)
		_, _ = io.WriteString(w, oneRPS)
	})
}

// storeAt points a fresh reconciler at url with the settings given as environment, as the chart sets them.
func storeAt(t *testing.T, url string, env map[string]string) *PredictiveAutoscalerReconciler {
	t.Helper()
	t.Setenv("PROMETHEUS_URL", url)
	for _, name := range []string{"PROMETHEUS_AUTH_DIR", "PROMETHEUS_CA_FILE", "PROMETHEUS_HEADERS"} {
		t.Setenv(name, env[name])
	}
	return &PredictiveAutoscalerReconciler{}
}

func measure(r *PredictiveAutoscalerReconciler) (float64, error) {
	return r.queryCurrentRPM(context.Background(), `sum(rate(requests_total[1m]))`)
}

// secretDir is a mounted Secret with these keys.
func secretDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for k, v := range files {
		if err := os.WriteFile(filepath.Join(dir, k), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// Each content of the mounted Secret is sent exactly as documented or refused with the documented message, and a
// refused one sends nothing: never a request without credentials.
func TestTheStoreCredentialsFollowTheParityTable(t *testing.T) {
	p := readMetricsStoreParity(t)
	if maxCredentialBytes != p.MaxCredentialBytes {
		t.Fatalf("maxCredentialBytes %d, the table says %d", maxCredentialBytes, p.MaxCredentialBytes)
	}
	for _, tc := range p.Credentials {
		t.Run(tc.Name, func(t *testing.T) {
			seen := &storeSeen{}
			srv := httptest.NewServer(measuring(seen))
			t.Cleanup(srv.Close)
			rpm, err := measure(storeAt(t, srv.URL, map[string]string{"PROMETHEUS_AUTH_DIR": secretDir(t, tc.Files)}))
			got := seen.headers("Authorization")
			if tc.Error == "" {
				if err != nil || rpm != 60 || len(got) != 1 || got[0] != tc.Authorization {
					t.Fatalf("rate %v, error %v, Authorization %q, want %q", rpm, err, got, tc.Authorization)
				}
				return
			}
			if err == nil || !strings.HasSuffix(err.Error(), p.NotUsable+tc.Error) || len(got) != 0 {
				t.Fatalf("error %v, want %q; %d requests sent", err, p.NotUsable+tc.Error, len(got))
			}
		})
	}
	for size, ok := range map[int]bool{p.MaxCredentialBytes: true, p.MaxCredentialBytes + 1: false} {
		seen := &storeSeen{}
		srv := httptest.NewServer(measuring(seen))
		t.Cleanup(srv.Close)
		dir := secretDir(t, map[string]string{"token": strings.Repeat("x", size)})
		_, err := measure(storeAt(t, srv.URL, map[string]string{"PROMETHEUS_AUTH_DIR": dir}))
		if ok != (err == nil) || (!ok && !strings.HasSuffix(err.Error(), p.NotUsable+p.TooLong)) || len(seen.headers("X")) != map[bool]int{true: 1}[ok] {
			t.Fatalf("a token of %d bytes: %v", size, err)
		}
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "token"), 0o700); err != nil { // present, but not readable as a file
		t.Fatal(err)
	}
	if _, err := measure(storeAt(t, "http://127.0.0.1:1", map[string]string{"PROMETHEUS_AUTH_DIR": dir})); err == nil ||
		!strings.Contains(err.Error(), "the key token in the Secret of prometheus.auth.existingSecret cannot be read") {
		t.Fatalf("an unreadable token: %v", err)
	}
}

func TestTheStoreHeadersFollowTheParityTable(t *testing.T) {
	p := readMetricsStoreParity(t)
	for _, tc := range p.Headers {
		t.Run(tc.Name, func(t *testing.T) {
			seen := &storeSeen{}
			srv := httptest.NewServer(measuring(seen))
			t.Cleanup(srv.Close)
			_, err := measure(storeAt(t, srv.URL, map[string]string{"PROMETHEUS_HEADERS": string(tc.Headers)}))
			if tc.Error != "" {
				if err == nil || !strings.HasSuffix(err.Error(), p.NotUsable+tc.Error) || len(seen.reqs) != 0 {
					t.Fatalf("error %v, want %q; %d requests sent", err, tc.Error, len(seen.reqs))
				}
				return
			}
			var want map[string]string
			if jerr := json.Unmarshal(tc.Headers, &want); jerr != nil || err != nil {
				t.Fatal(jerr, err)
			}
			for name, value := range want {
				if got := seen.headers(name); len(got) != 1 || got[0] != value {
					t.Fatalf("%s: %q, want %q", name, got, value)
				}
			}
		})
	}
	for raw, want := range map[string]string{
		`{"X-Scope-OrgID":"a","x-scope-orgid":"b"}`: p.HeadersTwice, // one of the two would win at random
		`null`:  p.HeadersNotAMap,
		`["a"]`: p.HeadersNotAMap,
		`{`:     p.HeadersNotAMap,
	} {
		if _, err := measure(storeAt(t, "http://127.0.0.1:1", map[string]string{"PROMETHEUS_HEADERS": raw})); err == nil ||
			!strings.HasSuffix(err.Error(), p.NotUsable+want) {
			t.Fatalf("%s: %v, want %q", raw, err, want)
		}
	}
}

// Prometheus answers a path with a doubled slash with a redirect, which is followed only without credentials and headers: a
// prometheus.url copied with its final slash stopped every measurement as soon as one of them was set.
func TestAFinalSlashOfTheStoreURLIsIgnored(t *testing.T) {
	for _, tc := range readMetricsStoreParity(t).URLs {
		for name, env := range map[string]map[string]string{
			"no access settings": nil,
			"a token":            {"PROMETHEUS_AUTH_DIR": secretDir(t, map[string]string{"token": "tok-1"})},
			"a header":           {"PROMETHEUS_HEADERS": `{"X-Scope-OrgID":"team-a"}`},
		} {
			t.Run(tc.Name+"/"+name, func(t *testing.T) {
				seen := &storeSeen{}
				srv := httptest.NewServer(measuring(seen))
				t.Cleanup(srv.Close)
				if rpm, err := measure(storeAt(t, srv.URL+tc.URL, env)); err != nil || rpm != 60 {
					t.Fatalf("rate %v, error %v", rpm, err)
				}
				if len(seen.reqs) != 1 || seen.reqs[0].URL.Path != tc.Base+"/api/v1/query" {
					t.Fatalf("%d requests, the first for %s, want one for %s/api/v1/query", len(seen.reqs), seen.reqs[0].URL.Path, tc.Base)
				}
			})
		}
	}
}

// The kubelet replaces the files when the Secret changes: the next query uses them, whatever kind they are, and a
// Secret that disappears stops the queries.
func TestARotatedSecretIsUsedByTheNextQuery(t *testing.T) {
	seen := &storeSeen{}
	srv := httptest.NewServer(measuring(seen))
	t.Cleanup(srv.Close)
	dir := secretDir(t, map[string]string{"token": "first\n"})
	r := storeAt(t, srv.URL, map[string]string{"PROMETHEUS_AUTH_DIR": dir, "PROMETHEUS_HEADERS": `{"X-Scope-OrgID":"team-a"}`})
	step := func(files map[string]string, ok bool) {
		t.Helper()
		for _, k := range []string{"token", "username", "password"} {
			_ = os.Remove(filepath.Join(dir, k))
			if v, has := files[k]; has {
				if err := os.WriteFile(filepath.Join(dir, k), []byte(v), 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
		if _, err := measure(r); (err == nil) != ok {
			t.Fatalf("%d keys: %v", len(files), err)
		}
	}
	step(map[string]string{"token": "first\n"}, true)
	step(map[string]string{"token": "second"}, true)
	step(map[string]string{"username": "reader", "password": "third"}, true)
	step(nil, false)
	step(map[string]string{"token": "fourth"}, true)
	want := []string{"Bearer first", "Bearer second", "Basic " + base64.StdEncoding.EncodeToString([]byte("reader:third")), "Bearer fourth"}
	if got := seen.headers("Authorization"); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("Authorization %q, want %q", got, want)
	}
	if got := seen.headers("X-Scope-OrgID"); strings.Join(got, ",") != "team-a,team-a,team-a,team-a" {
		t.Fatalf("X-Scope-OrgID %q", got)
	}
}

// issuedCert is a server certificate for 127.0.0.1 signed by an intermediate CA, and that CA's own certificate, which is
// not self-signed: what a private PKI often hands out as its ca.crt.
func issuedCert(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	sign := func(tmpl, parent *x509.Certificate, pub, signer *ecdsa.PrivateKey) *x509.Certificate {
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &pub.PublicKey, signer)
		if err != nil {
			t.Fatal(err)
		}
		c, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	template := func(name string, ca bool) *x509.Certificate {
		serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
		c := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour),
			NotAfter: time.Now().Add(time.Hour), IsCA: ca, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature}
		if ca {
			c.KeyUsage |= x509.KeyUsageCertSign
		} else {
			c.IPAddresses, c.ExtKeyUsage = []net.IP{net.ParseIP("127.0.0.1")}, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		}
		return c
	}
	keys := make([]*ecdsa.PrivateKey, 3)
	for i := range keys {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = k
	}
	root := sign(template("root", true), template("root", true), keys[0], keys[0])
	middle := sign(template("intermediate", true), root, keys[1], keys[0])
	leaf := sign(template("store", false), middle, keys[2], keys[1])
	return tls.Certificate{Certificate: [][]byte{leaf.Raw}, PrivateKey: keys[2]},
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: middle.Raw})
}

// An https store with a private CA: only that CA is trusted, the certificate and the host name are always checked, a CA
// that is not usable sends nothing, and a rotated CA is used by the next query.
func TestTheStoreCAIsVerifiedOnEveryQuery(t *testing.T) {
	p := readMetricsStoreParity(t)
	seen, otherSeen := &storeSeen{}, &storeSeen{}
	srv, other := ownCertServer(t, measuring(seen)), ownCertServer(t, measuring(otherSeen))
	path := caFileOf(t, srv)
	r := storeAt(t, srv.URL, map[string]string{"PROMETHEUS_CA_FILE": path, "PROMETHEUS_AUTH_DIR": secretDir(t, map[string]string{"token": "tok-1"})})
	for i := 0; i < 2; i++ {
		if rpm, err := measure(r); err != nil || rpm != 60 {
			t.Fatalf("a store with the configured CA: %v %v", rpm, err)
		}
	}
	if seen.reqs[0].RemoteAddr != seen.reqs[1].RemoteAddr {
		t.Fatal("an unchanged CA must keep its connection")
	}
	only := x509.NewCertPool()
	only.AddCert(srv.Certificate())
	if !r.metricsStore().transport.TLSClientConfig.RootCAs.Equal(only) {
		t.Fatal("the configured CA must be the only one trusted")
	}
	writeCA(t, path, other) // rotated to another CA: this store is not trusted any more, on the very next query
	if _, err := measure(r); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("another CA must not be trusted: %v", err)
	}
	for content, want := range map[string]string{"": p.CAInvalid, "not a certificate": p.CAInvalid} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := measure(r); err == nil || !strings.HasSuffix(err.Error(), p.NotUsable+want) {
			t.Fatalf("CA %q: %v", content, err)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := measure(r); err == nil || !strings.HasSuffix(err.Error(), p.NotUsable+p.CAMissing) {
		t.Fatalf("a missing CA: %v", err)
	}
	if n := len(seen.reqs); n != 2 || len(otherSeen.reqs) != 0 {
		t.Fatalf("%d requests reached the store, want only the first two", n)
	}
	writeCA(t, path, srv)
	if _, err := measure(r); err != nil || len(seen.reqs) != 3 {
		t.Fatalf("the restored CA must be used at once: %v", err)
	}
	// Without the CA the system roots apply, and they do not know this store.
	if _, err := measure(storeAt(t, srv.URL, nil)); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("the system roots must not trust a private CA: %v", err)
	}
	// ca.crt may be an intermediate: a private PKI often gives out nothing else.
	cert, ca := issuedCert(t)
	issued := httptest.NewUnstartedServer(measuring(seen))
	issued.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	issued.StartTLS()
	t.Cleanup(issued.Close)
	if err := os.WriteFile(path, ca, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := measure(storeAt(t, issued.URL, map[string]string{"PROMETHEUS_CA_FILE": path})); err != nil {
		t.Fatalf("an intermediate CA: %v", err)
	}
	// The host name is checked too: this certificate names 127.0.0.1 only.
	renamed := storeAt(t, strings.Replace(issued.URL, "127.0.0.1", "localhost", 1), map[string]string{"PROMETHEUS_CA_FILE": path})
	if _, err := measure(renamed); err == nil || !strings.Contains(err.Error(), "certificate is not valid for") {
		t.Fatalf("another host name must not be accepted: %v", err)
	}
	// A CA says that TLS is expected: a plain http URL next to it is a mistake, not a store without TLS.
	plainSeen := &storeSeen{}
	plain := httptest.NewServer(measuring(plainSeen))
	t.Cleanup(plain.Close)
	if _, err := measure(storeAt(t, plain.URL, map[string]string{"PROMETHEUS_CA_FILE": path})); err == nil ||
		!strings.HasSuffix(err.Error(), p.NotUsable+p.CAWithoutHTTPS) || len(plainSeen.reqs) != 0 {
		t.Fatalf("a CA with an http URL: %v", err)
	}
}

// A store that offers HTTP/2 is asked over HTTP/1.1, with a private CA and without one: in HTTP/2 a server can hold Go's client
// past every deadline (storeTransport).
func TestTheStoreIsAskedOverHTTP1(t *testing.T) {
	seen := &storeSeen{}
	srv := httptest.NewUnstartedServer(measuring(seen))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	before := http.DefaultTransport
	http.DefaultTransport = srv.Client().Transport // it trusts this store, in place of the system's CAs
	t.Cleanup(func() { http.DefaultTransport = before })
	resp, err := http.Get(srv.URL) // and it is in use: from here on its settings offer HTTP/2
	if err != nil || resp.ProtoMajor != 2 {
		t.Fatalf("the store does not speak HTTP/2: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	token := map[string]string{"PROMETHEUS_AUTH_DIR": secretDir(t, map[string]string{"token": "tok-1"})}
	for _, env := range []map[string]string{nil, token, {"PROMETHEUS_CA_FILE": caFileOf(t, srv)}} {
		seen.reqs = nil
		r := storeAt(t, srv.URL, env)
		for i := 0; i < 2; i++ {
			if rpm, err := measure(r); err != nil || rpm != 60 {
				t.Fatalf("%v: %v %v", env, rpm, err)
			}
		}
		if first, second := seen.reqs[0], seen.reqs[1]; first.ProtoMajor != 1 || second.ProtoMajor != 1 || first.RemoteAddr != second.RemoteAddr {
			t.Fatalf("%v: %s and %s, want HTTP/1.1 on one connection", env, first.Proto, second.Proto)
		}
	}
}

// A library that hangs holds the one worker for all autoscalers, whatever deadline the request has. The liveness check says so for
// as long as it lasts.
func TestAReconcileThatDoesNotEndFailsTheLivenessCheck(t *testing.T) {
	r, req, _, _ := recommendHarness(t, autoscalerv1alpha1.ModeRecommend, "600")
	asked, answer, ended := make(chan struct{}, 9), make(chan struct{}), make(chan struct{})
	transport, limit := http.DefaultTransport, stuckAfter
	t.Cleanup(func() { http.DefaultTransport, stuckAfter = transport, limit })
	stuckAfter = 50 * time.Millisecond
	http.DefaultTransport = attemptRoundTripper(func(*http.Request) (*http.Response, error) {
		asked <- struct{}{}
		<-answer
		return nil, io.ErrUnexpectedEOF
	})
	if err := r.Alive(nil); err != nil {
		t.Fatalf("before the first decision: %v", err)
	}
	go func() {
		defer close(ended)
		_, _ = r.Reconcile(context.Background(), req)
	}()
	<-asked
	time.Sleep(2 * stuckAfter)
	if err := r.Alive(nil); err == nil {
		t.Error("the check passes while a reconcile hangs")
	}
	close(answer)
	<-ended
	if err := r.Alive(nil); err != nil {
		t.Errorf("after it has ended: %v", err)
	}
}

// net/http repeats Authorization to the same host (another port or plain http included) and every other header to any
// host a redirect names. With credentials or headers configured nothing is followed; a store without them behaves as
// before.
func TestNoRedirectIsFollowedWithCredentialsOrHeaders(t *testing.T) {
	targetSeen := &storeSeen{}
	target := httptest.NewServer(measuring(targetSeen))
	t.Cleanup(target.Close)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/api/v1/query?leak="+r.Header.Get("Authorization")+r.Header.Get("X-Scope-OrgID"), http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirect.Close)
	auth := secretDir(t, map[string]string{"token": "tok-1"})
	for name, env := range map[string]map[string]string{
		"token":   {"PROMETHEUS_AUTH_DIR": auth},
		"headers": {"PROMETHEUS_HEADERS": `{"X-Scope-OrgID":"team-a"}`},
	} {
		_, err := measure(storeAt(t, redirect.URL, env))
		if err == nil || !strings.Contains(err.Error(), "307") || !strings.Contains(err.Error(), "redirect") ||
			strings.Contains(err.Error(), "tok-1") || strings.Contains(err.Error(), "team-a") {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if len(targetSeen.reqs) != 0 {
		t.Fatalf("the redirect target received %v", targetSeen.headers("Authorization"))
	}
	if rpm, err := measure(storeAt(t, redirect.URL, nil)); err != nil || rpm != 60 || len(targetSeen.reqs) != 1 {
		t.Fatalf("a store without credentials follows redirects as before: %v %v", rpm, err)
	}
}

// A 401 or 403 says so and names the chart values, in the condition and in the event, and the count is held.
func TestARefusedStoreNamesTheChartValues(t *testing.T) {
	p := readMetricsStoreParity(t)
	for status, want := range p.Refused {
		for _, configured := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%v", status, configured), func(t *testing.T) {
				r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
				store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					var code int
					_, _ = fmt.Sscan(status, &code)
					w.WriteHeader(code)
					_, _ = io.WriteString(w, "a login page")
				}))
				t.Cleanup(store.Close)
				t.Setenv("PROMETHEUS_URL", store.URL)
				if configured {
					t.Setenv("PROMETHEUS_AUTH_DIR", secretDir(t, map[string]string{"token": "tok-1"}))
				}
				d := runRPMReconcile(t, r, req, path)
				if d.Action != "keep_current" || d.TelemetryStatus != "unavailable" {
					t.Fatalf("a refused query must hold: %+v", d)
				}
				c := condition(t, r, req.NamespacedName, "TelemetryAvailable")
				if c.Status != "False" || c.Reason != "MetricsUnavailable" || c.Message != want {
					t.Fatalf("TelemetryAvailable %+v, want the message %q", c, want)
				}
				if ev := strings.Join(drain(rec), "\n"); !strings.Contains(ev, want) || strings.Contains(ev, "login page") {
					t.Fatalf("events: %s", ev)
				}
			})
		}
	}
}

// The user's way out of a refusal: with a wrong token the count is held and the condition says what to check; once the
// Secret is corrected the next reconcile measures and scales, without a restart. The store wants all three settings.
func TestACorrectedSecretEndsTheHoldWithoutARestart(t *testing.T) {
	r, req, path, _ := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	store := ownCertServer(t, http.HandlerFunc(func(w http.ResponseWriter, hr *http.Request) {
		if hr.Header.Get("Authorization") != "Bearer right" || hr.Header.Get("X-Scope-OrgID") != "team-a" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, rateBody(t, "3000"))
	}))
	dir := secretDir(t, map[string]string{"token": "wrong"})
	t.Setenv("PROMETHEUS_URL", store.URL)
	t.Setenv("PROMETHEUS_AUTH_DIR", dir)
	t.Setenv("PROMETHEUS_CA_FILE", caFileOf(t, store))
	t.Setenv("PROMETHEUS_HEADERS", `{"X-Scope-OrgID":"team-a"}`)
	if d := runRPMReconcile(t, r, req, path); d.Action != "keep_current" || d.AppliedReplicas != 1 {
		t.Fatalf("a wrong token must hold: %+v", d)
	}
	if c := condition(t, r, req.NamespacedName, "TelemetryAvailable"); !strings.Contains(c.Message, "prometheus.auth.existingSecret") {
		t.Fatalf("TelemetryAvailable %+v", c)
	}
	writeToken(t, filepath.Join(dir, "token"), "right")
	if d := runRPMReconcile(t, r, req, path); d.Action != "scale_up" || d.AppliedReplicas != 5 || d.CurrentRPM != 3000 {
		t.Fatalf("the corrected Secret must be used at once: %+v", d)
	}
	if c := condition(t, r, req.NamespacedName, "TelemetryAvailable"); c.Status != "True" {
		t.Fatalf("TelemetryAvailable %+v", c)
	}
}

// What the access settings of the tests below hold. No six characters in a row of them are part of any message.
const (
	secretToken, secretUser, secretPassword = "zq7-Kx9w.Vt4~Jp2", "uq8Hn3xB", "Wz5!mR7+kD9~"
	secretTenant, secretNumber              = "tQ6-yL2f_8Gs", "739184291737200"
)

// quotes is a part of the settings that text repeats, or "".
func quotes(text string) string {
	basic := base64.StdEncoding.EncodeToString([]byte(secretUser + ":" + secretPassword))
	for _, s := range []string{secretToken, secretUser, secretPassword, secretTenant, basic} {
		for i := 0; i+6 <= len(s); i++ {
			if strings.Contains(text, s[i:i+6]) {
				return s[i : i+6]
			}
		}
	}
	for i := 0; i < 4; i++ { // all but the end of the number, also when one is taken from it or it is printed as a float
		if part := secretNumber[i : i+8]; strings.Contains(text, part) {
			return part
		}
	}
	return ""
}

// says are the words of the message for this answer that the table names, "" when the operator may accept the answer.
func (e storeEcho) says(t *testing.T, p metricsStoreParity) string {
	t.Helper()
	switch {
	case p.Refused[fmt.Sprint(e.Status)] != "":
		return p.Refused[fmt.Sprint(e.Status)]
	case e.Status >= 300 && e.Status < 400:
		return fmt.Sprintf("VM returned status %d: a redirect, which is not followed with credentials or headers configured", e.Status)
	case e.Status != 0:
		return fmt.Sprintf("VM returned status %d (the answer is not shown", e.Status)
	case len(e.Says) == 0:
		return ""
	}
	var words struct{ Operator string }
	if json.Unmarshal(e.Says, &words.Operator) != nil { // not one text for both languages
		if err := json.Unmarshal(e.Says, &words); err != nil {
			t.Fatal(err)
		}
	}
	return strings.ReplaceAll(words.Operator, "{type}", "vector")
}

// echoFill replaces what does not depend on the query.
var echoFill = strings.NewReplacer("{time}", "1", "{type}", "vector", "{zeros}", strings.Repeat("0", 400),
	"{deep}", strings.Repeat("[", 100_000), "{filler}", strings.Repeat("x", 11<<20))

// raw is the answer to r as it goes over the wire: each character of the table is one byte.
func (e storeEcho) raw(r *http.Request) []byte {
	answer := e.Body
	switch {
	case e.Answer != nil:
		answer = *e.Answer
	case e.Sample != "":
		answer = `{"status":"success","data":{"resultType":"{type}","result":[{"value":` + e.Sample + `}]}}`
	}
	if e.Answer == nil {
		answer = fmt.Sprintf("HTTP/1.1 %d {authorization}\r\nContent-Length: {length}\r\nWWW-Authenticate: {authorization}\r\n\r\n%s",
			max(e.Status, 200), answer)
	}
	bytewise := make([]byte, 0, len(answer))
	for _, c := range answer {
		bytewise = append(bytewise, byte(c))
	}
	authorization := r.Header.Get("Authorization")
	if authorization == "" { // plain headers alone are protected too
		authorization = "Tenant " + r.Header.Get("X-Scope-OrgID")
	}
	_, credential, _ := strings.Cut(authorization, " ")
	filled := echoFill.Replace(strings.NewReplacer("{authorization}", authorization, "{credential}", credential,
		"{tenant}", r.Header.Get("X-Scope-OrgID"), "{number}", r.Header.Get("X-Account")).Replace(string(bytewise)))
	head, body, _ := strings.Cut(filled, "\r\n\r\n")
	return []byte(strings.Replace(head, "{length}", fmt.Sprint(len(body)), 1) + strings.TrimPrefix(filled, head))
}

// answer reads the query and gives its headers back.
func (e storeEcho) answer(conn net.Conn) {
	if r, err := http.ReadRequest(bufio.NewReader(conn)); err == nil {
		_, _ = conn.Write(e.raw(r)) // fails when the client has read enough
	}
}

// hostileStore has one connection, which it leaves to talk. ended returns when the client has given it up: its transport has
// then written all it writes to the log.
func hostileStore(t *testing.T, ln net.Listener, talk func(net.Conn)) (ended func()) {
	t.Helper()
	t.Cleanup(func() { _ = ln.Close() })
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		talk(conn)
		if half, ok := conn.(interface{ CloseWrite() error }); ok {
			_ = half.CloseWrite()
		}
		_, _ = io.Copy(io.Discard, conn)
	}()
	return func() {
		t.Helper()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatal("the client keeps the connection")
		}
	}
}

func loopback(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

// everything runs one reconcile and gives all the operator says: its log and that of the libraries, the ledger, the status and
// the events.
func everything(t *testing.T, r *PredictiveAutoscalerReconciler, req ctrl.Request, path string, rec *events.FakeRecorder,
	ended func()) (decisionRecord, map[string]string) {
	t.Helper()
	var own, libraries bytes.Buffer
	r.Log = funcr.New(func(prefix, args string) { fmt.Fprintln(&own, prefix, args) }, funcr.Options{Verbosity: 10})
	log.SetOutput(&libraries)
	defer log.SetOutput(os.Stderr)
	d := runRPMReconcile(t, r, req, path)
	ended()
	log.SetOutput(os.Stderr) // nobody writes to the buffer any more
	ledger, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	status, err := json.Marshal(getPA(t, r, req).Status)
	if err != nil {
		t.Fatal(err)
	}
	return d, map[string]string{"log": own.String(), "libraries' log": libraries.String(), "ledger": string(ledger), "status": string(status),
		"events": strings.Join(drain(rec), "\n")}
}

func nothingIsQuoted(t *testing.T, said map[string]string) {
	t.Helper()
	for where, text := range said {
		if part := quotes(text); part != "" {
			t.Errorf("the %s repeats %q of the access settings: %s", where, part, shorten(text, 2000))
		}
	}
}

// The access settings of the tests below, one per way to be protected.
func protectedAccess(t *testing.T) map[string]map[string]string {
	headers := `{"X-Scope-OrgID":"` + secretTenant + `","X-Account":"` + secretNumber + `"}`
	basic := map[string]string{"username": secretUser, "password": secretPassword}
	return map[string]map[string]string{
		"token":   {"PROMETHEUS_AUTH_DIR": secretDir(t, map[string]string{"token": secretToken}), "PROMETHEUS_HEADERS": headers},
		"basic":   {"PROMETHEUS_AUTH_DIR": secretDir(t, basic), "PROMETHEUS_HEADERS": headers},
		"headers": {"PROMETHEUS_HEADERS": headers},
	}
}

// A store, or a proxy in front of it, may give the request's headers back at any place of its answer. With credentials or
// headers configured nothing of them reaches the log (net/http writes to the standard one itself), the errors, the status,
// the events or the decision ledger; and the message still names the class of the problem. It is the same for each kind of
// access, although the credentials differ in every character and in length: not one character of them is quoted.
func TestNothingOfTheCredentialsLeaks(t *testing.T) {
	p, messages := readMetricsStoreParity(t), map[string]string{}
	for access, env := range protectedAccess(t) {
		for _, e := range p.Echoes {
			t.Run(access+"/"+e.Name, func(t *testing.T) {
				r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
				ln := loopback(t)
				t.Setenv("PROMETHEUS_URL", "http://"+ln.Addr().String())
				for name, value := range env {
					t.Setenv(name, value)
				}
				d, said := everything(t, r, req, path, rec, hostileStore(t, ln, e.answer))
				nothingIsQuoted(t, said)
				if e.Accepted && d.TelemetryError != nil {
					t.Fatalf("a good answer is refused: %s", *d.TelemetryError)
				}
				if want := e.says(t, p); want != "" {
					if d.TelemetryStatus != "unavailable" || d.TelemetryError == nil || !strings.Contains(*d.TelemetryError, want) {
						t.Fatalf("telemetry %s, want %q; the status: %s", d.TelemetryStatus, want, said["status"])
					}
					if !strings.Contains(said["log"], "Current request rate unavailable") || !strings.Contains(said["status"], "MetricsUnavailable") {
						t.Fatalf("the problem is not reported: %v", said)
					}
					if before, seen := messages[e.Name]; seen && before != *d.TelemetryError {
						t.Fatalf("the message depends on the answer: %q, and with other access settings %q", *d.TelemetryError, before)
					}
					messages[e.Name] = *d.TelemetryError
				}
			})
		}
	}
	// Refused before anything is sent: the message must not quote the value either.
	for name, files := range map[string]map[string]string{"two lines": {"token": secretToken + "\nX: y"},
		"colon": {"username": secretUser + ":x", "password": secretPassword}} {
		t.Run(name, func(t *testing.T) {
			r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
			t.Setenv("PROMETHEUS_URL", "http://127.0.0.1:1")
			t.Setenv("PROMETHEUS_AUTH_DIR", secretDir(t, files))
			d, said := everything(t, r, req, path, rec, func() {})
			if nothingIsQuoted(t, said); d.TelemetryError == nil || !strings.Contains(*d.TelemetryError, p.NotUsable) {
				t.Fatalf("decision %+v", d)
			}
		})
	}
}

// secretCertificate is a self-signed server certificate that carries the token in its subject and in a name, as a store can make one
// after the first query.
func secretCertificate(t *testing.T, change func(*x509.Certificate)) (tls.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(7), Subject: pkix.Name{CommonName: secretToken}, DNSNames: []string{secretToken, "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	change(c)
	der, err := x509.CreateCertificate(rand.Reader, c, c, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// An exchange that ends before there is a whole answer: the message names the class and what to check, and quotes neither a
// certificate, a proxy, a name server nor the peer's last words. A timeout stays one for the callers that ask.
func TestAFailedExchangeNamesItsClassAndQuotesNothing(t *testing.T) {
	echo := "Bearer " + secretToken + " " + secretTenant
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	// said is a peer that says words as soon as it has heard something, and then does what next says.
	said := func(words string, next func(net.Conn)) func(net.Conn) {
		return func(conn net.Conn) {
			_, _ = conn.Read(make([]byte, 64<<10))
			_, _ = io.WriteString(conn, words)
			next(conn)
		}
	}
	ends, waits := func(net.Conn) {}, func(net.Conn) { <-hold }
	plain := func(talk func(net.Conn)) func(*testing.T) string {
		return func(t *testing.T) string {
			ln := loopback(t)
			hostileStore(t, ln, talk)
			return "http://" + ln.Addr().String()
		}
	}
	// secure is a peer with cert that ends each connection; the client trusts ca.
	secure := func(cert tls.Certificate, ca []byte) func(*testing.T) string {
		return func(t *testing.T) string {
			path := filepath.Join(t.TempDir(), "ca.crt")
			if err := os.WriteFile(path, ca, 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PROMETHEUS_CA_FILE", path)
			ln := loopback(t)
			hostileStore(t, tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}}), said("", ends))
			return "https://localhost:" + fmt.Sprint(ln.Addr().(*net.TCPAddr).Port)
		}
	}
	// named is one with a certificate named after the token, which the client trusts.
	named := func(change func(*x509.Certificate)) func(*testing.T) string {
		return secure(secretCertificate(t, change))
	}
	// Two CAs of the same name, where x509 quotes the name: one signed itself, one signed the store's certificate.
	own, _ := secretCertificate(t, func(*x509.Certificate) {})
	_, namesake := secretCertificate(t, func(*x509.Certificate) {})
	issued, _ := issuedCert(t)
	_, renewed := issuedCert(t)
	// through puts tr in place of the transport of a store without a private CA.
	through := func(tr *http.Transport, url string) func(*testing.T) string {
		return func(t *testing.T) string {
			before := http.DefaultTransport
			http.DefaultTransport = tr
			t.Cleanup(func() { http.DefaultTransport = before })
			return url
		}
	}
	unresolved := func(timeout bool) func(*testing.T) string {
		return through(&http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: echo, Name: "store.example", Server: echo, IsTimeout: timeout}}
		}}, "http://store.example")
	}
	stores := map[string]func(*testing.T) string{
		"a closed port": func(*testing.T) string { return "http://127.0.0.1:1" },
		"a reset": plain(said("", func(conn net.Conn) {
			_ = conn.(*net.TCPConn).SetLinger(0)
			_ = conn.Close()
		})),
		"an unknown name":        unresolved(false),
		"a silent name server":   unresolved(true),
		"no answer in time":      plain(waits),
		"half an answer in time": plain(said("HTTP/1.1 200 OK\r\nContent-Length: 900\r\n\r\n{\"status\":\""+echo, waits)),
		"plain HTTP behind https": func(t *testing.T) string {
			return strings.Replace(plain(said("HTTP/1.1 400 "+echo+"\r\n\r\n", ends))(t), "http", "https", 1)
		},
		"a proxy's refusal": func(t *testing.T) string {
			proxy, err := url.Parse(plain(said("HTTP/1.1 407 "+echo+"\r\nProxy-Authenticate: "+echo+"\r\n\r\n", ends))(t))
			if err != nil {
				t.Fatal(err)
			}
			return through(&http.Transport{Proxy: http.ProxyURL(proxy)}, "https://store.example")(t)
		},
		"another CA": secure(own, namesake),
		"a new CA of the same name": func(t *testing.T) string { // its certificate is for the number
			return strings.Replace(secure(issued, renewed)(t), "localhost", "127.0.0.1", 1)
		},
		"a certificate for another host": named(func(c *x509.Certificate) { c.DNSNames = []string{secretToken} }),
		"an expired certificate":         named(func(c *x509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) }),
		"a certificate for clients":      named(func(c *x509.Certificate) { c.ExtKeyUsage[0] = x509.ExtKeyUsageClientAuth }),
	}
	for _, tc := range readMetricsStoreParity(t).Failures {
		t.Run(tc.Name, func(t *testing.T) {
			var libraries bytes.Buffer
			log.SetOutput(&libraries)
			defer log.SetOutput(os.Stderr)
			t.Setenv("PROMETHEUS_AUTH_DIR", secretDir(t, map[string]string{"token": secretToken}))
			store, known := stores[tc.Name]
			if !known {
				t.Fatal("the table has a case that this test does not know")
			}
			t.Setenv("PROMETHEUS_URL", store(t))
			limit := 20 * time.Second
			if tc.Timeout {
				limit = 300 * time.Millisecond
			}
			_, err := measure(&PredictiveAutoscalerReconciler{MetricsStore: newMetricsStoreClientFromEnv(limit)})
			log.SetOutput(os.Stderr) // nobody writes to the buffer any more
			if err == nil || err.Error() != tc.Operator || timeoutError(err) != tc.Timeout || stderrors.Is(err, context.DeadlineExceeded) != tc.Timeout {
				t.Fatalf("%v, want %q (a timeout: %v)", err, tc.Operator, tc.Timeout)
			}
			nothingIsQuoted(t, map[string]string{"error": err.Error(), "libraries' log": libraries.String()})
		})
	}
}

// net/http also logs what a server sends before the query, but that races with the query. So the logger itself is tested.
func TestTheStandardLoggerQuotesNothingOnceTheStoreIsProtected(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	log.SetFlags(0)
	defer func() { log.SetOutput(os.Stderr); log.SetFlags(log.LstdFlags) }()
	said := func(headers string) string {
		out.Reset()
		t.Setenv("PROMETHEUS_HEADERS", headers)
		newMetricsStoreClientFromEnv(time.Second)
		log.Printf("a server says %q; err=<nil>", `a "word" and `+secretToken)
		log.Print("a line without a quotation")
		return out.String()
	}
	if text := said(""); !strings.Contains(text, secretToken) {
		t.Fatalf("without credentials and headers: %s", text)
	}
	const want = "a server says \"(not shown: credentials or headers are configured)\"; err=<nil>\na line without a quotation\n"
	for i := 0; i < 2; i++ { // a second client changes nothing
		if text := said(`{"X-Scope-OrgID":"team-a"}`); text != want {
			t.Fatalf("with a header: %s", text)
		}
	}
}

// A store that never answers looks the same with credentials: a timeout, with the two mistakes behind it named in the condition.
func TestAProtectedStoreThatNeverAnswersNamesThePortAndTheNetworkPolicy(t *testing.T) {
	shortWaits(t, testWaits)
	r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
	ln, hold := loopback(t), make(chan struct{})
	ended := hostileStore(t, ln, func(net.Conn) { <-hold })
	t.Setenv("PROMETHEUS_URL", "http://"+ln.Addr().String())
	for name, value := range protectedAccess(t)["token"] {
		t.Setenv(name, value)
	}
	_, said := everything(t, r, req, path, rec, func() { close(hold); ended() })
	nothingIsQuoted(t, said)
	c := condition(t, r, req.NamespacedName, "TelemetryAvailable")
	for _, want := range []string{"the metrics backend did not answer within", "check the port in prometheus.url",
		"networkPolicy.prometheus", "context deadline exceeded"} {
		if !strings.Contains(c.Message, want) {
			t.Fatalf("TelemetryAvailable %+v, want %q in the message", c, want)
		}
	}
}

// Without credentials and headers there is nothing to protect: the store's own words, and those of the transport, stay in the
// message. An answer with status 200 that is none reads the same in both cases.
func TestAStoreWithoutCredentialsStillExplainsItself(t *testing.T) {
	vmServer(t, `{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\""}`, 400)
	if _, err := measure(&PredictiveAutoscalerReconciler{}); err == nil || !strings.Contains(err.Error(), "bad_data") {
		t.Fatalf("the body of a refused query: %v", err)
	}
	t.Setenv("VICTORIAMETRICS_URL", "http://127.0.0.1:1")
	_, err := measure(&PredictiveAutoscalerReconciler{})
	if err == nil || !strings.Contains(err.Error(), "dial tcp 127.0.0.1:1: connect: connection refused") {
		t.Fatalf("a closed port: %v", err)
	}
	vmServer(t, "<html>a login page</html>", 200)
	_, open := measure(&PredictiveAutoscalerReconciler{})
	t.Setenv("PROMETHEUS_HEADERS", `{"X-Scope-OrgID":"team-a"}`)
	_, err = measure(&PredictiveAutoscalerReconciler{})
	if err == nil || open == nil || err.Error() != open.Error() || !strings.Contains(err.Error(), "check prometheus.url") {
		t.Fatalf("a page with status 200: %v, with headers %v", open, err)
	}
}

// User information in the URL was sent by the operator and dropped by the forecasting service, and it stands in the pod
// spec in plain text. It is refused, and no part of it is shown.
func TestUserInformationInTheStoreURLIsRefused(t *testing.T) {
	p := readMetricsStoreParity(t)
	seen := &storeSeen{}
	srv := httptest.NewServer(measuring(seen))
	t.Cleanup(srv.Close)
	host := strings.TrimPrefix(srv.URL, "http://")
	for _, url := range []string{"http://reader:SECRET@" + host, "http://SECRET@" + host, "http://reader:SEC%RET@" + host, "http://reader:SEC/RET@" + host,
		"http://" + host + "/x@y"} {
		_, err := measure(storeAt(t, url, nil))
		if err == nil || !strings.HasSuffix(err.Error(), p.NotUsable+p.UserInformation) || strings.Contains(err.Error(), "SEC") {
			t.Fatalf("%v", err)
		}
	}
	if len(seen.reqs) != 0 {
		t.Fatalf("%d requests sent", len(seen.reqs))
	}
	// PromQL has an @ of its own.
	if _, err := storeAt(t, srv.URL, nil).queryCurrentRPM(context.Background(), `sum(rate(requests_total[1m] @ end()))`); err != nil {
		t.Fatalf("a query with an @ modifier: %v", err)
	}
}
