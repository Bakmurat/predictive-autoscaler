package controllers

import (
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
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"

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
	if len(p.Credentials) < 20 || len(p.Headers) < 30 || len(p.URLs) < 5 || p.NotUsable == "" {
		t.Fatalf("the parity table is incomplete: %d credentials, %d headers, %d urls", len(p.Credentials), len(p.Headers), len(p.URLs))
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

// A store (or a proxy in front of it) may echo the request in any answer. With credentials or headers configured,
// nothing of them reaches the log, the errors, the status, the events or the decision ledger.
func TestNothingOfTheCredentialsLeaks(t *testing.T) {
	const password, token, tenant = "pw-SECRET-1", "tok-SECRET-2", "tenant-SECRET-3"
	basic := base64.StdEncoding.EncodeToString([]byte("reader-SECRET-4:" + password))
	secrets := []string{"SECRET", basic}
	for name, files := range map[string]map[string]string{
		"token": {"token": token},
		"basic": {"username": "reader-SECRET-4", "password": password},
		// Refused before anything is sent: the message must not quote the value either.
		"two lines": {"token": token + "\nX: y"},
		"colon":     {"username": "reader-SECRET-4:x", "password": password},
	} {
		for _, status := range []int{200, 302, 400, 401, 403, 422, 500, 503} {
			t.Run(fmt.Sprintf("%s/%d", name, status), func(t *testing.T) {
				r, req, path, rec := recommendHarness(t, autoscalerv1alpha1.ModeActive, "3000")
				var log bytes.Buffer
				r.Log = funcr.New(func(prefix, args string) { fmt.Fprintln(&log, prefix, args) }, funcr.Options{Verbosity: 10})
				store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, hr *http.Request) {
					echo := fmt.Sprint(hr.Header)
					w.Header().Set("Location", "/login?"+strings.ReplaceAll(echo, " ", "+"))
					w.WriteHeader(status)
					fmt.Fprintf(w, "you sent %s", echo) // for 200: not an answer either
				}))
				t.Cleanup(store.Close)
				t.Setenv("PROMETHEUS_URL", store.URL)
				t.Setenv("PROMETHEUS_AUTH_DIR", secretDir(t, files))
				t.Setenv("PROMETHEUS_HEADERS", `{"X-Scope-OrgID":"`+tenant+`"}`)
				d := runRPMReconcile(t, r, req, path)
				if d.TelemetryStatus != "unavailable" || d.TelemetryError == nil {
					t.Fatalf("decision %+v", d)
				}
				ledger, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				status, err := json.Marshal(getPA(t, r, req).Status)
				if err != nil {
					t.Fatal(err)
				}
				if log.Len() == 0 || !strings.Contains(log.String(), "Current request rate unavailable") {
					t.Fatalf("the log was not captured: %s", log.String())
				}
				for where, text := range map[string]string{"log": log.String(), "ledger": string(ledger), "status": string(status),
					"events": strings.Join(drain(rec), "\n")} {
					for _, s := range secrets {
						if strings.Contains(text, s) {
							t.Fatalf("%s quotes a credential or header value: %s", where, text)
						}
					}
				}
			})
		}
	}
}

// Without credentials and headers there is nothing to protect: the store's own words stay in the message.
func TestAStoreWithoutCredentialsStillExplainsItself(t *testing.T) {
	vmServer(t, `{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\""}`, 400)
	if _, err := measure(&PredictiveAutoscalerReconciler{}); err == nil || !strings.Contains(err.Error(), "bad_data") {
		t.Fatalf("the body of a refused query: %v", err)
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
