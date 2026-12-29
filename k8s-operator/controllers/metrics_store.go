package controllers

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// How the operator reaches the metrics store (chart: prometheus.auth, prometheus.caSecret, prometheus.headers). The
// forecasting service and the trainer follow the same rules with the same messages (ml-engine/data/metrics_store.py;
// testdata/metrics-store-parity.json holds both to them):
//   - PROMETHEUS_AUTH_DIR: a mounted Secret with the key token (sent as "Authorization: Bearer"), or the keys username
//     and password (basic authentication). The files are read on every query, because the kubelet replaces them when the
//     Secret changes. Anything but one usable credential sends no request at all.
//   - PROMETHEUS_CA_FILE: the CA of an https store, read on every query too. The system roots are then not trusted.
//   - PROMETHEUS_HEADERS: a JSON object of plain request headers, such as a tenant ID.
//   - With credentials or headers no redirect is followed: net/http repeats Authorization to the same host, over plain
//     http too, and every other header to any host.
//   - With credentials or headers no error quotes what came back, in a log, a status or an event: the store, or a proxy in
//     front of it, may give the request back at any place of its answer. The text of a library's error quotes the answer too,
//     so a problem is named by its class (storeFailure), the HTTP status and counts.
//   - User information in PROMETHEUS_URL is refused: the forecasting service never sent it, and the URL is shown in logs.

// maxCredentialBytes bounds one key of the Secret (servers commonly refuse request headers of 8 to 16 KiB).
const maxCredentialBytes = 16 << 10

var (
	bearerToken     = regexp.MustCompile(`^[\x21-\x7e]+$`)
	basicCredential = regexp.MustCompile(`^[^\x00-\x1f\x7f]+$`)
	headerName      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	headerValue     = regexp.MustCompile(`^[\x21-\x7e]([\x20-\x7e]*[\x21-\x7e])?$`)
	// Headers that carry credentials (the Secret's job) or that HTTP itself sets.
	reservedHeader = regexp.MustCompile(`(?i)^(authorization|cookie|proxy-.*|host|content-.*|connection|transfer-encoding|accept-encoding|te|trailer|upgrade|expect)$`)
)

const maxHeaderValueBytes = 1024

// storeNotUsable is a local configuration problem: no request was sent.
func storeNotUsable(reason string) error {
	return stderrors.New("metrics store client not usable: " + reason)
}

type metricsStoreClient struct {
	authDir, caFile, headers string
	timeout                  time.Duration
	most                     int64 // no more bytes are read of an answer (0: no limit; the check has one)

	mu        sync.Mutex
	transport *http.Transport
	ca        []byte // what transport trusts; empty: the system's CAs
}

func newMetricsStoreClientFromEnv(timeout time.Duration) *metricsStoreClient {
	c := &metricsStoreClient{authDir: os.Getenv("PROMETHEUS_AUTH_DIR"), caFile: os.Getenv("PROMETHEUS_CA_FILE"),
		headers: os.Getenv("PROMETHEUS_HEADERS"), timeout: timeout}
	if _, done := log.Writer().(unquoted); c.protected() && !done {
		log.SetOutput(unquoted{log.Writer()})
	}
	return c
}

// unquoted leaves out what a line of the standard logger quotes. net/http writes there, with %q, what a server sends unasked,
// behind an answer or before the query, and has no setting against it. Nothing but libraries uses that logger here.
type unquoted struct{ to io.Writer }

var quotation = regexp.MustCompile(`(?s)"(?:[^"\\]|\\.)*(?:"|$)`)

func (w unquoted) Write(line []byte) (int, error) {
	_, err := w.to.Write(quotation.ReplaceAll(line, []byte(`"(not shown: credentials or headers are configured)"`)))
	return len(line), err
}

// protected: requests carry credentials or configured headers.
func (c *metricsStoreClient) protected() bool { return c.authDir != "" || c.headers != "" }

// get sends one GET with the credentials, headers and CA as they are configured now.
func (c *metricsStoreClient) get(ctx context.Context, url string) (*http.Response, error) {
	if strings.Contains(url, "@") { // the query itself is encoded, so an @ comes from PROMETHEUS_URL
		return nil, storeNotUsable("prometheus.url holds user information (an @); put the credentials in the Secret of prometheus.auth.existingSecret")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if err := c.setHeaders(req.Header); err != nil {
		return nil, err
	}
	transport, err := c.storeTransport(req.URL.Scheme)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: c.timeout, Transport: transport}
	if !c.protected() {
		return client.Do(req)
	}
	client.Transport = noLocation{transport}
	resp, err := client.Do(req)
	if err != nil {
		return nil, storeFailure(err)
	}
	return resp, nil
}

// noLocation takes the address out of a redirect: the client then returns the redirect itself. With an address it would
// parse that first, before it asks CheckRedirect, and quote what it cannot parse.
type noLocation struct{ base http.RoundTripper }

func (t noLocation) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if resp != nil {
		resp.Header.Del("Location")
	}
	return resp, err
}

// storeFailure is a failed exchange by its class. err itself is dropped: its text may quote a status line, a header, a name in
// a certificate or a proxy's refusal. A timeout stays one for timeoutError and errors.Is.
func storeFailure(err error) error {
	var (
		lookup    *net.DNSError
		number    syscall.Errno
		authority x509.UnknownAuthorityError
		host      x509.HostnameError
		invalid   x509.CertificateInvalidError
		untrusted *tls.CertificateVerificationError
	)
	switch {
	case stderrors.As(err, &lookup) && lookup.IsTimeout:
		return fmt.Errorf("name resolution of %s failed: %w", lookup.Name, context.DeadlineExceeded)
	case stderrors.As(err, &lookup):
		return stderrors.New("name resolution of " + lookup.Name + " failed")
	case timeoutError(err):
		return context.DeadlineExceeded
	case stderrors.Is(err, context.Canceled):
		return context.Canceled
	case stderrors.As(err, &number):
		return number // the system's words for a number, such as "connection refused"
	case stderrors.As(err, &authority):
		return stderrors.New("certificate signed by unknown authority (check prometheus.caSecret)")
	case stderrors.As(err, &host):
		return stderrors.New("the certificate is not valid for the host in prometheus.url")
	case stderrors.As(err, &invalid) && invalid.Reason == x509.Expired:
		return stderrors.New("the certificate has expired or is not valid yet")
	case stderrors.As(err, &untrusted):
		return stderrors.New("the certificate cannot be verified")
	}
	return stderrors.New("the connection was cut or refused by a proxy, or the answer is not valid HTTP (check http or https, and the port, in prometheus.url)")
}

// statusError is a status other than 200 as an error: 401 and 403 name what to check. Below 500 it refuses this question, and will do so again, but
// for the few that speak of the moment.
func (c *metricsStoreClient) statusError(resp *http.Response) error {
	err := c.statusWords(resp)
	switch code := resp.StatusCode; {
	case code >= 500, code == http.StatusRequestTimeout, code == http.StatusTooEarly, code == http.StatusTooManyRequests:
		return err
	}
	return settledError{err}
}

func (c *metricsStoreClient) statusWords(resp *http.Response) error {
	code := resp.StatusCode
	switch {
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		return fmt.Errorf("the metrics store refused access (HTTP %d %s); check the credentials (chart value prometheus.auth.existingSecret) and, "+
			"if the store has tenants, the tenant header (prometheus.headers)", code, http.StatusText(code))
	case !c.protected():
		body, _ := io.ReadAll(resp.Body)
		return quoted{code, string(body)}
	case code >= 300 && code < 400:
		return fmt.Errorf("VM returned status %d: a redirect, which is not followed with credentials or headers configured; "+
			"set prometheus.url to the address that answers", code)
	}
	return fmt.Errorf("VM returned status %d (the answer is not shown, because credentials or headers are configured)", code)
}

// quoted is a refusal in the words of whoever answered. The check shows the status alone.
type quoted struct {
	code int
	body string
}

func (e quoted) Error() string { return fmt.Sprintf("VM returned status %d: %s", e.code, e.body) }

func (c *metricsStoreClient) setHeaders(h http.Header) error {
	if c.headers != "" {
		var plain map[string]string
		if err := json.Unmarshal([]byte(c.headers), &plain); err != nil || plain == nil {
			return storeNotUsable("prometheus.headers is not a map of text values")
		}
		for _, name := range slices.Sorted(maps.Keys(plain)) {
			value := plain[name]
			if !headerName.MatchString(name) || reservedHeader.MatchString(name) {
				return storeNotUsable("prometheus.headers has a name that is not a header name, or one it may not set " +
					"(such as Authorization, Cookie, Host or Content-*)")
			}
			if len(value) > maxHeaderValueBytes || !headerValue.MatchString(value) {
				return storeNotUsable("the value of " + name + " in prometheus.headers is empty, too long or not printable ASCII")
			}
			if h.Get(name) != "" {
				return storeNotUsable("prometheus.headers names a header twice (header names ignore case)")
			}
			h.Set(name, value)
		}
	}
	if c.authDir == "" {
		return nil
	}
	authorization, err := c.authorization()
	if err != nil {
		return err
	}
	h.Set("Authorization", authorization)
	return nil
}

// authorization reads the mounted Secret: a token, or a username and a password, never both kinds.
func (c *metricsStoreClient) authorization() (string, error) {
	token, err := c.credential("token", bearerToken, "holds a space or a character no token has (store the bare token, without the word Bearer)")
	if err != nil {
		return "", err
	}
	username, err := c.credential("username", basicCredential, "holds a control character")
	if err != nil {
		return "", err
	}
	password, err := c.credential("password", basicCredential, "holds a control character")
	if err != nil {
		return "", err
	}
	switch {
	case token != "" && (username != "" || password != ""):
		return "", storeNotUsable("the Secret of prometheus.auth.existingSecret has token and also username or password; keep one kind")
	case token != "":
		return "Bearer " + token, nil
	case username == "" || password == "":
		return "", storeNotUsable("the Secret of prometheus.auth.existingSecret is missing or has neither token nor both username and password")
	case strings.Contains(username, ":"):
		return "", credentialNotUsable("username", "holds a colon, which basic authentication cannot send")
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password)), nil
}

func credentialNotUsable(key, why string) error {
	return storeNotUsable("the key " + key + " in the Secret of prometheus.auth.existingSecret " + why)
}

// credential is one key of the mounted Secret without its final line end (`echo` and editors add one); "" only when the
// Secret has no such key. The value is never part of an error.
func (c *metricsStoreClient) credential(key string, allowed *regexp.Regexp, otherwise string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(c.authDir, key))
	value := strings.TrimRight(string(raw), "\r\n")
	switch {
	case os.IsNotExist(err):
		return "", nil
	case err != nil:
		return "", credentialNotUsable(key, "cannot be read")
	case value == "":
		return "", credentialNotUsable(key, "is empty")
	case len(value) > maxCredentialBytes:
		return "", credentialNotUsable(key, fmt.Sprintf("is longer than %d bytes", maxCredentialBytes))
	case strings.ContainsAny(value, "\r\n"):
		return "", credentialNotUsable(key, "has more than one line")
	case !allowed.MatchString(value):
		return "", credentialNotUsable(key, otherwise)
	}
	return value, nil
}

// storeTransport trusts the configured CA only, or the system's without one; it is rebuilt when the CA's content changes. It
// speaks HTTP/1.1 only, as the forecasting service does to the same store: in Go's HTTP/2 client (1.25.3) a server that breaks
// the protocol can hold a query past its deadline for ever, and with it one of the few workers of all autoscalers.
func (c *metricsStoreClient) storeTransport(scheme string) (http.RoundTripper, error) {
	var ca []byte
	if c.caFile != "" {
		if scheme != "https" {
			return nil, storeNotUsable("prometheus.caSecret is set, but prometheus.url is not https")
		}
		var err error
		if ca, err = os.ReadFile(c.caFile); err != nil {
			return nil, storeNotUsable("the CA (key ca.crt in the Secret of prometheus.caSecret) is missing or cannot be read")
		}
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok && c.caFile == "" {
		return http.DefaultTransport, nil // a test's
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.transport != nil && bytes.Equal(ca, c.ca) {
		return c.transport, nil
	}
	t := &http.Transport{}
	if ok {
		t = base.Clone()
	}
	t.Protocols = new(http.Protocols)
	t.Protocols.SetHTTP1(true)
	t.MaxIdleConnsPerHost = maxWorkers
	if c.caFile != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca) {
			return nil, storeNotUsable("the CA (key ca.crt in the Secret of prometheus.caSecret) holds no valid certificate")
		}
		t.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	} else if t.TLSClientConfig != nil {
		t.TLSClientConfig.NextProtos = nil // the copy of a transport that was in use offers HTTP/2 here
	}
	if c.transport != nil {
		c.transport.CloseIdleConnections() // verified against the previous CA
	}
	c.transport, c.ca = t, ca
	return t, nil
}
