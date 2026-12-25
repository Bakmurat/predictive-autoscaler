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
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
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
//     http too, and every other header to any host. Nor does an error quote the answer's body or its Location, which may
//     echo the request.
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

	mu        sync.Mutex
	ca        []byte // what transport trusts
	transport *http.Transport
}

func newMetricsStoreClientFromEnv(timeout time.Duration) *metricsStoreClient {
	return &metricsStoreClient{authDir: os.Getenv("PROMETHEUS_AUTH_DIR"), caFile: os.Getenv("PROMETHEUS_CA_FILE"),
		headers: os.Getenv("PROMETHEUS_HEADERS"), timeout: timeout}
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
	transport, err := c.caTransport(req.URL.Scheme)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: c.timeout, Transport: transport}
	if c.protected() {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	return client.Do(req)
}

// statusError is a status other than 200 as an error: 401 and 403 name what to check.
func (c *metricsStoreClient) statusError(resp *http.Response) error {
	code := resp.StatusCode
	switch {
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		return fmt.Errorf("the metrics store refused access (HTTP %d %s); check the credentials (chart value prometheus.auth.existingSecret) and, "+
			"if the store has tenants, the tenant header (prometheus.headers)", code, http.StatusText(code))
	case !c.protected():
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("VM returned status %d: %s", code, string(body))
	case code >= 300 && code < 400:
		return fmt.Errorf("VM returned status %d: a redirect, which is not followed with credentials or headers configured; "+
			"set prometheus.url to the address that answers", code)
	}
	return fmt.Errorf("VM returned status %d (the answer is not shown, because credentials or headers are configured)", code)
}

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

// caTransport trusts the configured CA only; it is rebuilt when the file's content changes. Without a CA it is nil:
// http.DefaultTransport at call time.
func (c *metricsStoreClient) caTransport(scheme string) (http.RoundTripper, error) {
	if c.caFile == "" {
		return nil, nil
	}
	if scheme != "https" {
		return nil, storeNotUsable("prometheus.caSecret is set, but prometheus.url is not https")
	}
	ca, err := os.ReadFile(c.caFile)
	if err != nil {
		return nil, storeNotUsable("the CA (key ca.crt in the Secret of prometheus.caSecret) is missing or cannot be read")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.transport != nil && bytes.Equal(ca, c.ca) {
		return c.transport, nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, storeNotUsable("the CA (key ca.crt in the Secret of prometheus.caSecret) holds no valid certificate")
	}
	t := &http.Transport{}
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		t = base.Clone()
	}
	t.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if c.transport != nil {
		c.transport.CloseIdleConnections() // verified against the previous CA
	}
	c.transport, c.ca = t, ca
	return t, nil
}
