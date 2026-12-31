package controllers

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"regexp"
	"strings"
	"text/template"
	"text/template/parse"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// Metric source (plan item #4). Each PredictiveAutoscaler names the request-rate signal of its target as a PromQL
// template; the operator compiles it once per reconcile and publishes the exact query, its hash and the generation it
// was compiled from in status.metricSource. The forecasting service and the trainer read the query from there (never
// from a request body), and every model, cached forecast and accuracy record is bound to the hash, so a changed signal
// never reuses state built on another one.
//
// Contract (requests-per-second/v1): an instant PromQL expression that returns exactly one series, the target's
// requests per second. Converting to requests per minute happens once, where the operator reads the value.

const (
	metricContract   = "requests-per-second/v1"
	maxRenderedQuery = 8192

	istioQueryTemplate = `sum(rate(istio_requests_total{reporter="destination",destination_workload="{{ .Name }}",destination_workload_namespace="{{ .Namespace }}"}[1m]))`
)

var (
	errInvalidMetricQuery = stderrors.New("invalid metric query")
	templateDefinition    = regexp.MustCompile(`\{\{-?\s*(define|block|template)\b`)
	// emptyMatcher finds an equality matcher without a value (group 1). It steps over every string literal, because what
	// looks like a matcher inside one is none.
	emptyMatcher = regexp.MustCompile("[{,]\\s*([a-zA-Z_][a-zA-Z0-9_]*\\s*=\\s*(?:\"\"|''|``))|" + promString)
)

// unitOf is what the numbers of an autoscaler count, to be put after one of them for a reader. Of a query of the user's own nobody can say it (requests, messages, CPU cores, a
// backlog divided by a time), and then it is nothing.
func unitOf(src *autoscalerv1alpha1.MetricSource) string {
	switch {
	case hasCPU(src):
		return " CPU cores"
	case src != nil && src.Preset == autoscalerv1alpha1.PresetPrometheus:
		return ""
	}
	return " requests per second"
}

type compiledMetricQuery struct {
	Query  string
	SHA256 string
}

// compileMetricQuery renders the request-rate query for the target namespace/name from the PA's source (nil or an
// empty preset = the istio preset, today's signal).
func compileMetricQuery(src *autoscalerv1alpha1.MetricSource, namespace, name string) (compiledMetricQuery, error) {
	preset, text := autoscalerv1alpha1.PresetIstio, istioQueryTemplate
	if src != nil && src.Preset != "" {
		preset = src.Preset
	}
	switch preset {
	case presetCPU:
		q, err := cpuQuery(namespace, name, "")
		if err != nil {
			return compiledMetricQuery{}, err
		}
		return compiledQuery(q), nil
	case autoscalerv1alpha1.PresetIstio:
		if src != nil && src.Query != "" {
			return compiledMetricQuery{}, fmt.Errorf("%w: query is only allowed with preset %q", errInvalidMetricQuery, autoscalerv1alpha1.PresetPrometheus)
		}
	case autoscalerv1alpha1.PresetPrometheus:
		if src == nil || strings.TrimSpace(src.Query) == "" {
			return compiledMetricQuery{}, fmt.Errorf("%w: preset %q needs a query", errInvalidMetricQuery, preset)
		}
		text = src.Query
	default:
		return compiledMetricQuery{}, fmt.Errorf("%w: unknown preset %q", errInvalidMetricQuery, preset)
	}
	q, err := renderQueryTemplate(text, namespace, name)
	if err != nil {
		return compiledMetricQuery{}, err
	}
	for _, m := range emptyMatcher.FindAllStringSubmatch(q, -1) {
		if m[1] != "" {
			return compiledMetricQuery{}, fmt.Errorf("%w: the matcher %s selects the series without that label, not this workload's. "+
				"In a Helm chart, Helm itself fills in {{ .Namespace }} and {{ .Name }}: write the plain names there, or "+
				`{{ "{{ .Namespace }}" }} and {{ "{{ .Name }}" }}`, errInvalidMetricQuery, m[1])
		}
	}
	return compiledQuery(q), nil
}

func compiledQuery(q string) compiledMetricQuery {
	sum := sha256.Sum256([]byte(q)) // the exact rendered bytes: no normalization (whitespace may sit inside literals)
	return compiledMetricQuery{Query: q, SHA256: hex.EncodeToString(sum[:])}
}

// noSeriesHint says what to check when the rate query matched nothing. rate() needs two samples inside its range, so a
// range too short for the scrape interval looks exactly like a wrong label; so does a counter whose newest sample is too
// old for the guard of the documented queries. The harmless cause is named, too: a gateway that was restarted at a quiet time.
func noSeriesHint(src *autoscalerv1alpha1.MetricSource) string {
	if hasCPU(src) {
		return "the store shows no CPU of pods that have been Ready for two minutes. All pods can be new. Otherwise it lacks one of these two series for more than three in ten of them, or has it without their names in the label pod: " +
			"container_cpu_usage_seconds_total of the kubelet (cAdvisor), read every 30 seconds or more often, and kube_pod_status_ready of kube-state-metrics, read with honorLabels: docs/cpu.md"
	}
	hint := "the query matched nothing: its labels select no series, or the newest sample is older than the query allows " +
		"(the store is behind, nobody scrapes, or the counter has disappeared), or nobody has called yet (many counters begin with " +
		"the first request after a start); a range such as [1m] needs a scrape interval of at most a quarter of it"
	if src == nil || src.Preset == "" || src.Preset == autoscalerv1alpha1.PresetIstio {
		hint += "; the istio preset's range is [1m]: with a longer scrape interval use the prometheus preset with a longer range, such as [5m]"
	}
	return hint
}

// renderQueryTemplate renders text with only {{ .Namespace }} and {{ .Name }} substitutions. The parsed tree is
// allowlisted (text, comments and those two fields; text/template's predefined functions exist even with an empty
// FuncMap, so they are rejected structurally), the values are escaped as PromQL string-literal content, and the
// output is capped while rendering.
func renderQueryTemplate(text, namespace, name string) (string, error) {
	if templateDefinition.MatchString(text) { // also a definition named "query", which would replace the body
		return "", fmt.Errorf("%w: define, block and template actions are not allowed", errInvalidMetricQuery)
	}
	t, err := template.New("query").Option("missingkey=error").Parse(text)
	if err != nil {
		return "", fmt.Errorf("%w: %v", errInvalidMetricQuery, err)
	}
	for _, other := range t.Templates() {
		if other.Name() != "query" {
			return "", fmt.Errorf("%w: template definitions are not allowed", errInvalidMetricQuery)
		}
	}
	if t.Tree == nil || t.Tree.Root == nil {
		return "", fmt.Errorf("%w: empty query", errInvalidMetricQuery)
	}
	if err := allowOnlySubstitutions(t.Tree.Root); err != nil {
		return "", err
	}
	out := &cappedBuffer{limit: maxRenderedQuery}
	values := struct{ Namespace, Name string }{promQLStringContent(namespace), promQLStringContent(name)}
	if err := t.Execute(out, values); err != nil {
		return "", fmt.Errorf("%w: %v", errInvalidMetricQuery, err)
	}
	q := out.String()
	if strings.TrimSpace(q) == "" {
		return "", fmt.Errorf("%w: empty query", errInvalidMetricQuery)
	}
	return q, nil
}

func allowOnlySubstitutions(list *parse.ListNode) error {
	for _, node := range list.Nodes {
		switch n := node.(type) {
		case *parse.TextNode, *parse.CommentNode:
		case *parse.ActionNode:
			p := n.Pipe
			if p == nil || len(p.Decl) != 0 || p.IsAssign || len(p.Cmds) != 1 || len(p.Cmds[0].Args) != 1 {
				return fmt.Errorf("%w: only {{ .Namespace }} and {{ .Name }} are allowed, got %s", errInvalidMetricQuery, n)
			}
			f, ok := p.Cmds[0].Args[0].(*parse.FieldNode)
			if !ok || len(f.Ident) != 1 || (f.Ident[0] != "Namespace" && f.Ident[0] != "Name") {
				return fmt.Errorf("%w: only {{ .Namespace }} and {{ .Name }} are allowed, got %s", errInvalidMetricQuery, n)
			}
		default:
			return fmt.Errorf("%w: only {{ .Namespace }} and {{ .Name }} are allowed, got %s", errInvalidMetricQuery, node)
		}
	}
	return nil
}

// promQLStringContent escapes a value for use inside a double-quoted PromQL string literal.
func promQLStringContent(v string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\r", `\r`).Replace(v)
}

type cappedBuffer struct {
	bytes.Buffer
	limit int
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.Len()+len(p) > b.limit {
		return 0, fmt.Errorf("%w: the rendered query exceeds %d bytes", errInvalidMetricQuery, b.limit)
	}
	return b.Buffer.Write(p)
}
