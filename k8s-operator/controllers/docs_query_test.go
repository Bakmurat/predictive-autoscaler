package controllers

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/yaml"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// The queries a reader copies from the guides: the operator takes each of them, and it can replay recorded days with it. What they answer is tested in ml-engine/tests/test_predictive_scaling_guide.py.
func TestTheDocumentedQueriesAreAcceptedAndCanBeReplayed(t *testing.T) {
	fence := regexp.MustCompile("(?ms)^( *)```(yaml|promql)\n(.*?)^ *```$")
	inline := regexp.MustCompile("`(sum\\(rate\\([^`]+)`")
	for page, least := range map[string]int{"predictive-scaling.md": 3, "getting-started.md": 1, "legacy-engine.md": 1, "user-guide.md": 2, "gateways.md": 4, "workers.md": 11,
		"configuration.md": 8, "hpa-on-cpu.md": 1} {
		text, err := os.ReadFile(filepath.Join("..", "..", "docs", page))
		if err != nil {
			t.Fatal(err)
		}
		var queries []string
		var collect func(node interface{})
		collect = func(node interface{}) {
			m, _ := node.(map[string]interface{})
			for key, v := range m {
				if q, ok := v.(string); ok && key == "query" {
					queries = append(queries, q)
				}
				collect(v)
			}
		}
		for _, f := range fence.FindAllStringSubmatch(string(text), -1) {
			if f[2] == "promql" {
				queries = append(queries, f[3])
				continue
			}
			var m interface{} // a file, or a piece of one that is a list
			if err := yaml.Unmarshal([]byte(strings.ReplaceAll("\n"+f[3], "\n"+f[1], "\n")), &m); err != nil {
				t.Fatalf("%s: %v in\n%s", page, err, f[3])
			}
			collect(m)
		}
		for _, q := range inline.FindAllStringSubmatch(string(text), -1) {
			queries = append(queries, q[1])
		}
		checked := 0
		for _, q := range queries {
			if !strings.Contains(q, "rate(") && !strings.Contains(q, "{{ .Name }}") || strings.Contains(q, "...") { // a check to run by hand, or shortened
				continue
			}
			checked++
			compiled, err := compileMetricQuery(&autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: q}, "shop", "web")
			if err != nil {
				t.Errorf("%s: %s: %v", page, q, err)
				continue
			}
			if got := notReplayable(compiled.Query); got != "" {
				t.Errorf("%s: %s: not replayable for %q", page, q, got)
			}
		}
		if checked < least {
			t.Errorf("%s: %d queries found, want at least %d", page, checked, least)
		}
	}
}

// What the pages say to put into a query is accepted there, too: docs/gateways.md leaves the canary of an Ingress out with an empty label, which the operator refuses in its usual form.
func TestTheLabelThatLeavesACanaryOut(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "gateways.md"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	label := regexp.MustCompile("`(,canary=[^`]+)` behind `([^`]+)`, in both lines").FindStringSubmatch(text)
	query := regexp.MustCompile("(?s)query: >-\n(.*?nginx_ingress.*?)\n```").FindStringSubmatch(text)
	if label == nil || query == nil {
		t.Fatal("docs/gateways.md does not say it")
	}
	source := &autoscalerv1alpha1.MetricSource{Preset: autoscalerv1alpha1.PresetPrometheus, Query: strings.ReplaceAll(query[1], label[2], label[2]+label[1])}
	compiled, err := compileMetricQuery(source, "shop", "web")
	if err != nil || strings.Count(compiled.Query, "canary=~") != 2 {
		t.Errorf("%v: %+v", err, compiled)
	}
	source.Query = strings.ReplaceAll(source.Query, "canary=~", "canary=")
	if _, err := compileMetricQuery(source, "shop", "web"); !errors.Is(err, errInvalidMetricQuery) {
		t.Errorf("canary=\"\" is accepted: %v", err)
	}
}

// The quickstart runs what the guide teaches, and its two copies may differ in one block only: the comparison is fair.
func TestTheQuickstartsQueriesAreAcceptedAndCanBeReplayed(t *testing.T) {
	f, err := os.Open(filepath.Join("..", "..", "quickstart", "predictive", "autoscalers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	seen := map[string]string{}
	for docs := yaml.NewYAMLOrJSONDecoder(f, 4096); ; {
		pa := autoscalerv1alpha1.PredictiveAutoscaler{}
		if err := docs.Decode(&pa); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		source := pa.Spec.Metrics.Requests.Source
		compiled, err := compileMetricQuery(source, "demo", "web")
		if err != nil {
			t.Fatalf("%s: %v", pa.Name, err)
		}
		if why := notReplayable(compiled.Query); why != "" {
			t.Errorf("%s: not replayable for %q", pa.Name, why)
		}
		if !strings.Contains(source.Query, "* clamp_max(lifetime(") || !strings.Contains(source.Query, "and count(last_over_time(") {
			t.Errorf("%s: the demo's store is VictoriaMetrics, so its query must be the guide's form for it:\n%s", pa.Name, source.Query)
		}
		seen[pa.Name] = source.Query
	}
	if len(seen) != 2 || seen["web-forecast"] != seen["web-reactive"] {
		t.Errorf("want two autoscalers with the same query, got %v", seen)
	}
}
