package charttest

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

// keepFilterRegex is the exact metricRelabeling keep-filter regex rendered by
// templates/podmonitoring.yaml for the default podMonitoring.keepPrefixes.
// Prometheus relabel regexes are fully anchored (compiled as ^(?s:<regex>)$),
// so the trailing .* is required for prefix matching: a bare alternation would
// keep only series whose entire name is exactly one of the prefixes, which is
// no real series, and Cloud Monitoring would receive nothing. The filter only
// executes inside the GMP collector, so these tests are the only place a wrong
// regex can be caught before it reaches Cloud Monitoring.
const keepFilterRegex = `^(?:(kube_applier_|workqueue_|rest_client_|leader_election_|informer_|go_|process_).*)$`

// defaultPrefixes are the values.yaml defaults for podMonitoring.keepPrefixes,
// in order.
var defaultPrefixes = []string{
	"kube_applier_", "workqueue_", "rest_client_", "leader_election_",
	"informer_", "go_", "process_",
}

// promAnchored compiles re the way Prometheus does for relabel regexes.
func promAnchored(re string) *regexp.Regexp {
	return regexp.MustCompile("^(?s:" + re + ")$")
}

// --- Keep Filter Tests ---

// TestKeepFilter checks the shipped keep regex under Prometheus anchoring:
// every allowlisted family (including histogram suffix series) is kept and
// near-miss decoys are dropped. It needs no helm binary.
func TestKeepFilter(t *testing.T) {
	re := promAnchored(keepFilterRegex)
	kept := []string{
		"kube_applier_desires",
		"kube_applier_desire_convergence_lag_seconds",
		"kube_applier_sync_total",
		"kube_applier_firestore_requests_total",
		"kube_applier_firestore_request_duration_seconds_bucket",
		"kube_applier_firestore_request_duration_seconds_count",
		"kube_applier_watch_stream_errors_total",
		"kube_applier_health",
		"workqueue_depth",
		"rest_client_requests_total",
		"leader_election_master_status",
		"informer_queued_items",
		"informer_processing_latency_seconds_sum",
		"informer_store_resource_version",
		"go_goroutines",
		"process_cpu_seconds_total",
	}
	for _, name := range kept {
		if !re.MatchString(name) {
			t.Errorf("filter drops %q", name)
		}
	}
	dropped := []string{
		"promhttp_metric_handler_requests_total",
		"registered_metrics_total",
		"kubernetes_build_info",
		"apiserver_request_total",
		"kube_state_metrics_x",
		"kube_applier",
		"xkube_applier_x",
		"Kube_applier_x",
		"go",
		"process",
		"processor_x",
		"gox_total",
		"workqueue",
		"",
	}
	for _, name := range dropped {
		if re.MatchString(name) {
			t.Errorf("filter keeps %q", name)
		}
	}

	// Negative control: without the trailing .* the anchored alternation
	// matches only a name that is exactly a prefix, so it keeps nothing real.
	bare := promAnchored("(" + strings.Join(defaultPrefixes, "|") + ")")
	for _, name := range kept {
		if bare.MatchString(name) {
			t.Errorf("bare alternation keeps %q; the negative control is broken", name)
		}
	}
}

// TestKeepFilterPinned pins values.yaml and the template text to the tested
// regex without helm, so a drifted default or a changed join construct fails
// in every go test run.
func TestKeepFilterPinned(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(chartPath, "values.yaml"))
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	var values map[string]any
	if err := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096).Decode(&values); err != nil {
		t.Fatalf("decode values.yaml: %v", err)
	}
	pm := asMap(t, values["podMonitoring"], "podMonitoring values")
	if pm["enabled"] != false {
		t.Errorf("podMonitoring.enabled = %v, want false", pm["enabled"])
	}
	if pm["interval"] != "30s" {
		t.Errorf("podMonitoring.interval = %v, want 30s", pm["interval"])
	}
	var prefixes []string
	for _, p := range asSlice(t, pm["keepPrefixes"], "keepPrefixes") {
		s, ok := p.(string)
		if !ok {
			t.Fatalf("keepPrefixes entry is %T, want string", p)
		}
		prefixes = append(prefixes, s)
	}
	if !reflect.DeepEqual(prefixes, defaultPrefixes) {
		t.Errorf("keepPrefixes = %v, want %v", prefixes, defaultPrefixes)
	}
	if got := "^(?:(" + strings.Join(prefixes, "|") + ").*)$"; got != keepFilterRegex {
		t.Errorf("regex built from values = %q, want %q", got, keepFilterRegex)
	}

	tmpl, err := os.ReadFile(filepath.Join(chartPath, "templates", "podmonitoring.yaml"))
	if err != nil {
		t.Fatalf("read podmonitoring.yaml: %v", err)
	}
	const construct = `regex: {{ printf "^(?:(%s).*)$" (join "|" .Values.podMonitoring.keepPrefixes) | replace "'" "''" | printf "'%s'" }}`
	if !strings.Contains(string(tmpl), construct) {
		t.Errorf("template does not contain the pinned join construct %s", construct)
	}
}

// TestTemplateCouplingPinned pins, without helm, the literals that couple
// podmonitoring.yaml to deployment.yaml (pod label and port name) and the
// presence of every render-time guard. The label and port name are duplicated
// across the two templates, and the helm-gated render tests that check them
// are skipped wherever helm is not installed (nothing in .tekton/ runs
// make chart-test), so without this a rename would leave CI green while GMP
// scrapes nothing. Presence of a guard is all this can check; the guards'
// behaviour is covered by TestPodMonitoringRejectsBadValues.
func TestTemplateCouplingPinned(t *testing.T) {
	read := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(chartPath, "templates", name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		return string(b)
	}
	dep, pm := read("deployment.yaml"), read("podmonitoring.yaml")

	mustMatch := func(what, text, pattern string) {
		t.Helper()
		if !regexp.MustCompile(pattern).MatchString(text) {
			t.Errorf("%s: no match for %s", what, pattern)
		}
	}
	// The Deployment pod template labels the pod and declares the named port.
	mustMatch("deployment.yaml pod labels", dep, `(?m)^  template:\n    metadata:\n      labels:\n        app: kube-applier-gcp\n`)
	mustMatch("deployment.yaml metrics port", dep, `(?m)^\s+- name: metrics\n\s+containerPort: \d+\n`)
	// The PodMonitoring selects that label and scrapes that port.
	mustMatch("podmonitoring.yaml selector", pm, `(?m)^    matchLabels:\n      app: kube-applier-gcp\n`)
	mustMatch("podmonitoring.yaml port", pm, `(?m)^    - port: metrics\n`)

	for _, guard := range []string{
		`kindIs "bool" .Values.podMonitoring.enabled`,
		`kindIs "slice" .Values.podMonitoring.keepPrefixes`,
		`podMonitoring.keepPrefixes must not be empty`,
		`regexMatch "^[a-zA-Z_:][a-zA-Z0-9_:]*$"`,
		`required "podMonitoring.interval is required`,
	} {
		if !strings.Contains(pm, guard) {
			t.Errorf("podmonitoring.yaml lost the guard %s", guard)
		}
	}
}

// --- PodMonitoring Render Tests ---

// pmEndpoint renders the chart with extra flags and returns the single
// PodMonitoring document and its single endpoint.
func pmEndpoint(t *testing.T, args ...string) (map[string]any, map[string]any) {
	t.Helper()
	pm, _ := pmAndDeployment(t, decodeDocs(t, mustRender(t, args...)))
	return pm, endpointOf(t, pm)
}

// pmAndDeployment returns the single PodMonitoring and the single Deployment
// of one render, failing with a named message instead of panicking on an
// index when either is missing or duplicated.
func pmAndDeployment(t *testing.T, docs []map[string]any) (pm, dep map[string]any) {
	t.Helper()
	pms, deps := docsOfKind(docs, "PodMonitoring"), docsOfKind(docs, "Deployment")
	if len(pms) != 1 || len(deps) != 1 {
		t.Fatalf("render has %d PodMonitoring / %d Deployment documents, want 1/1", len(pms), len(deps))
	}
	return pms[0], deps[0]
}

// endpointOf returns the single endpoint of a PodMonitoring document.
func endpointOf(t *testing.T, pm map[string]any) map[string]any {
	t.Helper()
	spec := asMap(t, pm["spec"], "PodMonitoring spec")
	endpoints := asSlice(t, spec["endpoints"], "PodMonitoring endpoints")
	if len(endpoints) != 1 {
		t.Fatalf("PodMonitoring has %d endpoints, want 1", len(endpoints))
	}
	return asMap(t, endpoints[0], "endpoint")
}

// onlyRule returns the single metricRelabeling rule of an endpoint.
func onlyRule(t *testing.T, ep map[string]any) map[string]any {
	t.Helper()
	relabels := asSlice(t, ep["metricRelabeling"], "metricRelabeling")
	if len(relabels) != 1 {
		t.Fatalf("endpoint has %d metricRelabeling rules, want 1", len(relabels))
	}
	return asMap(t, relabels[0], "relabel rule")
}

// TestPodMonitoringRender renders the whole chart with helm in both flag
// states and checks the PodMonitoring contract structurally.
func TestPodMonitoringRender(t *testing.T) {
	t.Run("default_renders_none", func(t *testing.T) {
		docs := decodeDocs(t, mustRender(t))
		if got := docsOfKind(docs, "PodMonitoring"); len(got) != 0 {
			t.Fatalf("default render has %d PodMonitoring documents, want 0", len(got))
		}
	})

	t.Run("disabled_renders_none", func(t *testing.T) {
		docs := decodeDocs(t, mustRender(t, "--set", "podMonitoring.enabled=false"))
		if got := docsOfKind(docs, "PodMonitoring"); len(got) != 0 {
			t.Fatalf("disabled render has %d PodMonitoring documents, want 0", len(got))
		}
	})

	t.Run("enabled_renders_one", func(t *testing.T) {
		docs := decodeDocs(t, mustRender(t, "--set", "podMonitoring.enabled=true"))
		pm, dep := pmAndDeployment(t, docs)
		if got := pm["apiVersion"]; got != "monitoring.googleapis.com/v1" {
			t.Errorf("apiVersion = %v, want monitoring.googleapis.com/v1", got)
		}

		ep := endpointOf(t, pm)
		if ep["port"] != "metrics" {
			t.Errorf("endpoint port = %v, want metrics", ep["port"])
		}
		if !deploymentHasPort(t, dep, "metrics") {
			t.Error("rendered Deployment declares no container port named metrics")
		}

		spec := asMap(t, pm["spec"], "PodMonitoring spec")
		selector := asMap(t, asMap(t, spec["selector"], "selector")["matchLabels"], "matchLabels")
		depSpec := asMap(t, dep["spec"], "Deployment spec")
		tmpl := asMap(t, depSpec["template"], "pod template")
		podLabels := asMap(t, asMap(t, tmpl["metadata"], "template metadata")["labels"], "pod labels")
		if !reflect.DeepEqual(selector, podLabels) {
			t.Errorf("selector matchLabels = %v, want Deployment pod labels %v", selector, podLabels)
		}

		rule := onlyRule(t, ep)
		if rule["regex"] != keepFilterRegex {
			t.Errorf("rendered regex = %v, want %v", rule["regex"], keepFilterRegex)
		}
	})

	t.Run("endpoint_contract", func(t *testing.T) {
		docs := decodeDocs(t, mustRender(t, "--set", "podMonitoring.enabled=true"))
		pm, dep := pmAndDeployment(t, docs)
		ep := endpointOf(t, pm)
		if ep["path"] != "/metrics" {
			t.Errorf("endpoint path = %v, want /metrics", ep["path"])
		}
		if ep["interval"] != "30s" {
			t.Errorf("endpoint interval = %v, want 30s", ep["interval"])
		}
		pmNS := asMap(t, pm["metadata"], "PodMonitoring metadata")["namespace"]
		depNS := asMap(t, dep["metadata"], "Deployment metadata")["namespace"]
		if pmNS != depNS {
			t.Errorf("PodMonitoring namespace = %v, want Deployment namespace %v", pmNS, depNS)
		}
		rule := onlyRule(t, ep)
		if rule["action"] != "keep" {
			t.Errorf("rule action = %v, want keep", rule["action"])
		}
		if !reflect.DeepEqual(rule["sourceLabels"], []any{"__name__"}) {
			t.Errorf("rule sourceLabels = %v, want [__name__]", rule["sourceLabels"])
		}
	})

	t.Run("interval_override", func(t *testing.T) {
		_, ep := pmEndpoint(t, "--set", "podMonitoring.enabled=true", "--set", "podMonitoring.interval=60s")
		if ep["interval"] != "60s" {
			t.Errorf("endpoint interval = %v, want 60s", ep["interval"])
		}
	})

	t.Run("single_prefix", func(t *testing.T) {
		_, ep := pmEndpoint(t, "--set", "podMonitoring.enabled=true",
			"--set-json", `podMonitoring.keepPrefixes=["kube_applier_"]`)
		regex, _ := onlyRule(t, ep)["regex"].(string)
		const want = `^(?:(kube_applier_).*)$`
		if regex != want {
			t.Fatalf("rendered regex = %q, want %q", regex, want)
		}
		re := promAnchored(regex)
		if !re.MatchString("kube_applier_desires") {
			t.Error("single-prefix filter drops kube_applier_desires")
		}
		if re.MatchString("go_goroutines") {
			t.Error("single-prefix filter keeps go_goroutines")
		}
	})

	t.Run("deterministic", func(t *testing.T) {
		first, _ := pmEndpoint(t, "--set", "podMonitoring.enabled=true")
		second, _ := pmEndpoint(t, "--set", "podMonitoring.enabled=true")
		if !reflect.DeepEqual(first, second) {
			t.Error("two renders with identical values produced different PodMonitoring documents")
		}
	})

	t.Run("disabled_ignores_bad_values", func(t *testing.T) {
		out, errOut, err := renderChart(t, "--set", "podMonitoring.enabled=false",
			"--set-json", `podMonitoring.keepPrefixes=[]`, "--set", "podMonitoring.interval=")
		if err != nil {
			t.Fatalf("disabled render with bad values failed: %v\n%s", err, errOut)
		}
		if got := docsOfKind(decodeDocs(t, out), "PodMonitoring"); len(got) != 0 {
			t.Fatalf("disabled render has %d PodMonitoring documents, want 0", len(got))
		}
	})
}

// TestPodMonitoringRejectsBadValues checks that, with collection enabled, a
// values override cannot empty or widen the keep filter or drop the interval:
// the render fails loudly with a named message instead.
func TestPodMonitoringRejectsBadValues(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		// A string is truthy in Go templates even when it reads "false".
		{
			name: "enabled_string_false",
			args: []string{"--set-string", "podMonitoring.enabled=false"},
			want: "podMonitoring.enabled must be a boolean",
		},
		{
			name: "empty_allowlist",
			args: []string{"--set-json", `podMonitoring.keepPrefixes=[]`},
			want: "podMonitoring.keepPrefixes must not be empty",
		},
		{
			name: "non_prefix_entry",
			args: []string{"--set-json", `podMonitoring.keepPrefixes=["kube_applier_.*"]`},
			want: "is not a metric-name prefix",
		},
		// range and join both accept a map: range yields only the values, so
		// without a list-kind check the keys reach the regex unvalidated.
		// The negative control is single_prefix in TestPodMonitoringRender,
		// where a list-shaped override of the same prefix renders fine.
		{
			name: "map_allowlist",
			args: []string{"--set-json", `podMonitoring.keepPrefixes={"a]|.*|x[":"kube_applier_"}`},
			want: "must be a list",
		},
		{
			name: "map_scalar_breakout",
			args: []string{"--set-json", `podMonitoring.keepPrefixes={"x'\n---\nkind: ConfigMap\n#":"kube_applier_"}`},
			want: "must be a list",
		},
		{
			name: "string_allowlist",
			args: []string{"--set", "podMonitoring.keepPrefixes=kube_applier_"},
			want: "must be a list",
		},
		{
			name: "empty_interval",
			args: []string{"--set", "podMonitoring.interval="},
			want: "podMonitoring.interval is required",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"--set", "podMonitoring.enabled=true"}, tc.args...)
			out, errOut, err := renderChart(t, args...)
			if err == nil {
				t.Fatalf("render succeeded, want failure containing %q:\n%s", tc.want, out)
			}
			if !strings.Contains(errOut, tc.want) {
				t.Errorf("render stderr does not contain %q:\n%s", tc.want, errOut)
			}
		})
	}
}

// asMap asserts v is a JSON-style object.
func asMap(t *testing.T, v any, what string) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s is %T, want object", what, v)
	}
	return m
}

// asSlice asserts v is a JSON-style array.
func asSlice(t *testing.T, v any, what string) []any {
	t.Helper()
	s, ok := v.([]any)
	if !ok {
		t.Fatalf("%s is %T, want array", what, v)
	}
	return s
}

// deploymentHasPort reports whether any container of dep declares a
// containerPort named name.
func deploymentHasPort(t *testing.T, dep map[string]any, name string) bool {
	t.Helper()
	spec := asMap(t, dep["spec"], "Deployment spec")
	tmpl := asMap(t, spec["template"], "pod template")
	podSpec := asMap(t, tmpl["spec"], "pod spec")
	for _, c := range asSlice(t, podSpec["containers"], "containers") {
		for _, p := range asSlice(t, asMap(t, c, "container")["ports"], "ports") {
			if asMap(t, p, "port")["name"] == name {
				return true
			}
		}
	}
	return false
}
