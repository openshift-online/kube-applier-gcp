package read_desire_kubernetes

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/component-base/metrics/legacyregistry"
	// This test binary does not import pkg/app, so install the informer metrics
	// provider here. Without it an informer with an Identifier emits no series.
	_ "k8s.io/component-base/metrics/prometheus/clientgo/fifo"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
)

// --- Child Informer Identity Tests ---

const childInformerResource = "readdesire-kube-targets"

// informerSeries gathers legacyregistry and returns the label pairs of every
// series of one informer_* family, preserving empty-valued pairs.
func informerSeries(t *testing.T, family string) []map[string]string {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	var out []map[string]string
	for _, mf := range families {
		if mf.GetName() != family {
			continue
		}
		for _, m := range mf.GetMetric() {
			out = append(out, informerLabels(m.GetLabel()))
		}
	}
	return out
}

// labelPair is the read side of a gathered metric label pair; naming it here
// avoids a direct prometheus/client_model import (and a go.mod change).
type labelPair interface {
	GetName() string
	GetValue() string
}

func informerLabels[P labelPair](pairs []P) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, lp := range pairs {
		m[lp.GetName()] = lp.GetValue()
	}
	return m
}

// sortedLabelSets renders each series as a stable string, sorted, so two
// snapshots compare for exact equality.
func sortedLabelSets(sets []map[string]string) []string {
	out := make([]string, 0, len(sets))
	for _, s := range sets {
		keys := make([]string, 0, len(s))
		for k := range s {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%q", k, s[k]))
		}
		out = append(out, strings.Join(parts, ","))
	}
	sort.Strings(out)
	return out
}

func childSeriesCount(sets []map[string]string) int {
	n := 0
	for _, s := range sets {
		if s["resource"] == childInformerResource {
			n++
		}
	}
	return n
}

func newIdentityChild(t *testing.T, i int, target kubeapplier.ResourceReference, dyn *dynamicfake.FakeDynamicClient) *ReadDesireKubernetesController {
	t.Helper()
	spec := kubeapplier.ReadDesireSpec{ClusterID: "ident-c", NodePoolName: "ident-n", TargetItem: target}
	key := keys.ReadDesireKey{ClusterID: "ident-c", NodePoolName: "ident-n", Name: fmt.Sprintf("ident-d%d", i)}
	c, err := NewReadDesireKubernetesController(
		key, spec, time.Unix(1, 0), dyn,
		listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire](),
	)
	if err != nil {
		t.Fatalf("NewReadDesireKubernetesController: %v", err)
	}
	return c
}

func TestChildInformerIdentity_BoundedAcrossChildren(t *testing.T) {
	const family = "informer_store_resource_version"
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	first := kubeapplier.ResourceReference{Version: "v1", Resource: "configmaps", Namespace: "default", Name: "cm"}

	firstChild := newIdentityChild(t, 0, first, dyn)
	// client-go publishes the resource-version metric once the store has
	// received a list result, even if that list is empty.
	if err := firstChild.informer.GetStore().Replace(nil, "1"); err != nil {
		t.Fatalf("populate first child's store: %v", err)
	}
	afterOne := informerSeries(t, family)
	if got := childSeriesCount(afterOne); got != 1 {
		t.Fatalf("after 1 child: %d series with resource=%s, want exactly 1: %v", got, childInformerResource, sortedLabelSets(afterOne))
	}
	snapOne := sortedLabelSets(afterOne)

	more := []kubeapplier.ResourceReference{
		// three children with the same target as the first
		first, first, first,
		// three with different namespaces, names and a different resource
		{Version: "v1", Resource: "configmaps", Namespace: "other-ns", Name: "cm-b"},
		{Version: "v1", Resource: "secrets", Namespace: "kube-system", Name: "s1"},
		{Group: "apps", Version: "v1", Resource: "deployments", Namespace: "x", Name: "d1"},
	}
	for i, target := range more {
		child := newIdentityChild(t, i+1, target, dyn)
		if err := child.informer.GetStore().Replace(nil, "1"); err != nil {
			t.Fatalf("populate child %d's store: %v", i+1, err)
		}
	}

	afterSeven := informerSeries(t, family)
	if got := childSeriesCount(afterSeven); got != 1 {
		t.Errorf("after 7 children: %d series with resource=%s, want exactly 1", got, childInformerResource)
	}
	if snapSeven := sortedLabelSets(afterSeven); fmt.Sprint(snapOne) != fmt.Sprint(snapSeven) {
		t.Errorf("informer_store_resource_version series changed with child count:\n 1 child:  %v\n 7 children: %v", snapOne, snapSeven)
	}
	for _, s := range afterSeven {
		for _, bad := range []string{"configmaps", "secrets", "deployments", "ident-"} {
			if strings.Contains(s["resource"], bad) || strings.Contains(s["name"], bad) {
				t.Errorf("series %v carries target or document value %q", s, bad)
			}
		}
	}
}

func TestChildInformerIdentity_RunPublishesQueueSeries(t *testing.T) {
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "run-cm", "namespace": "default"},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(), map[schema.GroupVersionResource]string{gvr: "ConfigMapList"}, cm)
	target := kubeapplier.ResourceReference{Version: "v1", Resource: "configmaps", Namespace: "default", Name: "run-cm"}
	c := newIdentityChild(t, 100, target, dyn)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after cancel")
		}
	}()

	deadline := time.Now().Add(10 * time.Second)
	for {
		queue := informerSeries(t, "informer_queued_items")
		latency := informerSeries(t, "informer_processing_latency_seconds")
		if childSeriesCount(queue) > 0 && childSeriesCount(latency) > 0 && c.informer.HasSynced() {
			for family, sets := range map[string][]map[string]string{
				"informer_queued_items":               queue,
				"informer_processing_latency_seconds": latency,
			} {
				for _, s := range sets {
					if s["resource"] != childInformerResource {
						continue
					}
					if s["name"] != metrics.InformerIdentityName {
						t.Errorf("%s: name = %q, want %q", family, s["name"], metrics.InformerIdentityName)
					}
					for _, l := range []string{"group", "version"} {
						v, ok := s[l]
						if !ok {
							t.Errorf("%s: label %q absent, want present and empty (D-05)", family, l)
						} else if v != "" {
							t.Errorf("%s: label %q = %q, want empty (D-05)", family, l, v)
						}
					}
				}
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s series for the child within 10s (queue=%v latency=%v synced=%v)",
				childInformerResource, sortedLabelSets(queue), sortedLabelSets(latency), c.informer.HasSynced())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
