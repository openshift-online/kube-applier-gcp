package informers

import (
	"context"
	"sort"
	"testing"
	"time"

	"k8s.io/client-go/tools/cache"
	"k8s.io/component-base/metrics/legacyregistry"
	// This test binary does not import pkg/app, so install the informer metrics
	// provider here. Without it an informer with an Identifier emits no series.
	_ "k8s.io/component-base/metrics/prometheus/clientgo/fifo"

	"github.com/openshift-online/kube-applier-gcp/internal/database/fakefirestore"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
)

// --- Informer Identity Tests ---

// informerFamilies are the three client-go informer families the Identifier turns on.
var informerFamilies = []string{
	"informer_queued_items",
	"informer_processing_latency_seconds",
	"informer_store_resource_version",
}

// familyLabelSets gathers legacyregistry and returns, for one family, the label
// pairs of every series as maps. It keeps empty-valued pairs and preserves
// presence, so callers can tell a label that is absent from one that is "".
func familyLabelSets(t *testing.T, family string) []map[string]string {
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
			out = append(out, labelMap(m.GetLabel()))
		}
	}
	return out
}

// labelPair is the read side of a gathered metric label pair. Naming it here
// keeps the test from importing prometheus/client_model directly, which would
// turn that indirect requirement into a direct one in go.mod.
type labelPair interface {
	GetName() string
	GetValue() string
}

func labelMap[P labelPair](pairs []P) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, lp := range pairs {
		m[lp.GetName()] = lp.GetValue()
	}
	return m
}

func resourcesOf(sets []map[string]string) []string {
	seen := map[string]bool{}
	for _, s := range sets {
		seen[s["resource"]] = true
	}
	out := make([]string, 0, len(seen))
	for r := range seen {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

func TestInformerIdentifier_FirestoreInformers(t *testing.T) {
	srv := fakefirestore.Start(t)
	inf := NewKubeApplierInformersWithResyncPeriod(srv.Client(t, "specs"), 0)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		inf.RunWithContext(ctx)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("RunWithContext did not return after cancel")
		}
	}()

	applyInf, _ := inf.ApplyDesires()
	deleteInf, _ := inf.DeleteDesires()
	readInf, _ := inf.ReadDesires()

	syncCtx, syncCancel := context.WithTimeout(ctx, 10*time.Second)
	defer syncCancel()
	if !cache.WaitForCacheSync(syncCtx.Done(), applyInf.HasSynced, deleteInf.HasSynced, readInf.HasSynced) {
		t.Fatal("informers did not sync within 10s")
	}

	want := []string{"applydesires", "deletedesires", "readdesires"}
	for _, family := range informerFamilies {
		sets := familyLabelSets(t, family)
		got := map[string]bool{}
		for _, s := range sets {
			got[s["resource"]] = true
		}
		for _, r := range want {
			if !got[r] {
				t.Errorf("family %s has no series for resource %q; resources present: %v", family, r, resourcesOf(sets))
			}
		}
	}

	// Every series of the three families, including any from other tests in this
	// binary, must be under the process name with empty group and version (D-05).
	for _, family := range informerFamilies {
		families, err := legacyregistry.DefaultGatherer.Gather()
		if err != nil {
			t.Fatalf("gather: %v", err)
		}
		for _, mf := range families {
			if mf.GetName() != family {
				continue
			}
			for _, m := range mf.GetMetric() {
				pairs := labelMap(m.GetLabel())
				if v, ok := pairs["name"]; !ok || v != metrics.InformerIdentityName {
					t.Errorf("family %s series %v: name label = %q (present %v), want %q", family, pairs, v, ok, metrics.InformerIdentityName)
				}
				for _, l := range []string{"group", "version"} {
					v, ok := pairs[l]
					if !ok {
						t.Errorf("family %s series %v: label %q is absent from the dto, want present with empty value", family, pairs, l)
						continue
					}
					if v != "" {
						t.Errorf("family %s series %v: label %q = %q, want empty (D-05)", family, pairs, l, v)
					}
				}
			}
		}
	}
	// A8: no assertion on any informer_store_resource_version value.
}

func TestInformerIdentifier_ReservedPerKind(t *testing.T) {
	for _, kind := range []metrics.InformerKind{
		metrics.InformerApplyDesires,
		metrics.InformerDeleteDesires,
		metrics.InformerReadDesires,
	} {
		id := metrics.InformerIdentity(kind)
		if !id.Reserved() {
			t.Errorf("%s: identity is not reserved", kind)
		}
		gvr := id.GroupVersionResource()
		if gvr.Resource != string(kind) {
			t.Errorf("%s: resource = %q, want %q", kind, gvr.Resource, kind)
		}
		if gvr.Group != "" || gvr.Version != "" {
			t.Errorf("%s: group=%q version=%q, want both empty (D-05)", kind, gvr.Group, gvr.Version)
		}
		if id.Name() != metrics.InformerIdentityName {
			t.Errorf("%s: name = %q, want %q", kind, id.Name(), metrics.InformerIdentityName)
		}
	}
}
