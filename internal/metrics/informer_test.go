package metrics

import (
	"strings"
	"sync"
	"testing"

	"k8s.io/component-base/metrics/legacyregistry"
)

// --- Informer Identity Tests ---

var allInformerKinds = []InformerKind{
	InformerApplyDesires,
	InformerDeleteDesires,
	InformerReadDesires,
	InformerReadDesireKubeTargets,
}

func TestInformerIdentity_Memoized(t *testing.T) {
	for _, k := range allInformerKinds {
		a := InformerIdentity(k)
		b := InformerIdentity(k)
		if !a.Reserved() || !b.Reserved() {
			t.Fatalf("%s: Reserved() = %v, %v, want true, true", k, a.Reserved(), b.Reserved())
		}
		if a.Name() != b.Name() || a.GroupVersionResource() != b.GroupVersionResource() {
			t.Errorf("%s: repeated calls differ: %v vs %v", k, a.GroupVersionResource(), b.GroupVersionResource())
		}
		if a.Name() != InformerIdentityName {
			t.Errorf("%s: name = %q, want %q", k, a.Name(), InformerIdentityName)
		}
		gvr := a.GroupVersionResource()
		if gvr.Resource != string(k) || gvr.Group != "" || gvr.Version != "" {
			t.Errorf("%s: gvr = %+v, want resource-only with empty group and version", k, gvr)
		}
	}
}

func TestInformerIdentity_UnknownKind(t *testing.T) {
	if id := InformerIdentity("bogus"); id.Reserved() {
		t.Errorf("unknown kind is Reserved(); want unreserved zero identity")
	}
	if id := InformerIdentity(""); id.Reserved() {
		t.Errorf("empty kind is Reserved(); want unreserved zero identity")
	}
	informerMu.Lock()
	_, registered := informerIdentities["bogus"]
	n := len(informerIdentities)
	informerMu.Unlock()
	if registered || n > len(allInformerKinds) {
		t.Errorf("unknown kind was registered: %d identities cached", n)
	}
	for _, k := range allInformerKinds {
		if !InformerIdentity(k).Reserved() {
			t.Errorf("%s no longer Reserved() after an unknown-kind call", k)
		}
	}
}

func TestInformerIdentity_ConcurrentFirstUse(t *testing.T) {
	const goroutines = 32
	type result struct {
		kind InformerKind
		name string
		res  string
		ok   bool
	}
	results := make([][]result, goroutines)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for _, k := range allInformerKinds {
				id := InformerIdentity(k)
				results[i] = append(results[i], result{k, id.Name(), id.GroupVersionResource().String(), id.Reserved()})
			}
		}()
	}
	close(start)
	wg.Wait()

	want := map[InformerKind]result{}
	for _, r := range results[0] {
		want[r.kind] = r
	}
	for i, rs := range results {
		for _, r := range rs {
			if !r.ok {
				t.Errorf("goroutine %d: %s not Reserved()", i, r.kind)
			}
			if r != want[r.kind] {
				t.Errorf("goroutine %d: %s = %+v, want %+v", i, r.kind, r, want[r.kind])
			}
		}
	}
}

func TestInformerIdentity_NoSeriesWithoutInformer(t *testing.T) {
	for _, k := range allInformerKinds {
		InformerIdentity(k)
	}
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	for _, mf := range families {
		if strings.HasPrefix(mf.GetName(), "informer_") {
			t.Errorf("family %s present although no informer was constructed", mf.GetName())
		}
	}
}
