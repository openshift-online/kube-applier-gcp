package app

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/leaderelection"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
)

// --- Production Wiring Tests ---
//
// These tests drive the same wiring Run uses, not a hand-built collector, so
// handing a controller the undecorated status CRUD or dropping the collector
// registration turns them red.

// patchingDynamicClient answers every configmap server-side apply with a
// successful result.
func patchingDynamicClient() *dynamicfake.FakeDynamicClient {
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "ConfigMapList"})
	dyn.PrependReactor("patch", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "cm1", "namespace": "default", "generation": int64(3)},
		}}, nil
	})
	return dyn
}

// wiringOptions builds Options over fakes and a private registry that is both
// registered on and gathered from.
func wiringOptions(
	fakeDB *listertesting.FakeKubeApplierDBClient, f *fakeDesireInformers, reg *prometheus.Registry,
) *Options {
	return &Options{
		ManagementCluster:   "mc-1",
		KubeApplierDBClient: fakeDB,
		Informers:           f,
		DynamicClient:       patchingDynamicClient(),
		MetricsRegisterer:   reg,
		MetricsGatherer:     reg,
	}
}

func hasDesireSeries(body string) bool {
	return hasLinePrefix(body, "kube_applier_desires") ||
		hasLinePrefix(body, "kube_applier_desire_convergence_lag_seconds")
}

func TestWireControllers_StatusWritesReachDecoratedCRUD(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fakeDB := listertesting.NewFakeKubeApplierDBClient()
	created, err := fakeDB.ApplyDesireSpecsCRUD().Create(ctx, newConfigMapApplyDesire("cm1"))
	if err != nil {
		t.Fatalf("seed apply spec: %v", err)
	}
	f := newFakeDesireInformers([]kubeapplier.ApplyDesire{*created}, nil, nil, 0)
	o := wiringOptions(fakeDB, f, prometheus.NewRegistry())

	wired, err := o.wireControllers()
	if err != nil {
		t.Fatalf("wireControllers: %v", err)
	}
	if _, ok := wired.db.StatusSource(metrics.DesireTypeApply).Lookup(created.GetDocumentID()); ok {
		t.Fatal("status source knows the desire before any reconcile")
	}

	key, err := keys.ApplyDesireKeyFromDesire(created)
	if err != nil {
		t.Fatalf("derive key: %v", err)
	}
	if err := wired.apply.SyncOnce(ctx, key); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	// The status the controller wrote is visible through the decorator, which
	// proves the controller was handed the decorated status CRUD and not the
	// inner one.
	summary, ok := wired.db.StatusSource(metrics.DesireTypeApply).Lookup(created.GetDocumentID())
	if !ok {
		t.Fatal("status written by the apply controller is not visible to the status source")
	}
	if summary.State != metrics.DesireStateSuccessful {
		t.Errorf("state = %q, want %q", summary.State, metrics.DesireStateSuccessful)
	}
}

func TestWireControllers_RegistersCollector(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fakeDB := listertesting.NewFakeKubeApplierDBClient()
	created, err := fakeDB.ApplyDesireSpecsCRUD().Create(ctx, newConfigMapApplyDesire("cm1"))
	if err != nil {
		t.Fatalf("seed apply spec: %v", err)
	}
	f := newFakeDesireInformers([]kubeapplier.ApplyDesire{*created}, nil, nil, 0)
	reg := prometheus.NewRegistry()
	o := wiringOptions(fakeDB, f, reg)

	wired, err := o.wireControllers()
	if err != nil {
		t.Fatalf("wireControllers: %v", err)
	}

	// Registered but not started: the standby case serves the families as absent.
	if body := scrape(t, reg); hasDesireSeries(body) {
		t.Fatalf("standby scrape has desire series:\n%s", body)
	}

	// Once the informers sync and the status is listed, the collector the
	// wiring registered reports the desire families on the served registry.
	if err := f.startAndSync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := seedStatusSources(ctx, wired.db); err != nil {
		t.Fatal(err)
	}
	body := scrape(t, reg)
	for _, line := range []string{
		`kube_applier_desires{desire_type="apply",state="successful"} 0`,
		`kube_applier_desires{desire_type="delete",state="degraded"} 0`,
		`kube_applier_desires{desire_type="read",state="failing"} 0`,
	} {
		if !hasLine(body, line) {
			t.Errorf("missing line %q in:\n%s", line, body)
		}
	}
	if !hasLinePrefix(body, `kube_applier_desire_convergence_lag_seconds{desire_type="apply"}`) {
		t.Errorf("missing apply convergence lag in:\n%s", body)
	}

	// Register, not MustRegister: wiring twice is an error, not a panic.
	if _, err := o.wireControllers(); err == nil ||
		!strings.Contains(err.Error(), "register desire collector") {
		t.Errorf("second wireControllers error = %v, want a register desire collector error", err)
	}
}

// TestRunControllersUnderLeaderElection_ServesDesireFamilies drives the whole
// elector path. A desire type is reported only when its informer has synced and
// its status source was seeded by a List through the decorated CRUD, so seeing
// all three types proves every controller and cleaner got the decorator.
func TestRunControllersUnderLeaderElection_ServesDesireFamilies(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fakeDB := listertesting.NewFakeKubeApplierDBClient()
	f := newFakeDesireInformers(nil, nil, nil, 0)
	reg := prometheus.NewRegistry()
	o := wiringOptions(fakeDB, f, reg)
	o.LeaderElectionLock = &selfHeldLock{}

	done := make(chan error, 1)
	go func() {
		done <- o.runControllersUnderLeaderElection(ctx, leaderelection.NewLeaderHealthzAdaptor(time.Second))
	}()

	want := []string{
		`kube_applier_desires{desire_type="apply",state="successful"} 0`,
		`kube_applier_desires{desire_type="delete",state="successful"} 0`,
		`kube_applier_desires{desire_type="read",state="successful"} 0`,
		`kube_applier_desire_convergence_lag_seconds{desire_type="apply"} 0`,
		`kube_applier_desire_convergence_lag_seconds{desire_type="delete"} 0`,
		`kube_applier_desire_convergence_lag_seconds{desire_type="read"} 0`,
	}
	deadline := time.Now().Add(30 * time.Second)
	var body string
	for {
		body = scrape(t, reg)
		missing := false
		for _, line := range want {
			if !hasLine(body, line) {
				missing = true
			}
		}
		if !missing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("leader did not serve the desire families for every type within 30s; last scrape:\n%s", body)
		}
		select {
		case err := <-done:
			t.Fatalf("runControllersUnderLeaderElection returned early: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("runControllersUnderLeaderElection = %v, want nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("runControllersUnderLeaderElection did not return after cancel")
	}
}
