package read_desire_manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/openshift-online/kube-applier-gcp/internal/database"
	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/conditions"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/desirestatuscleanup"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/desirestatuswriter"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
)

// --- Sync Metrics Tests ---

// stubSpecReader is a database.SpecReader whose Get returns the configured pair.
type stubSpecReader struct {
	desire *kubeapplier.ReadDesire
	err    error
}

var _ database.SpecReader[kubeapplier.ReadDesire] = stubSpecReader{}

func (r stubSpecReader) Get(context.Context, string) (*kubeapplier.ReadDesire, error) {
	return r.desire, r.err
}

func (r stubSpecReader) List(context.Context) ([]*kubeapplier.ReadDesire, error) {
	return nil, nil
}

// errStatusWriter fails every status write with err.
type errStatusWriter struct{ err error }

var _ desirestatuswriter.StatusWriter[kubeapplier.ReadDesire, keys.ReadDesireKey] = errStatusWriter{}

func (w errStatusWriter) UpdateStatus(context.Context, keys.ReadDesireKey, desirestatuswriter.MutateFunc[kubeapplier.ReadDesire]) error {
	return w.err
}

// panicFactory panics from Build with value.
type panicFactory struct{ value any }

func (f panicFactory) Build(keys.ReadDesireKey, kubeapplier.ReadDesireSpec, time.Time) (PerInstanceController, error) {
	panic(f.value)
}

// failingDeleteCRUD fails Delete with err and otherwise behaves as the embedded FakeCRUD.
type failingDeleteCRUD struct {
	*listertesting.FakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]
	err error
}

func (c *failingDeleteCRUD) Delete(context.Context, string) error { return c.err }

// newMetricsController builds a controller reading specs from reader and
// cleaning status through statusCRUD, with no running children.
func newMetricsController(
	reader database.SpecReader[kubeapplier.ReadDesire],
	statusCRUD database.ResourceCRUD[kubeapplier.ReadDesire],
	factory PerInstanceFactory,
	writer desirestatuswriter.StatusWriter[kubeapplier.ReadDesire, keys.ReadDesireKey],
) *ReadDesireInformerManagingController {
	if writer == nil {
		writer = noopStatusWriter[kubeapplier.ReadDesire, keys.ReadDesireKey]{}
	}
	return &ReadDesireInformerManagingController{
		specFetcher: &readDesireSpecFetcher{reader: reader},
		factory:     factory,
		running:     map[keys.ReadDesireKey]*runningInstance{},
		writer:      writer,
		cleaner: desirestatuscleanup.New[kubeapplier.ReadDesire, *kubeapplier.ReadDesire](
			"test", reader, statusCRUD, desirestatuscleanup.Config{},
		),
	}
}

func newSpecCRUD(t *testing.T, ctx context.Context) *listertesting.FakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire] {
	t.Helper()
	crud := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	if _, err := crud.Create(ctx, newReadDesire(t, configMapTarget("x"))); err != nil {
		t.Fatalf("create: %v", err)
	}
	return crud
}

func TestManagerSyncOnce_Metrics_Launch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	crud := newSpecCRUD(t, ctx)
	factory := &recordingFakeFactory{}
	c := newTestController(crud, factory, nil)
	defer c.stopAll()
	defer cancel()

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	<-factory.fakes[0].started
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "NoErrors")
}

func TestManagerSyncOnce_Metrics_SpecUnchangedSkipped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	crud := newSpecCRUD(t, ctx)
	factory := &recordingFakeFactory{}
	c := newTestController(crud, factory, nil)
	defer c.stopAll()
	defer cancel()

	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("first SyncOnce: %v", err)
	}
	<-factory.fakes[0].started

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("second SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "Skipped")
}

// D-04: an UpdateTime-only change rebuilds the child and counts as a normal
// successful pass, the same outcome as a spec-change rebuild.
func TestManagerSyncOnce_Metrics_UpdateTimeOnlyRebuild(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	crud := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	created, err := crud.Create(ctx, newReadDesire(t, configMapTarget("x")))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	factory := &recordingFakeFactory{}
	c := newTestController(crud, factory, nil)
	defer c.stopAll()
	defer cancel()

	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("first SyncOnce: %v", err)
	}
	<-factory.fakes[0].started

	// Replace the stored copy unchanged: the UpdateTime advances, the spec does not.
	if _, err := crud.Replace(ctx, created); err != nil {
		t.Fatalf("replace: %v", err)
	}

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("second SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "NoErrors")
}

func TestManagerSyncOnce_Metrics_NilDesireSkipped(t *testing.T) {
	ctx := context.Background()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	c := newMetricsController(stubSpecReader{}, statusCRUD, &recordingFakeFactory{}, nil)

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "Skipped")
}

func TestManagerSyncOnce_Metrics_SpecDeleted(t *testing.T) {
	ctx := context.Background()
	specCRUD := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	if _, err := statusCRUD.Create(ctx, newReadDesire(t, configMapTarget("x"))); err != nil {
		t.Fatalf("create status: %v", err)
	}
	c := newMetricsController(specCRUD, statusCRUD, &recordingFakeFactory{}, nil)

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "SpecDeleted")
}

func TestManagerSyncOnce_Metrics_CleanupFails(t *testing.T) {
	ctx := context.Background()
	specCRUD := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	statusCRUD := &failingDeleteCRUD{
		FakeCRUD: listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire](),
		err:      errors.New("status db unavailable"),
	}
	c := newMetricsController(specCRUD, statusCRUD, &recordingFakeFactory{}, nil)

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err == nil {
		t.Fatalf("SyncOnce: want error, got nil")
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "StatusWriteFailed")
}

func TestManagerSyncOnce_Metrics_SpecFetchFailed(t *testing.T) {
	ctx := context.Background()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	c := newMetricsController(stubSpecReader{err: errors.New("specs db unavailable")}, statusCRUD, &recordingFakeFactory{}, nil)

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err == nil {
		t.Fatalf("SyncOnce: want error, got nil")
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "SpecFetchFailed")
}

// D-07: a Build failure is written to the Successful condition and SyncOnce
// returns the status write result, so the workqueue does not retry; the metric
// still counts it as an error with the condition-derived reason.
func TestManagerSyncOnce_Metrics_BuildPreCheckFailed(t *testing.T) {
	ctx := context.Background()
	crud := newSpecCRUD(t, ctx)
	factory := &errorFactory{err: conditions.NewPreCheckError(errors.New("bad target"))}
	c := newTestController(crud, factory, nil)

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "PreCheckFailed")
}

func TestManagerSyncOnce_Metrics_BuildKubeAPIError(t *testing.T) {
	ctx := context.Background()
	crud := newSpecCRUD(t, ctx)
	factory := &errorFactory{err: errors.New("informer setup failed")}
	c := newTestController(crud, factory, nil)

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "KubeAPIError")
}

// D-04 with D-07: the Build-derived reason wins over a failing status write.
func TestManagerSyncOnce_Metrics_BuildFailsAndStatusWriteFails(t *testing.T) {
	ctx := context.Background()
	crud := newSpecCRUD(t, ctx)
	factory := &errorFactory{err: conditions.NewPreCheckError(errors.New("bad target"))}
	c := newTestController(crud, factory, errStatusWriter{err: errors.New("status write failed")})

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err == nil {
		t.Fatalf("SyncOnce: want error, got nil")
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "PreCheckFailed")
}

func TestManagerSyncOnce_Metrics_Panic(t *testing.T) {
	ctx := context.Background()
	crud := newSpecCRUD(t, ctx)
	c := newTestController(crud, panicFactory{value: "build boom"}, nil)

	before := metricstest.SyncSnapshot(t)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = c.SyncOnce(ctx, testKey())
	}()
	after := metricstest.SyncSnapshot(t)

	if recovered != "build boom" {
		t.Fatalf("recovered panic = %v, want %q", recovered, "build boom")
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "Panic")
}
