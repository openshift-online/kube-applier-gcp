package statuscache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/openshift-online/kube-applier-gcp/internal/database"
	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

// --- Status Cache Tests ---

var (
	base = time.Unix(1_000_000, 0)
	t1   = base.Add(1 * time.Second)
	t2   = base.Add(2 * time.Second)
	t3   = base.Add(3 * time.Second)
)

// faultyCRUD is a database.ResourceCRUD whose per-method results are scripted by
// the test, so error paths and out-of-order UpdateTimes can be produced.
type faultyCRUD[T any] struct {
	mu sync.Mutex

	getObj     *T
	getErr     error
	listObjs   []*T
	listErr    error
	createObj  *T
	createErr  error
	replaceObj *T
	replaceErr error
	deleteErr  error

	// afterGet and afterList run after the call has taken its snapshot and before
	// it returns, with no lock held, so a test can interleave another operation
	// with a slow in-flight read.
	afterGet  func()
	afterList func()
	// afterCreate and afterDelete do the same for Create and Delete: the backend
	// has committed the write, and the response has not been delivered yet.
	afterCreate func()
	afterDelete func()
}

var _ database.ResourceCRUD[kubeapplier.ApplyDesire] = (*faultyCRUD[kubeapplier.ApplyDesire])(nil)

func (f *faultyCRUD[T]) Get(context.Context, string) (*T, error) {
	f.mu.Lock()
	obj, err, hook := f.getObj, f.getErr, f.afterGet
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return obj, err
}

func (f *faultyCRUD[T]) List(context.Context) ([]*T, error) {
	f.mu.Lock()
	objs, err, hook := f.listObjs, f.listErr, f.afterList
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return objs, err
}

func (f *faultyCRUD[T]) Create(context.Context, *T) (*T, error) {
	f.mu.Lock()
	obj, err, hook := f.createObj, f.createErr, f.afterCreate
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return obj, err
}

func (f *faultyCRUD[T]) Replace(context.Context, *T) (*T, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.replaceObj, f.replaceErr
}

func (f *faultyCRUD[T]) Delete(context.Context, string) error {
	f.mu.Lock()
	err, hook := f.deleteErr, f.afterDelete
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return err
}

func succeeded() metav1.Condition {
	return metav1.Condition{
		Type: kubeapplier.ConditionTypeSuccessful, Status: metav1.ConditionTrue,
		Reason: kubeapplier.ConditionReasonNoErrors,
	}
}

func failed() metav1.Condition {
	return metav1.Condition{
		Type: kubeapplier.ConditionTypeSuccessful, Status: metav1.ConditionFalse,
		Reason: kubeapplier.ConditionReasonKubeAPIError,
	}
}

func degradedTrue() metav1.Condition {
	return metav1.Condition{
		Type: kubeapplier.ConditionTypeDegraded, Status: metav1.ConditionTrue,
		Reason: kubeapplier.ConditionReasonFailed,
	}
}

// applyStatus builds an ApplyDesire status document.
func applyStatus(id string, updated, observed time.Time, conds ...metav1.Condition) *kubeapplier.ApplyDesire {
	d := &kubeapplier.ApplyDesire{}
	d.SetDocumentID(id)
	d.SetUpdateTime(updated)
	d.Status.ObservedDesireUpdateTime = observed
	d.Status.Conditions = conds
	return d
}

func newApplyCache(
	inner database.ResourceCRUD[kubeapplier.ApplyDesire],
) *CRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire] {
	return NewCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire](
		inner, metrics.DesireTypeApply,
		func(d *kubeapplier.ApplyDesire) ([]metav1.Condition, time.Time) {
			return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
		})
}

// wantSummary fails the test unless Lookup of id returns exactly want.
func wantSummary(
	t *testing.T, c metrics.StatusSource, id string, want metrics.StatusSummary,
) {
	t.Helper()
	got, ok := c.Lookup(id)
	if !ok {
		t.Fatalf("Lookup(%q) found no entry, want %+v", id, want)
	}
	if !got.ObservedDesireUpdateTime.Equal(want.ObservedDesireUpdateTime) || got.State != want.State {
		t.Fatalf("Lookup(%q) = %+v, want %+v", id, got, want)
	}
}

func wantAbsent(t *testing.T, c metrics.StatusSource, id string) {
	t.Helper()
	if got, ok := c.Lookup(id); ok {
		t.Fatalf("Lookup(%q) = %+v, want no entry", id, got)
	}
}

func TestStatusCache_GetUpserts(t *testing.T) {
	ctx := context.Background()
	inner := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	if _, err := inner.Create(ctx, applyStatus("a", time.Time{}, t1, succeeded())); err != nil {
		t.Fatalf("seed: %v", err)
	}
	c := newApplyCache(inner)
	wantAbsent(t, c, "a")

	if _, err := c.Get(ctx, "a"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})
}

func TestStatusCache_GetNotFoundRemoves(t *testing.T) {
	ctx := context.Background()
	inner := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	c := newApplyCache(inner)
	if _, err := c.Create(ctx, applyStatus("a", time.Time{}, t1, succeeded())); err != nil {
		t.Fatalf("Create: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})

	// The document disappears behind the cache's back, as a cleaner would do.
	if err := inner.Delete(ctx, "a"); err != nil {
		t.Fatalf("inner delete: %v", err)
	}
	if _, err := c.Get(ctx, "a"); !database.IsNotFoundError(err) {
		t.Fatalf("Get error = %v, want NotFound", err)
	}
	wantAbsent(t, c, "a")
}

func TestStatusCache_GetOtherErrorKeeps(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	if _, err := c.Create(ctx, applyStatus("a", t1, t1, succeeded())); err != nil {
		t.Fatalf("Create: %v", err)
	}

	inner.getErr = status.Error(codes.Unavailable, "backend down")
	if _, err := c.Get(ctx, "a"); status.Code(err) != codes.Unavailable {
		t.Fatalf("Get error = %v, want Unavailable", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})
}

func TestStatusCache_CreateReplaceUpsertReturned(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		createObj:  applyStatus("a", t1, t1, failed()),
		replaceObj: applyStatus("a", t2, t2, succeeded()),
	}
	c := newApplyCache(inner)

	// The input claims an UpdateTime and conditions that differ from what the
	// store returned; only the returned object may drive the summary.
	if _, err := c.Create(ctx, applyStatus("a", t3, t3, succeeded())); err != nil {
		t.Fatalf("Create: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateFailing})
	if got := c.entries["a"].statusUpdateTime; !got.Equal(t1) {
		t.Fatalf("recorded status UpdateTime after Create = %v, want the returned %v", got, t1)
	}

	if _, err := c.Replace(ctx, applyStatus("a", t3, t3, failed())); err != nil {
		t.Fatalf("Replace: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t2, State: metrics.DesireStateSuccessful})
	if got := c.entries["a"].statusUpdateTime; !got.Equal(t2) {
		t.Fatalf("recorded status UpdateTime after Replace = %v, want the returned %v", got, t2)
	}
}

func TestStatusCache_PreconditionFailedKeeps(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	if _, err := c.Create(ctx, applyStatus("a", t1, t1, succeeded())); err != nil {
		t.Fatalf("Create: %v", err)
	}

	inner.replaceErr = database.NewPreconditionFailedError()
	inner.replaceObj = nil
	if _, err := c.Replace(ctx, applyStatus("a", t1, t2, failed())); !database.IsPreconditionFailedError(err) {
		t.Fatalf("Replace error = %v, want FailedPrecondition", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})
}

func TestStatusCache_DeleteRemoves(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	create := func() {
		t.Helper()
		if _, err := c.Create(ctx, applyStatus("a", t1, t1, succeeded())); err != nil {
			t.Fatalf("Create: %v", err)
		}
		wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})
	}

	create()
	inner.deleteErr = nil
	if err := c.Delete(ctx, "a"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	wantAbsent(t, c, "a")

	create()
	inner.deleteErr = database.NewNotFoundError()
	if err := c.Delete(ctx, "a"); !database.IsNotFoundError(err) {
		t.Fatalf("Delete error = %v, want NotFound passed through", err)
	}
	wantAbsent(t, c, "a")

	// Any other failure leaves the entry alone: the document may still exist.
	create()
	inner.deleteErr = status.Error(codes.Unavailable, "backend down")
	if err := c.Delete(ctx, "a"); status.Code(err) != codes.Unavailable {
		t.Fatalf("Delete error = %v, want Unavailable", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})
}

func TestStatusCache_ListSeedsWithoutPruning(t *testing.T) {
	ctx := context.Background()
	inner := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	c := newApplyCache(inner)

	// "stale" is cached through the decorator and then removed behind its back.
	if _, err := c.Create(ctx, applyStatus("stale", time.Time{}, t1, succeeded())); err != nil {
		t.Fatalf("Create stale: %v", err)
	}
	if err := inner.Delete(ctx, "stale"); err != nil {
		t.Fatalf("inner delete: %v", err)
	}
	for _, id := range []string{"a", "b"} {
		if _, err := inner.Create(ctx, applyStatus(id, time.Time{}, t2, failed())); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	if c.Seeded() {
		t.Fatal("Seeded() = true before any List")
	}

	items, err := c.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("List returned %d items, want 2", len(items))
	}
	if !c.Seeded() {
		t.Error("Seeded() = false after a successful List")
	}
	for _, id := range []string{"a", "b"} {
		wantSummary(t, c, id, metrics.StatusSummary{ObservedDesireUpdateTime: t2, State: metrics.DesireStateFailing})
	}
	// List never prunes: pruning would race with concurrent writes.
	wantSummary(t, c, "stale", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})
}

func TestStatusCache_ListErrorNotSeeded(t *testing.T) {
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		listObjs: []*kubeapplier.ApplyDesire{applyStatus("a", t1, t1, succeeded())},
		listErr:  status.Error(codes.Unavailable, "backend down"),
	}
	c := newApplyCache(inner)
	if _, err := c.List(context.Background()); status.Code(err) != codes.Unavailable {
		t.Fatalf("List error = %v, want Unavailable", err)
	}
	if c.Seeded() {
		t.Error("Seeded() = true after a failing List")
	}
	wantAbsent(t, c, "a")
}

func TestStatusCache_StaleGetDoesNotOverwrite(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		replaceObj: applyStatus("a", t2, t2, succeeded()),
	}
	c := newApplyCache(inner)
	if _, err := c.Replace(ctx, applyStatus("a", t1, t2, succeeded())); err != nil {
		t.Fatalf("Replace: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t2, State: metrics.DesireStateSuccessful})

	// A slower, older read returns the previous document with different
	// conditions; it must not roll the summary back.
	inner.getObj = applyStatus("a", t1, t1, failed())
	if _, err := c.Get(ctx, "a"); err != nil {
		t.Fatalf("stale Get: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t2, State: metrics.DesireStateSuccessful})

	// A read of the same version is accepted, and a newer one always wins.
	inner.getObj = applyStatus("a", t2, t2, failed())
	if _, err := c.Get(ctx, "a"); err != nil {
		t.Fatalf("equal Get: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t2, State: metrics.DesireStateFailing})
	inner.getObj = applyStatus("a", t3, t3, succeeded())
	if _, err := c.Get(ctx, "a"); err != nil {
		t.Fatalf("newer Get: %v", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t3, State: metrics.DesireStateSuccessful})
}

// --- Removal Ordering Tests ---

// A status List that started before a document was deleted carries that
// document in its snapshot. It must not bring the deleted document back.
func TestStatusCache_DeleteDuringListNotResurrected(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		listObjs: []*kubeapplier.ApplyDesire{
			applyStatus("gone", t1, t1, succeeded()),
			applyStatus("kept", t1, t1, failed()),
		},
	}
	c := newApplyCache(inner)
	inner.afterList = func() {
		if err := c.Delete(ctx, "gone"); err != nil {
			t.Errorf("Delete: %v", err)
		}
	}

	if _, err := c.List(ctx); err != nil {
		t.Fatalf("List: %v", err)
	}
	wantAbsent(t, c, "gone")
	wantSummary(t, c, "kept", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateFailing})
	if !c.Seeded() {
		t.Error("Seeded() = false after a successful List")
	}
}

// The same ordering applies to a Get in flight while the document is deleted,
// and to a NotFound Get that is the removal itself.
func TestStatusCache_DeleteDuringGetNotResurrected(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{getObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	inner.afterGet = func() {
		if err := c.Delete(ctx, "a"); err != nil {
			t.Errorf("Delete: %v", err)
		}
	}

	if _, err := c.Get(ctx, "a"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	wantAbsent(t, c, "a")
}

func TestStatusCache_NotFoundGetKeepsNewerEntry(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		getErr:    database.NewNotFoundError(),
		createObj: applyStatus("a", t2, t2, succeeded()),
	}
	c := newApplyCache(inner)
	// The document is created while the Get that will report NotFound is in
	// flight, so the NotFound is older than the entry and must not remove it.
	inner.afterGet = func() {
		if _, err := c.Create(ctx, applyStatus("a", time.Time{}, t2, succeeded())); err != nil {
			t.Errorf("Create: %v", err)
		}
	}

	if _, err := c.Get(ctx, "a"); !database.IsNotFoundError(err) {
		t.Fatalf("Get error = %v, want NotFound", err)
	}
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t2, State: metrics.DesireStateSuccessful})
}

func TestStatusCache_ReplaceNotFoundRemoves(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	if _, err := c.Create(ctx, applyStatus("a", t1, t1, succeeded())); err != nil {
		t.Fatalf("Create: %v", err)
	}

	inner.replaceErr = database.NewNotFoundError()
	if _, err := c.Replace(ctx, applyStatus("a", t1, t2, failed())); !database.IsNotFoundError(err) {
		t.Fatalf("Replace error = %v, want NotFound passed through", err)
	}
	wantAbsent(t, c, "a")
}

// Removals made while no read is in flight must not be remembered, and the ones
// made during a read must be forgotten when it finishes, so ordering state stays
// bounded by the reads in flight and not by the desires ever deleted.
func TestStatusCache_RemovalOrderingStateIsBounded(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		listObjs:  []*kubeapplier.ApplyDesire{applyStatus("x", t1, t1, succeeded())},
		createObj: applyStatus("y", t1, t1, succeeded()),
	}
	c := newApplyCache(inner)
	if _, err := c.Create(ctx, applyStatus("y", t1, t1, succeeded())); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := c.Delete(ctx, "y"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if len(c.tombstones) != 0 || len(c.active) != 0 {
		t.Fatalf("idle cache holds %d tombstones and %d reads, want none", len(c.tombstones), len(c.active))
	}

	inner.afterList = func() {
		if err := c.Delete(ctx, "x"); err != nil {
			t.Errorf("Delete: %v", err)
		}
		c.mu.RLock()
		defer c.mu.RUnlock()
		if len(c.tombstones) != 1 {
			t.Errorf("mid-read cache holds %d tombstones, want 1", len(c.tombstones))
		}
	}
	if _, err := c.List(ctx); err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(c.tombstones) != 0 || len(c.active) != 0 {
		t.Fatalf("idle cache holds %d tombstones and %d reads, want none", len(c.tombstones), len(c.active))
	}

	// With the ordering state gone, a later List is free to bring the document
	// back, because the document may have been re-created meanwhile.
	inner.afterList = nil
	if _, err := c.List(ctx); err != nil {
		t.Fatalf("second List: %v", err)
	}
	wantSummary(t, c, "x", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateSuccessful})
}

// --- Same-Document Serialisation Tests ---

// waitOrTimeout fails the test if ch is not closed in time, so a regression
// cannot hang the suite.
func waitOrTimeout(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// waitContended blocks until a second mutation of documentID is waiting for the
// turn the first one holds. It fails the test if the second mutation reaches the
// backend instead (entered closes), or if neither happens in time, so the test
// cannot pass without having exercised the contention.
func waitContended[T any, PT statusDesire[T]](
	t *testing.T, c *CRUD[T, PT], documentID string, entered <-chan struct{},
) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-entered:
			t.Fatal("a second mutation reached the backend while the first held the document")
		case <-deadline:
			t.Fatal("timed out waiting for a second mutation to wait for the document")
		default:
		}
		c.locksMu.Lock()
		l := c.locks[documentID]
		waiting := l != nil && l.refs >= 2
		c.locksMu.Unlock()
		if waiting {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// joinAll returns a channel that closes when every function has returned, so a
// test can wait for them with a deadline instead of blocking forever.
func joinAll(fns ...func()) <-chan struct{} {
	var wg sync.WaitGroup
	for _, fn := range fns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn()
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return done
}

// A Create that committed before a Delete but whose response arrives after it
// must not bring the deleted status back: the Delete waits for the Create's
// turn to finish, so the cache sees the Create first and then the removal.
func TestStatusCache_DelayedCreateResponseDoesNotResurrect(t *testing.T) {
	ctx := context.Background()
	committed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCreate := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseCreate)
	deleteInner := make(chan struct{})
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	inner.afterCreate = func() {
		close(committed)
		<-release
	}
	inner.afterDelete = func() { close(deleteInner) }

	creating := joinAll(func() {
		if _, err := c.Create(ctx, applyStatus("a", time.Time{}, t1, succeeded())); err != nil {
			t.Errorf("Create: %v", err)
		}
	})
	waitOrTimeout(t, committed, "the Create to commit")
	deleting := joinAll(func() {
		if err := c.Delete(ctx, "a"); err != nil {
			t.Errorf("Delete: %v", err)
		}
	})
	// The Delete must be waiting behind the Create, not at the backend.
	waitContended(t, c, "a", deleteInner)
	releaseCreate()
	waitOrTimeout(t, creating, "the Create to return")
	waitOrTimeout(t, deleting, "the Delete to return")
	wantAbsent(t, c, "a")
}

// A Delete that committed before a re-Create but whose response arrives after
// it must not discard the re-created document's summary: the Create waits for
// the Delete's turn to finish.
func TestStatusCache_DelayedDeleteResponseKeepsRecreatedSummary(t *testing.T) {
	ctx := context.Background()
	committed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseDelete := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseDelete)
	createInner := make(chan struct{})
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t2, t2, succeeded())}
	c := newApplyCache(inner)
	inner.afterDelete = func() {
		close(committed)
		<-release
	}
	inner.afterCreate = func() { close(createInner) }

	deleting := joinAll(func() {
		if err := c.Delete(ctx, "a"); err != nil {
			t.Errorf("Delete: %v", err)
		}
	})
	waitOrTimeout(t, committed, "the Delete to commit")
	creating := joinAll(func() {
		if _, err := c.Create(ctx, applyStatus("a", time.Time{}, t2, succeeded())); err != nil {
			t.Errorf("Create: %v", err)
		}
	})
	waitContended(t, c, "a", createInner)
	releaseDelete()
	waitOrTimeout(t, deleting, "the Delete to return")
	waitOrTimeout(t, creating, "the Create to return")
	wantSummary(t, c, "a", metrics.StatusSummary{ObservedDesireUpdateTime: t2, State: metrics.DesireStateSuccessful})
}

// A caller that gives up while waiting for its turn gets its context's error,
// never reaches the backend, and does not wedge the document or leak its lock.
func TestStatusCache_LockWaitHonoursContextAndIsFreed(t *testing.T) {
	committed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCreate := func() { releaseOnce.Do(func() { close(release) }) }
	// Release on failure too, so a lock that ignores cancellation cannot hang
	// the suite.
	t.Cleanup(releaseCreate)
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	inner.afterCreate = func() {
		close(committed)
		<-release
	}
	var reached atomic.Bool
	inner.afterDelete = func() { reached.Store(true) }

	creating := joinAll(func() {
		if _, err := c.Create(context.Background(), applyStatus("a", time.Time{}, t1, succeeded())); err != nil {
			t.Errorf("Create: %v", err)
		}
	})
	waitOrTimeout(t, committed, "the Create to commit")

	waiter, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Delete(waiter, "a") }()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Delete error = %v, want the context's deadline error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Delete ignored its context's deadline while waiting for the document")
	}
	if reached.Load() {
		t.Error("an abandoned Delete reached the backend")
	}

	releaseCreate()
	waitOrTimeout(t, creating, "the Create to return")
	if err := c.Delete(context.Background(), "a"); err != nil {
		t.Fatalf("Delete after the wait was abandoned: %v", err)
	}
	wantAbsent(t, c, "a")
	c.locksMu.Lock()
	defer c.locksMu.Unlock()
	if len(c.locks) != 0 {
		t.Errorf("idle cache holds %d document locks, want none", len(c.locks))
	}
}

// A context that is already over never reaches the backend, even when the
// document is free and the lock could be taken: select chooses at random among
// ready cases, so the check is repeated to make a missing guard certain to show.
func TestStatusCache_CancelledContextNeverReachesBackend(t *testing.T) {
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{createObj: applyStatus("a", t1, t1, succeeded())}
	c := newApplyCache(inner)
	var reached atomic.Int64
	inner.afterCreate = func() { reached.Add(1) }
	inner.afterDelete = func() { reached.Add(1) }

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 100 {
		if _, err := c.Create(ctx, applyStatus("a", time.Time{}, t1, succeeded())); !errors.Is(err, context.Canceled) {
			t.Fatalf("Create error = %v, want the context's cancellation", err)
		}
		if err := c.Delete(ctx, "a"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Delete error = %v, want the context's cancellation", err)
		}
	}
	if n := reached.Load(); n != 0 {
		t.Errorf("%d mutations with a cancelled context reached the backend", n)
	}
	// Every abandoned attempt gave its turn and its reference back, so a live
	// caller is not blocked and nothing is left behind.
	if _, err := c.Create(context.Background(), applyStatus("a", time.Time{}, t1, succeeded())); err != nil {
		t.Fatalf("Create after cancelled attempts: %v", err)
	}
	c.locksMu.Lock()
	defer c.locksMu.Unlock()
	if len(c.locks) != 0 {
		t.Errorf("idle cache holds %d document locks, want none", len(c.locks))
	}
}

// Mutations with no document ID are not serialised and the inner CRUD reports
// the problem itself, with no lock left behind.
func TestStatusCache_EmptyDocumentIDNotSerialised(t *testing.T) {
	ctx := context.Background()
	inner := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	c := newApplyCache(inner)
	if _, err := c.Create(ctx, applyStatus("", time.Time{}, base, succeeded())); err == nil {
		t.Error("Create with no document ID succeeded")
	}
	if err := c.Delete(ctx, ""); !database.IsNotFoundError(err) {
		t.Errorf("Delete with no document ID error = %v, want the inner NotFound", err)
	}
	if len(c.locks) != 0 {
		t.Errorf("locks = %d, want none", len(c.locks))
	}
}

// One read that stays in flight while many documents are deleted and many
// other reads complete must not make each completion rescan the tombstones it
// cannot drop: the cleanup work stays linear in the removals, not quadratic.
func TestStatusCache_StuckReadDoesNotRescanTombstones(t *testing.T) {
	const removals = 2000
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		listObjs: []*kubeapplier.ApplyDesire{applyStatus("kept", t1, t1, succeeded())},
		getObj:   applyStatus("other", t1, t1, succeeded()),
	}
	c := newApplyCache(inner)
	inner.afterList = func() {
		// This List is the stuck read. Every other read finishes while it runs.
		for i := range removals {
			if err := c.Delete(ctx, fmt.Sprintf("gone-%d", i)); err != nil {
				t.Errorf("Delete: %v", err)
			}
			if _, err := c.Get(ctx, "other"); err != nil {
				t.Errorf("Get: %v", err)
			}
		}
		c.mu.RLock()
		defer c.mu.RUnlock()
		if len(c.tombstones) != removals || len(c.tombLog) != removals {
			t.Errorf("mid-read cache holds %d tombstones and %d log entries, want %d of each",
				len(c.tombstones), len(c.tombLog), removals)
		}
		if limit := uint64(4 * removals); c.cleanupSteps > limit {
			t.Errorf("%d reads completing examined %d tombstones, want at most %d",
				removals, c.cleanupSteps, limit)
		}
	}
	if _, err := c.List(ctx); err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(c.tombstones) != 0 || len(c.tombLog) != 0 || len(c.active) != 0 {
		t.Fatalf("idle cache holds %d tombstones, %d log entries and %d reads, want none",
			len(c.tombstones), len(c.tombLog), len(c.active))
	}
}

// A document removed twice while reads are in flight keeps its newer tombstone
// when the older log entry is dropped, so a read that predates the second
// removal is still refused.
func TestStatusCache_SupersededTombstoneKeepsNewerRemoval(t *testing.T) {
	ctx := context.Background()
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{}
	c := newApplyCache(inner)

	first := c.beginRead()
	if err := c.Delete(ctx, "x"); err != nil {
		t.Fatalf("first Delete: %v", err)
	}
	second := c.beginRead()
	if err := c.Delete(ctx, "x"); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
	// Ending the first read drops the log entry of the first removal only.
	c.endRead(first)
	c.upsertRead(applyStatus("x", t1, t1, succeeded()), second)
	wantAbsent(t, c, "x")

	c.endRead(second)
	if len(c.tombstones) != 0 || len(c.tombLog) != 0 || len(c.active) != 0 {
		t.Fatalf("idle cache holds %d tombstones, %d log entries and %d reads, want none",
			len(c.tombstones), len(c.tombLog), len(c.active))
	}
}

// Dropping the last log entry while a newer read is still in flight must not
// leave an empty slice holding the whole backing array, which would stay
// allocated through the idle cache after that read finishes.
func TestStatusCache_DrainedTombstoneLogReleasesBackingArray(t *testing.T) {
	ctx := context.Background()
	c := newApplyCache(&faultyCRUD[kubeapplier.ApplyDesire]{})

	first := c.beginRead()
	for i := range 100 {
		if err := c.Delete(ctx, fmt.Sprintf("gone-%d", i)); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}
	// The newer read starts after every removal, so ending the first read drops
	// them all while a read is still active.
	second := c.beginRead()
	c.endRead(first)
	if len(c.tombstones) != 0 || len(c.tombLog) != 0 {
		t.Fatalf("holds %d tombstones and %d log entries, want none", len(c.tombstones), len(c.tombLog))
	}
	if c.tombLog != nil {
		t.Errorf("drained log keeps a backing array of capacity %d, want nil", cap(c.tombLog))
	}
	c.endRead(second)
	if c.tombLog != nil {
		t.Errorf("idle cache keeps a log backing array of capacity %d, want nil", cap(c.tombLog))
	}
}

func TestStatusCache_PassThrough(t *testing.T) {
	ctx := context.Background()
	errGet := errors.New("get failed")
	errList := errors.New("list failed")
	errCreate := errors.New("create failed")
	errReplace := errors.New("replace failed")
	errDelete := errors.New("delete failed")

	getObj := applyStatus("g", t1, t1, succeeded())
	listObj := applyStatus("l", t1, t1, succeeded())
	createObj := applyStatus("c", t1, t1, succeeded())
	replaceObj := applyStatus("r", t1, t1, succeeded())
	inner := &faultyCRUD[kubeapplier.ApplyDesire]{
		getObj: getObj, getErr: errGet,
		listObjs: []*kubeapplier.ApplyDesire{listObj}, listErr: errList,
		createObj: createObj, createErr: errCreate,
		replaceObj: replaceObj, replaceErr: errReplace,
		deleteErr: errDelete,
	}
	c := newApplyCache(inner)

	if got, err := c.Get(ctx, "g"); got != getObj || err != errGet {
		t.Errorf("Get = (%p, %v), want (%p, %v)", got, err, getObj, errGet)
	}
	if got, err := c.List(ctx); len(got) != 1 || got[0] != listObj || err != errList {
		t.Errorf("List = (%v, %v), want ([%p], %v)", got, err, listObj, errList)
	}
	if got, err := c.Create(ctx, createObj); got != createObj || err != errCreate {
		t.Errorf("Create = (%p, %v), want (%p, %v)", got, err, createObj, errCreate)
	}
	if got, err := c.Replace(ctx, replaceObj); got != replaceObj || err != errReplace {
		t.Errorf("Replace = (%p, %v), want (%p, %v)", got, err, replaceObj, errReplace)
	}
	if err := c.Delete(ctx, "d"); err != errDelete {
		t.Errorf("Delete = %v, want %v", err, errDelete)
	}

	// Successful results pass through unchanged too, including the pointers.
	inner.getErr, inner.listErr, inner.createErr, inner.replaceErr, inner.deleteErr = nil, nil, nil, nil, nil
	if got, err := c.Get(ctx, "g"); got != getObj || err != nil {
		t.Errorf("Get = (%p, %v), want (%p, nil)", got, err, getObj)
	}
	if got, err := c.List(ctx); len(got) != 1 || got[0] != listObj || err != nil {
		t.Errorf("List = (%v, %v), want ([%p], nil)", got, err, listObj)
	}
	if got, err := c.Create(ctx, createObj); got != createObj || err != nil {
		t.Errorf("Create = (%p, %v), want (%p, nil)", got, err, createObj)
	}
	if got, err := c.Replace(ctx, replaceObj); got != replaceObj || err != nil {
		t.Errorf("Replace = (%p, %v), want (%p, nil)", got, err, replaceObj)
	}
	if err := c.Delete(ctx, "d"); err != nil {
		t.Errorf("Delete = %v, want nil", err)
	}
}

func TestStatusCache_ReadNeverDegraded(t *testing.T) {
	ctx := context.Background()
	doc := &kubeapplier.ReadDesire{}
	doc.SetDocumentID("r")
	doc.SetUpdateTime(t1)
	doc.Status.ObservedDesireUpdateTime = t1
	doc.Status.Conditions = []metav1.Condition{failed(), degradedTrue()}
	inner := &faultyCRUD[kubeapplier.ReadDesire]{getObj: doc}
	c := NewCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire](
		inner, metrics.DesireTypeRead,
		func(d *kubeapplier.ReadDesire) ([]metav1.Condition, time.Time) {
			return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
		})

	if _, err := c.Get(ctx, "r"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	wantSummary(t, c, "r", metrics.StatusSummary{ObservedDesireUpdateTime: t1, State: metrics.DesireStateFailing})
}

func TestStatusCache_ClientWrapsOnce(t *testing.T) {
	fake := listertesting.NewFakeKubeApplierDBClient()
	client := NewClient(fake)

	if client.ApplyDesireStatus() != client.ApplyDesireStatus() {
		t.Error("ApplyDesireStatus() returned different instances")
	}
	if client.DeleteDesireStatus() != client.DeleteDesireStatus() {
		t.Error("DeleteDesireStatus() returned different instances")
	}
	if client.ReadDesireStatus() != client.ReadDesireStatus() {
		t.Error("ReadDesireStatus() returned different instances")
	}
	if client.ApplyDesireStatus() == fake.ApplyDesireStatus() {
		t.Error("ApplyDesireStatus() is the undecorated inner CRUD")
	}

	if client.ApplyDesireSpecs() != fake.ApplyDesireSpecs() {
		t.Error("ApplyDesireSpecs() does not delegate to the inner client")
	}
	if client.DeleteDesireSpecs() != fake.DeleteDesireSpecs() {
		t.Error("DeleteDesireSpecs() does not delegate to the inner client")
	}
	if client.ReadDesireSpecs() != fake.ReadDesireSpecs() {
		t.Error("ReadDesireSpecs() does not delegate to the inner client")
	}

	// Each status source is the decorator of its own kind.
	if client.StatusSource(metrics.DesireTypeApply) != metrics.StatusSource(client.apply) ||
		client.StatusSource(metrics.DesireTypeDelete) != metrics.StatusSource(client.delete) ||
		client.StatusSource(metrics.DesireTypeRead) != metrics.StatusSource(client.read) {
		t.Error("StatusSource(type) is not the decorator of that type")
	}

	// An unknown type is never seeded, even after every real List succeeds.
	ctx := context.Background()
	if _, err := client.ApplyDesireStatus().List(ctx); err != nil {
		t.Fatalf("List: %v", err)
	}
	if !client.StatusSource(metrics.DesireTypeApply).Seeded() {
		t.Error("apply source not seeded after a successful List")
	}
	unknown := client.StatusSource("bogus")
	if unknown.Seeded() {
		t.Error("StatusSource of an unknown type is Seeded")
	}
	if _, ok := unknown.Lookup("anything"); ok {
		t.Error("StatusSource of an unknown type found an entry")
	}
}

// gatedCreateCRUD holds the response of the first Create, after the backend has
// committed it, until release is closed, so the test can keep a writer
// operation in flight while a gather runs.
type gatedCreateCRUD struct {
	database.ResourceCRUD[kubeapplier.ApplyDesire]

	t       *testing.T
	once    sync.Once
	entered chan struct{}
	release <-chan struct{}
}

func (g *gatedCreateCRUD) Create(
	ctx context.Context, obj *kubeapplier.ApplyDesire,
) (*kubeapplier.ApplyDesire, error) {
	created, err := g.ResourceCRUD.Create(ctx, obj)
	g.once.Do(func() {
		close(g.entered)
		select {
		case <-g.release:
		case <-time.After(10 * time.Second):
			g.t.Error("no gather completed while a writer operation was in flight")
		}
	})
	return created, err
}

// checkContention fails the test unless err is nil or one of the outcomes op
// can legitimately return when writers race on the same documents. It is safe
// to call from any goroutine.
func checkContention(t *testing.T, op string, err error) {
	t.Helper()
	switch {
	case err == nil:
	case op == "Create" && status.Code(err) == codes.AlreadyExists:
	case op == "Get" && database.IsNotFoundError(err):
	case op == "Replace" && (database.IsNotFoundError(err) || database.IsPreconditionFailedError(err)):
	case op == "Delete" && database.IsNotFoundError(err):
	default:
		// List has no contention outcome, so any List error lands here.
		t.Errorf("%s: unexpected error: %v", op, err)
	}
}

func TestStatusCache_RaceWithCollect(t *testing.T) {
	const (
		documents  = 8
		iterations = 300
		writers    = 4
	)
	ctx := context.Background()
	fake := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	release := make(chan struct{})
	gate := &gatedCreateCRUD{
		ResourceCRUD: fake, t: t, entered: make(chan struct{}), release: release,
	}
	c := newApplyCache(gate)

	specs := make([]metrics.SpecView, 0, documents)
	for i := range documents {
		specs = append(specs, metrics.SpecView{DocumentID: fmt.Sprintf("doc-%d", i), UpdateTime: base})
	}
	// Seed so the type is ready from the first gather.
	if _, err := c.List(ctx); err != nil {
		t.Fatalf("seed List: %v", err)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(metrics.NewDesireCollector(
		clocktesting.NewFakePassiveClock(base.Add(time.Minute)),
		metrics.DesireSource{
			Type:   metrics.DesireTypeApply,
			Specs:  func() ([]metrics.SpecView, error) { return specs, nil },
			Status: c.Lookup,
			Ready:  metrics.DesireSourceReady(func() bool { return true }, c.Seeded),
		}))

	var (
		wg       sync.WaitGroup
		done     atomic.Bool
		gathers  atomic.Int64
		overlaps atomic.Int64
		failures atomic.Int64
	)

	// Writers exercise every decorator method concurrently. Only the outcomes
	// contention can produce are tolerated; anything else fails the test.
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range iterations {
				id := fmt.Sprintf("doc-%d", (i+w)%documents)
				_, err := c.Create(ctx, applyStatus(id, time.Time{}, base, succeeded()))
				checkContention(t, "Create", err)
				got, err := c.Get(ctx, id)
				checkContention(t, "Get", err)
				if err == nil {
					got.Status.Conditions = []metav1.Condition{failed(), degradedTrue()}
					_, err = c.Replace(ctx, got)
					checkContention(t, "Replace", err)
				}
				if i%7 == 0 {
					_, err = c.List(ctx)
					checkContention(t, "List", err)
				}
				if i%5 == 0 {
					checkContention(t, "Delete", c.Delete(ctx, id))
				}
			}
		}()
	}

	gatherDone := make(chan struct{})
	go func() {
		defer close(gatherDone)
		var releaseOnce sync.Once
		// A gather that starts once the first Create is in flight and ends while
		// it is still held overlaps a writer operation; only then is it let go.
		defer releaseOnce.Do(func() { close(release) })
		select {
		case <-gate.entered:
		case <-time.After(10 * time.Second):
			t.Error("no writer operation went in flight")
			return
		}
		for first := true; first || !done.Load(); first = false {
			counts := metricstest.GaugeSeriesFrom(t, reg, "kube_applier_desires")
			lag := metricstest.GaugeSeriesFrom(t, reg, "kube_applier_desire_convergence_lag_seconds")
			gathers.Add(1)
			if first {
				overlaps.Add(1)
				releaseOnce.Do(func() { close(release) })
			}

			var total float64
			for _, v := range counts {
				total += v
			}
			// Each desire is counted in at most one state, whichever summary
			// (old or new) the gather saw for it.
			if len(counts) != 3 || total > documents {
				failures.Add(1)
				t.Errorf("counts = %v, want 3 series summing to at most %d", counts, documents)
			}
			got, ok := lag[metricstest.Key("desire_type", "apply")]
			if !ok {
				failures.Add(1)
				t.Errorf("lag series is absent from %v", lag)
			} else if got < 0 || got > 60 {
				failures.Add(1)
				t.Errorf("lag = %v, want within [0, 60]", got)
			}
		}
	}()

	wg.Wait()
	done.Store(true)
	<-gatherDone

	if overlaps.Load() == 0 || gathers.Load() == 0 {
		t.Fatal("no gather ran while a writer operation was in flight")
	}
	if failures.Load() != 0 {
		t.Fatalf("%d gathers failed their invariants", failures.Load())
	}
}
