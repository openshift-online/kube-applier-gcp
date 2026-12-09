// Package statuscache observes the status documents the controllers already
// read and write and keeps a small summary of each, so the desire metrics can
// join status with the spec informer caches without reading Firestore.
//
// It is a decorator over database.ResourceCRUD: it never reads on its own, it
// keeps only an observed time and a classified state per document, never the
// document body, and it returns every inner result and error unchanged. The one
// addition is that Create, Replace and Delete of the same document are run one
// at a time, so the order the cache sees them in is the order the backend
// committed them in; a caller whose context ends while it waits for its turn
// gets that context error without the inner call having been made.
package statuscache

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openshift-online/kube-applier-gcp/internal/database"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

// statusDesire constrains a desire type to a pointer with Firestore metadata.
type statusDesire[T any] interface {
	*T
	database.FirestoreMetadataAccessor
}

// entry is what the cache keeps per status document.
type entry struct {
	summary          metrics.StatusSummary
	statusUpdateTime time.Time
	// seq is the cache sequence number at which the entry was written.
	seq uint64
}

// CRUD decorates a status database.ResourceCRUD, recording a summary of every
// status document it sees, and implements metrics.StatusSource over them.
type CRUD[T any, PT statusDesire[T]] struct {
	inner      database.ResourceCRUD[T]
	desireType metrics.DesireType
	statusOf   func(*T) ([]metav1.Condition, time.Time)

	mu      sync.RWMutex
	entries map[string]entry
	seeded  atomic.Bool

	// Removals are ordered against reads with a sequence number. seq is bumped
	// on every mutation. A read (Get, List, Replace) registers the seq it started
	// at in active; a removal made while any read is in flight leaves a tombstone
	// holding the seq of the removal. A read result that arrives after a removal
	// that happened after the read started is stale and must not undo it, and a
	// NotFound must not remove an entry written after the read started.
	// Tombstones are dropped as soon as no in-flight read predates them, so the
	// bookkeeping is bounded by the removals made during one read, not by the
	// desires ever deleted. tombLog lists the tombstones in the order they were
	// made, which is seq order, so dropping them is popping from the front: a
	// read completing never rescans tombstones that must stay. A tombstone is
	// superseded when its document is removed again, in which case only the
	// newer one is in tombstones and the older log entry is skipped. cleanupSteps
	// counts the log entries examined, so a test can pin that cost. All of these
	// fields are guarded by mu.
	seq          uint64
	active       map[uint64]int
	tombstones   map[string]uint64
	tombLog      []tombstone
	cleanupSteps uint64

	// Create, Replace and Delete cannot tell the order in which concurrent
	// mutations of one document committed in the backend: a response can arrive
	// after a later mutation's. The decorator therefore runs them one at a time
	// per document, holding the document's lock across the inner call and the
	// cache update, so the cache is updated in commit order for every writer in
	// this process. Locks are reference counted and freed when unused, so the
	// map is bounded by the mutations in flight. Both fields are guarded by
	// locksMu.
	locksMu sync.Mutex
	locks   map[string]*documentLock
}

// tombstone is one entry of the removal log: documentID was removed at seq.
type tombstone struct {
	documentID string
	seq        uint64
}

// documentLock serialises the mutations of one document. ch is a one-slot
// semaphore rather than a sync.Mutex so a waiter can give up when its context
// ends. refs counts the holders and waiters and is guarded by CRUD.locksMu.
type documentLock struct {
	ch   chan struct{}
	refs int
}

var _ database.ResourceCRUD[kubeapplier.ApplyDesire] = (*CRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire])(nil)
var _ database.ResourceCRUD[kubeapplier.DeleteDesire] = (*CRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire])(nil)
var _ database.ResourceCRUD[kubeapplier.ReadDesire] = (*CRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire])(nil)
var _ metrics.StatusSource = (*CRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire])(nil)
var _ metrics.StatusSource = (*CRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire])(nil)
var _ metrics.StatusSource = (*CRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire])(nil)

// NewCRUD wraps inner. statusOf extracts the conditions and the observed spec
// update time from a status document.
func NewCRUD[T any, PT statusDesire[T]](
	inner database.ResourceCRUD[T],
	desireType metrics.DesireType,
	statusOf func(*T) ([]metav1.Condition, time.Time),
) *CRUD[T, PT] {
	return &CRUD[T, PT]{
		inner:      inner,
		desireType: desireType,
		statusOf:   statusOf,
		entries:    map[string]entry{},
		active:     map[uint64]int{},
		tombstones: map[string]uint64{},
		locks:      map[string]*documentLock{},
	}
}

// lockDocument waits for its turn to mutate documentID and returns the function
// that gives the turn up. It returns ctx's error, with no lock held, if ctx
// ends before the turn is granted, or is already over when it is. An empty documentID is not serialised: the inner CRUD rejects it.
func (c *CRUD[T, PT]) lockDocument(ctx context.Context, documentID string) (func(), error) {
	if documentID == "" {
		return func() {}, nil
	}
	c.locksMu.Lock()
	l, ok := c.locks[documentID]
	if !ok {
		l = &documentLock{ch: make(chan struct{}, 1)}
		c.locks[documentID] = l
	}
	l.refs++
	c.locksMu.Unlock()

	select {
	case l.ch <- struct{}{}:
		// select picks at random when both cases are ready, so a context that
		// ended while the turn was free can still win the send. Honour it.
		if ctx.Err() == nil {
			return func() {
				<-l.ch
				c.releaseDocument(documentID, l)
			}, nil
		}
		<-l.ch
	case <-ctx.Done():
	}
	c.releaseDocument(documentID, l)
	return nil, fmt.Errorf("wait to mutate status document: %w", context.Cause(ctx))
}

// releaseDocument drops one reference to l and frees it when it is unused.
func (c *CRUD[T, PT]) releaseDocument(documentID string, l *documentLock) {
	c.locksMu.Lock()
	defer c.locksMu.Unlock()
	if l.refs--; l.refs == 0 {
		delete(c.locks, documentID)
	}
}

// documentIDOf returns the document ID of obj, or "" when obj is nil.
func documentIDOf[T any, PT statusDesire[T]](obj *T) string {
	if obj == nil {
		return ""
	}
	return PT(obj).GetDocumentID()
}

// beginRead registers an in-flight read and returns the sequence number it
// started at. Every beginRead is paired with an endRead of the same value.
func (c *CRUD[T, PT]) beginRead() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.active[c.seq]++
	return c.seq
}

// endRead unregisters a read and forgets the tombstones no remaining read can
// still be misled by. Tombstones are logged in seq order, so only the front of
// the log is ever examined: the work is amortised over the removals, however
// long another read stays in flight.
func (c *CRUD[T, PT]) endRead(start uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active[start]--; c.active[start] <= 0 {
		delete(c.active, start)
	}
	if len(c.tombLog) == 0 {
		return
	}
	if len(c.active) == 0 {
		clear(c.tombstones)
		c.tombLog = nil
		return
	}
	oldest := ^uint64(0)
	for s := range c.active {
		oldest = min(oldest, s)
	}
	for len(c.tombLog) > 0 {
		c.cleanupSteps++
		head := c.tombLog[0]
		if head.seq > oldest {
			break
		}
		if c.tombstones[head.documentID] == head.seq {
			delete(c.tombstones, head.documentID)
		}
		c.tombLog[0] = tombstone{}
		c.tombLog = c.tombLog[1:]
	}
	if len(c.tombLog) == 0 {
		// Popping leaves an empty slice that still holds the backing array.
		c.tombLog = nil
	}
}

// upsert records the summary of obj, the result of this process's own write or
// of a read that is not ordered against removals. See upsertRead.
func (c *CRUD[T, PT]) upsert(obj *T) {
	c.record(obj, 0, false)
}

// upsertRead records the summary of obj, a document returned by a read that
// started at sequence number start. It is dropped if the document was removed
// after that point, because the read result is then older than the removal.
func (c *CRUD[T, PT]) upsertRead(obj *T, start uint64) {
	c.record(obj, start, true)
}

// record stores obj's summary unless a newer status document is already stored,
// so a slow older Get cannot overwrite a newer Replace. With checkRemoved it
// also refuses a document removed after start.
func (c *CRUD[T, PT]) record(obj *T, start uint64, checkRemoved bool) {
	if obj == nil {
		return
	}
	id := PT(obj).GetDocumentID()
	if id == "" {
		return
	}
	updated := PT(obj).GetUpdateTime()
	conds, observed := c.statusOf(obj)
	state, _ := metrics.ClassifyDesire(c.desireType, conds)

	c.mu.Lock()
	defer c.mu.Unlock()
	if checkRemoved {
		if removedAt, ok := c.tombstones[id]; ok && removedAt > start {
			return
		}
	}
	if prev, ok := c.entries[id]; ok && updated.Before(prev.statusUpdateTime) {
		return
	}
	c.seq++
	c.entries[id] = entry{
		summary:          metrics.StatusSummary{ObservedDesireUpdateTime: observed, State: state},
		statusUpdateTime: updated,
		seq:              c.seq,
	}
}

// removeLocked drops the entry of documentID and, while any read is in flight,
// remembers the removal. The caller holds mu.
func (c *CRUD[T, PT]) removeLocked(documentID string) {
	c.seq++
	delete(c.entries, documentID)
	if len(c.active) > 0 {
		c.tombstones[documentID] = c.seq
		c.tombLog = append(c.tombLog, tombstone{documentID: documentID, seq: c.seq})
	}
}

// remove records an authoritative removal, such as this process deleting the
// document.
func (c *CRUD[T, PT]) remove(documentID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeLocked(documentID)
}

// removeIfNotNewer records a removal reported by a read that started at
// sequence number start. An entry written after that point is newer than what
// the read saw, so it is kept.
func (c *CRUD[T, PT]) removeIfNotNewer(documentID string, start uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[documentID]; ok && e.seq > start {
		return
	}
	c.removeLocked(documentID)
}

// Get implements database.ResourceCRUD.
func (c *CRUD[T, PT]) Get(ctx context.Context, documentID string) (*T, error) {
	start := c.beginRead()
	defer c.endRead(start)
	obj, err := c.inner.Get(ctx, documentID)
	switch {
	case err == nil:
		c.upsertRead(obj, start)
	case database.IsNotFoundError(err):
		c.removeIfNotNewer(documentID, start)
	}
	return obj, err
}

// List implements database.ResourceCRUD. A successful List seeds the cache; it
// never prunes, because pruning would race with concurrent writes. A document
// removed after the List started is not brought back by its snapshot.
func (c *CRUD[T, PT]) List(ctx context.Context) ([]*T, error) {
	start := c.beginRead()
	defer c.endRead(start)
	items, err := c.inner.List(ctx)
	if err != nil {
		return items, err
	}
	for _, item := range items {
		c.upsertRead(item, start)
	}
	c.seeded.Store(true)
	return items, nil
}

// Create implements database.ResourceCRUD.
func (c *CRUD[T, PT]) Create(ctx context.Context, obj *T) (*T, error) {
	unlock, err := c.lockDocument(ctx, documentIDOf[T, PT](obj))
	if err != nil {
		return nil, err
	}
	defer unlock()
	created, err := c.inner.Create(ctx, obj)
	if err == nil {
		c.upsert(created)
	}
	return created, err
}

// Replace implements database.ResourceCRUD. A NotFound means the document is
// gone, so its entry is dropped unless a newer one was written meanwhile. Any
// other failure, including a precondition failure, leaves the cache unchanged.
func (c *CRUD[T, PT]) Replace(ctx context.Context, obj *T) (*T, error) {
	unlock, err := c.lockDocument(ctx, documentIDOf[T, PT](obj))
	if err != nil {
		return nil, err
	}
	defer unlock()
	start := c.beginRead()
	defer c.endRead(start)
	replaced, err := c.inner.Replace(ctx, obj)
	switch {
	case err == nil:
		c.upsert(replaced)
	case database.IsNotFoundError(err) && obj != nil:
		c.removeIfNotNewer(PT(obj).GetDocumentID(), start)
	}
	return replaced, err
}

// Delete implements database.ResourceCRUD.
func (c *CRUD[T, PT]) Delete(ctx context.Context, documentID string) error {
	unlock, err := c.lockDocument(ctx, documentID)
	if err != nil {
		return err
	}
	defer unlock()
	err = c.inner.Delete(ctx, documentID)
	if err == nil || database.IsNotFoundError(err) {
		c.remove(documentID)
	}
	return err
}

// Lookup implements metrics.StatusSource. It returns a copy of the summary.
func (c *CRUD[T, PT]) Lookup(documentID string) (metrics.StatusSummary, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.entries[documentID]
	return e.summary, ok
}

// Seeded implements metrics.StatusSource.
func (c *CRUD[T, PT]) Seeded() bool {
	return c.seeded.Load()
}

// Client wraps a database.KubeApplierDBClient so its three status CRUDs are
// observed. Spec readers and Close pass through unchanged.
type Client struct {
	database.KubeApplierDBClient

	apply  *CRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]
	delete *CRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]
	read   *CRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]
}

var _ database.KubeApplierDBClient = (*Client)(nil)

// NewClient wraps inner, building one observing CRUD per desire kind.
func NewClient(inner database.KubeApplierDBClient) *Client {
	return &Client{
		KubeApplierDBClient: inner,
		apply: NewCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire](
			inner.ApplyDesireStatus(), metrics.DesireTypeApply,
			func(d *kubeapplier.ApplyDesire) ([]metav1.Condition, time.Time) {
				return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
			}),
		delete: NewCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire](
			inner.DeleteDesireStatus(), metrics.DesireTypeDelete,
			func(d *kubeapplier.DeleteDesire) ([]metav1.Condition, time.Time) {
				return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
			}),
		read: NewCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire](
			inner.ReadDesireStatus(), metrics.DesireTypeRead,
			func(d *kubeapplier.ReadDesire) ([]metav1.Condition, time.Time) {
				return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
			}),
	}
}

// ApplyDesireStatus returns the observed ApplyDesire status CRUD.
func (c *Client) ApplyDesireStatus() database.ResourceCRUD[kubeapplier.ApplyDesire] {
	return c.apply
}

// DeleteDesireStatus returns the observed DeleteDesire status CRUD.
func (c *Client) DeleteDesireStatus() database.ResourceCRUD[kubeapplier.DeleteDesire] {
	return c.delete
}

// ReadDesireStatus returns the observed ReadDesire status CRUD.
func (c *Client) ReadDesireStatus() database.ResourceCRUD[kubeapplier.ReadDesire] {
	return c.read
}

// StatusSource returns the status source of desire type t, or a source that is
// never seeded for any other value.
func (c *Client) StatusSource(t metrics.DesireType) metrics.StatusSource {
	switch t {
	case metrics.DesireTypeApply:
		return c.apply
	case metrics.DesireTypeDelete:
		return c.delete
	case metrics.DesireTypeRead:
		return c.read
	}
	return neverSeeded{}
}

// neverSeeded is the status source of an unknown desire type.
type neverSeeded struct{}

func (neverSeeded) Lookup(string) (metrics.StatusSummary, bool) {
	return metrics.StatusSummary{}, false
}
func (neverSeeded) Seeded() bool { return false }
