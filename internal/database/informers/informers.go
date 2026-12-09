package informers

import (
	"context"
	"sync"
	"time"

	"cloud.google.com/go/firestore"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"

	"github.com/openshift-online/kube-applier-gcp/internal/database"
	"github.com/openshift-online/kube-applier-gcp/internal/database/listers"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	kubeapplier "github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

const defaultResyncPeriod = 30 * time.Second

type KubeApplierInformers interface {
	ApplyDesires() (cache.SharedIndexInformer, listers.ApplyDesireLister)
	DeleteDesires() (cache.SharedIndexInformer, listers.DeleteDesireLister)
	ReadDesires() (cache.SharedIndexInformer, listers.ReadDesireLister)
	RunWithContext(ctx context.Context)
}

type kubeApplierInformers struct {
	applyDesireInformer  cache.SharedIndexInformer
	applyDesireLister    listers.ApplyDesireLister
	deleteDesireInformer cache.SharedIndexInformer
	deleteDesireLister   listers.DeleteDesireLister
	readDesireInformer   cache.SharedIndexInformer
	readDesireLister     listers.ReadDesireLister
}

// NewKubeApplierInformers creates informers that watch the specs database for
// desire document changes. Only the specs client is needed: the agent watches
// for spec writes from the backend and reconciles against them.
func NewKubeApplierInformers(specsClient *firestore.Client) KubeApplierInformers {
	return NewKubeApplierInformersWithResyncPeriod(specsClient, defaultResyncPeriod)
}

func NewKubeApplierInformersWithResyncPeriod(specsClient *firestore.Client, resyncPeriod time.Duration) KubeApplierInformers {
	applyInf := newDesireInformer(
		specsClient.Collection(database.CollectionApplyDesires),
		metrics.CollectionApplyDesires,
		metrics.InformerApplyDesires,
		&kubeapplier.ApplyDesire{},
		func(snap *firestore.DocumentSnapshot) (runtime.Object, error) {
			return database.SnapshotToApplyDesire(snap)
		},
		func(items []*firestore.DocumentSnapshot) (runtime.Object, error) {
			list := &kubeapplier.ApplyDesireList{}
			list.ResourceVersion = "0"
			for _, snap := range items {
				d, err := database.SnapshotToApplyDesire(snap)
				if err != nil {
					return nil, err
				}
				list.Items = append(list.Items, *d)
			}
			return list, nil
		},
		resyncPeriod,
	)
	deleteInf := newDesireInformer(
		specsClient.Collection(database.CollectionDeleteDesires),
		metrics.CollectionDeleteDesires,
		metrics.InformerDeleteDesires,
		&kubeapplier.DeleteDesire{},
		func(snap *firestore.DocumentSnapshot) (runtime.Object, error) {
			return database.SnapshotToDeleteDesire(snap)
		},
		func(items []*firestore.DocumentSnapshot) (runtime.Object, error) {
			list := &kubeapplier.DeleteDesireList{}
			list.ResourceVersion = "0"
			for _, snap := range items {
				d, err := database.SnapshotToDeleteDesire(snap)
				if err != nil {
					return nil, err
				}
				list.Items = append(list.Items, *d)
			}
			return list, nil
		},
		resyncPeriod,
	)
	readInf := newDesireInformer(
		specsClient.Collection(database.CollectionReadDesires),
		metrics.CollectionReadDesires,
		metrics.InformerReadDesires,
		&kubeapplier.ReadDesire{},
		func(snap *firestore.DocumentSnapshot) (runtime.Object, error) {
			return database.SnapshotToReadDesire(snap)
		},
		func(items []*firestore.DocumentSnapshot) (runtime.Object, error) {
			list := &kubeapplier.ReadDesireList{}
			list.ResourceVersion = "0"
			for _, snap := range items {
				d, err := database.SnapshotToReadDesire(snap)
				if err != nil {
					return nil, err
				}
				list.Items = append(list.Items, *d)
			}
			return list, nil
		},
		resyncPeriod,
	)
	return &kubeApplierInformers{
		applyDesireInformer:  applyInf,
		applyDesireLister:    listers.NewApplyDesireLister(applyInf.GetIndexer()),
		deleteDesireInformer: deleteInf,
		deleteDesireLister:   listers.NewDeleteDesireLister(deleteInf.GetIndexer()),
		readDesireInformer:   readInf,
		readDesireLister:     listers.NewReadDesireLister(readInf.GetIndexer()),
	}
}

func newDesireInformer(
	ref *firestore.CollectionRef,
	collection metrics.Collection,
	kind metrics.InformerKind,
	exampleObj runtime.Object,
	convertFn func(*firestore.DocumentSnapshot) (runtime.Object, error),
	listFn func([]*firestore.DocumentSnapshot) (runtime.Object, error),
	resyncPeriod time.Duration,
) cache.SharedIndexInformer {
	lw := newDesireListWatch(ref, collection, convertFn, listFn)
	return cache.NewSharedIndexInformerWithOptions(
		&listWatchWithoutWatchListSemantics{lw},
		exampleObj,
		cache.SharedIndexInformerOptions{
			ResyncPeriod: resyncPeriod,
			// kind is always the typed constant, never derived from ref, so the
			// informer_* identity set stays the enumerated kinds.
			Identifier: metrics.InformerIdentity(kind),
		},
	)
}

// newDesireListWatch builds the list and watch functions of one informer. It
// exists so they can be tested without building an informer. The list function
// is observed as operation=list on the specs database, so informer relists show
// up in the Firestore request metrics; collection is the typed label for watch
// stream errors and is always passed explicitly, never derived from ref.
func newDesireListWatch(
	ref *firestore.CollectionRef,
	collection metrics.Collection,
	convertFn func(*firestore.DocumentSnapshot) (runtime.Object, error),
	listFn func([]*firestore.DocumentSnapshot) (runtime.Object, error),
) *cache.ListWatch {
	return &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, _ metav1.ListOptions) (runtime.Object, error) {
			start := time.Now()
			snaps, err := ref.Documents(ctx).GetAll()
			metrics.ObserveFirestore(metrics.DatabaseSpecs, metrics.OperationList, start, err)
			if err != nil {
				return nil, err
			}
			return listFn(snaps)
		},
		WatchFuncWithContext: func(ctx context.Context, _ metav1.ListOptions) (watch.Interface, error) {
			open := func(ctx context.Context) snapshotIterator {
				return ref.Snapshots(ctx)
			}
			return newFirestoreWatcher(ctx, collection, open, convertFn), nil
		},
	}
}

func (k *kubeApplierInformers) ApplyDesires() (cache.SharedIndexInformer, listers.ApplyDesireLister) {
	return k.applyDesireInformer, k.applyDesireLister
}

func (k *kubeApplierInformers) DeleteDesires() (cache.SharedIndexInformer, listers.DeleteDesireLister) {
	return k.deleteDesireInformer, k.deleteDesireLister
}

func (k *kubeApplierInformers) ReadDesires() (cache.SharedIndexInformer, listers.ReadDesireLister) {
	return k.readDesireInformer, k.readDesireLister
}

func (k *kubeApplierInformers) RunWithContext(ctx context.Context) {
	var wg sync.WaitGroup

	wg.Add(3)
	go func() {
		defer wg.Done()
		k.applyDesireInformer.RunWithContext(ctx)
	}()
	go func() {
		defer wg.Done()
		k.deleteDesireInformer.RunWithContext(ctx)
	}()
	go func() {
		defer wg.Done()
		k.readDesireInformer.RunWithContext(ctx)
	}()

	<-ctx.Done()
	wg.Wait()
}
