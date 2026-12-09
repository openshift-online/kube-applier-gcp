package app

import (
	"k8s.io/client-go/tools/cache"
	utilsclock "k8s.io/utils/clock"

	"github.com/openshift-online/kube-applier-gcp/internal/database"
	"github.com/openshift-online/kube-applier-gcp/internal/database/informers"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/internal/statuscache"
)

// newDesireCollector builds the collector behind kube_applier_desires and
// kube_applier_desire_convergence_lag_seconds. It joins each spec informer
// cache with the observed status summaries of status, and reports a desire type
// only once its informer has synced and its status source is seeded.
func newDesireCollector(
	clock utilsclock.PassiveClock, inf informers.KubeApplierInformers, status *statuscache.Client,
) *metrics.DesireCollector {
	applyInformer, applyLister := inf.ApplyDesires()
	deleteInformer, deleteLister := inf.DeleteDesires()
	readInformer, readLister := inf.ReadDesires()

	return metrics.NewDesireCollector(clock,
		newDesireSource(metrics.DesireTypeApply, applyInformer, applyLister.List, status),
		newDesireSource(metrics.DesireTypeDelete, deleteInformer, deleteLister.List, status),
		newDesireSource(metrics.DesireTypeRead, readInformer, readLister.List, status),
	)
}

// newDesireSource adapts one spec lister and one status source to a
// metrics.DesireSource.
func newDesireSource[T any, PT interface {
	*T
	database.FirestoreMetadataAccessor
}](
	desireType metrics.DesireType,
	informer cache.SharedIndexInformer,
	list func() ([]*T, error),
	status *statuscache.Client,
) metrics.DesireSource {
	source := status.StatusSource(desireType)
	return metrics.DesireSource{
		Type: desireType,
		Specs: func() ([]metrics.SpecView, error) {
			items, err := list()
			if err != nil {
				return nil, err
			}
			views := make([]metrics.SpecView, 0, len(items))
			for _, item := range items {
				views = append(views, metrics.SpecView{
					DocumentID: PT(item).GetDocumentID(),
					UpdateTime: PT(item).GetUpdateTime(),
				})
			}
			return views, nil
		},
		Status: source.Lookup,
		Ready:  metrics.DesireSourceReady(informer.HasSynced, source.Seeded),
	}
}
