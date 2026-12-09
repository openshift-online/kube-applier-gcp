package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	utilsclock "k8s.io/utils/clock"

	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

// DesireState is the fixed set of states a desire with a Successful condition
// can be counted in.
type DesireState string

const (
	// DesireStateSuccessful counts desires whose last reconcile succeeded,
	// including a delete that is waiting for the target to disappear.
	DesireStateSuccessful DesireState = "successful"
	// DesireStateFailing counts desires whose last reconcile failed without the
	// Degraded condition being set.
	DesireStateFailing DesireState = "failing"
	// DesireStateDegraded counts apply and delete desires whose last reconcile
	// failed in a retryable way (Degraded=True).
	DesireStateDegraded DesireState = "degraded"
)

// validStates is the closed list of {desire_type,state} pairs that
// kube_applier_desires can emit: 8 series. Read desires never report degraded
// because the read controllers never set the Degraded condition.
var validStates = map[DesireType][]DesireState{
	DesireTypeApply:  {DesireStateSuccessful, DesireStateFailing, DesireStateDegraded},
	DesireTypeDelete: {DesireStateSuccessful, DesireStateFailing, DesireStateDegraded},
	DesireTypeRead:   {DesireStateSuccessful, DesireStateFailing},
}

// isValidState reports whether s is an enumerated state of desire type t.
func isValidState(t DesireType, s DesireState) bool {
	for _, v := range validStates[t] {
		if v == s {
			return true
		}
	}
	return false
}

// ClassifyDesire is the single classification point deciding which state a
// desire's status conditions put it in. The states are a partition of the
// desires that have a Successful condition:
//
//   - degraded: Degraded=True (apply and delete only);
//   - failing: Successful=False, not degraded, and not WaitingForDeletion;
//   - successful: everything else, including Successful=True, Unknown, and a
//     Successful=False condition with reason WaitingForDeletion.
//
// A desire read never reports degraded, even if a Degraded=True condition were
// present. The second result is false, and the state empty, when conds carries
// no Successful condition: such a desire is counted in no state.
func ClassifyDesire(t DesireType, conds []metav1.Condition) (DesireState, bool) {
	succ := meta.FindStatusCondition(conds, kubeapplier.ConditionTypeSuccessful)
	if succ == nil {
		return "", false
	}
	if t != DesireTypeRead {
		deg := meta.FindStatusCondition(conds, kubeapplier.ConditionTypeDegraded)
		if deg != nil && deg.Status == metav1.ConditionTrue {
			return DesireStateDegraded, true
		}
	}
	if succ.Status == metav1.ConditionFalse && succ.Reason != kubeapplier.ConditionReasonWaitingForDeletion {
		return DesireStateFailing, true
	}
	return DesireStateSuccessful, true
}

// StatusSummary is the small per-desire record kept about a status document:
// the spec UpdateTime it last observed and its classified state. State is empty
// when the status has no Successful condition.
type StatusSummary struct {
	ObservedDesireUpdateTime time.Time
	State                    DesireState
}

// StatusSource looks up status summaries without touching the database.
type StatusSource interface {
	// Lookup returns the summary for a document and whether one is known.
	Lookup(documentID string) (StatusSummary, bool)
	// Seeded reports whether one complete status List has succeeded.
	Seeded() bool
}

// SpecView is the part of a cached spec document the collector needs.
type SpecView struct {
	DocumentID string
	UpdateTime time.Time
}

// DesireSource is everything the collector needs about one desire type. All
// funcs must be safe for concurrent use and must not mutate what they return.
type DesireSource struct {
	Type   DesireType
	Specs  func() ([]SpecView, error)
	Status func(documentID string) (StatusSummary, bool)
	Ready  func() bool
}

// DesireSourceReady is the single readiness predicate for a desire type (D-03):
// it is true only when the spec informer has synced and the status source has
// completed one successful List. A standby replica never starts its informers,
// a freshly failed-over leader has not synced or listed yet, and a failed
// startup List leaves status unseeded; in all three cases the type must be
// absent from the scrape, because zero counts or a lag equal to the spec age
// would read as a healthy or wedged process respectively.
func DesireSourceReady(informerSynced, statusSeeded func() bool) func() bool {
	return func() bool {
		return informerSynced() && statusSeeded()
	}
}

// DesireCollector is a stateless prometheus.Collector that computes
// kube_applier_desires and kube_applier_desire_convergence_lag_seconds from
// in-memory caches on every scrape.
//
// The lag of a desire type is the maximum, over its desires, of now minus the
// desire's latest spec UpdateTime, counted only for desires whose status has not
// observed that UpdateTime (or has no status). It is the age of the newest
// unreflected spec revision per desire, not of the oldest: every spec rewrite
// restarts that desire's age, so a desire rewritten more often than an alert
// threshold never crosses it while its controller is wedged.
type DesireCollector struct {
	desires *prometheus.Desc
	lag     *prometheus.Desc
	clock   utilsclock.PassiveClock
	sources []DesireSource
}

var _ prometheus.Collector = (*DesireCollector)(nil)

// NewDesireCollector builds a collector over sources. Sources whose Type is not
// an enumerated desire type are dropped, so labels stay bounded. The clock
// provides "now" for the convergence lag.
func NewDesireCollector(clock utilsclock.PassiveClock, sources ...DesireSource) *DesireCollector {
	kept := make([]DesireSource, 0, len(sources))
	for _, s := range sources {
		if _, ok := validStates[s.Type]; ok {
			kept = append(kept, s)
		}
	}
	return &DesireCollector{
		desires: prometheus.NewDesc(
			"kube_applier_desires",
			"Desires by desire_type and state. The states are mutually exclusive: "+
				"the sum over states is the number of desires whose status has a Successful condition, "+
				"so a desire with no status yet is in no state and shows up only in "+
				"kube_applier_desire_convergence_lag_seconds. Unhealthy is failing plus degraded. "+
				"desire_type=read never reports degraded. "+
				"A desire_type is absent until its informer has synced and its status has been listed.",
			[]string{"desire_type", "state"}, nil,
		),
		lag: prometheus.NewDesc(
			"kube_applier_desire_convergence_lag_seconds",
			"Maximum over the desires of a desire_type of the age in seconds of the desire's latest spec revision "+
				"while its status has not yet observed that revision, 0 when every desire has converged. "+
				"A desire with no status yet counts as not converged. "+
				"The age restarts whenever a desire's spec is rewritten, so it measures how long the newest "+
				"revision has waited, not how long the desire has been unconverged. "+
				"A desire_type is absent until its informer has synced and its status has been listed.",
			[]string{"desire_type"}, nil,
		),
		clock:   clock,
		sources: kept,
	}
}

// Describe implements prometheus.Collector.
func (c *DesireCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desires
	ch <- c.lag
}

// Collect implements prometheus.Collector. It never emits an invalid metric,
// because the metrics handler turns any collect error into an HTTP 500 for the
// whole scrape; a failing source is logged and skipped instead.
func (c *DesireCollector) Collect(ch chan<- prometheus.Metric) {
	now := c.clock.Now()
	for _, src := range c.sources {
		if src.Ready == nil || !src.Ready() {
			continue
		}
		specs, err := src.Specs()
		if err != nil {
			klog.Background().Error(err, "list cached desires", "desireType", string(src.Type))
			continue
		}

		counts := map[DesireState]int{}
		var lag time.Duration
		for _, spec := range specs {
			summary, found := src.Status(spec.DocumentID)
			if found && isValidState(src.Type, summary.State) {
				counts[summary.State]++
			}
			if spec.UpdateTime.IsZero() {
				continue
			}
			if !found || summary.ObservedDesireUpdateTime.Before(spec.UpdateTime) {
				lag = max(lag, now.Sub(spec.UpdateTime))
			}
		}

		for _, state := range validStates[src.Type] {
			ch <- prometheus.MustNewConstMetric(
				c.desires, prometheus.GaugeValue, float64(counts[state]), string(src.Type), string(state))
		}
		ch <- prometheus.MustNewConstMetric(
			c.lag, prometheus.GaugeValue, lag.Seconds(), string(src.Type))
	}
}
