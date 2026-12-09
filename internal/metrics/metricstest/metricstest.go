// Package metricstest provides gather-and-diff helpers for kube-applier-gcp's
// own metrics. It is test-only and may be imported only from _test.go files.
package metricstest

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/component-base/metrics/legacyregistry"
)

// SyncKey builds the map key SyncSnapshot uses for one kube_applier_sync_total series.
func SyncKey(desireType, result, reason string) string {
	return fmt.Sprintf("desire_type=%s,result=%s,reason=%s", desireType, result, reason)
}

// SyncSnapshot gathers the legacyregistry and returns the current value of every
// kube_applier_sync_total series keyed by SyncKey. It fails the test when the
// family is absent, so no test can pass vacuously.
func SyncSnapshot(t testing.TB) map[string]float64 {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != "kube_applier_sync_total" {
			continue
		}
		snap := map[string]float64{}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			snap[SyncKey(labels["desire_type"], labels["result"], labels["reason"])] = m.GetCounter().GetValue()
		}
		return snap
	}
	t.Fatalf("metric family kube_applier_sync_total not found in legacyregistry")
	return nil
}

func changed(before, after map[string]float64) map[string]float64 {
	delta := map[string]float64{}
	for k, v := range after {
		if v != before[k] {
			delta[k] = v - before[k]
		}
	}
	for k, v := range before {
		if _, ok := after[k]; !ok && v != 0 {
			delta[k] = -v
		}
	}
	return delta
}

func describe(delta map[string]float64) string {
	keys := make([]string, 0, len(delta))
	for k := range delta {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s: %+g", k, delta[k]))
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

// AssertSyncIncrement fails unless exactly one series changed between the two
// snapshots, by exactly 1, and that series is the one named by the arguments.
func AssertSyncIncrement(t testing.TB, before, after map[string]float64, desireType, result, reason string) {
	t.Helper()
	want := SyncKey(desireType, result, reason)
	delta := changed(before, after)
	if len(delta) != 1 || delta[want] != 1 {
		t.Fatalf("want exactly %s +1, changed series: %s", want, describe(delta))
	}
}

// AssertSyncUnchanged fails when any series differs between the two snapshots.
func AssertSyncUnchanged(t testing.TB, before, after map[string]float64) {
	t.Helper()
	if delta := changed(before, after); len(delta) != 0 {
		t.Fatalf("want no change, changed series: %s", describe(delta))
	}
}

// Key builds a snapshot map key from label name/value pairs: the pairs are
// sorted by name and joined as name=value separated by commas, so
// Key("operation","get","code","OK") returns "code=OK,operation=get". It panics
// on an odd argument count.
func Key(pairs ...string) string {
	if len(pairs)%2 != 0 {
		panic("metricstest.Key: odd number of arguments")
	}
	kv := make([][2]string, 0, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		kv = append(kv, [2]string{pairs[i], pairs[i+1]})
	}
	sort.Slice(kv, func(i, j int) bool { return kv[i][0] < kv[j][0] })
	parts := make([]string, 0, len(kv))
	for _, p := range kv {
		parts = append(parts, p[0]+"="+p[1])
	}
	return strings.Join(parts, ",")
}

// CounterSnapshot gathers the legacyregistry and returns the current value of
// every series of the named counter family, keyed by Key over all its labels.
// It fails the test when the gather fails or the family is absent, so no test
// can pass vacuously.
func CounterSnapshot(t testing.TB, family string) map[string]float64 {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != family {
			continue
		}
		snap := map[string]float64{}
		for _, m := range mf.GetMetric() {
			pairs := make([]string, 0, 2*len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				pairs = append(pairs, lp.GetName(), lp.GetValue())
			}
			snap[Key(pairs...)] = m.GetCounter().GetValue()
		}
		return snap
	}
	t.Fatalf("metric family %s not found in legacyregistry", family)
	return nil
}

// GaugeSeriesFrom gathers g and returns every series of the named gauge family
// keyed by Key over all its labels. It returns an empty, non-nil map when the
// family is absent and fails the test only when the gather itself fails. Use it
// to assert that a family is absent; use GaugeSnapshotFrom to assert presence.
func GaugeSeriesFrom(t testing.TB, g prometheus.Gatherer, family string) map[string]float64 {
	t.Helper()
	families, err := g.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	series := map[string]float64{}
	for _, mf := range families {
		if mf.GetName() != family {
			continue
		}
		for _, m := range mf.GetMetric() {
			pairs := make([]string, 0, 2*len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				pairs = append(pairs, lp.GetName(), lp.GetValue())
			}
			series[Key(pairs...)] = m.GetGauge().GetValue()
		}
	}
	return series
}

// GaugeSnapshotFrom is GaugeSeriesFrom that also fails the test when the family
// is absent, so no presence test can pass vacuously.
func GaugeSnapshotFrom(t testing.TB, g prometheus.Gatherer, family string) map[string]float64 {
	t.Helper()
	series := GaugeSeriesFrom(t, g, family)
	if len(series) == 0 {
		t.Fatalf("metric family %s not found or empty", family)
	}
	return series
}

// HistogramSample is one histogram child: its sample count, sum, and cumulative
// bucket counts keyed by upper bound. The implicit +Inf bucket is not listed;
// its count is Count.
type HistogramSample struct {
	Count   uint64
	Sum     float64
	Buckets map[float64]uint64
}

// HistogramSnapshot gathers the legacyregistry and returns every child of the
// named histogram family keyed by Key over its labels. It fails the test when
// the gather fails or the family is absent.
func HistogramSnapshot(t testing.TB, family string) map[string]HistogramSample {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != family {
			continue
		}
		snap := map[string]HistogramSample{}
		for _, m := range mf.GetMetric() {
			pairs := make([]string, 0, 2*len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				pairs = append(pairs, lp.GetName(), lp.GetValue())
			}
			h := m.GetHistogram()
			sample := HistogramSample{
				Count:   h.GetSampleCount(),
				Sum:     h.GetSampleSum(),
				Buckets: map[float64]uint64{},
			}
			for _, b := range h.GetBucket() {
				sample.Buckets[b.GetUpperBound()] = b.GetCumulativeCount()
			}
			snap[Key(pairs...)] = sample
		}
		return snap
	}
	t.Fatalf("metric family %s not found in legacyregistry", family)
	return nil
}

// AssertCounterDelta fails unless the series that changed between the two
// snapshots, and their deltas, equal want exactly.
func AssertCounterDelta(t testing.TB, before, after, want map[string]float64) {
	t.Helper()
	got := changed(before, after)
	if len(got) != len(want) {
		t.Fatalf("want changes %s, got %s", describe(want), describe(got))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("want changes %s, got %s", describe(want), describe(got))
		}
	}
}
