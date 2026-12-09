package metrics

import (
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

// --- Desire Collector Tests ---

const (
	desiresFamily = "kube_applier_desires"
	lagFamily     = "kube_applier_desire_convergence_lag_seconds"
)

func successful(status metav1.ConditionStatus, reason string) metav1.Condition {
	return metav1.Condition{Type: kubeapplier.ConditionTypeSuccessful, Status: status, Reason: reason}
}

func degraded(status metav1.ConditionStatus) metav1.Condition {
	return metav1.Condition{
		Type: kubeapplier.ConditionTypeDegraded, Status: status, Reason: kubeapplier.ConditionReasonFailed,
	}
}

func TestClassifyDesire(t *testing.T) {
	succTrue := successful(metav1.ConditionTrue, kubeapplier.ConditionReasonNoErrors)
	succKube := successful(metav1.ConditionFalse, kubeapplier.ConditionReasonKubeAPIError)
	succPre := successful(metav1.ConditionFalse, kubeapplier.ConditionReasonPreCheckFailed)
	succWaiting := successful(metav1.ConditionFalse, kubeapplier.ConditionReasonWaitingForDeletion)
	succUnknown := successful(metav1.ConditionUnknown, "Pending")

	type want struct {
		state DesireState
		ok    bool
	}
	none := want{}
	cases := []struct {
		name  string
		conds []metav1.Condition
		apply want // apply and delete share the same expectation
		read  want
	}{
		{"no conditions", nil, none, none},
		{"successful true", []metav1.Condition{succTrue},
			want{DesireStateSuccessful, true}, want{DesireStateSuccessful, true}},
		{"successful false KubeAPIError", []metav1.Condition{succKube},
			want{DesireStateFailing, true}, want{DesireStateFailing, true}},
		{"successful false PreCheckFailed", []metav1.Condition{succPre},
			want{DesireStateFailing, true}, want{DesireStateFailing, true}},
		{"successful false WaitingForDeletion", []metav1.Condition{succWaiting},
			want{DesireStateSuccessful, true}, want{DesireStateSuccessful, true}},
		{"successful unknown", []metav1.Condition{succUnknown},
			want{DesireStateSuccessful, true}, want{DesireStateSuccessful, true}},
		{"degraded true and successful false", []metav1.Condition{succKube, degraded(metav1.ConditionTrue)},
			want{DesireStateDegraded, true}, want{DesireStateFailing, true}},
		{"degraded true and successful true", []metav1.Condition{succTrue, degraded(metav1.ConditionTrue)},
			want{DesireStateDegraded, true}, want{DesireStateSuccessful, true}},
		{"degraded false and successful false", []metav1.Condition{succKube, degraded(metav1.ConditionFalse)},
			want{DesireStateFailing, true}, want{DesireStateFailing, true}},
		{"degraded true without successful", []metav1.Condition{degraded(metav1.ConditionTrue)}, none, none},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, dt := range []DesireType{DesireTypeApply, DesireTypeDelete, DesireTypeRead} {
				expected := tc.apply
				if dt == DesireTypeRead {
					expected = tc.read
				}
				state, ok := ClassifyDesire(dt, tc.conds)
				if state != expected.state || ok != expected.ok {
					t.Errorf("ClassifyDesire(%s) = (%q, %v), want (%q, %v)",
						dt, state, ok, expected.state, expected.ok)
				}
			}
		})
	}
}

// testSource builds a DesireSource over in-memory data.
func testSource(
	dt DesireType, specs []SpecView, status map[string]StatusSummary, ready bool,
) DesireSource {
	return DesireSource{
		Type:  dt,
		Specs: func() ([]SpecView, error) { return specs, nil },
		Status: func(id string) (StatusSummary, bool) {
			s, ok := status[id]
			return s, ok
		},
		Ready: func() bool { return ready },
	}
}

func newTestRegistry(t *testing.T, now time.Time, sources ...DesireSource) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewDesireCollector(clocktesting.NewFakePassiveClock(now), sources...))
	return reg
}

func desireKey(dt DesireType, state DesireState) string {
	return metricstest.Key("desire_type", string(dt), "state", string(state))
}

func lagKey(dt DesireType) string {
	return metricstest.Key("desire_type", string(dt))
}

// allValidKeys is the closed set of 8 kube_applier_desires series, written as
// literals so a renamed constant fails a test.
var allValidKeys = []string{
	"desire_type=apply,state=successful", "desire_type=apply,state=failing", "desire_type=apply,state=degraded",
	"desire_type=delete,state=successful", "desire_type=delete,state=failing", "desire_type=delete,state=degraded",
	"desire_type=read,state=successful", "desire_type=read,state=failing",
}

var t0 = time.Unix(1_000_000, 0)

func TestDesireCollector_Counts(t *testing.T) {
	spec := func(id string) SpecView { return SpecView{DocumentID: id, UpdateTime: t0} }
	observed := func(s DesireState) StatusSummary { return StatusSummary{ObservedDesireUpdateTime: t0, State: s} }

	reg := newTestRegistry(t, t0.Add(time.Minute),
		testSource(DesireTypeApply,
			[]SpecView{spec("a1"), spec("a2"), spec("a3"), spec("a4"), spec("a5")},
			map[string]StatusSummary{
				"a1": observed(DesireStateSuccessful), "a2": observed(DesireStateSuccessful),
				"a3": observed(DesireStateFailing), "a4": observed(DesireStateDegraded),
				"a5": observed(""),
			}, true),
		testSource(DesireTypeDelete,
			[]SpecView{spec("d1"), spec("d2")},
			map[string]StatusSummary{"d1": observed(DesireStateDegraded), "d2": observed(DesireStateDegraded)}, true),
		testSource(DesireTypeRead,
			[]SpecView{spec("r1"), spec("r2")},
			map[string]StatusSummary{
				"r1": observed(DesireStateFailing),
				// A read summary can never legitimately be degraded; it must not be counted.
				"r2": observed(DesireStateDegraded),
			}, true),
	)

	got := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
	want := map[string]float64{
		desireKey(DesireTypeApply, DesireStateSuccessful):  2,
		desireKey(DesireTypeApply, DesireStateFailing):     1,
		desireKey(DesireTypeApply, DesireStateDegraded):    1,
		desireKey(DesireTypeDelete, DesireStateSuccessful): 0,
		desireKey(DesireTypeDelete, DesireStateFailing):    0,
		desireKey(DesireTypeDelete, DesireStateDegraded):   2,
		desireKey(DesireTypeRead, DesireStateSuccessful):   0,
		desireKey(DesireTypeRead, DesireStateFailing):      1,
	}
	if !maps.Equal(got, want) {
		t.Errorf("counts = %v, want %v", got, want)
	}
}

func TestDesireCollector_NoStatusCountedInNoState(t *testing.T) {
	now := t0.Add(time.Hour)
	specA := SpecView{DocumentID: "A", UpdateTime: now.Add(-40 * time.Second)} // no status at all
	specB := SpecView{DocumentID: "B", UpdateTime: now.Add(-20 * time.Second)} // successful, converged
	specC := SpecView{DocumentID: "C", UpdateTime: now.Add(-30 * time.Second)} // status without Successful
	status := map[string]StatusSummary{
		"B": {ObservedDesireUpdateTime: specB.UpdateTime, State: DesireStateSuccessful},
		"C": {ObservedDesireUpdateTime: specC.UpdateTime, State: ""},
	}
	reg := newTestRegistry(t, now,
		testSource(DesireTypeApply, []SpecView{specA, specB, specC}, status, true))

	counts := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
	if counts[desireKey(DesireTypeApply, DesireStateSuccessful)] != 1 ||
		counts[desireKey(DesireTypeApply, DesireStateFailing)] != 0 ||
		counts[desireKey(DesireTypeApply, DesireStateDegraded)] != 0 {
		t.Errorf("apply counts = %v, want successful 1, failing 0, degraded 0 (state sum 1, not spec count 3)", counts)
	}
	lag := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	if got := lag[lagKey(DesireTypeApply)]; got != 40 {
		t.Errorf("apply lag = %v, want exactly 40 (A pending, C not pending)", got)
	}
}

func TestDesireCollector_AlwaysPresent(t *testing.T) {
	reg := newTestRegistry(t, t0,
		testSource(DesireTypeApply, nil, nil, true),
		testSource(DesireTypeDelete, nil, nil, true),
		testSource(DesireTypeRead, nil, nil, true),
	)

	got := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
	if len(got) != len(allValidKeys) {
		t.Errorf("got %d kube_applier_desires series, want %d: %v", len(got), len(allValidKeys), got)
	}
	for _, k := range allValidKeys {
		v, ok := got[k]
		if !ok {
			t.Errorf("series %s missing", k)
		} else if v != 0 {
			t.Errorf("series %s = %v, want 0", k, v)
		}
	}
	if _, ok := got["desire_type=read,state=degraded"]; ok {
		t.Error("read must never report degraded")
	}

	lag := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	wantLag := map[string]float64{
		"desire_type=apply": 0, "desire_type=delete": 0, "desire_type=read": 0,
	}
	if !maps.Equal(lag, wantLag) {
		t.Errorf("lag series = %v, want %v", lag, wantLag)
	}
}

func TestDesireCollector_NotReady(t *testing.T) {
	spec := []SpecView{{DocumentID: "x", UpdateTime: t0}}

	t.Run("delete only", func(t *testing.T) {
		reg := newTestRegistry(t, t0.Add(time.Second),
			testSource(DesireTypeApply, spec, nil, true),
			testSource(DesireTypeDelete, spec, nil, false),
			testSource(DesireTypeRead, spec, nil, true),
		)
		counts := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
		lag := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
		for k := range counts {
			if k == desireKey(DesireTypeDelete, DesireStateSuccessful) ||
				k == desireKey(DesireTypeDelete, DesireStateFailing) ||
				k == desireKey(DesireTypeDelete, DesireStateDegraded) {
				t.Errorf("not-ready delete type emitted %s", k)
			}
		}
		if len(counts) != 5 {
			t.Errorf("got %d series, want apply (3) + read (2) = 5: %v", len(counts), counts)
		}
		if _, ok := lag[lagKey(DesireTypeDelete)]; ok {
			t.Error("not-ready delete type emitted a lag series")
		}
		if len(lag) != 2 {
			t.Errorf("got %d lag series, want 2: %v", len(lag), lag)
		}
	})

	t.Run("all", func(t *testing.T) {
		reg := newTestRegistry(t, t0.Add(time.Second),
			testSource(DesireTypeApply, spec, nil, false),
			testSource(DesireTypeDelete, spec, nil, false),
			testSource(DesireTypeRead, spec, nil, false),
		)
		if got := metricstest.GaugeSeriesFrom(t, reg, desiresFamily); len(got) != 0 {
			t.Errorf("not-ready sources emitted %v", got)
		}
		if got := metricstest.GaugeSeriesFrom(t, reg, lagFamily); len(got) != 0 {
			t.Errorf("not-ready sources emitted lag %v", got)
		}
	})
}

func TestDesireSourceReady(t *testing.T) {
	yes, no := func() bool { return true }, func() bool { return false }
	for _, tc := range []struct {
		name           string
		synced, seeded func() bool
		want           bool
	}{
		{"both", yes, yes, true},
		{"informer not synced", no, yes, false},
		{"status not seeded", yes, no, false},
		{"neither", no, no, false},
	} {
		if got := DesireSourceReady(tc.synced, tc.seeded)(); got != tc.want {
			t.Errorf("%s: ready = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestDesireCollector_ListerError(t *testing.T) {
	failing := testSource(DesireTypeDelete, nil, nil, true)
	failing.Specs = func() ([]SpecView, error) { return nil, errors.New("indexer exploded") }

	reg := newTestRegistry(t, t0,
		testSource(DesireTypeApply, nil, nil, true),
		failing,
		testSource(DesireTypeRead, nil, nil, true),
	)

	counts := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
	for _, k := range allValidKeys {
		_, present := counts[k]
		wantPresent := !strings.HasPrefix(k, "desire_type=delete,")
		if present != wantPresent {
			t.Errorf("series %s present = %v, want %v", k, present, wantPresent)
		}
	}
	lag := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	if _, ok := lag[lagKey(DesireTypeDelete)]; ok {
		t.Error("failing delete source emitted a lag series")
	}
	if len(lag) != 2 {
		t.Errorf("got %d lag series, want apply and read: %v", len(lag), lag)
	}

	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("scrape status = %d, want 200", rec.Code)
	}
}

func TestDesireCollector_Idempotent(t *testing.T) {
	specs := []SpecView{
		{DocumentID: "a", UpdateTime: t0}, {DocumentID: "b", UpdateTime: t0.Add(5 * time.Second)},
	}
	status := map[string]StatusSummary{
		"a": {ObservedDesireUpdateTime: t0, State: DesireStateFailing},
	}
	reg := newTestRegistry(t, t0.Add(time.Minute), testSource(DesireTypeApply, specs, status, true))

	first := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
	firstLag := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	second := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
	secondLag := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	if !maps.Equal(first, second) || !maps.Equal(firstLag, secondLag) {
		t.Errorf("two scrapes differ: %v / %v vs %v / %v", first, firstLag, second, secondLag)
	}
	if first[desireKey(DesireTypeApply, DesireStateFailing)] != 1 {
		t.Errorf("apply failing = %v, want 1", first[desireKey(DesireTypeApply, DesireStateFailing)])
	}
}

func TestDesireCollector_OrderIndependent(t *testing.T) {
	specs := []SpecView{
		{DocumentID: "a", UpdateTime: t0}, {DocumentID: "b", UpdateTime: t0},
		{DocumentID: "c", UpdateTime: t0.Add(time.Second)}, {DocumentID: "d", UpdateTime: t0},
	}
	status := map[string]StatusSummary{
		"a": {ObservedDesireUpdateTime: t0, State: DesireStateSuccessful},
		"b": {ObservedDesireUpdateTime: t0, State: DesireStateDegraded},
		"c": {ObservedDesireUpdateTime: t0, State: DesireStateFailing},
		"d": {ObservedDesireUpdateTime: t0, State: DesireStateSuccessful},
	}
	reversed := []SpecView{specs[3], specs[2], specs[1], specs[0]}

	regForward := newTestRegistry(t, t0.Add(time.Minute), testSource(DesireTypeApply, specs, status, true))
	regReversed := newTestRegistry(t, t0.Add(time.Minute), testSource(DesireTypeApply, reversed, status, true))

	forward := metricstest.GaugeSnapshotFrom(t, regForward, desiresFamily)
	backward := metricstest.GaugeSnapshotFrom(t, regReversed, desiresFamily)
	if !maps.Equal(forward, backward) {
		t.Errorf("lister order changed the result: %v vs %v", forward, backward)
	}
	if len(forward) != 3 {
		t.Errorf("got %d apply series, want each of the 3 pairs exactly once: %v", len(forward), forward)
	}
	// The registry rejects duplicate label sets on gather, so a pair emitted
	// twice would already have failed the snapshot above.
	if got := forward[desireKey(DesireTypeApply, DesireStateSuccessful)]; got != 2 {
		t.Errorf("apply successful = %v, want 2", got)
	}
}

func TestDesireCollector_UnknownTypeDropped(t *testing.T) {
	reg := newTestRegistry(t, t0,
		testSource("bogus", []SpecView{{DocumentID: "x", UpdateTime: t0}}, nil, true),
	)
	if got := metricstest.GaugeSeriesFrom(t, reg, desiresFamily); len(got) != 0 {
		t.Errorf("unknown desire type emitted %v", got)
	}
	if got := metricstest.GaugeSeriesFrom(t, reg, lagFamily); len(got) != 0 {
		t.Errorf("unknown desire type emitted lag %v", got)
	}
}

// --- Convergence Lag Tests ---

// newLagRegistry is newTestRegistry that also returns the fake clock, so a test
// can advance time between gathers.
func newLagRegistry(
	t *testing.T, now time.Time, sources ...DesireSource,
) (*prometheus.Registry, *clocktesting.FakePassiveClock) {
	t.Helper()
	clock := clocktesting.NewFakePassiveClock(now)
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewDesireCollector(clock, sources...))
	return reg, clock
}

// lagOf gathers reg and returns the lag of desire type dt, failing the test when
// the series is absent.
func lagOf(t *testing.T, reg prometheus.Gatherer, dt DesireType) float64 {
	t.Helper()
	got, ok := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)[lagKey(dt)]
	if !ok {
		t.Fatalf("no lag series for %s", dt)
	}
	return got
}

func TestConvergenceLag_GrowsWhilePending(t *testing.T) {
	spec := SpecView{DocumentID: "a", UpdateTime: t0}
	reg, clock := newLagRegistry(t, t0.Add(30*time.Second),
		testSource(DesireTypeApply, []SpecView{spec}, nil, true))

	for _, step := range []struct {
		now  time.Time
		want float64
	}{
		{t0.Add(30 * time.Second), 30},
		{t0.Add(75 * time.Second), 75},
	} {
		clock.SetTime(step.now)
		if got := lagOf(t, reg, DesireTypeApply); got != step.want {
			t.Errorf("lag at %v = %v, want %v", step.now.Sub(t0), got, step.want)
		}
		// The no-status desire is in no state while its lag is counted, on the
		// same gather.
		counts := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
		for _, state := range []DesireState{DesireStateSuccessful, DesireStateFailing, DesireStateDegraded} {
			if got := counts[desireKey(DesireTypeApply, state)]; got != 0 {
				t.Errorf("apply %s = %v at %v, want 0 for a desire with no status", state, got, step.now.Sub(t0))
			}
		}
	}
}

func TestConvergenceLag_ResetsOnConvergence(t *testing.T) {
	spec := SpecView{DocumentID: "a", UpdateTime: t0}
	status := map[string]StatusSummary{}
	reg, _ := newLagRegistry(t, t0.Add(time.Minute),
		testSource(DesireTypeApply, []SpecView{spec}, status, true))

	if got := lagOf(t, reg, DesireTypeApply); got != 60 {
		t.Fatalf("lag before convergence = %v, want 60", got)
	}
	status["a"] = StatusSummary{ObservedDesireUpdateTime: spec.UpdateTime, State: DesireStateSuccessful}
	if got := lagOf(t, reg, DesireTypeApply); got != 0 {
		t.Errorf("lag after convergence = %v, want 0", got)
	}
}

func TestConvergenceLag_Adjacency(t *testing.T) {
	spec := SpecView{DocumentID: "a", UpdateTime: t0}
	for _, tc := range []struct {
		name     string
		observed time.Time
		want     float64
	}{
		{"observed equals UpdateTime", t0, 0},
		{"observed one nanosecond before UpdateTime", t0.Add(-time.Nanosecond), 60},
		{"observed after UpdateTime", t0.Add(time.Nanosecond), 0},
		{"observed long after UpdateTime", t0.Add(time.Hour), 0},
		{"observed zero time", time.Time{}, 60},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := map[string]StatusSummary{
				"a": {ObservedDesireUpdateTime: tc.observed, State: DesireStateSuccessful},
			}
			reg, _ := newLagRegistry(t, t0.Add(time.Minute),
				testSource(DesireTypeApply, []SpecView{spec}, status, true))
			if got := lagOf(t, reg, DesireTypeApply); got != tc.want {
				t.Errorf("lag = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestConvergenceLag_OldestPendingWins(t *testing.T) {
	now := t0.Add(time.Hour)
	specs := []SpecView{
		{DocumentID: "a", UpdateTime: now.Add(-10 * time.Second)},
		{DocumentID: "b", UpdateTime: now.Add(-50 * time.Second)},
		{DocumentID: "c", UpdateTime: now.Add(-20 * time.Second)},
	}
	permutations := [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	for _, perm := range permutations {
		ordered := make([]SpecView, 0, len(specs))
		for _, i := range perm {
			ordered = append(ordered, specs[i])
		}
		reg, _ := newLagRegistry(t, now, testSource(DesireTypeApply, ordered, nil, true))
		if got := lagOf(t, reg, DesireTypeApply); got != 50 {
			t.Errorf("order %v: lag = %v, want 50", perm, got)
		}
	}
}

func TestConvergenceLag_IndependentOfState(t *testing.T) {
	for _, state := range []DesireState{DesireStateFailing, DesireStateDegraded} {
		t.Run(string(state), func(t *testing.T) {
			spec := SpecView{DocumentID: "a", UpdateTime: t0}
			status := map[string]StatusSummary{
				"a": {ObservedDesireUpdateTime: spec.UpdateTime, State: state},
			}
			reg, _ := newLagRegistry(t, t0.Add(time.Minute),
				testSource(DesireTypeApply, []SpecView{spec}, status, true))
			if got := lagOf(t, reg, DesireTypeApply); got != 0 {
				t.Errorf("lag of a %s desire that observed the current spec = %v, want 0", state, got)
			}
			counts := metricstest.GaugeSnapshotFrom(t, reg, desiresFamily)
			if got := counts[desireKey(DesireTypeApply, state)]; got != 1 {
				t.Errorf("apply %s = %v, want 1", state, got)
			}
		})
	}
}

func TestConvergenceLag_NegativeClamped(t *testing.T) {
	now := t0.Add(time.Minute)
	spec := SpecView{DocumentID: "a", UpdateTime: now.Add(5 * time.Second)}
	reg, _ := newLagRegistry(t, now, testSource(DesireTypeApply, []SpecView{spec}, nil, true))
	if got := lagOf(t, reg, DesireTypeApply); got != 0 {
		t.Errorf("lag with a spec UpdateTime 5s in the future = %v, want 0", got)
	}
}

func TestConvergenceLag_ZeroUpdateTimeIgnored(t *testing.T) {
	spec := SpecView{DocumentID: "a"}
	reg, _ := newLagRegistry(t, t0, testSource(DesireTypeApply, []SpecView{spec}, nil, true))
	if got := lagOf(t, reg, DesireTypeApply); got != 0 {
		t.Errorf("lag of a pending spec with zero UpdateTime = %v, want 0", got)
	}
}

func TestConvergenceLag_EmptyReady(t *testing.T) {
	reg, _ := newLagRegistry(t, t0, testSource(DesireTypeApply, nil, nil, true))
	if got := lagOf(t, reg, DesireTypeApply); got != 0 {
		t.Errorf("lag of a ready type with no specs = %v, want 0", got)
	}
}

func TestConvergenceLag_PerTypeIndependent(t *testing.T) {
	now := t0.Add(time.Hour)
	pending := []SpecView{{DocumentID: "a", UpdateTime: now.Add(-45 * time.Second)}}
	converged := []SpecView{{DocumentID: "x", UpdateTime: now.Add(-30 * time.Second)}}
	status := map[string]StatusSummary{
		"x": {ObservedDesireUpdateTime: now.Add(-30 * time.Second), State: DesireStateSuccessful},
	}
	reg, _ := newLagRegistry(t, now,
		testSource(DesireTypeApply, pending, nil, true),
		testSource(DesireTypeDelete, converged, status, true),
		testSource(DesireTypeRead, nil, nil, true),
	)
	got := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	want := map[string]float64{
		lagKey(DesireTypeApply): 45, lagKey(DesireTypeDelete): 0, lagKey(DesireTypeRead): 0,
	}
	if !maps.Equal(got, want) {
		t.Errorf("lag = %v, want %v", got, want)
	}
}

func TestConvergenceLag_Idempotent(t *testing.T) {
	specs := []SpecView{
		{DocumentID: "a", UpdateTime: t0}, {DocumentID: "b", UpdateTime: t0.Add(5 * time.Second)},
	}
	status := map[string]StatusSummary{
		"b": {ObservedDesireUpdateTime: t0.Add(5 * time.Second), State: DesireStateSuccessful},
	}
	reg, _ := newLagRegistry(t, t0.Add(time.Minute), testSource(DesireTypeApply, specs, status, true))

	first := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	second := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	if !maps.Equal(first, second) {
		t.Errorf("two gathers at the same instant differ: %v vs %v", first, second)
	}
	if got := first[lagKey(DesireTypeApply)]; got != 60 {
		t.Errorf("lag = %v, want 60", got)
	}
	if _, found := status["a"]; found || len(status) != 1 {
		t.Errorf("scraping changed the status map: %v", status)
	}
}

func TestConvergenceLag_NotReadyAbsent(t *testing.T) {
	spec := []SpecView{{DocumentID: "a", UpdateTime: t0}}
	reg, _ := newLagRegistry(t, t0.Add(time.Minute),
		testSource(DesireTypeApply, spec, nil, true),
		testSource(DesireTypeDelete, spec, nil, false),
	)
	got := metricstest.GaugeSnapshotFrom(t, reg, lagFamily)
	if _, ok := got[lagKey(DesireTypeDelete)]; ok {
		t.Errorf("not-ready delete type has a lag series: %v", got)
	}
	if got[lagKey(DesireTypeApply)] != 60 {
		t.Errorf("ready apply lag = %v, want 60", got[lagKey(DesireTypeApply)])
	}
}

// The lag is the age of a desire's latest spec revision, so a rewrite restarts
// it even when the status observed nothing for a long time. The help text says
// so; this pins both so the help cannot drift from the formula unnoticed.
func TestConvergenceLag_LatestRevisionRestartsAge(t *testing.T) {
	status := map[string]StatusSummary{
		"a": {ObservedDesireUpdateTime: t0, State: DesireStateSuccessful},
	}
	spec := SpecView{DocumentID: "a", UpdateTime: t0.Add(time.Hour)}
	reg, clock := newLagRegistry(t, t0.Add(time.Hour+10*time.Second),
		testSource(DesireTypeApply, []SpecView{spec}, status, true))

	if got := lagOf(t, reg, DesireTypeApply); got != 10 {
		t.Errorf("lag after a rewrite an hour after the last observation = %v, want 10", got)
	}
	clock.SetTime(t0.Add(time.Hour + 5*time.Minute))
	if got := lagOf(t, reg, DesireTypeApply); got != 300 {
		t.Errorf("lag five minutes after the rewrite = %v, want 300", got)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	var help string
	for _, mf := range families {
		if mf.GetName() == lagFamily {
			help = mf.GetHelp()
		}
	}
	for _, phrase := range []string{"latest spec revision", "restarts whenever a desire's spec is rewritten"} {
		if !strings.Contains(help, phrase) {
			t.Errorf("lag help text %q does not state %q", help, phrase)
		}
	}
	if strings.Contains(help, "oldest spec update") {
		t.Errorf("lag help text %q still claims the oldest spec update", help)
	}
}
