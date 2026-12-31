package app

import (
	"testing"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
)

// keeperPredicate intentionally does NOT pre-filter on Spec.Suspend (mirrors the
// behavior of pkg/controller/chi/ShouldEnqueue). The CHK reconciler handles suspend
// itself; pre-filtering at the informer level would prevent the reconciler from
// observing suspend-driven state transitions.

func Test_keeperPredicateCreate(t *testing.T) {
	tests := []struct {
		name string
		want bool
		evt  event.CreateEvent
	}{
		{
			name: "queues create for a non-suspended CHK",
			want: true,
			evt: event.CreateEvent{
				Object: &api.ClickHouseKeeperInstallation{
					Spec: api.ChkSpec{
						Suspend: types.NewStringBool(false),
					},
				},
			},
		},
		{
			name: "queues create even when suspended (reconciler handles suspend)",
			want: true,
			evt: event.CreateEvent{
				Object: &api.ClickHouseKeeperInstallation{
					Spec: api.ChkSpec{
						Suspend: types.NewStringBool(true),
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			predicate := keeperPredicate(nil)
			if got := predicate.Create(tt.evt); tt.want != got {
				t.Errorf("keeperPredicate.Create() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_keeperPredicateUpdate(t *testing.T) {
	tests := []struct {
		name string
		want bool
		evt  event.UpdateEvent
	}{
		{
			name: "queues update for a non-suspended CHK",
			want: true,
			evt: event.UpdateEvent{
				ObjectNew: &api.ClickHouseKeeperInstallation{
					Spec: api.ChkSpec{
						Suspend: types.NewStringBool(false),
					},
				},
			},
		},
		{
			name: "queues update even when suspended (reconciler handles suspend)",
			want: true,
			evt: event.UpdateEvent{
				ObjectNew: &api.ClickHouseKeeperInstallation{
					Spec: api.ChkSpec{
						Suspend: types.NewStringBool(true),
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			predicate := keeperPredicate(nil)
			if got := predicate.Update(tt.evt); tt.want != got {
				t.Errorf("keeperPredicate.Update() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestKeeperPredicateActionPlan(t *testing.T) {
	old := &api.ClickHouseKeeperInstallation{
		ObjectMeta: meta.ObjectMeta{Generation: 1, ResourceVersion: "10"},
	}
	old.EnsureStatus().ReconcileComplete()

	tests := []struct {
		name   string
		change func(*api.ClickHouseKeeperInstallation)
		want   bool
	}{
		{"resync", nil, false},
		{"status only", func(cr *api.ClickHouseKeeperInstallation) {
			cr.ResourceVersion = "11"
			cr.ManagedFields = []meta.ManagedFieldsEntry{{Manager: "operator", Subresource: "status"}}
			cr.EnsureStatus().ReconcileAbort()
		}, false},
		{"annotations only", func(cr *api.ClickHouseKeeperInstallation) {
			cr.Annotations = map[string]string{"key": "value"}
		}, false},
		{"spec", func(cr *api.ClickHouseKeeperInstallation) {
			cr.Generation++
			cr.Spec.Suspend = types.NewStringBool(true)
		}, true},
		{"labels", func(cr *api.ClickHouseKeeperInstallation) {
			cr.Labels = map[string]string{"env": "dev"}
		}, true},
		{"finalizers", func(cr *api.ClickHouseKeeperInstallation) {
			cr.Finalizers = []string{"example.com/cleanup"}
		}, true},
		{"deletion", func(cr *api.ClickHouseKeeperInstallation) {
			now := meta.Now()
			cr.DeletionTimestamp = &now
		}, true},
	}
	p := keeperPredicate()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := old.DeepCopy()
			if tt.change != nil {
				tt.change(next)
			}
			if got := p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: next}); got != tt.want {
				t.Errorf("keeperPredicate.Update() = %v, want %v", got, tt.want)
			}
		})
	}
}

// A successful reconcile must not enqueue itself through its own status writes (#2107).
func TestKeeperPredicateCompletedStatusUpdates(t *testing.T) {
	running := &api.ClickHouseKeeperInstallation{
		ObjectMeta: meta.ObjectMeta{Generation: 1, ResourceVersion: "10"},
		Status:     &api.Status{Status: api.StatusInProgress},
	}
	completed := running.DeepCopy()
	completed.ResourceVersion = "11"
	completed.EnsureStatus().ReconcileComplete()

	updated := completed.DeepCopy()
	updated.ResourceVersion = "12"
	updated.EnsureStatus().PushAction("Reconcile completed")

	p := keeperPredicate()
	if p.Update(event.UpdateEvent{ObjectOld: running, ObjectNew: completed}) {
		t.Error("transition to Completed at the same generation should not enqueue")
	}
	if p.Update(event.UpdateEvent{ObjectOld: completed, ObjectNew: updated}) {
		t.Error("status detail update while Completed should not enqueue")
	}
}

func Test_keeperPredicateDelete(t *testing.T) {
	tests := []struct {
		name string
		want bool
		evt  event.DeleteEvent
	}{
		{
			name: "deletes even when suspended",
			want: true,
			evt: event.DeleteEvent{
				Object: &api.ClickHouseKeeperInstallation{
					Spec: api.ChkSpec{
						Suspend: types.NewStringBool(true),
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			predicate := keeperPredicate(nil)
			if got := predicate.Delete(tt.evt); tt.want != got {
				t.Errorf("keeperPredicate.Delete() = %v, want %v", got, tt.want)
			}
		})
	}
}
