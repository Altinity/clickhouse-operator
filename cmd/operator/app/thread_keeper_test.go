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
			predicate := keeperPredicate()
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
			predicate := keeperPredicate()
			if got := predicate.Update(tt.evt); tt.want != got {
				t.Errorf("keeperPredicate.Update() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestKeeperPredicateStatusUpdates(t *testing.T) {
	old := &api.ClickHouseKeeperInstallation{
		ObjectMeta: meta.ObjectMeta{Generation: 1, ResourceVersion: "10"},
	}
	old.EnsureStatus().ReconcileComplete()

	tests := []struct {
		name   string
		change func(*meta.ObjectMeta)
		want   bool
	}{
		{"status only", nil, false},
		{"generation", func(m *meta.ObjectMeta) { m.Generation++ }, true},
		{"labels", func(m *meta.ObjectMeta) { m.Labels = map[string]string{"env": "dev"} }, true},
		{"annotations", func(m *meta.ObjectMeta) { m.Annotations = map[string]string{"key": "value"} }, true},
		{"finalizers", func(m *meta.ObjectMeta) { m.Finalizers = []string{"example.com/cleanup"} }, true},
		{"deletion", func(m *meta.ObjectMeta) {
			now := meta.Now()
			m.DeletionTimestamp = &now
		}, true},
	}
	p := keeperPredicate()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := old.DeepCopy()
			next.ResourceVersion = "11"
			next.ManagedFields = []meta.ManagedFieldsEntry{{Manager: "operator", Subresource: "status"}}
			next.EnsureStatus().ReconcileAbort()
			if tt.change != nil {
				tt.change(&next.ObjectMeta)
			}
			if got := p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: next}); got != tt.want {
				t.Errorf("keeperPredicate.Update() = %v, want %v", got, tt.want)
			}
		})
	}
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: old}) {
		t.Error("informer resync should still enqueue")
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
			predicate := keeperPredicate()
			if got := predicate.Delete(tt.evt); tt.want != got {
				t.Errorf("keeperPredicate.Delete() = %v, want %v", got, tt.want)
			}
		})
	}
}
