package v1

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
)

func TestObservedGenerationOnlyCopyKeepsStatus(t *testing.T) {
	live := &Status{Status: StatusCompleted, ObservedGeneration: 3, TaskIDsCompleted: []string{"t3"}}
	from := &Status{ObservedGeneration: 4} // normalized CR: status.status is empty

	live.CopyFrom(from, types.CopyStatusOptions{
		CopyStatusField: types.CopyStatusField{Copy: types.Status{ObservedGeneration: true}},
	})

	require.Equal(t, int64(4), live.GetObservedGeneration())
	require.Equal(t, StatusCompleted, live.GetStatus(), "an ObservedGeneration-only copy must not touch status.status")
	require.Equal(t, []string{"t3"}, live.GetTaskIDsCompleted())
}

func TestObservedGenerationIsInEveryFieldGroup(t *testing.T) {
	for name, group := range map[string]types.CopyStatusFieldGroup{
		"inheritable": {FieldGroupInheritable: true},
		"main":        {FieldGroupMain: true},
		"whole":       {FieldGroupWholeStatus: true},
	} {
		t.Run(name, func(t *testing.T) {
			to := &Status{}
			to.CopyFrom(&Status{ObservedGeneration: 7}, types.CopyStatusOptions{CopyStatusFieldGroup: group})
			require.Equal(t, int64(7), to.GetObservedGeneration())
		})
	}
}
