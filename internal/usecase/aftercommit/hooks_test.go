package aftercommit

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRollbackResourcesOnlyReleasedOnAbort(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(map[bool]string{false: "abort", true: "commit"}[commit], func(t *testing.T) {
			ctx, run := Scope(context.Background())
			released, notified := 0, 0
			OnRollback(ctx, func() { released++ })
			Do(ctx, func() { notified++ })
			if commit {
				run()
			}
			Abort(ctx)
			if commit {
				require.Equal(t, 1, notified)
				require.Zero(t, released)
			} else {
				require.Zero(t, notified)
				require.Equal(t, 1, released)
			}
		})
	}
}
