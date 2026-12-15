package transaction

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/whxtelyy/template/internal/usecase/aftercommit"
)

func TestEffectsWaitForOuterCommit(t *testing.T) {
	for _, outcome := range []string{"outer success", outerAbort, "outer commit failed"} {
		t.Run(outcome, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			pool := NewMockbeginner(ctrl)
			tx := NewMockTx(ctrl)
			pool.EXPECT().BeginTx(gomock.Any(), gomock.Any()).Return(tx, nil)
			calls := 0
			released := 0
			failure := errors.New("failed")
			if outcome == outerAbort {
				tx.EXPECT().Rollback(gomock.Any()).Return(nil)
			} else {
				tx.EXPECT().Commit(gomock.Any()).DoAndReturn(func(context.Context) error {
					require.Zero(t, calls)
					if outcome == "outer commit failed" {
						return failure
					}
					return nil
				})
			}
			manager := NewManager(pool, "", time.Second, slog.Default())
			err := manager.Do(context.Background(), func(ctx context.Context) error {
				aftercommit.OnRollback(ctx, func() { released++ })
				require.NoError(t, manager.Do(ctx, func(ctx context.Context) error { aftercommit.Do(ctx, func() { calls++ }); return nil }))
				require.Zero(t, calls)
				if outcome == outerAbort {
					return failure
				}
				return nil
			})
			if outcome == "outer success" {
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				require.Zero(t, released)
			} else {
				require.Error(t, err)
				require.Zero(t, calls)
				require.Equal(t, 1, released)
			}
		})
	}
}

const outerAbort = "outer abort"
