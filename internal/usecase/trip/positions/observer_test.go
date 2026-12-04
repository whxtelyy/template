package positions

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/usecase/aftercommit"
)

func TestSubscriptionWaitsForOuterCommit(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(map[bool]string{false: "rollback", true: "commit"}[commit], func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx, clock := NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockclock(ctrl)
			pending, metrics, observer := NewMockinvalidator(ctrl), NewMockrecorder(ctrl), NewMockobserver(ctrl)
			ctx, run := aftercommit.Scope(context.Background())
			now := time.Now()
			p := domain.Position{TripID: uuid.New(), RecordedAt: now}
			clock.EXPECT().Now().Return(now)
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })
			repo.EXPECT().Get(ctx, p.TripID).Return(domain.Trip{Status: domain.StatusActive}, nil)
			repo.EXPECT().SavePosition(ctx, p).Return(p, nil)
			committed := false
			if commit {
				pending.EXPECT().Cancel(p.TripID).Do(func(uuid.UUID) { require.True(t, committed) })
				metrics.EXPECT().RecordSaved(ctx)
				observer.EXPECT().Saved(ctx, p)
			}
			_, err := New(repo, tx, clock, pending, metrics, observer).Save(ctx, p)
			require.NoError(t, err)
			if commit {
				committed = true
				run()
			}
		})
	}
}
