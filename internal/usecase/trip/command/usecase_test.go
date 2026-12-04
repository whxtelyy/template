package command

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

func TestCommandOutcomes(t *testing.T) {
	for _, outcome := range []string{"ok", duplicateOutcome, "lookup error", "create error", "inbox error", "commit error"} {
		t.Run(outcome, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMockrepository(ctrl)
			creator := NewMockcreator(ctrl)
			tx := NewMocktxManager(ctrl)
			id, tripID := uuid.New(), uuid.New()
			failure := errors.New("failed")
			ctx := context.Background()
			req := create.Request{}
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				err := fn(ctx)
				if outcome == "commit error" {
					return failure
				}
				return err
			})
			var lookupErr, createErr, inboxErr error
			if outcome == "lookup error" {
				lookupErr = failure
			}
			if outcome == "create error" {
				createErr = failure
			}
			if outcome == "inbox error" {
				inboxErr = failure
			}
			repo.EXPECT().CommandProcessed(ctx, id).Return(outcome == duplicateOutcome, lookupErr)
			if outcome != duplicateOutcome && lookupErr == nil {
				creator.EXPECT().Execute(ctx, req).Return(create.Result{Trip: domain.Trip{ID: tripID}}, createErr)
				if createErr == nil {
					repo.EXPECT().RecordCommand(ctx, id, tripID).Return(inboxErr)
				}
			}
			duplicate, err := New(repo, creator, tx).Execute(ctx, id, req)
			if outcome == "ok" || outcome == duplicateOutcome {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, failure)
			}
			require.Equal(t, outcome == duplicateOutcome, duplicate)
		})
	}
}

const duplicateOutcome = "duplicate"
