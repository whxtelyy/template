package watch

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	domain "github.com/whxtelyy/template/internal/domain/trip"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }
func TestIndependentSubscribers(t *testing.T) {
	h := New(1)
	id := uuid.New()
	ctx := context.Background()
	slow, unslow, err := h.Subscribe(id)
	require.NoError(t, err)
	defer unslow()
	fast, unfast, err := h.Subscribe(id)
	require.NoError(t, err)
	defer unfast()
	p := domain.Position{TripID: id, ID: 1}
	h.Saved(ctx, p)
	require.Equal(t, p, <-fast.Positions)
	p.ID = 2
	h.Saved(ctx, p)
	require.Equal(t, p, <-fast.Positions)
	<-slow.Done
	require.ErrorIs(t, slow.Err(), ErrSlow)
	h.Completed(ctx, domain.Trip{ID: id})
	<-fast.Done
	require.NoError(t, fast.Err())
	h.Close()
	_, _, err = h.Subscribe(id)
	require.ErrorIs(t, err, ErrStopped)
}

func TestSubscribeSaveFinishUnsubscribeRace(t *testing.T) {
	h := New(2)
	id := uuid.New()
	var wg sync.WaitGroup
	for range 30 {
		wg.Go(func() {
			s, un, err := h.Subscribe(id)
			if err != nil {
				return
			}
			h.Saved(context.Background(), domain.Position{TripID: id})
			h.Completed(context.Background(), domain.Trip{ID: id})
			un()
			<-s.Done
		})
	}
	wg.Wait()
	h.Close()
	require.Empty(t, h.subs)
}
