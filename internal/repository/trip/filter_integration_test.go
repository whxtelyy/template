//go:build integration

package trip

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/usecase/trip/positions"
)

func TestListPositionsSQLFilters(t *testing.T) {
	pool, _ := positionsPool(t)
	ctx := context.Background()
	at := time.Now().UTC().Truncate(time.Microsecond)
	trip := newPositionTrip(t, pool, 1, at.Add(-time.Hour))
	repo := NewTripRepository(pool, time.Second)
	uc := positions.New(repo, nil, nil, nil, nil)
	points := make([]domain.Position, 0, 4)
	// Insert out of temporal order and include equal timestamps.
	for _, offset := range []time.Duration{time.Second, 0, 0, -time.Second} {
		p, err := savePosition(ctx, pool, domain.Position{TripID: trip.ID, RecordedAt: at.Add(offset)})
		require.NoError(t, err)
		points = append(points, p)
	}
	for _, tc := range []struct {
		name    string
		filter  domain.PositionFilter
		indexes []int
	}{
		{name: "all", indexes: []int{3, 1, 2, 0}},
		{name: "from inclusive", filter: domain.PositionFilter{From: at}, indexes: []int{1, 2, 0}},
		{name: "to inclusive", filter: domain.PositionFilter{To: at}, indexes: []int{3, 1, 2}},
		{name: "range inclusive", filter: domain.PositionFilter{From: at, To: at}, indexes: []int{1, 2}},
		{name: "limit", filter: domain.PositionFilter{Limit: 2}, indexes: []int{3, 1}},
		{name: "combined equal timestamps", filter: domain.PositionFilter{From: at, To: at.Add(time.Second), Limit: 1}, indexes: []int{1}},
		{name: "empty", filter: domain.PositionFilter{From: at.Add(2 * time.Second)}},
		{name: "nanosecond from", filter: domain.PositionFilter{From: at.Add(time.Nanosecond)}, indexes: []int{0}},
		{name: "nanosecond to", filter: domain.PositionFilter{To: at.Add(time.Second - time.Nanosecond)}, indexes: []int{3, 1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := uc.List(ctx, trip.ID, tc.filter)
			require.NoError(t, err)
			require.Len(t, got, len(tc.indexes))
			for i, index := range tc.indexes {
				got[i].RecordedAt = got[i].RecordedAt.UTC()
				require.Equal(t, points[index], got[i])
			}
		})
	}
	_, err := uc.List(ctx, uuid.New(), domain.PositionFilter{Limit: 1})
	require.ErrorIs(t, err, domain.ErrTripNotFound)
	for _, filter := range []domain.PositionFilter{{Limit: -1}, {From: at, To: at.Add(-time.Second)}} {
		_, err := uc.List(ctx, trip.ID, filter)
		var validation *domain.ValidationError
		require.ErrorAs(t, err, &validation)
	}
}
