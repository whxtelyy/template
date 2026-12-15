package positions

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	domain "github.com/whxtelyy/template/internal/domain/trip"
)

func TestListFilter(t *testing.T) {
	at := time.Now().UTC()
	for _, tc := range []struct {
		name   string
		filter domain.PositionFilter
	}{
		{name: "all"},
		{name: "from", filter: domain.PositionFilter{From: at}},
		{name: "to", filter: domain.PositionFilter{To: at}},
		{name: "range", filter: domain.PositionFilter{From: at, To: at.Add(time.Second)}},
		{name: "limit", filter: domain.PositionFilter{Limit: 1}},
		{name: "combined", filter: domain.PositionFilter{From: at, To: at, Limit: 1}},
		{name: "negative", filter: domain.PositionFilter{Limit: -1}},
		{name: "reversed", filter: domain.PositionFilter{From: at, To: at.Add(-time.Second)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMockrepository(ctrl)
			id := uuid.New()
			want := []domain.Position{{ID: 42, TripID: id, RecordedAt: at}}
			invalid := tc.filter.Limit < 0 || tc.name == "reversed"
			if !invalid {
				repo.EXPECT().Get(gomock.Any(), id).Return(domain.Trip{ID: id}, nil)
				repo.EXPECT().ListPositions(gomock.Any(), id, tc.filter).Return(want, nil)
			}
			got, err := New(repo, nil, nil, nil, nil).List(context.Background(), id, tc.filter)
			if invalid {
				var validation *domain.ValidationError
				require.ErrorAs(t, err, &validation)
				require.Equal(t, "range or limit", validation.Field)
			} else {
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
		})
	}
}
