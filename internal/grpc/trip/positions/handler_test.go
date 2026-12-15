package positions

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
)

func TestMethods(t *testing.T) {
	for _, method := range []string{"save", "list"} {
		for _, tc := range []struct {
			err  error
			code codes.Code
		}{{nil, codes.OK}, {domain.ErrTripNotFound, codes.NotFound}, {domain.ErrTripCompleted, codes.FailedPrecondition}, {&domain.ValidationError{Field: "recorded_at", Reason: "future"}, codes.InvalidArgument}, {errors.New("private SQL"), codes.Internal}} {
			t.Run(method+tc.code.String(), func(t *testing.T) {
				u := NewMockusecase(gomock.NewController(t))
				h := New(u)
				id := uuid.New()
				at := time.Now().UTC()
				ctx := context.Background()
				p := domain.Position{ID: 1, TripID: id, RecordedAt: at}
				if method == "save" {
					u.EXPECT().Save(gomock.Any(), gomock.Any()).Return(p, tc.err)
					out, err := h.AddPosition(ctx, &pb.AddPositionRequest{TripId: id.String(), Coordinates: &pb.Coordinates{}, RecordedAt: timestamppb.New(at)})
					require.Equal(t, tc.code, status.Code(err))
					if err == nil {
						require.Equal(t, p.ID, out.Id)
					}
					_, err = h.AddPosition(ctx, nil)
					require.Equal(t, codes.InvalidArgument, status.Code(err))
				} else {
					u.EXPECT().List(gomock.Any(), id, domain.PositionFilter{}).Return([]domain.Position{p}, tc.err)
					out, err := h.ListPositions(ctx, &pb.ListPositionsRequest{TripId: id.String()})
					require.Equal(t, tc.code, status.Code(err))
					if err == nil {
						require.Len(t, out.Positions, 1)
					}
					_, err = h.ListPositions(ctx, nil)
					require.Equal(t, codes.InvalidArgument, status.Code(err))
				}
			})
		}
	}
}

func TestListBounds(t *testing.T) {
	u := NewMockusecase(gomock.NewController(t))
	h := New(u)
	id := uuid.New()
	at := time.Now().UTC()
	ctx := context.Background()
	u.EXPECT().List(gomock.Any(), id, domain.PositionFilter{From: at, To: at.Add(time.Second), Limit: 1}).Return([]domain.Position{{ID: 2, RecordedAt: at}}, nil)
	p, err := h.ListPositions(ctx, &pb.ListPositionsRequest{TripId: id.String(), From: timestamppb.New(at), To: timestamppb.New(at.Add(time.Second)), Limit: 1})
	require.NoError(t, err)
	require.Len(t, p.Positions, 1)
	require.Equal(t, int64(2), p.Positions[0].Id)
	for _, r := range []*pb.ListPositionsRequest{{TripId: id.String(), Limit: -1}, {TripId: id.String(), From: &timestamppb.Timestamp{Seconds: 253402300800}}, {TripId: id.String(), From: timestamppb.New(at), To: timestamppb.New(at.Add(-time.Second))}} {
		if r.From == nil || r.From.CheckValid() == nil {
			u.EXPECT().List(gomock.Any(), id, gomock.Any()).Return(nil, &domain.ValidationError{Field: "range or limit", Reason: "missing or invalid value"})
		}
		_, err := h.ListPositions(ctx, r)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}
