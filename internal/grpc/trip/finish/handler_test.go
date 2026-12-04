package finish

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
)

func TestMethod(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{nil, codes.OK},
		{domain.ErrTripNotFound, codes.NotFound},
		{domain.ErrTripCompleted, codes.FailedPrecondition},
		{domain.ErrDriverBusy, codes.AlreadyExists},
		{&domain.ValidationError{Field: "id", Reason: "invalid"}, codes.InvalidArgument},
		{errors.New("private SQL"), codes.Internal},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			u := NewMockusecase(gomock.NewController(t))
			id := uuid.New()
			u.EXPECT().Execute(gomock.Any(), id).Return(domain.Trip{ID: id, Status: domain.StatusActive}, tc.err)
			h := New(u)
			out, err := h.FinishTrip(context.Background(), &pb.FinishTripRequest{TripId: id.String()})
			require.Equal(t, tc.code, status.Code(err))
			if err == nil {
				require.Equal(t, id.String(), out.Id)
			}
			_, err = h.FinishTrip(context.Background(), nil)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			_, err = h.FinishTrip(context.Background(), &pb.FinishTripRequest{TripId: "bad"})
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}
