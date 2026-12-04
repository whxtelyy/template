package create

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
	uc "github.com/whxtelyy/template/internal/usecase/trip/create"
)

func TestCreateTrip(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{{nil, codes.OK}, {domain.ErrDriverBusy, codes.AlreadyExists}, {&domain.ValidationError{Field: "price", Reason: "negative"}, codes.InvalidArgument}, {errors.New("private SQL"), codes.Internal}} {
		t.Run(tc.code.String(), func(t *testing.T) {
			u := NewMockusecase(gomock.NewController(t))
			id := uuid.New()
			u.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(uc.Result{Trip: domain.Trip{ID: id}}, tc.err)
			h := New(u)
			out, err := h.CreateTrip(context.Background(), &pb.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &pb.Coordinates{}, EndPoint: &pb.Coordinates{}})
			require.Equal(t, tc.code, status.Code(err))
			if err == nil {
				require.Equal(t, id.String(), out.Id)
			}
			_, err = h.CreateTrip(context.Background(), nil)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}
