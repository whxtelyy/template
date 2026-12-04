package push

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/whxtelyy/template/internal/generated/push/v1"
)

func TestGRPCGatewayContractAndErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			client := NewMockpushClient(gomock.NewController(t))
			trip, driver := uuid.New(), uuid.New()
			client.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, r *pb.SendPushRequest, _ ...grpc.CallOption) (*pb.SendPushResponse, error) {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.LessOrEqual(t, time.Until(deadline), time.Second)
				_, err := uuid.Parse(r.RequestId)
				require.NoError(t, err)
				require.Equal(t, driver.String(), r.RecipientId)
				require.Equal(t, pb.PushKind_PUSH_KIND_REQUEST_POSITION, r.Kind)
				require.Equal(t, trip.String(), r.Data["trip_id"])
				return &pb.SendPushResponse{}, status.Error(code, "push response")
			})
			g := &GRPCGateway{client: client, timeout: time.Second}
			err := g.RequestPosition(context.Background(), trip, driver)
			require.Equal(t, code, status.Code(err))
		})
	}
}
