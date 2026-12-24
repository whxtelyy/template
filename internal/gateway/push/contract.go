package push

import (
	"context"

	"google.golang.org/grpc"

	pb "github.com/whxtelyy/template/internal/generated/push/v1"
)

//go:generate go tool mockgen -destination=mocks_test.go -package=push net/http RoundTripper
//go:generate go tool mockgen -destination=body_mocks_test.go -package=push io ReadCloser

//go:generate go tool mockgen -source=contract.go -destination=grpc_mocks_test.go -package=push
type pushClient interface {
	SendPush(context.Context, *pb.SendPushRequest, ...grpc.CallOption) (*pb.SendPushResponse, error)
}
