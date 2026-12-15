package push

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/whxtelyy/template/internal/generated/push/v1"
)

type GRPCGateway struct {
	conn    *grpc.ClientConn
	client  pushClient
	timeout time.Duration
}

func NewGRPC(addr string, timeout time.Duration, interceptor grpc.UnaryClientInterceptor) (*GRPCGateway, error) {
	if addr == "" || timeout <= 0 {
		return nil, fmt.Errorf("invalid push gRPC address or timeout")
	}
	// Let net.Dialer resolve both address families with Happy Eyeballs. The DNS
	// resolver can otherwise spend several short RPC deadlines on unreachable
	// localhost IPv6 while the course's IPv4 NodePort is healthy in WSL.
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(interceptor),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.DefaultConfig, MinConnectTimeout: timeout}),
		grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{Timeout: timeout}).DialContext(ctx, "tcp", address)
		}))
	if err != nil {
		return nil, fmt.Errorf("create push connection: %w", err)
	}
	return &GRPCGateway{conn: conn, client: pb.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (g *GRPCGateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	_, err := g.client.SendPush(ctx, &pb.SendPushRequest{RequestId: uuid.NewString(), RecipientId: driverID.String(), Kind: pb.PushKind_PUSH_KIND_REQUEST_POSITION, Data: map[string]string{"trip_id": tripID.String()}})
	if err != nil {
		return fmt.Errorf("send position push: %w", err)
	}
	return nil
}

func (g *GRPCGateway) Close() { _ = g.conn.Close() }
