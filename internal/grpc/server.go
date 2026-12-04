package grpc

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	"github.com/whxtelyy/template/internal/grpc/trip/create"
	"github.com/whxtelyy/template/internal/grpc/trip/finish"
	"github.com/whxtelyy/template/internal/grpc/trip/get"
	"github.com/whxtelyy/template/internal/grpc/trip/positions"
	"github.com/whxtelyy/template/internal/grpc/trip/watch"
)

type Service struct {
	pb.UnimplementedTripServiceServer
	Create    *create.Handler
	Get       *get.Handler
	Finish    *finish.Handler
	Positions *positions.Handler
	Watch     *watch.Handler
}

func (s *Service) CreateTrip(ctx context.Context, req *pb.CreateTripRequest) (*pb.Trip, error) {
	return s.Create.CreateTrip(ctx, req)
}

func (s *Service) GetTrip(ctx context.Context, req *pb.GetTripRequest) (*pb.Trip, error) {
	return s.Get.GetTrip(ctx, req)
}

func (s *Service) FinishTrip(ctx context.Context, req *pb.FinishTripRequest) (*pb.Trip, error) {
	return s.Finish.FinishTrip(ctx, req)
}

func (s *Service) AddPosition(ctx context.Context, req *pb.AddPositionRequest) (*pb.Position, error) {
	return s.Positions.AddPosition(ctx, req)
}

func (s *Service) ListPositions(ctx context.Context, req *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	return s.Positions.ListPositions(ctx, req)
}

func (s *Service) WatchTripPositions(req *pb.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[pb.Position]) error {
	return s.Watch.WatchTripPositions(req, stream)
}

// Register keeps health and reflection on the same intercepted server.
func Register(server *grpc.Server, svc pb.TripServiceServer) {
	pb.RegisterTripServiceServer(server, svc)
	h := health.NewServer()
	h.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	h.SetServingStatus(pb.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, h)
	reflection.Register(server)
}
