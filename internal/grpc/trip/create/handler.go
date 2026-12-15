package create

import (
	"context"

	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	"github.com/whxtelyy/template/internal/grpc/domainerror"
	"github.com/whxtelyy/template/internal/grpc/trip/convert"
)

type Handler struct{ usecase usecase }

func New(u usecase) *Handler { return &Handler{usecase: u} }
func (h *Handler) CreateTrip(ctx context.Context, req *pb.CreateTripRequest) (*pb.Trip, error) {
	r, err := convert.Create(req)
	if err != nil {
		return nil, domainerror.From(err)
	}
	result, err := h.usecase.Execute(ctx, r)
	if err != nil {
		return nil, domainerror.From(err)
	}
	return convert.Trip(result.Trip), nil
}
