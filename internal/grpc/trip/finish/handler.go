package finish

import (
	"context"

	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	"github.com/whxtelyy/template/internal/grpc/domainerror"
	"github.com/whxtelyy/template/internal/grpc/trip/convert"
)

type Handler struct{ usecase usecase }

func New(u usecase) *Handler { return &Handler{usecase: u} }
func (h *Handler) FinishTrip(ctx context.Context, req *pb.FinishTripRequest) (*pb.Trip, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, domainerror.From(err)
	}
	t, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return nil, domainerror.From(err)
	}
	return convert.Trip(t), nil
}
