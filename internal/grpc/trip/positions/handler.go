package positions

import (
	"context"
	"time"

	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	"github.com/whxtelyy/template/internal/grpc/domainerror"
	"github.com/whxtelyy/template/internal/grpc/trip/convert"
)

type Handler struct{ usecase usecase }

func New(u usecase) *Handler { return &Handler{usecase: u} }

func (h *Handler) AddPosition(ctx context.Context, req *pb.AddPositionRequest) (*pb.Position, error) {
	p, err := convert.Position(req)
	if err != nil {
		return nil, domainerror.From(err)
	}
	saved, err := h.usecase.Save(ctx, p)
	if err != nil {
		return nil, domainerror.From(err)
	}
	return convert.ProtoPosition(saved), nil
}

func (h *Handler) ListPositions(ctx context.Context, req *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, domainerror.From(err)
	}
	var from, to time.Time
	if req.GetFrom() != nil {
		from, err = convert.Time(req.GetFrom())
		if err != nil {
			return nil, domainerror.From(err)
		}
	}
	if req.GetTo() != nil {
		to, err = convert.Time(req.GetTo())
		if err != nil {
			return nil, domainerror.From(err)
		}
	}
	if req.GetLimit() < 0 || (!from.IsZero() && !to.IsZero() && from.After(to)) {
		return nil, domainerror.From(convert.Invalid("range or limit"))
	}
	all, err := h.usecase.List(ctx, id)
	if err != nil {
		return nil, domainerror.From(err)
	}
	result := &pb.ListPositionsResponse{}
	for _, p := range all {
		if (!from.IsZero() && p.RecordedAt.Before(from)) || (!to.IsZero() && p.RecordedAt.After(to)) {
			continue
		}
		result.Positions = append(result.Positions, convert.ProtoPosition(p))
		if req.GetLimit() > 0 && len(result.Positions) >= int(req.GetLimit()) {
			break
		}
	}
	return result, nil
}
