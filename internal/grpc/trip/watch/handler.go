package watch

import (
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	"github.com/whxtelyy/template/internal/grpc/domainerror"
	"github.com/whxtelyy/template/internal/grpc/trip/convert"
	uc "github.com/whxtelyy/template/internal/usecase/trip/watch"
)

type Handler struct {
	pb.UnimplementedTripServiceServer
	getter       getter
	hub          subscriptions
	drainTimeout time.Duration
}

func New(g getter, h subscriptions, drainTimeout time.Duration) *Handler {
	return &Handler{getter: g, hub: h, drainTimeout: drainTimeout}
}

func (h *Handler) WatchTripPositions(req *pb.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[pb.Position]) error {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return domainerror.From(err)
	}
	sub, unsubscribe, err := h.hub.Subscribe(id)
	if err != nil {
		return status.Error(codes.Unavailable, "subscriptions stopped")
	}
	defer unsubscribe()
	// Subscribe before the read: a concurrent finish either closes this subscription
	// or is observed by Get. There is no gap between checking and subscribing.
	t, err := h.getter.Execute(stream.Context(), id)
	if err != nil {
		return domainerror.From(err)
	}
	if err := t.CanRecordPosition(); err != nil {
		return domainerror.From(err)
	}
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	// One sender per RPC, never one goroutine per position. Returning the handler
	// closes the gRPC transport stream and unblocks a flow-controlled Send, including
	// when a client stops reading. Waiting for Send before returning would deadlock.
	sent := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stream.Context().Done():
				sent <- stream.Context().Err()
				return
			case <-sub.Abort:
				return
			case p, ok := <-sub.Positions:
				if !ok {
					sent <- nil
					return
				}
				if err := stream.Send(convert.ProtoPosition(p)); err != nil {
					sent <- err
					return
				}
			}
		}
	}()
	completed := sub.Done
	var deadline <-chan time.Time
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		select {
		case <-stream.Context().Done():
			return domainerror.From(stream.Context().Err())
		case err := <-sent:
			return err
		case <-deadline:
			return status.Error(codes.ResourceExhausted, "completion drain deadline exceeded")
		case <-completed:
			completed = nil
			timer = time.NewTimer(h.drainTimeout)
			deadline = timer.C
		case <-sub.Abort:
			switch {
			case errors.Is(sub.Err(), uc.ErrSlow):
				return status.Error(codes.ResourceExhausted, "subscriber too slow")
			case errors.Is(sub.Err(), uc.ErrStopped):
				return status.Error(codes.Unavailable, "service stopping")
			default:
				return nil
			}
		}
	}
}
