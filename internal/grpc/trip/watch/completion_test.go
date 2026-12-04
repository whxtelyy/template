package watch

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	uc "github.com/whxtelyy/template/internal/usecase/trip/watch"
)

func TestFinishDrainsPointQueuedBeforeSenderStarts(t *testing.T) {
	id := uuid.New()
	hub := uc.New(4)
	getter := NewMockgetter(gomock.NewController(t))
	// The getter runs after Subscribe and before the network sender is started.
	// Queue a committed point and finish in that deterministic gap.
	getter.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(ctx context.Context, _ uuid.UUID) (domain.Trip, error) {
		hub.Saved(ctx, domain.Position{ID: 42, TripID: id, RecordedAt: time.Now()})
		hub.Completed(ctx, domain.Trip{ID: id})
		return domain.Trip{ID: id, Status: domain.StatusActive}, nil
	})
	observer := &streamStats{payload: make(chan struct{}, 4), ended: make(chan error, 1)}
	client := networkClient(t, getter, hub, observer)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
	require.NoError(t, err)
	p, err := stream.Recv()
	require.NoError(t, err, "Finish must drain an already queued point")
	require.Equal(t, int64(42), p.Id)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestCompletionInterruptsFlowControlledSend(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(map[bool]string{false: "drain deadline", true: "shutdown during drain"}[shutdown], func(t *testing.T) {
			id := uuid.New()
			hub := uc.New(2)
			getter := NewMockgetter(gomock.NewController(t))
			getter.EXPECT().Execute(gomock.Any(), id).Return(domain.Trip{ID: id, Status: domain.StatusActive}, nil)
			observer := &streamStats{payload: make(chan struct{}, 1), ended: make(chan error, 1)}
			client := networkClient(t, getter, hub, observer)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stream, err := client.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
			require.NoError(t, err)
			_, err = stream.Header()
			require.NoError(t, err)
			blockNetworkSend(t, ctx, hub, id, observer)
			hub.Completed(ctx, domain.Trip{ID: id})
			expected := codes.ResourceExhausted
			if shutdown {
				expected = codes.Unavailable
				hub.Close()
			}
			select {
			case err := <-observer.ended:
				require.Equal(t, expected, status.Code(err))
			case <-ctx.Done():
				t.Fatal("Finish left a blocked Send alive")
			}
			for {
				_, err := stream.Recv()
				if err != nil {
					require.Equal(t, expected, status.Code(err))
					break
				}
			}
		})
	}
}
