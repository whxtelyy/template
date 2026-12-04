package watch

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	uc "github.com/whxtelyy/template/internal/usecase/trip/watch"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// streamStats observes actual transport writes and RPC completion; it does not
// replace an external dependency or implement business behavior.
type streamStats struct {
	payload chan struct{}
	ended   chan error
}

func (s *streamStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (s *streamStats) HandleRPC(_ context.Context, event stats.RPCStats) {
	switch e := event.(type) {
	case *stats.OutPayload:
		s.payload <- struct{}{}
	case *stats.End:
		s.ended <- e.Error
	}
}

func (s *streamStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (s *streamStats) HandleConn(context.Context, stats.ConnStats)                       {}

func networkClient(t *testing.T, getter *Mockgetter, hub *uc.Hub, observer *streamStats) pb.TripServiceClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.StatsHandler(observer))
	pb.RegisterTripServiceServer(server, New(getter, hub, time.Second))
	finished := make(chan struct{})
	go func() { _ = server.Serve(listener); close(finished) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithInitialWindowSize(65535), grpc.WithInitialConnWindowSize(65535))
	require.NoError(t, err)
	t.Cleanup(func() { hub.Close(); _ = conn.Close(); server.Stop(); <-finished })
	return pb.NewTripServiceClient(conn)
}

func TestStreamLifecycle(t *testing.T) {
	for _, ending := range []string{finishStream, cancelStream, shutdownStream} {
		t.Run(ending, func(t *testing.T) {
			getter := NewMockgetter(gomock.NewController(t))
			hub := uc.New(4)
			id := uuid.New()
			getter.EXPECT().Execute(gomock.Any(), id).Return(domain.Trip{ID: id, Status: domain.StatusActive}, nil).Times(2)
			stats := &streamStats{payload: make(chan struct{}, 10), ended: make(chan error, 2)}
			client := networkClient(t, getter, hub, stats)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			a, err := client.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
			require.NoError(t, err)
			_, err = a.Header()
			require.NoError(t, err)
			b, err := client.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
			require.NoError(t, err)
			_, err = b.Header()
			require.NoError(t, err)
			p := domain.Position{ID: 1, TripID: id, RecordedAt: time.Now()}
			hub.Saved(ctx, p)
			for _, stream := range []grpc.ServerStreamingClient[pb.Position]{a, b} {
				out, err := stream.Recv()
				require.NoError(t, err)
				require.Equal(t, p.ID, out.Id)
			}
			switch ending {
			case finishStream:
				hub.Completed(ctx, domain.Trip{ID: id})
			case cancelStream:
				cancel()
			case shutdownStream:
				hub.Close()
			}
			for _, stream := range []grpc.ServerStreamingClient[pb.Position]{a, b} {
				_, err := stream.Recv()
				switch ending {
				case finishStream:
					require.ErrorIs(t, err, io.EOF)
				case cancelStream:
					require.Equal(t, codes.Canceled, status.Code(err))
				case shutdownStream:
					require.Equal(t, codes.Unavailable, status.Code(err))
				}
			}
		})
	}
}

func TestSlowNetworkClientUnblocksSend(t *testing.T) {
	getter := NewMockgetter(gomock.NewController(t))
	hub := uc.New(2)
	id := uuid.New()
	getter.EXPECT().Execute(gomock.Any(), id).Return(domain.Trip{ID: id, Status: domain.StatusActive}, nil)
	observer := &streamStats{payload: make(chan struct{}, 1), ended: make(chan error, 1)}
	client := networkClient(t, getter, hub, observer)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stream, err := client.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
	require.NoError(t, err)
	_, err = stream.Header()
	require.NoError(t, err)
	blockNetworkSend(t, ctx, hub, id, observer)
	for range 3 {
		hub.Saved(ctx, domain.Position{TripID: id})
	}
	select {
	case err := <-observer.ended:
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
	case <-ctx.Done():
		t.Fatal("blocked Send kept RPC alive after overflow")
	}
	for {
		_, err := stream.Recv()
		if err != nil {
			require.Equal(t, codes.ResourceExhausted, status.Code(err))
			break
		}
	}
}

func TestStreamErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		trip domain.Trip
		err  error
		code codes.Code
	}{
		{"missing", domain.Trip{}, domain.ErrTripNotFound, codes.NotFound},
		{"completed", domain.Trip{Status: domain.StatusCompleted}, nil, codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			getter := NewMockgetter(gomock.NewController(t))
			hub := uc.New(1)
			id := uuid.New()
			getter.EXPECT().Execute(gomock.Any(), id).Return(tc.trip, tc.err)
			observer := &streamStats{payload: make(chan struct{}, 1), ended: make(chan error, 2)}
			client := networkClient(t, getter, hub, observer)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			stream, err := client.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
			require.NoError(t, err)
			_, err = stream.Recv()
			require.Equal(t, tc.code, status.Code(err))
		})
	}
}

const cancelStream = "cancel"

const (
	finishStream   = "finish"
	shutdownStream = "shutdown"
)

func blockNetworkSend(t *testing.T, ctx context.Context, hub *uc.Hub, id uuid.UUID, observer *streamStats) {
	t.Helper()
	blocked := false
	for n := int64(1); n <= 10000; n++ {
		hub.Saved(ctx, domain.Position{ID: n, TripID: id, RecordedAt: time.Now()})
		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case <-observer.payload:
		case <-timer.C:
			blocked = true
		case <-ctx.Done():
			t.Fatal("stream did not reach flow control")
		}
		timer.Stop()
		if blocked {
			break
		}
	}
	require.True(t, blocked, "test must exercise a blocked transport Send")
}
