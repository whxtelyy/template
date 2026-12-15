//go:build integration

package trip

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/gateway/push"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	grpcwatch "github.com/whxtelyy/template/internal/grpc/trip/watch"
	"github.com/whxtelyy/template/internal/usecase/aftercommit"
	"github.com/whxtelyy/template/internal/usecase/trip/finish"
	"github.com/whxtelyy/template/internal/usecase/trip/get"
	positionsuc "github.com/whxtelyy/template/internal/usecase/trip/positions"
	"github.com/whxtelyy/template/internal/usecase/trip/watch"
	"github.com/whxtelyy/template/internal/worker/positions"
)

func TestFinishWaitsForCommittedPositionNotifications(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(map[bool]string{true: "delayed aftercommit", false: "outer rollback"}[commit], func(t *testing.T) {
			pool := testPool(t)
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			repo := NewTripRepository(pool, time.Second)
			tx := positionTx(pool)
			trip := newPositionTrip(t, pool, 1, time.Now())
			mp := sdkmetric.NewMeterProvider()
			defer func() { _ = mp.Shutdown(context.WithoutCancel(ctx)) }()
			metrics, err := positions.NewMetrics(ctx, mp.Meter("completion"))
			require.NoError(t, err)
			tracer := noop.NewTracerProvider()
			gateway, err := push.New("http://push.invalid", time.Second, tracer)
			require.NoError(t, err)
			defer gateway.Close()
			worker, err := positions.New(positions.Config{Workers: 1, QueueSize: 1, BatchSize: 1, StaleAfter: time.Minute, QueryTimeout: time.Second, RequestTimeout: time.Second}, repo, gateway, positions.Ticker{Ticker: time.NewTicker(time.Hour)}, metrics, tracer.Tracer("completion"), slog.Default())
			require.NoError(t, err)
			defer func() { require.NoError(t, worker.Shutdown(context.WithoutCancel(ctx))) }()
			hub := watch.New(4)
			uc := positionsuc.New(repo, tx, positions.Clock{}, worker, metrics, hub)
			server := grpc.NewServer()
			pb.RegisterTripServiceServer(server, grpcwatch.New(get.New(repo), hub, 5*time.Second))
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			served := make(chan struct{})
			go func() { _ = server.Serve(listener); close(served) }()
			defer func() { hub.Close(); server.Stop(); <-served }()
			conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			stream, err := pb.NewTripServiceClient(conn).WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: trip.ID.String()})
			require.NoError(t, err)
			_, err = stream.Header()
			require.NoError(t, err)
			committed, release := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- tx.Do(ctx, func(txCtx context.Context) error {
					aftercommit.Do(txCtx, func() {
						close(committed)
						select {
						case <-release:
						case <-ctx.Done():
						}
					})
					for range 2 {
						if _, err := uc.Save(txCtx, domain.Position{TripID: trip.ID, RecordedAt: time.Now()}); err != nil {
							return err
						}
					}
					if !commit {
						return errors.New("abort outer transaction")
					}
					return nil
				})
			}()
			if commit {
				select {
				case <-committed:
				case <-ctx.Done():
					t.Fatal("position COMMIT not observed")
				}
				points, err := repo.ListPositions(ctx, trip.ID, domain.PositionFilter{})
				require.NoError(t, err)
				require.Len(t, points, 2)
			} else {
				require.Error(t, <-done)
			}
			_, err = finish.New(repo, tx, nil, nil, hub).Execute(ctx, trip.ID)
			require.NoError(t, err)
			if commit {
				close(release)
				require.NoError(t, <-done)
				for range 2 {
					p, err := stream.Recv()
					require.NoError(t, err, "Finish overtook a committed position notification")
					require.Equal(t, trip.ID.String(), p.TripId)
				}
			}
			_, err = stream.Recv()
			require.ErrorIs(t, err, io.EOF)
		})
	}
}
