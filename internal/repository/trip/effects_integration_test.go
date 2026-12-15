//go:build integration

package trip

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace/noop"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/infra/kafka"
	"github.com/whxtelyy/template/internal/usecase/trip/finish"
	"github.com/whxtelyy/template/internal/usecase/trip/watch"
)

func TestFinishRollbackAndFailedPublish(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	repo := NewTripRepository(pool, time.Second)
	tx := positionTx(pool)
	trip := newPositionTrip(t, pool, 1, time.Now())
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(ctx) }()
	// A real Kafka client with an unreachable endpoint exercises the bounded
	// failure path without changing the environment or mocking the publisher.
	client, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:0"), kgo.RecordDeliveryTimeout(time.Second))
	require.NoError(t, err)
	defer client.Close()
	pub, err := kafka.NewPublisher(client, "events", 100*time.Millisecond, mp.Meter("test"), noop.NewTracerProvider().Tracer("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	hub := watch.New(1)
	sub, un, err := hub.Subscribe(trip.ID)
	require.NoError(t, err)
	defer un()
	var logs bytes.Buffer
	uc := finish.New(repo, tx, nil, slog.New(slog.NewJSONHandler(&logs, nil)), hub, pub)
	err = tx.Do(ctx, func(ctx context.Context) error {
		_, err := uc.Execute(ctx, trip.ID)
		require.NoError(t, err)
		select {
		case <-sub.Done:
			t.Fatal("finish observed before COMMIT")
		default:
		}
		return errors.New("abort")
	})
	require.Error(t, err)
	require.Empty(t, logs.String())
	after, err := repo.Get(ctx, trip.ID)
	require.NoError(t, err)
	require.Equal(t, domain.StatusActive, after.Status)
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))
	for _, scope := range data.ScopeMetrics {
		require.Empty(t, scope.Metrics)
	}
	completed, err := uc.Execute(ctx, trip.ID)
	require.NoError(t, err)
	require.Equal(t, domain.StatusCompleted, completed.Status)
	<-sub.Done
	_, err = uc.Execute(ctx, trip.ID)
	require.ErrorIs(t, err, domain.ErrTripCompleted)
	require.NoError(t, reader.Collect(ctx, &data))
	var failures int64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "tripgo.events.published" {
				sum := m.Data.(metricdata.Sum[int64])
				require.Len(t, sum.DataPoints, 1)
				value, ok := sum.DataPoints[0].Attributes.Value("result")
				require.True(t, ok)
				require.Equal(t, "error", value.AsString())
				failures += sum.DataPoints[0].Value
			}
		}
	}
	require.Equal(t, int64(1), failures)
	require.Equal(t, 1, bytes.Count(logs.Bytes(), []byte(`"msg":"trip finished"`)))
	require.Contains(t, logs.String(), `"trip_id":"`+trip.ID.String()+`"`)
}
