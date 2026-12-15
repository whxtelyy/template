//go:build integration

package trip

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/whxtelyy/template/internal/infra/telemetry"
	"github.com/whxtelyy/template/internal/usecase/trip/command"
	"github.com/whxtelyy/template/internal/usecase/trip/create"
	"github.com/whxtelyy/template/internal/usecase/trip/finish"
)

func TestConcurrentInboxAndDuplicateAfterFinish(t *testing.T) {
	pool := testPool(t)
	repo := NewTripRepository(pool, 3*time.Second)
	tx := positionTx(pool)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()
	created, err := mp.Meter("test").Int64Counter("created")
	require.NoError(t, err)
	var logs bytes.Buffer
	uc := command.New(repo, create.New(repo, tx, &telemetry.Providers{Created: created}, slog.New(slog.NewJSONHandler(&logs, nil))), tx)
	id := uuid.New()
	req := create.Request{UserID: uuid.New(), DriverID: uuid.New()}
	ctx := context.Background()
	start := make(chan struct{})
	results := make(chan bool, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { <-start; duplicate, err := uc.Execute(ctx, id, req); results <- duplicate; errs <- err })
	}
	close(start)
	wg.Wait()
	duplicates := 0
	for range 2 {
		require.NoError(t, <-errs)
		if <-results {
			duplicates++
		}
	}
	require.Equal(t, 1, duplicates)
	var tripID uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, "SELECT trip_id FROM processed_commands WHERE command_id=$1", id).Scan(&tripID))
	_, err = finish.New(repo, tx, nil, nil).Execute(ctx, tripID)
	require.NoError(t, err)
	duplicate, err := uc.Execute(ctx, id, req)
	require.NoError(t, err)
	require.True(t, duplicate)
	var count int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id=$1", req.DriverID).Scan(&count))
	require.Equal(t, 1, count)
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))
	sum := data.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
	require.Equal(t, int64(1), sum.DataPoints[0].Value)
	var entry map[string]any
	decoder := json.NewDecoder(&logs)
	require.NoError(t, decoder.Decode(&entry))
	require.False(t, decoder.More(), "Kafka duplicates must not log creation twice")
	require.Equal(t, "trip created", entry["msg"])
	require.Equal(t, tripID.String(), entry["trip_id"])
}

func TestInboxFailureAndOuterRollbackAreAtomic(t *testing.T) {
	for _, cause := range []string{"inbox constraint", "outer rollback"} {
		t.Run(cause, func(t *testing.T) {
			pool := testPool(t)
			repo := NewTripRepository(pool, time.Second)
			tx := positionTx(pool)
			ctx := context.Background()
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			defer func() { _ = mp.Shutdown(ctx) }()
			metric, err := mp.Meter("test").Int64Counter("created")
			require.NoError(t, err)
			var logs bytes.Buffer
			uc := command.New(repo, create.New(repo, tx, &telemetry.Providers{Created: metric}, slog.New(slog.NewJSONHandler(&logs, nil))), tx)
			if cause == "inbox constraint" {
				_, err := pool.Exec(ctx, "ALTER TABLE processed_commands ADD CONSTRAINT force_test_failure CHECK (false)")
				require.NoError(t, err)
			}
			id := uuid.New()
			req := create.Request{UserID: uuid.New(), DriverID: uuid.New()}
			err = tx.Do(ctx, func(ctx context.Context) error {
				_, err := uc.Execute(ctx, id, req)
				if err != nil {
					return err
				}
				return errors.New("abort outer transaction")
			})
			require.Error(t, err)
			require.Empty(t, logs.String(), "creation log must wait for outer COMMIT")
			for _, table := range []string{"trips", "processed_commands", "trip_status_history"} {
				var count int
				require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count))
				require.Zero(t, count)
			}
			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(ctx, &data))
			for _, scope := range data.ScopeMetrics {
				require.Empty(t, scope.Metrics, "creation metric must wait for outer COMMIT")
			}
		})
	}
}
