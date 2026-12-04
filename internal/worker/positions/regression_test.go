package positions

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	domain "github.com/whxtelyy/template/internal/domain/trip"
)

func recordingMetrics(t *testing.T, w *Worker) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.Background())) })
	m, err := NewMetrics(context.Background(), mp.Meter("regression"))
	require.NoError(t, err)
	w.metrics = m
	return reader
}

func counterValues(t *testing.T, reader *sdkmetric.ManualReader, name string) map[string]int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	values := make(map[string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, p := range sum.DataPoints {
				value, _ := p.Attributes.Value("result")
				values[value.AsString()] += p.Value
			}
		}
	}
	return values
}

func TestInvalidatedScanDoesNotCountDuplicate(t *testing.T) {
	w, repo, _, _ := testWorker(t, 1, 1, 100)
	reader := recordingMetrics(t, w)
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	repo.EXPECT().StaleTrips(gomock.Any(), (*domain.StaleTrip)(nil), time.Minute, 100).
		DoAndReturn(func(context.Context, *domain.StaleTrip, time.Duration, int) ([]domain.StaleTrip, error) {
			close(entered)
			<-release
			return []domain.StaleTrip{testTrip(1)}, nil
		})
	go func() { defer close(done); w.check(context.Background()) }()
	recv(t, entered)
	w.Cancel(testTrip(1).ID)
	close(release)
	recv(t, done)
	require.Empty(t, counterValues(t, reader, "tripgo.stale_checks"))
	size, active := w.q.sizes()
	require.Zero(t, size)
	require.Zero(t, active)
	// Drain the sealed queue: a stale task must never call the generated gateway mock.
	w.q.close()
	w.work(context.Background())
}

func TestQueuedAndInFlightDuplicateMetrics(t *testing.T) {
	w, repo, gw, _ := testWorker(t, 1, 1, 100)
	reader := recordingMetrics(t, w)
	repo.EXPECT().StaleTrips(gomock.Any(), (*domain.StaleTrip)(nil), time.Minute, 100).
		Return([]domain.StaleTrip{testTrip(1)}, nil).Times(5)
	w.check(context.Background()) // new
	w.check(context.Background()) // queued duplicate
	task, ctx := w.q.take(context.Background())
	w.check(context.Background()) // in-flight duplicate
	w.Cancel(task.trip.ID)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	w.check(context.Background()) // in-flight still deduplicated until done
	w.q.done(task)
	w.check(context.Background()) // genuinely stale again on next tick
	require.Equal(t, map[string]int64{queued: 2, duplicate: 3}, counterValues(t, reader, "tripgo.stale_checks"))
	require.Empty(t, counterValues(t, reader, "tripgo.position_requests"))
	gw.EXPECT().RequestPosition(gomock.Any(), task.trip.ID, task.trip.DriverID).Return(nil)
	w.q.close()
	w.work(context.Background())
}

func TestCancellationCountsOnlyQueuedOnce(t *testing.T) {
	w, _, _, _ := testWorker(t, 1, 1, 100)
	reader := recordingMetrics(t, w)
	w.Cancel(testTrip(1).ID) // no task
	w.q.put(testTrip(1), trace.SpanContext{})
	w.Cancel(testTrip(1).ID)
	w.Cancel(testTrip(1).ID)
	require.Equal(t, map[string]int64{"cancelled": 1}, counterValues(t, reader, "tripgo.position_requests"))
	size, _ := w.q.sizes()
	require.Zero(t, size)
	result, _ := w.q.put(testTrip(2), trace.SpanContext{})
	require.Equal(t, queued, result) // cancellation released capacity
	w.q.abort()                      // shutdown is not a coordinate cancellation
	require.Equal(t, map[string]int64{"cancelled": 1}, counterValues(t, reader, "tripgo.position_requests"))
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			require.NotEqual(t, "tripgo.position_requests.duration", m.Name, "no Push call occurred")
		}
	}
}

func TestOverflowAndEvictionMetrics(t *testing.T) {
	w, repo, _, _ := testWorker(t, 2, 1, 100)
	reader := recordingMetrics(t, w)
	repo.EXPECT().StaleTrips(gomock.Any(), gomock.Any(), time.Minute, 100).
		Return([]domain.StaleTrip{testTrip(20), testTrip(30), testTrip(10), testTrip(40)}, nil)
	w.check(context.Background())
	require.Equal(t, map[string]int64{queued: 3, dropped: 2}, counterValues(t, reader, "tripgo.stale_checks"))
	require.Empty(t, counterValues(t, reader, "tripgo.position_requests"))
	for _, n := range []int{10, 20} {
		task, _ := w.q.take(context.Background())
		require.Equal(t, testTrip(n).ID, task.trip.ID)
		w.q.done(task)
	}
}

func TestBatch250Queue50ReadsOnlyFirstBatch(t *testing.T) {
	w, repo, _, _ := testWorker(t, 50, 1, 100)
	reader := recordingMetrics(t, w)
	trips := make([]domain.StaleTrip, 100)
	for i := range trips {
		trips[i] = testTrip(i + 1)
	}
	repo.EXPECT().StaleTrips(gomock.Any(), (*domain.StaleTrip)(nil), time.Minute, 100).Return(trips, nil)
	w.check(context.Background())
	require.Equal(t, map[string]int64{queued: 50, dropped: 50}, counterValues(t, reader, "tripgo.stale_checks"))
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	found := false
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "tripgo.stale_checks.rows_read" {
				found = true
				points := m.Data.(metricdata.Histogram[int64]).DataPoints
				require.Len(t, points, 1)
				require.Equal(t, uint64(1), points[0].Count)
				require.Equal(t, int64(100), points[0].Sum)
				require.Empty(t, points[0].Attributes.ToSlice())
			}
		}
	}
	require.True(t, found)
}

func TestShutdownCancelsSQLQuery(t *testing.T) {
	w, repo, _, ticks := testWorker(t, 1, 1, 100)
	entered := make(chan struct{})
	repo.EXPECT().StaleTrips(gomock.Any(), gomock.Any(), time.Minute, 100).
		DoAndReturn(func(ctx context.Context, _ *domain.StaleTrip, _ time.Duration, _ int) ([]domain.StaleTrip, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		})
	w.Start(context.Background())
	ticks <- time.Now()
	recv(t, entered)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, w.Shutdown(ctx))
	require.Empty(t, w.q.pending)
}

func TestCancelledBeforePushDoesNotRecordDuration(t *testing.T) {
	w, _, _, _ := testWorker(t, 1, 1, 100)
	reader := recordingMetrics(t, w)
	w.q.put(testTrip(1), trace.SpanContext{})
	task, ctx := w.q.take(context.Background())
	w.Cancel(task.trip.ID)
	w.process(ctx, task)
	w.q.done(task)
	require.Empty(t, counterValues(t, reader, "tripgo.position_requests"))
}
