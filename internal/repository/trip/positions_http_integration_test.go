//go:build integration

package trip

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace/noop"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/gateway/push"
	api "github.com/whxtelyy/template/internal/generated"
	positionshttp "github.com/whxtelyy/template/internal/http/trip/positions"
	positionsuc "github.com/whxtelyy/template/internal/usecase/trip/positions"
	"github.com/whxtelyy/template/internal/worker/positions"
)

func TestPositionHTTPRejectsCaseWithoutDatabaseOrMetricChanges(t *testing.T) {
	pool, _ := positionsPool(t)
	ctx := context.Background()
	repo := NewTripRepository(pool, time.Second)
	trip := newPositionTrip(t, pool, 1, time.Now().Add(-time.Hour))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(ctx)) })
	metrics, err := positions.NewMetrics(ctx, mp.Meter("http-integration"))
	require.NoError(t, err)
	provider := noop.NewTracerProvider()
	gw, err := push.New("http://push.invalid", time.Second, provider)
	require.NoError(t, err)
	t.Cleanup(gw.Close)
	w, err := positions.New(positions.Config{Workers: 1, QueueSize: 1, BatchSize: 100, StaleAfter: time.Minute, QueryTimeout: time.Second, RequestTimeout: time.Second}, repo, gw, positions.Ticker{Ticker: time.NewTicker(time.Hour)}, metrics, provider.Tracer("test"), slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Shutdown(ctx)) })
	uc := positionsuc.New(repo, positionTx(pool), positions.Clock{}, w, metrics)
	h := positionshttp.New(uc, slog.Default())
	request := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+trip.ID.String()+"/positions", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		h.Save(response, r, trip.ID)
		return response
	}
	valid := `{"coordinates":{"latitude":1,"longitude":2},"recorded_at":"2026-11-12T00:00:00Z"}`
	require.Equal(t, http.StatusCreated, request(valid).Code)
	before, err := repo.Get(ctx, trip.ID)
	require.NoError(t, err)
	route, err := repo.ListPositions(ctx, trip.ID, domain.PositionFilter{})
	require.NoError(t, err)
	for _, body := range []string{
		strings.Replace(valid, "coordinates", "Coordinates", 1),
		strings.Replace(valid, "latitude", "Latitude", 1),
		strings.Replace(valid, `"latitude":1`, `"latitude":1,"Latitude":9`, 1),
	} {
		response := request(body)
		require.Equal(t, http.StatusBadRequest, response.Code)
		require.Equal(t, "application/problem+json", response.Header().Get("Content-Type"))
		var problem api.Problem
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &problem))
		require.Equal(t, "invalid_request", problem.Code)
		after, err := repo.Get(ctx, trip.ID)
		require.NoError(t, err)
		require.Equal(t, before.LastPositionAt, after.LastPositionAt)
		points, err := repo.ListPositions(ctx, trip.ID, domain.PositionFilter{})
		require.NoError(t, err)
		require.Equal(t, route, points)
		var count int
		require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM trip_positions WHERE trip_id=$1", trip.ID).Scan(&count))
		require.Equal(t, 1, count)
	}
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))
	var saved int64
	for _, scope := range data.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name == "tripgo.positions.saved" {
				saved = metric.Data.(metricdata.Sum[int64]).DataPoints[0].Value
			}
		}
	}
	require.Equal(t, int64(1), saved)
	require.Equal(t, http.StatusCreated, request(valid).Code)
	points, err := repo.ListPositions(ctx, trip.ID, domain.PositionFilter{})
	require.NoError(t, err)
	require.Len(t, points, 2)
	for _, tc := range []struct {
		name        string
		coordinates domain.Coordinates
		at          time.Time
		status      int
	}{
		{"positive edges", domain.Coordinates{Latitude: 90, Longitude: 180}, time.Now(), 201},
		{"negative edges", domain.Coordinates{Latitude: -90, Longitude: -180}, time.Now(), 201},
		{"latitude above", domain.Coordinates{Latitude: 90.000001}, time.Now(), 400},
		{"latitude below", domain.Coordinates{Latitude: -90.000001}, time.Now(), 400},
		{"longitude above", domain.Coordinates{Longitude: 180.000001}, time.Now(), 400},
		{"longitude below", domain.Coordinates{Longitude: -180.000001}, time.Now(), 400},
		{"future within allowance", domain.Coordinates{}, time.Now().Add(30 * time.Second), 201},
		{"future beyond allowance", domain.Coordinates{}, time.Now().Add(2 * time.Minute), 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(api.PositionData{Coordinates: api.Coordinates{Latitude: tc.coordinates.Latitude, Longitude: tc.coordinates.Longitude}, RecordedAt: tc.at})
			require.NoError(t, err)
			response := request(string(body))
			require.Equal(t, tc.status, response.Code)
			if tc.status == 400 {
				require.Equal(t, "application/problem+json", response.Header().Get("Content-Type"))
				var problem api.Problem
				require.NoError(t, json.Unmarshal(response.Body.Bytes(), &problem))
				require.Equal(t, "invalid_request", problem.Code)
			}
		})
	}
	_, err = repo.Finish(ctx, trip.ID)
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, request(valid).Code)
}
