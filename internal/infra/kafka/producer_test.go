package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	domain "github.com/whxtelyy/template/internal/domain/trip"
)

func TestCompletedContractAndMetrics(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "ok", true: "error"}[fail], func(t *testing.T) {
			ctrl := gomock.NewController(t)
			client := NewMockproducer(ctrl)
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			defer func() { _ = mp.Shutdown(context.Background()) }()
			sr := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			defer func() { _ = tp.Shutdown(context.Background()) }()
			p, err := NewPublisher(client, "events", time.Second, mp.Meter("test"), tp.Tracer("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
			require.NoError(t, err)
			ctx, parent := tp.Tracer("test").Start(context.Background(), "finish")
			defer parent.End()
			at := time.Now().UTC()
			trip := domain.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450, StartedAt: at.Add(-time.Minute), FinishedAt: &at, Status: domain.StatusCompleted}
			client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(ctx context.Context, r *kgo.Record, callback func(*kgo.Record, error)) {
				require.Equal(t, "events", r.Topic)
				require.Equal(t, trip.ID.String(), string(r.Key))
				var event completedEvent
				require.NoError(t, json.Unmarshal(r.Value, &event))
				require.Equal(t, "trip.completed", event.EventType)
				require.Equal(t, trip.ID.String(), event.TripID)
				require.Equal(t, trip.UserID.String(), event.UserID)
				require.Equal(t, trip.DriverID.String(), event.DriverID)
				require.Equal(t, trip.Price, event.Price)
				require.Equal(t, trip.StartedAt.UTC().Format(time.RFC3339Nano), event.StartedAt)
				occurred, err := time.Parse(time.RFC3339Nano, event.OccurredAt)
				require.NoError(t, err)
				require.False(t, occurred.IsZero())
				_, err = uuid.Parse(event.EventID)
				require.NoError(t, err)
				h := Headers(r.Headers)
				require.Equal(t, event.EventID, h.Get("event_id"))
				require.Equal(t, event.EventType, h.Get("event_type"))
				require.Equal(t, "application/json", h.Get("content-type"))
				require.Equal(t, trip.FinishedAt.UTC().Format(time.RFC3339Nano), event.FinishedAt)
				remote := (propagation.TraceContext{}).Extract(context.Background(), h)
				require.Equal(t, trace.SpanContextFromContext(ctx).SpanID(), trace.SpanContextFromContext(remote).SpanID())
				require.Equal(t, parent.SpanContext().TraceID(), trace.SpanContextFromContext(remote).TraceID())
				var failure error
				if fail {
					failure = errors.New("broker offline")
				}
				callback(r, failure)
			})
			p.Completed(ctx, trip)
			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(context.Background(), &data))
			seen := map[string]bool{}
			for _, scope := range data.ScopeMetrics {
				for _, m := range scope.Metrics {
					seen[m.Name] = true
					switch m.Name {
					case "messaging.publish.duration":
						require.Equal(t, "s", m.Unit)
						h, ok := m.Data.(metricdata.Histogram[float64])
						require.True(t, ok)
						require.Len(t, h.DataPoints, 1)
						require.Equal(t, uint64(1), h.DataPoints[0].Count)
						require.Equal(t, 1, h.DataPoints[0].Attributes.Len())
						destination, ok := h.DataPoints[0].Attributes.Value("messaging.destination.name")
						require.True(t, ok)
						require.Equal(t, "events", destination.AsString())
					case "tripgo.events.published":
						sum, ok := m.Data.(metricdata.Sum[int64])
						require.True(t, ok)
						require.True(t, sum.IsMonotonic)
						require.Equal(t, int64(1), sum.DataPoints[0].Value)
						require.Equal(t, 2, sum.DataPoints[0].Attributes.Len())
						eventType, ok := sum.DataPoints[0].Attributes.Value("event_type")
						require.True(t, ok)
						require.Equal(t, "trip.completed", eventType.AsString())
						v, ok := sum.DataPoints[0].Attributes.Value("result")
						require.True(t, ok)
						require.Equal(t, map[bool]string{false: "ok", true: "error"}[fail], v.AsString())
					}
				}
			}
			require.Equal(t, map[string]bool{"messaging.publish.duration": true, "tripgo.events.published": true}, seen)
			spans := sr.Ended()
			require.Len(t, spans, 1)
			require.Equal(t, parent.SpanContext().SpanID(), spans[0].Parent().SpanID())
		})
	}
}
