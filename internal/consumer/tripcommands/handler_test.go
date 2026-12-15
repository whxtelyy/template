package tripcommands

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
	"github.com/whxtelyy/template/internal/infra/kafka"
)

func validCommand() map[string]any {
	return map[string]any{commandIDField: uuid.NewString(), "user_id": uuid.NewString(), "driver_id": uuid.NewString(), startPointField: map[string]any{latitudeField: 0, longitudeField: 0}, "end_point": map[string]any{latitudeField: 0, longitudeField: 0}, priceField: 0, issuedAtField: time.Now().UTC().Format(time.RFC3339Nano)}
}

func TestStrictRequiredFields(t *testing.T) {
	for _, field := range []string{commandIDField, "user_id", "driver_id", startPointField, "end_point", priceField, issuedAtField} {
		for _, null := range []bool{false, true} {
			t.Run(field+map[bool]string{false: "missing", true: "null"}[null], func(t *testing.T) {
				c := validCommand()
				if null {
					c[field] = nil
				} else {
					delete(c, field)
				}
				raw, err := json.Marshal(c)
				require.NoError(t, err)
				_, _, err = decode(raw)
				require.Error(t, err)
			})
		}
	}
	for _, raw := range []string{`{`, `null`, `[]`, `{} {}`, `{priceField:1.5}`} {
		_, _, err := decode([]byte(raw))
		require.Error(t, err)
	}
	for _, field := range []string{latitudeField, longitudeField} {
		c := validCommand()
		delete(c[startPointField].(map[string]any), field)
		raw, err := json.Marshal(c)
		require.NoError(t, err)
		_, _, err = decode(raw)
		require.Error(t, err)
	}
	c := validCommand()
	c["future_field"] = true
	raw, err := json.Marshal(c)
	require.NoError(t, err)
	_, req, err := decode(raw)
	require.NoError(t, err)
	require.Zero(t, req.Price)
}

func TestProcessingAndDLQ(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		duplicate, invalid, dlqFail bool
		err                         error
	}{
		{name: "ok"}, {name: "duplicate", duplicate: true}, {name: "JSON", invalid: true}, {name: "conflict", err: domain.ErrDriverBusy}, {name: "database", err: errors.New("private SQL")}, {name: "validation", err: &domain.ValidationError{Field: priceField, Reason: "negative"}}, {name: "DLQ failure", invalid: true, dlqFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			execute := NewMockexecutor(ctrl)
			publisher := NewMockpublisher(ctrl)
			sr := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			defer func() { _ = tp.Shutdown(context.Background()) }()
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			defer func() { _ = mp.Shutdown(context.Background()) }()
			h, err := New(execute, publisher, "dlq", mp.Meter("test"), tp.Tracer("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
			require.NoError(t, err)
			c := validCommand()
			raw, err := json.Marshal(c)
			require.NoError(t, err)
			if tc.invalid {
				raw = []byte(`{`)
			}
			ctx, publish := tp.Tracer("test").Start(context.Background(), "publish")
			carrier := propagation.MapCarrier{}
			(propagation.TraceContext{}).Inject(ctx, carrier)
			publish.End()
			r := &kgo.Record{Topic: "commands", Partition: 2, Offset: 42, Key: []byte(c["driver_id"].(string)), Value: raw, Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte(carrier.Get("traceparent"))}}}
			if !tc.invalid {
				execute.EXPECT().Execute(gomock.Any(), gomock.Any(), gomock.Any()).Return(tc.duplicate, tc.err)
			}
			if tc.invalid || tc.err != nil {
				publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, out *kgo.Record) error {
					require.Equal(t, "dlq", out.Topic)
					require.Equal(t, r.Key, out.Key)
					require.Equal(t, r.Value, out.Value)
					headers := kafka.Headers(out.Headers)
					for _, key := range []string{"dlq.reason", "dlq.error", "dlq.original_topic", "dlq.original_partition", "dlq.original_offset", "dlq.occurred_at"} {
						require.NotEmpty(t, headers.Get(key))
					}
					require.Equal(t, "commands", headers.Get("dlq.original_topic"))
					require.Equal(t, "2", headers.Get("dlq.original_partition"))
					require.Equal(t, "42", headers.Get("dlq.original_offset"))
					require.NotContains(t, headers.Get("dlq.error"), "SQL")
					if tc.dlqFail {
						return errors.New("offline")
					}
					return nil
				})
			}
			err = h.Process(context.Background(), r)
			if tc.dlqFail {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(context.Background(), &data))
			if tc.dlqFail {
				require.Empty(t, data.ScopeMetrics)
			} else {
				require.Len(t, data.ScopeMetrics, 1)
				require.Len(t, data.ScopeMetrics[0].Metrics, 1)
				m := data.ScopeMetrics[0].Metrics[0]
				require.Equal(t, "tripgo.commands.consumed", m.Name)
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				require.True(t, sum.IsMonotonic)
				require.Len(t, sum.DataPoints, 1)
				require.Equal(t, int64(1), sum.DataPoints[0].Value)
				require.Equal(t, 1, sum.DataPoints[0].Attributes.Len())
				expected := "ok"
				if tc.duplicate {
					expected = "duplicate"
				}
				if tc.invalid || tc.err != nil {
					expected = "dlq"
				}
				value, ok := sum.DataPoints[0].Attributes.Value("result")
				require.True(t, ok)
				require.Equal(t, expected, value.AsString())
			}
			spans := sr.Ended()
			require.Len(t, spans, 2)
			require.Equal(t, publish.SpanContext().TraceID(), spans[1].SpanContext().TraceID())
			require.Equal(t, publish.SpanContext().SpanID(), spans[1].Parent().SpanID())
			require.Equal(t, trace.SpanKindConsumer, spans[1].SpanKind())
		})
	}
}

const latitudeField = "latitude"

const longitudeField = "longitude"

const priceField = "price"
