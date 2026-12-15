package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/mock/gomock"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/infra/kafka"
	"github.com/whxtelyy/template/internal/infra/telemetry"
)

func TestDLQDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, field, reason, message string
		value                        any
		cause                        error
		broken, missing, publishFail bool
	}{
		{name: "JSON", broken: true, reason: invalidMessageReason, message: "invalid JSON object"},
		{name: "required", field: priceField, missing: true, reason: invalidMessageReason, message: "missing required field price"},
		{name: "id", field: commandIDField, value: "secret", reason: invalidMessageReason, message: "invalid command_id"},
		{name: "time", field: issuedAtField, value: "password=secret", reason: invalidMessageReason, message: "invalid issued_at"},
		{name: "number", field: priceField, value: "secret", reason: invalidMessageReason, message: "invalid price"},
		{name: "nested", field: startPointField, value: map[string]any{"longitude": 0}, reason: invalidMessageReason, message: "missing required field latitude"},
		{name: "busy", cause: fmt.Errorf("create: %w", domain.ErrDriverBusy), reason: "driver_busy", message: "driver busy"},
		{name: "internal", cause: errors.New("private SQL"), reason: "processing_error", message: "command could not be processed"},
		{name: "validation", cause: &domain.ValidationError{Field: priceField, Reason: "must be non-negative"}, reason: "validation_error", message: "price: must be non-negative"},
		{name: "publish failure", cause: domain.ErrDriverBusy, publishFail: true, reason: "driver_busy", message: "driver busy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			execute, publisher := NewMockexecutor(ctrl), NewMockpublisher(ctrl)
			var logs bytes.Buffer
			tp := sdktrace.NewTracerProvider()
			defer func() { _ = tp.Shutdown(context.Background()) }()
			h, err := New(execute, publisher, "dlq", noop.NewMeterProvider().Meter("test"), tp.Tracer("test"), slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(&logs, nil))))
			require.NoError(t, err)
			c := validCommand()
			id := c[commandIDField]
			if tc.field != "" {
				c[tc.field] = tc.value
				if tc.missing {
					delete(c, tc.field)
				}
			}
			raw, err := json.Marshal(c)
			require.NoError(t, err)
			if tc.broken {
				raw = []byte(`{secret`)
			}
			if tc.cause != nil {
				execute.EXPECT().Execute(gomock.Any(), gomock.Any(), gomock.Any()).Return(false, tc.cause)
			}
			publishErr := errors.New("broker unavailable")
			publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *kgo.Record) error {
				headers := kafka.Headers(r.Headers)
				require.Equal(t, tc.reason, headers.Get("dlq.reason"))
				require.Equal(t, tc.message, headers.Get("dlq.error"))
				if tc.publishFail {
					return publishErr
				}
				return nil
			})
			err = h.Process(context.Background(), &kgo.Record{Topic: "commands", Partition: 2, Offset: 42, Value: raw})
			if tc.publishFail {
				require.ErrorIs(t, err, publishErr)
			} else {
				require.NoError(t, err)
			}
			var entry map[string]any
			require.NoError(t, json.Unmarshal(logs.Bytes(), &entry))
			require.Equal(t, "ERROR", entry["level"])
			require.Equal(t, tc.reason, entry["reason"])
			require.Equal(t, "commands", entry["topic"])
			require.Equal(t, float64(2), entry["partition"])
			require.Equal(t, float64(42), entry["offset"])
			require.NotEmpty(t, entry["trace_id"])
			require.NotEmpty(t, entry["span_id"])
			if tc.broken || tc.field == commandIDField {
				require.NotContains(t, entry, commandIDField)
			} else {
				require.Equal(t, id, entry[commandIDField])
			}
			want := tc.message
			if tc.cause != nil {
				want = tc.cause.Error()
			}
			require.Equal(t, want, entry["error"])
			require.NotContains(t, logs.String(), "secret")
			require.NotContains(t, logs.String(), "broker unavailable")
		})
	}
}

const (
	commandIDField       = "command_id"
	issuedAtField        = "issued_at"
	startPointField      = "start_point"
	invalidMessageReason = "invalid_message"
)
