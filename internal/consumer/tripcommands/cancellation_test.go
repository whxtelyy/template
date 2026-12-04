package tripcommands

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
)

func TestRebalanceCancellationDoesNotDeadLetterValidCommand(t *testing.T) {
	ctrl := gomock.NewController(t)
	execute, publisher := NewMockexecutor(ctrl), NewMockpublisher(ctrl)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	execute.EXPECT().Execute(gomock.Any(), gomock.Any(), gomock.Any()).Return(false, context.Canceled)
	h, err := New(execute, publisher, "dlq", noop.NewMeterProvider().Meter("test"), tracenoop.NewTracerProvider().Tracer("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	body, err := json.Marshal(validCommand())
	require.NoError(t, err)
	require.ErrorIs(t, h.Process(ctx, &kgo.Record{Value: body}), context.Canceled)
}
