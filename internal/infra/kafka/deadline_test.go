package kafka

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
)

func TestPublishDeadlineDoesNotWaitForInflightAcknowledgement(t *testing.T) {
	client := NewMockproducer(gomock.NewController(t))
	var acknowledge func(*kgo.Record, error)
	client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(_ context.Context, _ *kgo.Record, callback func(*kgo.Record, error)) { acknowledge = callback })
	p, err := NewPublisher(client, "events", time.Second, noop.NewMeterProvider().Meter("test"), tracenoop.NewTracerProvider().Tracer("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = p.Publish(ctx, &kgo.Record{Topic: "events"})
	require.ErrorIs(t, err, context.Canceled)
	// The underlying client is allowed to deliver its callback later. It must not
	// block or turn an already returned timeout into a successful response.
	acknowledge(nil, nil)
}
