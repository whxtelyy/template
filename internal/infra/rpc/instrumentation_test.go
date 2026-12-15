package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/whxtelyy/template/internal/infra/telemetry"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestRPCMetricsAndTracePropagation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(ctx) }()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	defer func() { _ = tp.Shutdown(ctx) }()
	i, err := New(mp.Meter("test"), tp.Tracer("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.UnaryInterceptor(i.Unary), grpc.StreamInterceptor(i.Stream))
	pb.RegisterHealthServer(server, health.NewServer())
	done := make(chan struct{})
	go func() { _ = server.Serve(listener); close(done) }()
	defer func() { server.Stop(); <-done }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(i.Client))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ctx, parent := tp.Tracer("test").Start(ctx, "parent")
	defer parent.End()
	_, err = pb.NewHealthClient(conn).Check(ctx, &pb.HealthCheckRequest{})
	require.NoError(t, err)
	spans := sr.Ended()
	require.Len(t, spans, 2)
	require.Equal(t, "/grpc.health.v1.Health/Check", spans[0].Name())
	require.Equal(t, parent.SpanContext().TraceID(), spans[0].SpanContext().TraceID())
	require.Equal(t, spans[1].SpanContext().SpanID(), spans[0].Parent().SpanID())
	require.Equal(t, parent.SpanContext().SpanID(), spans[1].Parent().SpanID())
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))
	seen := map[string]bool{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			seen[m.Name] = true
			require.Equal(t, "s", m.Unit)
			h, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Len(t, h.DataPoints, 1)
			p := h.DataPoints[0]
			require.Equal(t, uint64(1), p.Count)
			require.Equal(t, 2, p.Attributes.Len())
			method, _ := p.Attributes.Value("rpc.method")
			require.Equal(t, "/grpc.health.v1.Health/Check", method.AsString())
			code, _ := p.Attributes.Value("rpc.grpc.status_code")
			require.Equal(t, "OK", code.AsString())
		}
	}
	require.Equal(t, map[string]bool{"rpc.server.duration": true, "rpc.client.duration": true}, seen)
}

func TestRecover(t *testing.T) {
	var logs bytes.Buffer
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	i, err := New(mp.Meter("test"), tp.Tracer("test"), slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(&logs, nil))))
	require.NoError(t, err)
	_, err = i.Unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "panic"}, func(context.Context, any) (any, error) { panic("private panic") })
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, err.Error(), "private")
	assertPanicLog(t, &logs)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.StreamInterceptor(i.Stream))
	pb.RegisterHealthServer(server, panicHealth{})
	done := make(chan struct{})
	go func() { _ = server.Serve(listener); close(done) }()
	defer func() { server.Stop(); <-done }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := pb.NewHealthClient(conn).Watch(ctx, &pb.HealthCheckRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, err.Error(), "private")
	server.Stop()
	<-done
	// The server has stopped writing to the buffer before it is inspected.
	assertPanicLog(t, &logs)
}

type panicHealth struct{ pb.UnimplementedHealthServer }

func (panicHealth) Watch(*pb.HealthCheckRequest, grpc.ServerStreamingServer[pb.HealthCheckResponse]) error {
	panic("private streaming panic")
}

func assertPanicLog(t *testing.T, logs *bytes.Buffer) {
	t.Helper()
	decoder := json.NewDecoder(logs)
	var found bool
	for decoder.More() {
		var entry map[string]any
		require.NoError(t, decoder.Decode(&entry))
		if entry["msg"] == "gRPC panic" {
			found = true
			require.Equal(t, "ERROR", entry["level"])
			require.Contains(t, entry["stack"], "runtime/debug.Stack")
			require.Contains(t, entry["stack"], "instrumentation.go")
			require.NotEmpty(t, entry["trace_id"])
			require.NotEmpty(t, entry["span_id"])
		}
	}
	require.True(t, found)
}
