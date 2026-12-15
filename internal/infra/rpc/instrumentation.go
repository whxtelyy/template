// Package rpc provides explicit course metrics and W3C propagation for both
// unary and streaming RPCs, independent of changing OTel semantic conventions.
package rpc

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Instrumentation struct {
	server, client metric.Float64Histogram
	tracer         trace.Tracer
	logger         *slog.Logger
}

func New(m metric.Meter, tracer trace.Tracer, logger *slog.Logger) (*Instrumentation, error) {
	s, err := m.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	c, err := m.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return &Instrumentation{server: s, client: c, tracer: tracer, logger: logger}, nil
}

func carrier(md metadata.MD) propagation.MapCarrier {
	c := propagation.MapCarrier{}
	for k, values := range md {
		if len(values) > 0 {
			c[k] = values[0]
		}
	}
	return c
}

func (i *Instrumentation) serve(ctx context.Context, method string, fn func(context.Context) error) (err error) {
	md, _ := metadata.FromIncomingContext(ctx)
	ctx = (propagation.TraceContext{}).Extract(ctx, carrier(md))
	ctx, span := i.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindServer))
	started := time.Now()
	defer func() {
		if v := recover(); v != nil {
			i.logger.ErrorContext(ctx, "gRPC panic", "panic", fmt.Sprint(v), "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal error")
		}
		code := status.Code(err)
		i.server.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("rpc.method", method), attribute.String("rpc.grpc.status_code", code.String())))
		span.SetAttributes(attribute.String("rpc.method", method), attribute.String("rpc.grpc.status_code", code.String()))
		if err != nil {
			span.SetStatus(otelcodes.Error, code.String())
		}
		level := slog.LevelInfo
		if code == codes.Internal {
			level = slog.LevelError
		}
		i.logger.Log(ctx, level, "gRPC request", "rpc.method", method, "rpc.grpc.status_code", code.String())
		span.End()
	}()
	return fn(ctx)
}

func (i *Instrumentation) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (response any, err error) {
	err = i.serve(ctx, info.FullMethod, func(ctx context.Context) error { response, err = handler(ctx, req); return err })
	return response, err
}

type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context { return s.ctx }

func (i *Instrumentation) Stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return i.serve(stream.Context(), info.FullMethod, func(ctx context.Context) error { return handler(srv, serverStream{ServerStream: stream, ctx: ctx}) })
}

func (i *Instrumentation) Client(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx, span := i.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	c := carrier(md)
	(propagation.TraceContext{}).Inject(ctx, c)
	for k, v := range c {
		md.Set(k, v)
	}
	ctx = metadata.NewOutgoingContext(ctx, md)
	started := time.Now()
	err := invoker(ctx, method, req, reply, cc, opts...)
	code := status.Code(err)
	i.client.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("rpc.method", method), attribute.String("rpc.grpc.status_code", code.String())))
	span.SetAttributes(attribute.String("rpc.method", method), attribute.String("rpc.grpc.status_code", code.String()))
	if err != nil {
		span.SetStatus(otelcodes.Error, code.String())
	}
	return err
}
