package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/whxtelyy/template/internal/config"
	"github.com/whxtelyy/template/internal/container"
	"github.com/whxtelyy/template/internal/infra/telemetry"
)

func main() {
	logger := slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(os.Stdout, nil))).With("service", "trip-service")
	if err := run(); err != nil {
		logger.Error("trip service failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	app, err := container.New(ctx, cfg)
	if err != nil {
		return err
	}
	var closeCtx context.Context
	var closeCancel context.CancelFunc
	defer func() {
		if closeCtx == nil {
			closeCtx, closeCancel = context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		}
		defer closeCancel()
		closed := make(chan struct{})
		go func() { app.Close(closeCtx); close(closed) }()
		select {
		case <-closed:
		case <-closeCtx.Done():
			app.Logger.Error("shutdown deadline exceeded; process exiting", "error", closeCtx.Err())
		}
	}()
	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	grpcListener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("listen gRPC: %w", err)
	}
	serveResult := make(chan error, 2)
	go func() { serveResult <- serveError("HTTP", app.Server.Serve(listener)) }()
	go func() { serveResult <- serveError("gRPC", app.GRPC.Serve(grpcListener)) }()
	app.Logger.Info("http server started", "addr", cfg.HTTPAddr)
	app.Logger.Info("grpc server started", "addr", cfg.GRPCAddr)
	select {
	case err := <-serveResult:
		return err
	case <-ctx.Done():
		app.Logger.Info("service shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		closeCtx = shutdownCtx
		closeCancel = cancel
		return nil
	}
}

func serveError(transport string, err error) error {
	if err == nil || errors.Is(err, http.ErrServerClosed) || errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return fmt.Errorf("serve %s: %w", transport, err)
}
