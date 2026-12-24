package container

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	grpcserver "google.golang.org/grpc"

	"github.com/whxtelyy/template/internal/config"
	"github.com/whxtelyy/template/internal/consumer/tripcommands"
	"github.com/whxtelyy/template/internal/gateway/push"
	api "github.com/whxtelyy/template/internal/generated"
	grpcapi "github.com/whxtelyy/template/internal/grpc"
	grpccreate "github.com/whxtelyy/template/internal/grpc/trip/create"
	grpcfinish "github.com/whxtelyy/template/internal/grpc/trip/finish"
	grpcget "github.com/whxtelyy/template/internal/grpc/trip/get"
	grpcpositions "github.com/whxtelyy/template/internal/grpc/trip/positions"
	grpcwatch "github.com/whxtelyy/template/internal/grpc/trip/watch"
	httpapi "github.com/whxtelyy/template/internal/http"
	"github.com/whxtelyy/template/internal/http/middleware"
	"github.com/whxtelyy/template/internal/infra/kafka"
	"github.com/whxtelyy/template/internal/infra/postgres"
	"github.com/whxtelyy/template/internal/infra/postgres/transaction"
	"github.com/whxtelyy/template/internal/infra/rpc"
	"github.com/whxtelyy/template/internal/infra/telemetry"
	repository "github.com/whxtelyy/template/internal/repository/trip"
	"github.com/whxtelyy/template/internal/usecase/trip/command"
	"github.com/whxtelyy/template/internal/usecase/trip/create"
	"github.com/whxtelyy/template/internal/usecase/trip/finish"
	"github.com/whxtelyy/template/internal/usecase/trip/get"
	positionsuc "github.com/whxtelyy/template/internal/usecase/trip/positions"
	"github.com/whxtelyy/template/internal/usecase/trip/watch"
	"github.com/whxtelyy/template/internal/worker/positions"
)

type App struct {
	GRPC      *grpcserver.Server
	consumer  *kafka.Consumer
	broker    *kgo.Client
	hub       *watch.Hub
	Server    *http.Server
	Logger    *slog.Logger
	pool      *pgxpool.Pool
	telemetry *telemetry.Providers
	worker    *positions.Worker
	push      pushGateway
}

type pushGateway interface {
	RequestPosition(context.Context, uuid.UUID, uuid.UUID) error
	Close()
}

func (a *App) Close(ctx context.Context) {
	a.hub.Close()
	a.consumer.StopIntake()
	drained := make(chan struct{}, 2)
	go func() {
		if err := a.Server.Shutdown(ctx); err != nil {
			a.Logger.Warn("HTTP shutdown deadline", "error", err)
			_ = a.Server.Close()
		}
		drained <- struct{}{}
	}()
	go func() { a.GRPC.GracefulStop(); drained <- struct{}{} }()
	for range 2 {
		select {
		case <-drained:
		case <-ctx.Done():
			a.GRPC.Stop()
			_ = a.Server.Close()
		}
	}
	if err := a.consumer.Shutdown(ctx); err != nil {
		a.Logger.Warn("consumer shutdown deadline", "error", err)
	}
	if err := a.worker.Shutdown(ctx); err != nil {
		a.Logger.Warn("position workers shutdown deadline", "error", err)
	}
	a.push.Close()
	a.broker.Close()
	a.pool.Close()
	if err := a.telemetry.Shutdown(ctx); err != nil {
		a.Logger.Error("telemetry shutdown failed", "error", err)
	}
}

func New(ctx context.Context, cfg config.Config) (*App, error) {
	var level slog.Level
	switch cfg.LogLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	logger := slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))).With("service", "trip-service")
	providers, err := telemetry.New(ctx, logger)
	if err != nil {
		return nil, err
	}
	shutdownTelemetry := func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
		defer cancel()
		_ = providers.Shutdown(closeCtx)
	}
	poolCfg, err := pgxpool.ParseConfig(cfg.Database.URL)
	if err != nil {
		shutdownTelemetry()
		return nil, fmt.Errorf("parse database configuration: %w", err)
	}
	poolCfg.MaxConns = cfg.Database.MaxConns
	poolCfg.MinConns = cfg.Database.MinConns
	poolCfg.MaxConnLifetime = cfg.Database.MaxConnLifetime
	poolCfg.ConnConfig.ConnectTimeout = cfg.Database.ConnectTimeout
	queryTracer, err := postgres.NewQueryTracer(otelpgx.NewTracer(otelpgx.WithTracerProvider(providers.Trace), otelpgx.WithMeterProvider(noop.NewMeterProvider())), providers.Metric.Meter("trip-service/db"))
	if err != nil {
		shutdownTelemetry()
		return nil, err
	}
	poolCfg.ConnConfig.Tracer = queryTracer
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		shutdownTelemetry()
		return nil, fmt.Errorf("create database pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, cfg.Database.ConnectTimeout)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		pool.Close()
		shutdownTelemetry()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	repo := repository.NewTripRepository(pool, cfg.Database.QueryTimeout)
	txManager := transaction.NewManager(pool, pgx.ReadCommitted, cfg.Database.QueryTimeout, logger)
	rpcTelemetry, err := rpc.New(providers.Metric.Meter("trip-service/rpc"), providers.Trace.Tracer("trip-service/rpc"), logger)
	if err != nil {
		pool.Close()
		shutdownTelemetry()
		return nil, err
	}
	var pushGateway pushGateway
	if cfg.PushTransport == "http" {
		pushGateway, err = push.New(cfg.Positions.PushURL, cfg.Positions.RequestTimeout, providers.Trace)
	} else {
		pushGateway, err = push.NewGRPC(cfg.PushGRPCAddr, cfg.Positions.RequestTimeout, rpcTelemetry.Client)
	}
	if err != nil {
		pool.Close()
		shutdownTelemetry()
		return nil, err
	}
	positionMetrics, err := positions.NewMetrics(ctx, providers.Metric.Meter("trip-service/positions"))
	if err != nil {
		pushGateway.Close()
		pool.Close()
		shutdownTelemetry()
		return nil, err
	}
	ticker := positions.Ticker{Ticker: time.NewTicker(cfg.Positions.CheckInterval)}
	worker, err := positions.New(positions.Config{Workers: cfg.Positions.Workers, QueueSize: cfg.Positions.QueueSize, BatchSize: cfg.Positions.BatchSize, StaleAfter: cfg.Positions.StaleAfter, QueryTimeout: cfg.Database.QueryTimeout, RequestTimeout: cfg.Positions.RequestTimeout}, repo, pushGateway, ticker, positionMetrics, providers.Trace.Tracer("trip-service/positions"), logger)
	if err != nil {
		ticker.Stop()
		pushGateway.Close()
		pool.Close()
		shutdownTelemetry()
		return nil, err
	}
	broker, err := kgo.NewClient(kgo.SeedBrokers(cfg.Messaging.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(cfg.Messaging.Timeout), kgo.ProduceRequestTimeout(cfg.Messaging.Timeout), kgo.RequestTimeoutOverhead(cfg.Messaging.Timeout))
	if err != nil {
		_ = worker.Shutdown(ctx)
		pushGateway.Close()
		pool.Close()
		shutdownTelemetry()
		return nil, fmt.Errorf("kafka producer: %w", err)
	}
	ready := false
	defer func() {
		if !ready {
			broker.Close()
			_ = worker.Shutdown(ctx)
			pushGateway.Close()
			pool.Close()
			shutdownTelemetry()
		}
	}()
	publisher, err := kafka.NewPublisher(broker, cfg.Messaging.EventsTopic, cfg.Messaging.Timeout, providers.Metric.Meter("trip-service/kafka"), providers.Trace.Tracer("trip-service/kafka"), logger)
	if err != nil {
		return nil, err
	}
	hub := watch.New(cfg.Messaging.StreamBuffer)
	createUC := create.New(repo, txManager, providers, logger)
	getUC := get.New(repo)
	finishUC := finish.New(repo, txManager, providers, logger, hub, publisher)
	positionsUC := positionsuc.New(repo, txManager, positions.Clock{}, worker, positionMetrics, hub)
	handler := httpapi.NewHandler(createUC, getUC, finishUC, positionsUC, pool, logger, cfg.Database.QueryTimeout)
	metrics, err := middleware.Metrics(providers.Metric.Meter("trip-service/http"))
	if err != nil {
		return nil, err
	}
	router := chi.NewRouter()
	router.Use(middleware.Recover(logger), middleware.Tracing(providers.Trace), middleware.Logging(logger), metrics)
	httpHandler := api.HandlerWithOptions(handler, api.ChiServerOptions{BaseRouter: router, ErrorHandlerFunc: handler.GeneratedErrorHandler})
	server := &http.Server{
		Addr: cfg.HTTPAddr, Handler: httpHandler,
		ReadTimeout: cfg.HTTPReadTimeout, ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout,
	}
	// Signal cancellation is handled in main, after HTTP has drained.
	grpcServer := grpcserver.NewServer(grpcserver.UnaryInterceptor(rpcTelemetry.Unary), grpcserver.StreamInterceptor(rpcTelemetry.Stream))
	grpcapi.Register(grpcServer, &grpcapi.Service{Create: grpccreate.New(createUC), Get: grpcget.New(getUC), Finish: grpcfinish.New(finishUC), Positions: grpcpositions.New(positionsUC), Watch: grpcwatch.New(getUC, hub, cfg.ShutdownTimeout)})
	commandHandler, err := tripcommands.New(command.New(repo, createUC, txManager), publisher, cfg.Messaging.DLQTopic, providers.Metric.Meter("trip-service/kafka"), providers.Trace.Tracer("trip-service/kafka"), logger)
	if err != nil {
		return nil, err
	}
	consumer, err := kafka.NewConsumer(ctx, kafka.ConsumerConfig{Brokers: cfg.Messaging.Brokers, Topic: cfg.Messaging.CommandsTopic, Group: cfg.Messaging.Group, Workers: cfg.Messaging.Workers, BatchSize: cfg.Messaging.BatchSize, Timeout: cfg.Messaging.Timeout, RecoveryInterval: cfg.Messaging.RecoveryInterval}, commandHandler, broker, providers.Metric.Meter("trip-service/kafka"), logger)
	if err != nil {
		return nil, err
	}
	worker.Start(context.WithoutCancel(ctx))
	ready = true
	return &App{Server: server, GRPC: grpcServer, consumer: consumer, broker: broker, hub: hub, Logger: logger, pool: pool, telemetry: providers, worker: worker, push: pushGateway}, nil
}
