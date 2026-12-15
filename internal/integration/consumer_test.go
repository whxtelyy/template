//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/whxtelyy/template/internal/consumer/tripcommands"
	"github.com/whxtelyy/template/internal/infra/kafka"
	"github.com/whxtelyy/template/internal/infra/postgres/transaction"
	repository "github.com/whxtelyy/template/internal/repository/trip"
	"github.com/whxtelyy/template/internal/usecase/trip/command"
	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

func TestPartitionIndependenceRebalanceAndBrokerLag(t *testing.T) {
	// Hold a DB lock across a real group rebalance without hitting the normal
	// three-second query deadline: timeout behavior is a different scenario.
	f := setup(t, 15*time.Second)
	ids := []uuid.UUID{uuid.New(), uuid.New()}
	locked, err := f.db.Begin(f.ctx)
	require.NoError(t, err)
	defer func() { _ = locked.Rollback(context.Background()) }()
	_, err = locked.Exec(f.ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", ids[0].String())
	require.NoError(t, err)
	for n, id := range ids {
		body := []byte(fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},"price":1,"issued_at":%q}`, id, uuid.New(), uuid.New(), time.Now().UTC().Format(time.RFC3339Nano)))
		require.NoError(t, f.producer.ProduceSync(f.ctx, &kgo.Record{Topic: f.cfg.Messaging.CommandsTopic, Partition: int32(n), Value: body}).FirstErr())
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var done bool
		require.NoError(t, f.db.QueryRow(f.ctx, "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id=$1)", ids[1]).Scan(&done))
		if done {
			break
		}
		select {
		case <-ticker.C:
		case <-f.ctx.Done():
			t.Fatal("locked partition blocked another partition")
		}
	}
	var blocked bool
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id=$1)", ids[0]).Scan(&blocked))
	require.False(t, blocked)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.WithoutCancel(f.ctx)) }()
	tracer := noop.NewTracerProvider().Tracer("test")
	pub, err := kafka.NewPublisher(f.producer, f.cfg.Messaging.EventsTopic, f.cfg.Messaging.Timeout, mp.Meter("test"), tracer, logger)
	require.NoError(t, err)
	repo := repository.NewTripRepository(f.db, time.Second)
	tx := transaction.NewManager(f.db, pgx.ReadCommitted, time.Second, logger)
	handler, err := tripcommands.New(command.New(repo, create.New(repo, tx, nil, nil), tx), pub, f.cfg.Messaging.DLQTopic, mp.Meter("test"), tracer, logger)
	require.NoError(t, err)
	consumer, err := kafka.NewConsumer(f.ctx, kafka.ConsumerConfig{Brokers: f.cfg.Messaging.Brokers, Topic: f.cfg.Messaging.CommandsTopic, Group: f.cfg.Messaging.Group, Workers: 2, BatchSize: 20, Timeout: f.cfg.Messaging.Timeout, RecoveryInterval: f.cfg.Messaging.RecoveryInterval}, handler, f.producer, mp.Meter("test"), logger)
	require.NoError(t, err)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, consumer.Shutdown(ctx))
	}()
	for {
		groups, err := f.admin.DescribeGroups(f.ctx, f.cfg.Messaging.Group)
		require.NoError(t, err)
		if g := groups[f.cfg.Messaging.Group]; len(g.Members) > 1 || g.State == "PreparingRebalance" {
			break
		}
		select {
		case <-ticker.C:
		case <-f.ctx.Done():
			t.Fatal("second consumer did not join")
		}
	}
	require.NoError(t, locked.Rollback(f.ctx))
	for {
		offsets, err := f.admin.FetchOffsets(f.ctx, f.cfg.Messaging.Group)
		require.NoError(t, err)
		if offsets[f.cfg.Messaging.CommandsTopic][0].At == 1 && offsets[f.cfg.Messaging.CommandsTopic][1].At == 1 {
			break
		}
		select {
		case <-ticker.C:
		case <-f.ctx.Done():
			t.Fatal("rebalance lost a command or acknowledgement")
		}
	}
	var count int
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT count(*) FROM trips").Scan(&count))
	require.Equal(t, 2, count)
	groups, err := f.admin.Lag(f.ctx, f.cfg.Messaging.Group)
	require.NoError(t, err)
	require.Zero(t, groups[f.cfg.Messaging.Group].Lag.Total())
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(f.ctx, &data))
	seen := false
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "tripgo.consumer.lag" {
				seen = true
				g, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok)
				require.Len(t, g.DataPoints, 1)
				require.Zero(t, g.DataPoints[0].Value)
				require.Zero(t, g.DataPoints[0].Attributes.Len())
			}
		}
	}
	require.True(t, seen)
}
