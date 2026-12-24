//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/whxtelyy/template/internal/consumer/tripcommands"
	"github.com/whxtelyy/template/internal/infra/kafka"
	"github.com/whxtelyy/template/internal/infra/postgres/transaction"
	repository "github.com/whxtelyy/template/internal/repository/trip"
	"github.com/whxtelyy/template/internal/usecase/trip/command"
	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

// Observe real broker acknowledgements; this hook does not replace a producer.
type rejectedDLQ struct {
	topic  string
	failed chan error
}

func (h *rejectedDLQ) OnProduceRecordUnbuffered(r *kgo.Record, err error) {
	if r.Topic == h.topic && err != nil {
		select {
		case h.failed <- err:
		default:
		}
	}
}

func TestConsumerResumesAfterRejectedDLQAcknowledgement(t *testing.T) {
	f := setup(t)
	topic, group := f.cfg.Messaging.CommandsTopic+"-recovery", f.cfg.Messaging.Group+"-recovery"
	created, err := f.admin.CreateTopics(f.ctx, 1, 1, nil, topic)
	require.NoError(t, err)
	require.NoError(t, created[topic].Err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := f.admin.DeleteTopics(ctx, topic)
		require.NoError(t, err)
	})
	configure := func(size string) {
		t.Helper()
		results, err := f.admin.AlterTopicConfigs(f.ctx, []kadm.AlterConfig{{Name: "max.message.bytes", Op: kadm.SetConfig, Value: &size}}, f.cfg.Messaging.DLQTopic)
		require.NoError(t, err)
		for _, result := range results {
			require.NoError(t, result.Err)
		}
	}
	configure("1024")
	hook := &rejectedDLQ{topic: f.cfg.Messaging.DLQTopic, failed: make(chan error, 1)}
	producer, err := kgo.NewClient(kgo.SeedBrokers(f.cfg.Messaging.Brokers...), kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.WithHooks(hook))
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	meter := noop.NewMeterProvider().Meter("recovery")
	pub, err := kafka.NewPublisher(producer, f.cfg.Messaging.EventsTopic, time.Second, meter, tracenoop.NewTracerProvider().Tracer("recovery"), logger)
	require.NoError(t, err)
	repo := repository.NewTripRepository(f.db, time.Second)
	tx := transaction.NewManager(f.db, pgx.ReadCommitted, time.Second, logger)
	handler, err := tripcommands.New(command.New(repo, create.New(repo, tx, nil, nil), tx), pub, f.cfg.Messaging.DLQTopic, meter, tracenoop.NewTracerProvider().Tracer("recovery"), logger)
	require.NoError(t, err)
	consumer, err := kafka.NewConsumer(f.ctx, kafka.ConsumerConfig{Brokers: f.cfg.Messaging.Brokers, Topic: topic, Group: group, Workers: 2, BatchSize: 20, Timeout: time.Second, RecoveryInterval: 500 * time.Millisecond}, handler, producer, meter, logger)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, consumer.Shutdown(ctx))
	})
	id, driver := uuid.New(), uuid.New()
	bad := []byte("{" + strings.Repeat("x", 8192))
	valid := []byte(fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},"price":1,"issued_at":%q}`, id, uuid.New(), driver, time.Now().UTC().Format(time.RFC3339Nano)))
	for _, body := range [][]byte{bad, valid} {
		require.NoError(t, f.producer.ProduceSync(f.ctx, &kgo.Record{Topic: topic, Partition: 0, Key: []byte(driver.String()), Value: body}).FirstErr())
	}
	select {
	case err := <-hook.failed:
		t.Logf("broker rejected DLQ: %v", err)
	case <-f.ctx.Done():
		t.Fatal("DLQ rejection not observed")
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	// Restore only after the failed session has relinquished its assignment.
	for {
		groups, err := f.admin.DescribeGroups(f.ctx, group)
		require.NoError(t, err)
		if len(groups[group].Members) == 0 {
			break
		}
		select {
		case <-ticker.C:
		case <-f.ctx.Done():
			t.Fatal("failed session did not leave")
		}
	}
	offsets, err := f.admin.FetchOffsets(f.ctx, group)
	require.NoError(t, err)
	if offset, ok := offsets[topic][0]; ok {
		require.LessOrEqual(t, offset.At, int64(0), "cannot acknowledge the following command over the rejected DLQ")
	}
	var count int
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT count(*) FROM processed_commands WHERE command_id=$1", id).Scan(&count))
	require.Zero(t, count)
	configure("1048576")
	deadline, cancel := context.WithTimeout(f.ctx, 8*time.Second)
	defer cancel()
	for {
		offsets, err := f.admin.FetchOffsets(deadline, group)
		require.NoError(t, err)
		if offsets[topic][0].At == 2 {
			break
		}
		select {
		case <-ticker.C:
		case <-deadline.Done():
			t.Fatal("consumer did not resume after DLQ recovery")
		}
	}
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT count(*) FROM processed_commands WHERE command_id=$1", id).Scan(&count))
	require.Equal(t, 1, count)
	for {
		batch := f.reader.PollRecords(deadline, 10)
		require.Empty(t, batch.Errors())
		found := false
		batch.EachRecord(func(r *kgo.Record) {
			if r.Topic == f.cfg.Messaging.DLQTopic {
				require.Equal(t, bad, r.Value)
				require.Equal(t, []byte(driver.String()), r.Key)
				found = true
			}
		})
		if found {
			break
		}
	}
}
