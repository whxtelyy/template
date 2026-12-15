//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/whxtelyy/template/internal/config"
	"github.com/whxtelyy/template/internal/container"
	pb "github.com/whxtelyy/template/internal/generated/trip/v1"
	"github.com/whxtelyy/template/internal/infra/kafka"
	"github.com/whxtelyy/template/internal/infra/telemetry"
)

type fixture struct {
	cfg      config.Config
	db       *pgxpool.Pool
	producer *kgo.Client
	reader   *kgo.Client
	admin    *kadm.Client
	rpc      pb.TripServiceClient
	httpURL  string
	ctx      context.Context
}

func setup(t *testing.T, processingTimeout ...time.Duration) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	cfg, err := config.Load()
	require.NoError(t, err)
	if len(processingTimeout) > 0 {
		cfg.Database.QueryTimeout = processingTimeout[0]
		cfg.Messaging.Timeout = processingTimeout[0]
	}
	adminDB, err := pgxpool.New(ctx, cfg.Database.URL)
	require.NoError(t, err)
	t.Cleanup(adminDB.Close)
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	schema := "lab4_" + id
	_, err = adminDB.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := adminDB.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		require.NoError(t, err)
	})
	u, err := url.Parse(cfg.Database.URL)
	require.NoError(t, err)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	cfg.Database.URL = u.String()
	pool, err := pgxpool.New(ctx, cfg.Database.URL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	db := stdlib.OpenDB(*pool.Config().ConnConfig)
	t.Cleanup(func() { _ = db.Close() })
	migrations, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("../../migrations"))
	require.NoError(t, err)
	_, err = migrations.Up(ctx)
	require.NoError(t, err)
	// Only tests create/delete topics. Names and the DB schema belong to this test.
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Messaging.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	admin := kadm.NewClient(producer)
	prefix := "lab4-test-" + id
	cfg.Messaging.CommandsTopic = prefix + "-commands"
	cfg.Messaging.EventsTopic = prefix + "-events"
	cfg.Messaging.DLQTopic = prefix + "-dlq"
	cfg.Messaging.Group = prefix
	topics := []string{cfg.Messaging.CommandsTopic, cfg.Messaging.EventsTopic, cfg.Messaging.DLQTopic}
	responses, err := admin.CreateTopics(ctx, 3, 1, nil, topics...)
	require.NoError(t, err)
	for _, r := range responses {
		require.NoError(t, r.Err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.DeleteTopics(ctx, topics...)
		require.NoError(t, err)
	})
	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Messaging.Brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{cfg.Messaging.EventsTopic: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()}, cfg.Messaging.DLQTopic: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()}}))
	require.NoError(t, err)
	t.Cleanup(reader.Close)
	app, err := container.New(ctx, cfg)
	require.NoError(t, err)
	httpListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var servers sync.WaitGroup
	servers.Go(func() { _ = app.Server.Serve(httpListener) })
	servers.Go(func() { _ = app.GRPC.Serve(grpcListener) })
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		app.Close(ctx)
		servers.Wait()
	})
	conn, err := grpc.NewClient(grpcListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return &fixture{cfg: cfg, db: pool, producer: producer, reader: reader, admin: admin, rpc: pb.NewTripServiceClient(conn), httpURL: "http://" + httpListener.Addr().String(), ctx: ctx}
}

func request(t *testing.T, f *fixture, method, path string, body []byte, key string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequestWithContext(f.ctx, method, f.httpURL+path, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	var result map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
	return resp.StatusCode, result
}

func TestHTTPGRPCAndCompletedEvent(t *testing.T) {
	f := setup(t)
	body := []byte(fmt.Sprintf(`{"user_id":%q,"driver_id":%q,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":1,"longitude":1},"price":1450}`, uuid.NewString(), uuid.NewString()))
	key := uuid.NewString()
	code, created := request(t, f, http.MethodPost, "/api/v1/trips", body, key)
	require.Equal(t, http.StatusCreated, code)
	_, replayed := request(t, f, http.MethodPost, "/api/v1/trips", body, key)
	require.Equal(t, created["id"], replayed["id"])
	id := created["id"].(string)
	trip, err := f.rpc.GetTrip(f.ctx, &pb.GetTripRequest{TripId: id})
	require.NoError(t, err)
	require.Equal(t, int64(1450), trip.Price)
	require.Equal(t, created["driver_id"], trip.DriverId)
	a, err := f.rpc.WatchTripPositions(f.ctx, &pb.WatchTripPositionsRequest{TripId: id})
	require.NoError(t, err)
	_, err = a.Header()
	require.NoError(t, err)
	point := []byte(fmt.Sprintf(`{"coordinates":{"latitude":1,"longitude":2},"recorded_at":%q}`, time.Now().UTC().Format(time.RFC3339Nano)))
	code, _ = request(t, f, http.MethodPost, "/api/v1/trips/"+id+"/positions", point, "")
	require.Equal(t, http.StatusCreated, code)
	p, err := a.Recv()
	require.NoError(t, err)
	require.Equal(t, float64(1), p.Coordinates.Latitude)
	_, err = f.rpc.AddPosition(f.ctx, &pb.AddPositionRequest{TripId: id, Coordinates: &pb.Coordinates{Latitude: 3, Longitude: 4}, RecordedAt: timestamppb.Now()})
	require.NoError(t, err)
	_, err = a.Recv()
	require.NoError(t, err)
	positions, err := f.rpc.ListPositions(f.ctx, &pb.ListPositionsRequest{TripId: id})
	require.NoError(t, err)
	require.Len(t, positions.Positions, 2)
	filtered, err := f.rpc.ListPositions(f.ctx, &pb.ListPositionsRequest{TripId: id, From: positions.Positions[0].RecordedAt, To: positions.Positions[1].RecordedAt, Limit: 1})
	require.NoError(t, err)
	require.Len(t, filtered.Positions, 1)
	require.Equal(t, positions.Positions[0].Id, filtered.Positions[0].Id)
	routeRequest, err := http.NewRequestWithContext(f.ctx, http.MethodGet, f.httpURL+"/api/v1/trips/"+id+"/positions", nil)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(routeRequest)
	require.NoError(t, err)
	var httpRoute struct{ Positions []json.RawMessage }
	require.NoError(t, json.NewDecoder(response.Body).Decode(&httpRoute))
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Len(t, httpRoute.Positions, 2)
	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for range 2 {
		wg.Go(func() {
			req, err := http.NewRequestWithContext(f.ctx, http.MethodPost, f.httpURL+"/api/v1/trips/"+id+"/finish", nil)
			if err != nil {
				codes <- 0
				return
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				codes <- 0
				return
			}
			_ = resp.Body.Close()
			codes <- resp.StatusCode
		})
	}
	wg.Wait()
	actual := []int{<-codes, <-codes}
	require.ElementsMatch(t, []int{http.StatusOK, http.StatusConflict}, actual)
	_, err = a.Recv()
	require.ErrorIs(t, err, io.EOF)
	for {
		batch := f.reader.PollRecords(f.ctx, 10)
		require.Empty(t, batch.Errors())
		found := false
		batch.EachRecord(func(r *kgo.Record) {
			if r.Topic == f.cfg.Messaging.EventsTopic {
				var event map[string]any
				require.NoError(t, json.Unmarshal(r.Value, &event))
				require.Equal(t, id, event["trip_id"])
				require.Equal(t, id, string(r.Key))
				require.Equal(t, event["event_id"], kafka.Headers(r.Headers).Get("event_id"))
				found = true
			}
		})
		if found {
			break
		}
	}
	ends, err := f.admin.ListEndOffsets(f.ctx, f.cfg.Messaging.EventsTopic)
	require.NoError(t, err)
	var count int64
	for _, p := range ends[f.cfg.Messaging.EventsTopic] {
		require.NoError(t, p.Err)
		count += p.Offset
	}
	require.Equal(t, int64(1), count)
}

func TestRealCommandDuplicateDLQAndFollowingMessage(t *testing.T) {
	f := setup(t)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	providers, err := telemetry.New(f.ctx, logger)
	require.NoError(t, err)
	defer func() { _ = providers.Shutdown(context.WithoutCancel(f.ctx)) }()
	publisher, err := kafka.NewPublisher(f.producer, f.cfg.Messaging.EventsTopic, f.cfg.Messaging.Timeout, providers.Metric.Meter("test"), providers.Trace.Tracer("test"), logger)
	require.NoError(t, err)
	ids := []uuid.UUID{uuid.New(), uuid.New()}
	drivers := []uuid.UUID{uuid.New(), uuid.New()}
	ctx, span := providers.Trace.Tracer("test").Start(f.ctx, "lab4.command.demo")
	t.Logf("Jaeger trace_id=%s", span.SpanContext().TraceID())
	defer span.End()
	commandBody := func(n int) []byte {
		return []byte(fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":1,"longitude":1},"price":0,"issued_at":%q}`, ids[n], uuid.New(), drivers[n], time.Now().UTC().Format(time.RFC3339Nano)))
	}
	first := commandBody(0)
	var busy map[string]any
	require.NoError(t, json.Unmarshal(first, &busy))
	busy["command_id"] = uuid.NewString()
	busyBody, err := json.Marshal(busy)
	require.NoError(t, err)
	for _, body := range [][]byte{first, first, []byte(`{broken`), busyBody, commandBody(1)} {
		require.NoError(t, publisher.Publish(ctx, &kgo.Record{Topic: f.cfg.Messaging.CommandsTopic, Partition: 0, Key: []byte(drivers[0].String()), Value: body, Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}}}))
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		var count int
		require.NoError(t, f.db.QueryRow(f.ctx, "SELECT count(*) FROM processed_commands WHERE command_id=ANY($1)", ids).Scan(&count))
		if count == 2 {
			break
		}
		select {
		case <-ticker.C:
		case <-f.ctx.Done():
			t.Fatal("commands did not reach PostgreSQL")
		}
	}
	var count int
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT count(*) FROM trips").Scan(&count))
	require.Equal(t, 2, count)
	found := map[string]bool{}
	for len(found) < 2 {
		batch := f.reader.PollRecords(f.ctx, 10)
		require.Empty(t, batch.Errors())
		batch.EachRecord(func(r *kgo.Record) {
			if r.Topic == f.cfg.Messaging.DLQTopic {
				h := kafka.Headers(r.Headers)
				reason := h.Get("dlq.reason")
				if reason == "invalid_message" {
					require.Equal(t, []byte(`{broken`), r.Value)
					require.Equal(t, "invalid JSON object", h.Get("dlq.error"))
				} else {
					require.Equal(t, "driver_busy", reason)
					require.Equal(t, busyBody, r.Value)
					require.Equal(t, "driver busy", h.Get("dlq.error"))
				}
				for _, key := range []string{"dlq.reason", "dlq.error", "dlq.original_topic", "dlq.original_partition", "dlq.original_offset", "dlq.occurred_at"} {
					require.NotEmpty(t, h.Get(key))
				}
				found[reason] = true
			}
		})
	}
	for {
		offsets, err := f.admin.FetchOffsets(f.ctx, f.cfg.Messaging.Group)
		require.NoError(t, err)
		if offsets[f.cfg.Messaging.CommandsTopic][0].At == 5 {
			break
		}
		select {
		case <-ticker.C:
		case <-f.ctx.Done():
			t.Fatal("offset not committed")
		}
	}
}
