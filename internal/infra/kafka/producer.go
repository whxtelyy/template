package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/whxtelyy/template/internal/domain/trip"
)

type Publisher struct {
	client   producer
	topic    string
	timeout  time.Duration
	logger   *slog.Logger
	tracer   trace.Tracer
	duration metric.Float64Histogram
	events   metric.Int64Counter
}

func NewPublisher(client producer, topic string, timeout time.Duration, m metric.Meter, tracer trace.Tracer, logger *slog.Logger) (*Publisher, error) {
	duration, err := m.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	events, err := m.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, err
	}
	return &Publisher{client: client, topic: topic, timeout: timeout, logger: logger, tracer: tracer, duration: duration, events: events}, nil
}

// Headers extracts W3C carriers without modifying or discarding original headers.
func Headers(headers []kgo.RecordHeader) propagation.MapCarrier {
	c := propagation.MapCarrier{}
	for _, h := range headers {
		c[h.Key] = string(h.Value)
	}
	return c
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()
	carrier := propagation.MapCarrier{}
	(propagation.TraceContext{}).Inject(ctx, carrier)
	headers := record.Headers[:0]
	for _, h := range record.Headers {
		if h.Key != "traceparent" && h.Key != "tracestate" {
			headers = append(headers, h)
		}
	}
	record.Headers = headers
	for key, value := range carrier {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	started := time.Now()
	// An idempotent producer can keep an already in-flight request alive after
	// record context cancellation. Bound the caller's wait independently, using
	// one buffered acknowledgement (no publisher goroutine). A late callback is
	// safe and means delivery was uncertain at the deadline, never DB rollback.
	ack := make(chan error, 1)
	p.client.Produce(ctx, record, func(_ *kgo.Record, err error) { ack <- err })
	var err error
	select {
	case err = <-ack:
	case <-ctx.Done():
		err = ctx.Err()
	}
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("publish %s: %w", record.Topic, err)
	}
	return nil
}

type completedEvent struct {
	EventID    string `json:"event_id"`
	EventType  string `json:"event_type"`
	TripID     string `json:"trip_id"`
	UserID     string `json:"user_id"`
	DriverID   string `json:"driver_id"`
	Price      int64  `json:"price"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at"`
	OccurredAt string `json:"occurred_at"`
}

// Completed runs only as an after-COMMIT observer. Publishing failure is visible
// but cannot change the successful business response.
func (p *Publisher) Completed(ctx context.Context, trip domain.Trip) {
	id := uuid.NewString()
	event := completedEvent{EventID: id, EventType: "trip.completed", TripID: trip.ID.String(), UserID: trip.UserID.String(), DriverID: trip.DriverID.String(), Price: trip.Price, StartedAt: trip.StartedAt.UTC().Format(time.RFC3339Nano), OccurredAt: time.Now().UTC().Format(time.RFC3339Nano)}
	if trip.FinishedAt != nil {
		event.FinishedAt = trip.FinishedAt.UTC().Format(time.RFC3339Nano)
	}
	body, err := json.Marshal(event)
	if err == nil {
		err = p.Publish(context.WithoutCancel(ctx), &kgo.Record{Topic: p.topic, Key: []byte(trip.ID.String()), Value: body, Headers: []kgo.RecordHeader{{Key: "event_type", Value: []byte(event.EventType)}, {Key: "event_id", Value: []byte(id)}, {Key: "content-type", Value: []byte("application/json")}}})
	}
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "trip completed event lost", "error", err, "event_id", id)
	}
	p.events.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.EventType), attribute.String("result", result)))
}
