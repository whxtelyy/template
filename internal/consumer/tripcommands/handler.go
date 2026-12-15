package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/infra/kafka"
	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

type Handler struct {
	execute   executor
	publisher publisher
	dlq       string
	consumed  metric.Int64Counter
	tracer    trace.Tracer
	logger    *slog.Logger
}

func New(execute executor, publisher publisher, dlq string, m metric.Meter, tracer trace.Tracer, logger *slog.Logger) (*Handler, error) {
	c, err := m.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, err
	}
	return &Handler{execute: execute, publisher: publisher, dlq: dlq, consumed: c, tracer: tracer, logger: logger}, nil
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

// inputError contains only messages controlled by this decoder, never payloads.
type inputError string

func (e inputError) Error() string { return string(e) }

func (p *point) UnmarshalJSON(body []byte) error {
	return exactFields(body, map[string]any{"latitude": &p.Latitude, "longitude": &p.Longitude})
}

// Match known names exactly while ignoring future fields. Decoding the whole
// struct would let encoding/json match case-insensitively and let "Price"
// override "price", even though it is an unknown contract field.
func exactFields(body []byte, fields map[string]any) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return inputError("invalid JSON object")
	}
	for name, dst := range fields {
		value, ok := raw[name]
		if !ok || string(value) == "null" {
			return inputError("missing required field " + name)
		}
		if err := json.Unmarshal(value, dst); err != nil {
			var input inputError
			if errors.As(err, &input) {
				return input
			}
			return inputError("invalid " + name)
		}
	}
	return nil
}

type command struct {
	CommandID string     `json:"command_id"`
	UserID    string     `json:"user_id"`
	DriverID  string     `json:"driver_id"`
	Start     *point     `json:"start_point"`
	End       *point     `json:"end_point"`
	Price     *int64     `json:"price"`
	IssuedAt  *time.Time `json:"issued_at"`
}

func decode(body []byte) (uuid.UUID, create.Request, error) {
	var c command
	if err := exactFields(body, map[string]any{"command_id": &c.CommandID, "user_id": &c.UserID, "driver_id": &c.DriverID, "start_point": &c.Start, "end_point": &c.End, "price": &c.Price, "issued_at": &c.IssuedAt}); err != nil {
		return uuid.Nil, create.Request{}, err
	}
	id, err := uuid.Parse(c.CommandID)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, create.Request{}, inputError("invalid command_id")
	}
	user, err := uuid.Parse(c.UserID)
	if err != nil || user == uuid.Nil {
		return id, create.Request{}, inputError("invalid user_id")
	}
	driver, err := uuid.Parse(c.DriverID)
	if err != nil || driver == uuid.Nil {
		return id, create.Request{}, inputError("invalid driver_id")
	}
	if c.Price == nil || c.IssuedAt == nil || c.IssuedAt.IsZero() || c.Start == nil || c.End == nil || c.Start.Latitude == nil || c.Start.Longitude == nil || c.End.Latitude == nil || c.End.Longitude == nil {
		return id, create.Request{}, inputError("missing required command fields")
	}
	return id, create.Request{UserID: user, DriverID: driver, StartPoint: domain.Coordinates{Latitude: *c.Start.Latitude, Longitude: *c.Start.Longitude}, EndPoint: domain.Coordinates{Latitude: *c.End.Latitude, Longitude: *c.End.Longitude}, Price: *c.Price}, nil
}

func (h *Handler) Process(ctx context.Context, record *kgo.Record) error {
	ctx = (propagation.TraceContext{}).Extract(ctx, kafka.Headers(record.Headers))
	ctx, span := h.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()
	id, req, err := decode(record.Value)
	if err != nil && id == uuid.Nil {
		// A later field may fail validation after a valid command_id was read.
		var fields map[string]json.RawMessage
		var rawID string
		if json.Unmarshal(record.Value, &fields) == nil && json.Unmarshal(fields["command_id"], &rawID) == nil {
			if parsed, parseErr := uuid.Parse(rawID); parseErr == nil {
				id = parsed
			}
		}
	}
	var duplicate bool
	reason := "invalid_message"
	if err == nil {
		duplicate, err = h.execute.Execute(ctx, id, req)
		reason = "processing_error"
		var validation *domain.ValidationError
		if errors.As(err, &validation) {
			reason = "validation_error"
		}
		if errors.Is(err, domain.ErrDriverBusy) {
			reason = "driver_busy"
		}
	}
	result := "ok"
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	if duplicate {
		result = "duplicate"
	}
	if err != nil {
		span.RecordError(err)
		attrs := []any{"reason", reason, "topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err}
		if id != uuid.Nil {
			attrs = append(attrs, "command_id", id.String())
		}
		h.logger.ErrorContext(ctx, "command sent to DLQ", attrs...)
		// Do not expose SQL, credentials, or payloads in error headers.
		dlq := &kgo.Record{Topic: h.dlq, Key: record.Key, Value: record.Value, Headers: append([]kgo.RecordHeader(nil), record.Headers...)}
		for key, value := range map[string]string{"dlq.reason": reason, "dlq.error": safeError(err), "dlq.original_topic": record.Topic, "dlq.original_partition": strconv.Itoa(int(record.Partition)), "dlq.original_offset": strconv.FormatInt(record.Offset, 10), "dlq.occurred_at": time.Now().UTC().Format(time.RFC3339Nano)} {
			dlq.Headers = append(dlq.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
		}
		if err := h.publisher.Publish(context.WithoutCancel(ctx), dlq); err != nil {
			return fmt.Errorf("DLQ not confirmed: %w", err)
		}
		result = "dlq"
	}
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}

func safeError(err error) string {
	var input inputError
	var validation *domain.ValidationError
	switch {
	case errors.As(err, &input):
		return input.Error()
	case errors.As(err, &validation):
		return validation.Error()
	case errors.Is(err, domain.ErrDriverBusy):
		return "driver busy"
	default:
		return "command could not be processed"
	}
}
