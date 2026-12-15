package create

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/infra/telemetry"
	"github.com/whxtelyy/template/internal/usecase/aftercommit"
)

func TestCreationLogAfterCommit(t *testing.T) {
	for _, outcome := range []string{committedOutcome, "rollback", commitFailureOutcome, "replay"} {
		t.Run(outcome, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx, metrics := NewMocktripRepository(ctrl), NewMocktxManager(ctrl), NewMockcreationRecorder(ctrl)
			var logs bytes.Buffer
			logger := slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(&logs, nil)))
			sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
			ctx, commit := aftercommit.Scope(trace.ContextWithSpanContext(context.Background(), sc))
			defer aftercommit.Abort(ctx)
			id, key := uuid.New(), uuid.New()
			req := Request{}
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				if err := fn(ctx); err != nil {
					return err
				}
				if outcome == commitFailureOutcome {
					return errors.New("commit failed")
				}
				return nil
			})
			if outcome == "replay" {
				req.IdempotencyKey = &key
				repo.EXPECT().ReserveIdempotencyKey(ctx, key, "").Return(domain.IdempotencyRecord{TripID: id}, false, nil)
				repo.EXPECT().Get(ctx, id).Return(domain.Trip{ID: id}, nil)
			} else {
				repo.EXPECT().Create(ctx, gomock.Any()).Return(domain.Trip{ID: id}, nil)
				repo.EXPECT().AddStatusHistory(ctx, id, nil, domain.StatusActive, "trip created").Return(nil)
			}
			if outcome == committedOutcome {
				metrics.EXPECT().RecordCreated(ctx)
			}
			_, err := New(repo, tx, metrics, logger).Execute(ctx, req)
			if outcome == commitFailureOutcome {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Empty(t, logs.String(), "business log must wait for outer COMMIT")
			if outcome == "rollback" {
				aftercommit.Abort(ctx)
			} else if err == nil {
				commit()
			}
			if outcome != committedOutcome {
				require.Empty(t, logs.String())
				return
			}
			decoder := json.NewDecoder(&logs)
			var entry map[string]any
			require.NoError(t, decoder.Decode(&entry))
			require.False(t, decoder.More(), "one event produces one business log")
			require.Equal(t, "trip created", entry["msg"])
			require.Equal(t, id.String(), entry["trip_id"])
			require.Equal(t, sc.TraceID().String(), entry["trace_id"])
			require.Equal(t, sc.SpanID().String(), entry["span_id"])
		})
	}
}

const committedOutcome = "commit"

const commitFailureOutcome = "commit failure"
