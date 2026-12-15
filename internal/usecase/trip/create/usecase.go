package create

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/usecase/aftercommit"
)

type Request struct {
	UserID         uuid.UUID
	DriverID       uuid.UUID
	StartPoint     domain.Coordinates
	EndPoint       domain.Coordinates
	Price          int64
	IdempotencyKey *uuid.UUID
	RequestHash    string
}

type Result struct {
	Trip     domain.Trip
	Replayed bool
}

type UseCase struct {
	logger *slog.Logger
	repo   tripRepository
	tx     txManager
	metric creationRecorder
}

func New(repo tripRepository, tx txManager, metric creationRecorder, logger *slog.Logger) *UseCase {
	return &UseCase{repo: repo, tx: tx, metric: metric, logger: logger}
}

func (u *UseCase) Execute(ctx context.Context, req Request) (Result, error) {
	if err := req.StartPoint.Validate("start_point"); err != nil {
		return Result{}, err
	}
	if err := req.EndPoint.Validate("end_point"); err != nil {
		return Result{}, err
	}
	if req.Price < 0 {
		return Result{}, &domain.ValidationError{Field: "price", Reason: "must be non-negative"}
	}
	trip := domain.Trip{
		ID: uuid.New(), UserID: req.UserID, DriverID: req.DriverID,
		StartPoint: req.StartPoint, EndPoint: req.EndPoint, Price: req.Price, Status: domain.StatusActive,
	}
	var replayed bool
	err := u.tx.Do(ctx, func(txCtx context.Context) error {
		if req.IdempotencyKey != nil {
			record, created, err := u.repo.ReserveIdempotencyKey(txCtx, *req.IdempotencyKey, req.RequestHash)
			if err != nil {
				return err
			}
			if !created {
				if record.RequestHash != req.RequestHash {
					return domain.ErrIdempotencyConflict
				}
				trip, err = u.repo.Get(txCtx, record.TripID)
				if err != nil {
					return err
				}
				replayed = true
				return nil
			}
		}
		var err error
		trip, err = u.repo.Create(txCtx, trip)
		if err != nil {
			return err
		}
		if err := u.repo.AddStatusHistory(txCtx, trip.ID, nil, domain.StatusActive, "trip created"); err != nil {
			return err
		}
		if req.IdempotencyKey != nil {
			return u.repo.SetIdempotencyTrip(txCtx, *req.IdempotencyKey, trip.ID)
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if !replayed {
		aftercommit.Do(ctx, func() {
			if u.metric != nil {
				u.metric.RecordCreated(ctx)
			}
			if u.logger != nil {
				u.logger.InfoContext(ctx, "trip created", "trip_id", trip.ID.String())
			}
		})
	}
	return Result{Trip: trip, Replayed: replayed}, nil
}
