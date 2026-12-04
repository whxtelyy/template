package finish

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/usecase/aftercommit"
)

type UseCase struct {
	repo      tripRepository
	tx        txManager
	metric    completionRecorder
	observers []observer
}

func New(repo tripRepository, tx txManager, metric completionRecorder, observers ...observer) *UseCase {
	return &UseCase{repo: repo, tx: tx, metric: metric, observers: observers}
}

func (u *UseCase) Execute(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	var trip domain.Trip
	err := u.tx.Do(ctx, func(txCtx context.Context) error {
		var err error
		trip, err = u.repo.Get(txCtx, id)
		if err != nil {
			return err
		}
		if err := trip.CanFinish(); err != nil {
			return err
		}
		trip, err = u.repo.Finish(txCtx, id)
		if err != nil {
			return err
		}
		from := domain.StatusActive
		return u.repo.AddStatusHistory(txCtx, id, &from, domain.StatusCompleted, "trip finished")
	})
	if err != nil {
		return domain.Trip{}, err
	}
	aftercommit.Do(ctx, func() {
		if u.metric != nil {
			u.metric.RecordCompleted(ctx)
		}
		for _, observer := range u.observers {
			observer.Completed(ctx, trip)
		}
	})
	return trip, nil
}
