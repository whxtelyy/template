package positions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/usecase/aftercommit"
)

type UseCase struct {
	repo      repository
	tx        txManager
	clock     clock
	pending   invalidator
	metrics   recorder
	observers []observer
}

func New(repo repository, tx txManager, clock clock, pending invalidator, metrics recorder, observers ...observer) *UseCase {
	return &UseCase{repo: repo, tx: tx, clock: clock, pending: pending, metrics: metrics, observers: observers}
}

func (u *UseCase) Save(ctx context.Context, p domain.Position) (domain.Position, error) {
	if err := p.Validate(u.clock.Now()); err != nil {
		return domain.Position{}, err
	}
	// Reserve before the transaction can commit. Finish may commit while a
	// successful Save is still waiting to run its outer aftercommit callback.
	var releases []func()
	for _, observer := range u.observers {
		if reserver, ok := observer.(reservation); ok {
			releases = append(releases, reserver.BeginSave(p.TripID))
		}
	}
	release := func() {
		for _, done := range releases {
			done()
		}
	}
	transferred := false
	defer func() {
		if !transferred {
			release()
		}
	}()
	var saved domain.Position
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		trip, err := u.repo.Get(ctx, p.TripID)
		if err != nil {
			return err
		}
		if err := trip.CanRecordPosition(); err != nil {
			return err
		}
		saved, err = u.repo.SavePosition(ctx, p)
		return err
	})
	if err != nil {
		return domain.Position{}, err
	}
	// Effects are deliberately outside the transaction, after a successful COMMIT.
	aftercommit.OnRollback(ctx, release)
	aftercommit.Do(ctx, func() {
		defer release()
		u.pending.Cancel(p.TripID)
		u.metrics.RecordSaved(ctx)
		for _, observer := range u.observers {
			observer.Saved(ctx, saved)
		}
	})
	transferred = true
	return saved, nil
}

func (u *UseCase) List(ctx context.Context, id uuid.UUID, filter domain.PositionFilter) ([]domain.Position, error) {
	if err := filter.Validate(); err != nil {
		return nil, err
	}
	if _, err := u.repo.Get(ctx, id); err != nil {
		return nil, err
	}
	return u.repo.ListPositions(ctx, id, filter)
}
