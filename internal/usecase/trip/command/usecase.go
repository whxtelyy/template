package command

import (
	"context"

	"github.com/google/uuid"

	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

type UseCase struct {
	repo   repository
	create creator
	tx     txManager
}

func New(repo repository, create creator, tx txManager) *UseCase {
	return &UseCase{repo: repo, create: create, tx: tx}
}

func (u *UseCase) Execute(ctx context.Context, id uuid.UUID, req create.Request) (duplicate bool, err error) {
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		duplicate, err = u.repo.CommandProcessed(ctx, id)
		if err != nil || duplicate {
			return err
		}
		created, err := u.create.Execute(ctx, req)
		if err != nil {
			return err
		}
		return u.repo.RecordCommand(ctx, id, created.Trip.ID)
	})
	return duplicate, err
}
