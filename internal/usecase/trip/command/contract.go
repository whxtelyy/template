package command

import (
	"context"

	"github.com/google/uuid"

	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=command
type repository interface {
	CommandProcessed(context.Context, uuid.UUID) (bool, error)
	RecordCommand(context.Context, uuid.UUID, uuid.UUID) error
}
type creator interface {
	Execute(context.Context, create.Request) (create.Result, error)
}
type txManager interface {
	Do(context.Context, func(context.Context) error) error
}
