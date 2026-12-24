package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/whxtelyy/template/internal/usecase/trip/create"
)

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=tripcommands
type executor interface {
	Execute(context.Context, uuid.UUID, create.Request) (bool, error)
}
type publisher interface {
	Publish(context.Context, *kgo.Record) error
}
