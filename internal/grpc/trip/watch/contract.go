package watch

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/whxtelyy/template/internal/domain/trip"
	"github.com/whxtelyy/template/internal/usecase/trip/watch"
)

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=watch
type getter interface {
	Execute(context.Context, uuid.UUID) (domain.Trip, error)
}
type subscriptions interface {
	Subscribe(uuid.UUID) (*watch.Subscription, func(), error)
}
