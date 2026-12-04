package create

import (
	"context"

	uc "github.com/whxtelyy/template/internal/usecase/trip/create"
)

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=create
type usecase interface {
	Execute(context.Context, uc.Request) (uc.Result, error)
}
