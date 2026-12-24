package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=kafka
type producer interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}
type processor interface {
	Process(context.Context, *kgo.Record) error
}

type consumerClient interface {
	PollRecords(context.Context, int) kgo.Fetches
	CommitRecords(context.Context, ...*kgo.Record) error
	AllowRebalance()
	LeaveGroupContext(context.Context) error
	CloseAllowingRebalance()
	PauseFetchPartitions(map[string][]int32) map[string][]int32
	ResumeFetchPartitions(map[string][]int32)
}
