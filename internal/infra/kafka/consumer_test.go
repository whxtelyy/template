package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"
)

func TestPartitionOrderingAndFailedAcknowledgement(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordered", true: "failed DLQ"}[fail], func(t *testing.T) {
			ctrl := gomock.NewController(t)
			client := NewMockconsumerClient(ctrl)
			process := NewMockprocessor(ctrl)
			first := &kgo.Record{Topic: commandsTopic, Partition: 0, Offset: 1}
			second := &kgo.Record{Topic: commandsTopic, Partition: 0, Offset: 2}
			independent := &kgo.Record{Topic: commandsTopic, Partition: 1, Offset: 1}
			entered, otherDone, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			processed := make(chan struct{})
			call := process.EXPECT().Process(gomock.Any(), first).DoAndReturn(func(context.Context, *kgo.Record) error {
				close(entered)
				<-release
				if fail {
					return errors.New("DLQ not acknowledged")
				}
				return nil
			})
			if !fail {
				commit := client.EXPECT().CommitRecords(gomock.Any(), first).Return(nil).After(call)
				next := process.EXPECT().Process(gomock.Any(), second).Return(nil).After(commit)
				client.EXPECT().CommitRecords(gomock.Any(), second).DoAndReturn(func(context.Context, ...*kgo.Record) error { close(processed); return nil }).After(next)
			}
			process.EXPECT().Process(gomock.Any(), independent).DoAndReturn(func(context.Context, *kgo.Record) error { <-entered; close(otherDone); return nil })
			client.EXPECT().CommitRecords(gomock.Any(), independent).Return(nil)
			client.EXPECT().PauseFetchPartitions(gomock.Any()).AnyTimes()
			client.EXPECT().ResumeFetchPartitions(gomock.Any()).AnyTimes()
			consumer := &consumerSession{client: client, processor: process, cfg: ConsumerConfig{Workers: 2, Timeout: time.Second}, logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), workCtx: context.Background(), partitions: make(map[partitionKey]*partitionWorker), slots: make(chan struct{}, 2), failed: make(chan struct{}, 1)}
			consumer.assigned(map[string][]int32{commandsTopic: {0, 1}})
			batch := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: commandsTopic, Partitions: []kgo.FetchPartition{{Partition: 0, Records: []*kgo.Record{first, second}}, {Partition: 1, Records: []*kgo.Record{independent}}}}}}}
			consumer.dispatch(batch)
			select {
			case <-otherDone:
			case <-time.After(time.Second):
				t.Fatal("partition 0 blocked partition 1")
			}
			close(release)
			if fail {
				<-consumer.failed
			} else {
				<-processed
			}
			consumer.drain()
		})
	}
}

const commandsTopic = "commands"
