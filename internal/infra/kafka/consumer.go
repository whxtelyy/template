package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
)

type ConsumerConfig struct {
	Brokers                   []string
	Topic, Group              string
	Workers, BatchSize        int
	Timeout, RecoveryInterval time.Duration
}

type (
	partitionKey struct {
		topic     string
		partition int32
	}
	partitionWorker struct {
		ctx     context.Context
		cancel  context.CancelFunc
		stop    chan struct{}
		done    chan struct{}
		batches chan []*kgo.Record
	}
)

// Consumer supervises complete client sessions. A session is never reused after
// LeaveGroup: franz-go 1.20.4 permanently cancels that client's group context.
type Consumer struct {
	cfg          ConsumerConfig
	processor    processor
	logger       *slog.Logger
	workCtx      context.Context
	stop, force  context.CancelFunc
	done         chan struct{}
	registration metric.Registration
}

type consumerSession struct {
	parent     context.Context
	client     consumerClient
	processor  processor
	cfg        ConsumerConfig
	logger     *slog.Logger
	workCtx    context.Context
	cancel     context.CancelFunc
	mu         sync.Mutex
	partitions map[partitionKey]*partitionWorker
	slots      chan struct{}
	failed     chan struct{}
}

func NewConsumer(ctx context.Context, cfg ConsumerConfig, processor processor, adminClient *kgo.Client, meter metric.Meter, logger *slog.Logger) (*Consumer, error) {
	if cfg.Workers <= 0 || cfg.BatchSize <= 0 || cfg.Timeout <= 0 || cfg.RecoveryInterval <= 0 {
		return nil, fmt.Errorf("invalid Kafka consumer limits")
	}
	workCtx, force := context.WithCancel(context.WithoutCancel(ctx))
	pollCtx, stop := context.WithCancel(workCtx)
	c := &Consumer{cfg: cfg, processor: processor, logger: logger, workCtx: workCtx, stop: stop, force: force, done: make(chan struct{})}
	session, err := newSession(workCtx, cfg, processor, logger)
	if err != nil {
		stop()
		force()
		return nil, err
	}
	c.registration, err = registerLag(cfg, adminClient, meter)
	if err != nil {
		session.close(false)
		stop()
		force()
		return nil, err
	}
	go c.run(pollCtx, session)
	return c, nil
}

func newSession(parent context.Context, cfg ConsumerConfig, processor processor, logger *slog.Logger) (*consumerSession, error) {
	workCtx, cancel := context.WithCancel(parent)
	s := &consumerSession{parent: parent, processor: processor, cfg: cfg, logger: logger, workCtx: workCtx, cancel: cancel, partitions: make(map[partitionKey]*partitionWorker), slots: make(chan struct{}, cfg.Workers), failed: make(chan struct{}, 1)}
	client, err := kgo.NewClient(kgo.WithContext(parent), kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumerGroup(cfg.Group), kgo.ConsumeTopics(cfg.Topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.RequestTimeoutOverhead(cfg.Timeout), kgo.RebalanceTimeout(3*cfg.Timeout),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) { s.assigned(parts) }),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) { s.revoked(parts) }),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) { s.revoked(parts) }))
	if err != nil {
		cancel()
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	s.client = client
	return s, nil
}

func (c *Consumer) run(pollCtx context.Context, session *consumerSession) {
	defer close(c.done)
	c.logger.InfoContext(c.workCtx, "Kafka consumer started")
	defer c.logger.InfoContext(c.workCtx, "Kafka consumer stopped")
	for {
		failed := session.run(pollCtx)
		session.close(failed)
		if !failed || pollCtx.Err() != nil {
			return
		}
		c.logger.WarnContext(c.workCtx, "Kafka consumer session restarting")
		timer := time.NewTimer(c.cfg.RecoveryInterval)
		select {
		case <-timer.C:
		case <-pollCtx.Done():
			timer.Stop()
			return
		}
		var err error
		session, err = newSession(c.workCtx, c.cfg, c.processor, c.logger)
		if err != nil {
			c.logger.ErrorContext(c.workCtx, "Kafka consumer session creation failed", "error", err)
			return
		}
	}
}

func (s *consumerSession) close(failed bool) {
	if failed {
		s.cancel()
	}
	s.drain()
	s.client.AllowRebalance()
	ctx, cancel := context.WithTimeout(s.parent, 3*s.cfg.Timeout)
	if err := s.client.LeaveGroupContext(ctx); err != nil && !errors.Is(err, context.Canceled) {
		s.logger.WarnContext(s.workCtx, "Kafka leave group failed", "error", err)
	}
	cancel()
	s.client.CloseAllowingRebalance()
	s.cancel()
}

func (c *consumerSession) assigned(parts map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, partitions := range parts {
		for _, partition := range partitions {
			key := partitionKey{topic, partition}
			if c.partitions[key] != nil {
				continue
			}
			ctx, cancel := context.WithCancel(c.workCtx)
			p := &partitionWorker{ctx: ctx, cancel: cancel, stop: make(chan struct{}), done: make(chan struct{}), batches: make(chan []*kgo.Record, 1)}
			c.partitions[key] = p
			go c.work(key, p)
		}
	}
	c.client.ResumeFetchPartitions(parts)
}

func (c *consumerSession) revoked(parts map[string][]int32) {
	c.mu.Lock()
	var revoked []*partitionWorker
	for topic, partitions := range parts {
		for _, partition := range partitions {
			key := partitionKey{topic, partition}
			if p := c.partitions[key]; p != nil {
				p.cancel()
				revoked = append(revoked, p)
				delete(c.partitions, key)
			}
		}
	}
	c.mu.Unlock()
	// Cancellation rolls back in-flight DB work, or leaves an already committed
	// command unacknowledged. Inbox makes redelivery safe in both cases. No worker
	// from the old assignment may commit after this callback returns.
	for _, p := range revoked {
		<-p.done
	}
}

func (c *consumerSession) dispatch(fetched kgo.Fetches) {
	fetched.EachPartition(func(part kgo.FetchTopicPartition) {
		if len(part.Records) == 0 {
			return
		}
		c.mu.Lock()
		p := c.partitions[partitionKey{part.Topic, part.Partition}]
		c.mu.Unlock()
		if p == nil {
			return
		}
		c.client.PauseFetchPartitions(map[string][]int32{part.Topic: {part.Partition}})
		select {
		case p.batches <- part.Records:
		case <-p.ctx.Done():
		}
	})
}

func (c *consumerSession) work(key partitionKey, p *partitionWorker) {
	defer close(p.done)
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		select {
		case <-p.ctx.Done():
			return
		case <-p.stop:
			return
		case records := <-p.batches:
			for _, record := range records {
				select {
				case <-p.stop:
					return
				default:
				}
				if err := c.process(p.ctx, record); err != nil {
					if p.ctx.Err() == nil {
						c.logger.ErrorContext(p.ctx, "Kafka partition left unacknowledged", "partition", record.Partition, "offset", record.Offset, "error", err)
						select {
						case c.failed <- struct{}{}:
						default:
						}
					}
					return
				}
			}
			if p.ctx.Err() == nil {
				c.client.ResumeFetchPartitions(map[string][]int32{key.topic: {key.partition}})
			}
		}
	}
}

func (c *consumerSession) process(ctx context.Context, record *kgo.Record) error {
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-c.slots }()
	callCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	err := c.processor.Process(callCtx, record)
	cancel()
	if err != nil {
		return err
	}
	commitCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	return c.client.CommitRecords(commitCtx, record)
}

func (c *consumerSession) run(pollCtx context.Context) bool {
	for pollCtx.Err() == nil {
		ctx, cancel := context.WithTimeout(pollCtx, c.cfg.RecoveryInterval)
		fetched := c.client.PollRecords(ctx, c.cfg.BatchSize)
		cancel()
		for _, e := range fetched.Errors() {
			if pollCtx.Err() == nil && !errors.Is(e.Err, context.DeadlineExceeded) {
				c.logger.WarnContext(c.workCtx, "Kafka fetch unavailable", "error", e.Err)
			}
		}
		c.dispatch(fetched)
		c.client.AllowRebalance()
		select {
		case <-c.failed:
			return true
		default:
		}
	}
	return false
}

func (c *consumerSession) drain() {
	c.mu.Lock()
	workers := make([]*partitionWorker, 0, len(c.partitions))
	for _, p := range c.partitions {
		close(p.stop)
		workers = append(workers, p)
	}
	c.mu.Unlock()
	for _, p := range workers {
		<-p.done
	}
}

func (c *Consumer) Shutdown(ctx context.Context) error {
	c.stop()
	select {
	case <-c.done:
	case <-ctx.Done():
		c.force()
		return ctx.Err()
	}
	c.force()
	return c.registration.Unregister()
}
func (c *Consumer) StopIntake() { c.stop() }
