package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
)

func registerLag(cfg ConsumerConfig, client *kgo.Client, meter metric.Meter) (metric.Registration, error) {
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag")
	if err != nil {
		return nil, err
	}
	admin := kadm.NewClient(client)
	return meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		defer cancel()
		groups, err := admin.Lag(ctx, cfg.Group)
		if err != nil {
			return err
		}
		group, ok := groups[cfg.Group]
		if !ok {
			return nil
		}
		if err := group.Error(); err != nil {
			return err
		}
		var lag int64
		for _, part := range group.Lag[cfg.Topic] {
			if part.Err != nil {
				return part.Err
			}
			lag += part.Lag
		}
		o.ObserveInt64(gauge, lag)
		return nil
	}, gauge)
}
