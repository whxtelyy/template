package config

import (
	"fmt"
	"strings"
	"time"
)

type Messaging struct {
	Brokers                                     []string
	EventsTopic, CommandsTopic, DLQTopic, Group string
	Timeout, RecoveryInterval                   time.Duration
	Workers, BatchSize, StreamBuffer            int
}

func loadMessaging() (m Messaging, err error) {
	brokers, err := requiredString("BROKER_BROKERS")
	if err != nil {
		return m, err
	}
	m.Brokers = strings.Split(brokers, ",")
	for j, broker := range m.Brokers {
		m.Brokers[j] = strings.TrimSpace(broker)
		if m.Brokers[j] == "" {
			return m, fmt.Errorf("BROKER_BROKERS contains an empty address")
		}
	}
	for name, dst := range map[string]*string{"TRIP_EVENTS_TOPIC": &m.EventsTopic, "TRIP_COMMANDS_TOPIC": &m.CommandsTopic, "TRIP_COMMANDS_DLQ_TOPIC": &m.DLQTopic, "CONSUMER_GROUP": &m.Group} {
		*dst, err = requiredString(name)
		if err != nil {
			return m, err
		}
	}
	for name, dst := range map[string]*time.Duration{"KAFKA_REQUEST_TIMEOUT": &m.Timeout, "KAFKA_RECOVERY_INTERVAL": &m.RecoveryInterval} {
		*dst, err = requiredDuration(name)
		if err != nil {
			return m, err
		}
		if *dst <= 0 {
			return m, fmt.Errorf("%s must be positive", name)
		}
	}
	for name, dst := range map[string]*int{"CONSUMER_WORKERS": &m.Workers, "CONSUMER_BATCH_SIZE": &m.BatchSize, "GRPC_STREAM_BUFFER_SIZE": &m.StreamBuffer} {
		value, err := requiredInt32(name)
		if err != nil {
			return m, err
		}
		if value <= 0 {
			return m, fmt.Errorf("%s must be positive", name)
		}
		*dst = int(value)
	}
	return m, nil
}
