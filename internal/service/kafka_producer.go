package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/shabbir/multi-currency-ledger/internal/domain"
)

type KafkaEventBus struct {
	completedWriter *kafka.Writer
	dlqWriter       *kafka.Writer
	brokers         []string
}

func NewKafkaEventBus(brokers []string, completedTopic, dlqTopic string) *KafkaEventBus {
	return &KafkaEventBus{
		brokers: brokers,
		completedWriter: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  completedTopic,
			Balancer:               &kafka.LeastBytes{},
			BatchTimeout:           5 * time.Millisecond,
			RequiredAcks:           kafka.RequireOne,
			AllowAutoTopicCreation: true,
		},
		dlqWriter: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  dlqTopic,
			Balancer:               &kafka.LeastBytes{},
			BatchTimeout:           5 * time.Millisecond,
			RequiredAcks:           kafka.RequireOne,
			AllowAutoTopicCreation: true,
		},
	}
}

// EnsureTopics creates the required Kafka/Redpanda topics if they do not already exist.
func EnsureTopics(ctx context.Context, brokers []string, topics ...string) error {
	if len(brokers) == 0 || len(topics) == 0 {
		return nil
	}

	var conn *kafka.Conn
	var err error
	dialer := &kafka.Dialer{Timeout: 5 * time.Second}
	for _, b := range brokers {
		conn, err = dialer.DialContext(ctx, "tcp", b)
		if err == nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("dial kafka broker: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("get kafka controller: %w", err)
	}
	ctrlConn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("dial kafka controller: %w", err)
	}
	defer ctrlConn.Close()

	configs := make([]kafka.TopicConfig, 0, len(topics))
	for _, t := range topics {
		configs = append(configs, kafka.TopicConfig{
			Topic:             t,
			NumPartitions:     1,
			ReplicationFactor: 1,
		})
	}
	if err := ctrlConn.CreateTopics(configs...); err != nil {
		return fmt.Errorf("create kafka topics: %w", err)
	}

	// Wait briefly until broker metadata reflects partition leadership for all created topics.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		parts, pErr := conn.ReadPartitions(topics...)
		if pErr == nil {
			seen := make(map[string]bool, len(topics))
			for _, p := range parts {
				if p.Error == nil {
					seen[p.Topic] = true
				}
			}
			allReady := true
			for _, t := range topics {
				if !seen[t] {
					allReady = false
					break
				}
			}
			if allReady {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}

func (k *KafkaEventBus) PublishCompleted(ctx context.Context, event domain.TransactionCompletedEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal completed event: %w", err)
	}
	return k.completedWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.TransactionID.String()),
		Value: payload,
		Time:  time.Now().UTC(),
	})
}

func (k *KafkaEventBus) PublishDLQ(ctx context.Context, key string, payload []byte) error {
	return k.dlqWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: payload,
		Time:  time.Now().UTC(),
	})
}

func (k *KafkaEventBus) Close() error {
	err1 := k.completedWriter.Close()
	err2 := k.dlqWriter.Close()
	if err1 != nil {
		return err1
	}
	return err2
}
