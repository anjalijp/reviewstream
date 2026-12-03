// Package consumer reads review events from Kafka.
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/anjalijp/reviewstream/internal/config"
	"github.com/anjalijp/reviewstream/internal/models"
)

const (
	pollTimeout   = 500 * time.Millisecond
	progressEvery = 10_000
)

// Run consumes until ctx is cancelled.
//
// Offsets are stored only after a message has been handled and then committed in the
// background, which gives at-least-once processing: a crash may replay a few messages,
// but never loses one. Downstream writes therefore need to be idempotent.
func Run(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":        cfg.KafkaBroker,
		"group.id":                 cfg.KafkaConsumerGroup,
		"auto.offset.reset":        "earliest",
		"enable.auto.commit":       true,
		"enable.auto.offset.store": false,
	})
	if err != nil {
		return fmt.Errorf("create consumer: %w", err)
	}

	if err := c.SubscribeTopics([]string{cfg.KafkaTopic}, nil); err != nil {
		c.Close()
		return fmt.Errorf("subscribe to %q: %w", cfg.KafkaTopic, err)
	}
	log.Info("consumer started", "topic", cfg.KafkaTopic, "group", cfg.KafkaConsumerGroup)

	var consumed, invalid int64
	runErr := func() error {
		for ctx.Err() == nil {
			msg, err := c.ReadMessage(pollTimeout)
			if err != nil {
				var kerr kafka.Error
				if errors.As(err, &kerr) {
					if kerr.Code() == kafka.ErrTimedOut {
						continue
					}
					if kerr.IsFatal() {
						return fmt.Errorf("fatal consumer error: %w", kerr)
					}
				}
				log.Warn("consumer error", "err", err)
				continue
			}

			if err := handle(msg, log); err != nil {
				// A message that can never be parsed would block the partition forever if we
				// retried it, so log it and move on. (A dead-letter topic would be the next step.)
				invalid++
				log.Warn("skipping invalid message",
					"partition", msg.TopicPartition.Partition,
					"offset", msg.TopicPartition.Offset,
					"err", err)
			} else {
				consumed++
				if consumed%progressEvery == 0 {
					log.Info("progress", "consumed", consumed, "invalid", invalid)
				}
			}

			if _, err := c.StoreMessage(msg); err != nil {
				log.Warn("failed to store offset", "err", err)
			}
		}
		return nil
	}()

	// Close commits the stored offsets and leaves the group cleanly, so partitions are
	// reassigned immediately instead of after the session timeout.
	if err := c.Close(); err != nil {
		log.Error("closing consumer", "err", err)
	}
	log.Info("consumer stopped", "consumed", consumed, "invalid", invalid)
	return runErr
}

func handle(msg *kafka.Message, log *slog.Logger) error {
	var review models.Review
	if err := json.Unmarshal(msg.Value, &review); err != nil {
		return fmt.Errorf("unmarshal review: %w", err)
	}
	if review.ID == "" || review.ListingID == "" {
		return errors.New("review is missing id or listing_id")
	}
	log.Debug("consumed review",
		"review_id", review.ID,
		"listing_id", review.ListingID,
		"date", review.Date,
		"partition", msg.TopicPartition.Partition,
		"offset", msg.TopicPartition.Offset)
	return nil
}
