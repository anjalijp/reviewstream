// Package consumer reads review events from Kafka and writes them to the database.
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
	writeTimeout  = 5 * time.Second
	progressEvery = 10_000
)

// ReviewWriter is where consumed reviews are written.
type ReviewWriter interface {
	UpsertReview(ctx context.Context, r models.Review) error
}

// Run consumes until ctx is cancelled. Offsets are stored only after a successful
// write (at-least-once), so writes must be idempotent. A failed write stops the
// consumer, and the message is re-read after the restart.
func Run(ctx context.Context, cfg *config.Config, log *slog.Logger, w ReviewWriter) error {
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

			review, err := decode(msg)
			if err != nil {
				// Unparseable: skip it, or it would block the partition forever.
				invalid++
				log.Warn("skipping invalid message",
					"partition", msg.TopicPartition.Partition,
					"offset", msg.TopicPartition.Offset,
					"err", err)
			} else {
				// Database error: keep the offset unstored and exit, so the message is re-read.
				wctx, cancel := context.WithTimeout(ctx, writeTimeout)
				err := w.UpsertReview(wctx, review)
				cancel()
				if err != nil {
					if ctx.Err() != nil {
						return nil // shutting down
					}
					return fmt.Errorf("write review %d: %w", review.ID, err)
				}
				consumed++
				log.Debug("stored review",
					"review_id", review.ID,
					"listing_id", review.ListingID,
					"partition", msg.TopicPartition.Partition,
					"offset", msg.TopicPartition.Offset)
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

	// Close commits stored offsets and leaves the group cleanly.
	if err := c.Close(); err != nil {
		log.Error("closing consumer", "err", err)
	}
	log.Info("consumer stopped", "consumed", consumed, "invalid", invalid)
	return runErr
}

func decode(msg *kafka.Message) (models.Review, error) {
	var review models.Review
	if err := json.Unmarshal(msg.Value, &review); err != nil {
		return models.Review{}, fmt.Errorf("unmarshal review: %w", err)
	}
	if err := review.Validate(); err != nil {
		return models.Review{}, err
	}
	return review, nil
}
