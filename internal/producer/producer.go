// Package producer replays a CSV of Airbnb reviews into Kafka as a stream of events.
package producer

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/anjalijp/reviewstream/internal/config"
	"github.com/anjalijp/reviewstream/internal/models"
)

const (
	progressEvery = 10_000
	flushTimeout  = 30 * time.Second
)

// Run reads the CSV and produces one message per review. It returns when the file is
// exhausted or ctx is cancelled, after flushing everything already handed to Kafka.
// The topic itself is created by the kafka-init service in docker-compose.yaml.
func Run(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	f, err := os.Open(cfg.CSVPath)
	if err != nil {
		return fmt.Errorf("open csv: %w", err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.FieldsPerRecord = -1 // validate column count per row ourselves, so one bad row doesn't stop the run
	header, err := reader.Read()
	if err != nil {
		return fmt.Errorf("read csv header: %w", err)
	}
	if err := models.ValidateHeader(header); err != nil {
		return err
	}

	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": cfg.KafkaBroker,
		// Idempotence implies acks=all and stops broker-side duplicates when the client retries.
		"enable.idempotence": true,
	})
	if err != nil {
		return fmt.Errorf("create producer: %w", err)
	}

	// Produce() is asynchronous: success or failure is only known when the delivery
	// report arrives on Events(). Count them so the run can report real results.
	var delivered, failed atomic.Int64
	reportsDone := make(chan struct{})
	go func() {
		defer close(reportsDone)
		for ev := range p.Events() {
			switch e := ev.(type) {
			case *kafka.Message:
				if e.TopicPartition.Error != nil {
					failed.Add(1)
					log.Error("delivery failed", "key", string(e.Key), "err", e.TopicPartition.Error)
				} else {
					delivered.Add(1)
				}
			case kafka.Error:
				log.Error("kafka client error", "code", e.Code().String(), "err", e)
			}
		}
	}()

	start := time.Now()
	var sent, skipped int64
	runErr := func() error {
		for {
			if ctx.Err() != nil {
				log.Info("shutdown requested, stopping early")
				return nil
			}

			record, err := reader.Read()
			if errors.Is(err, io.EOF) {
				return nil
			}
			var parseErr *csv.ParseError
			if errors.As(err, &parseErr) {
				skipped++
				log.Warn("skipping malformed csv row", "line", parseErr.Line, "err", parseErr.Err)
				continue
			}
			if err != nil {
				return fmt.Errorf("read csv: %w", err)
			}

			review, err := models.ReviewFromRecord(record)
			if err != nil {
				line, _ := reader.FieldPos(0)
				skipped++
				log.Warn("skipping invalid review", "line", line, "err", err)
				continue
			}

			value, err := json.Marshal(review)
			if err != nil {
				return fmt.Errorf("marshal review %s: %w", review.ID, err)
			}

			// Keying by listing_id sends all reviews of a listing to the same partition,
			// so they are consumed in order for that listing.
			msg := &kafka.Message{
				TopicPartition: kafka.TopicPartition{Topic: &cfg.KafkaTopic, Partition: kafka.PartitionAny},
				Key:            []byte(review.ListingID),
				Value:          value,
			}
			if err := produce(ctx, p, msg); err != nil {
				return err
			}

			sent++
			if sent%progressEvery == 0 {
				log.Info("progress", "sent", sent, "delivered", delivered.Load(), "failed", failed.Load())
			}
		}
	}()

	remaining := p.Flush(int(flushTimeout.Milliseconds()))
	p.Close()
	<-reportsDone

	log.Info("producer finished",
		"sent", sent,
		"delivered", delivered.Load(),
		"failed", failed.Load(),
		"skipped_rows", skipped,
		"undelivered_after_flush", remaining,
		"duration", time.Since(start).Round(time.Millisecond).String(),
	)

	if runErr != nil {
		return runErr
	}
	if n := failed.Load(); n > 0 || remaining > 0 {
		return fmt.Errorf("%d messages failed and %d were still queued at shutdown", n, remaining)
	}
	return nil
}

// produce hands a message to the client. If the local queue is full it waits for
// in-flight messages to drain instead of dropping the message.
func produce(ctx context.Context, p *kafka.Producer, msg *kafka.Message) error {
	for {
		err := p.Produce(msg, nil)
		if err == nil {
			return nil
		}
		var kerr kafka.Error
		if !errors.As(err, &kerr) || kerr.Code() != kafka.ErrQueueFull {
			return fmt.Errorf("produce: %w", err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p.Flush(100)
	}
}
