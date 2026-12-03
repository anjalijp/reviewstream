// Package config loads service settings from environment variables.
//
// Every setting has a default that works with docker-compose, so the
// services start with zero configuration but can be pointed elsewhere
// (another broker, a different CSV) without a rebuild.
package config

import (
	"errors"
	"fmt"
	"os"
)

type Config struct {
	KafkaBroker        string
	KafkaTopic         string
	KafkaConsumerGroup string
	CSVPath            string
	LogLevel           string
}

// Load reads the configuration from the environment and validates it.
func Load() (*Config, error) {
	cfg := &Config{
		KafkaBroker:        getString("KAFKA_BROKER", "kafka:9092"),
		KafkaTopic:         getString("KAFKA_TOPIC", "reviews"),
		KafkaConsumerGroup: getString("KAFKA_CONSUMER_GROUP", "review-consumer-group"),
		CSVPath:            getString("CSV_PATH", "data/sample_reviews.csv"),
		LogLevel:           getString("LOG_LEVEL", "info"),
	}
	if errs := cfg.validate(); len(errs) > 0 {
		return nil, fmt.Errorf("invalid configuration: %w", errors.Join(errs...))
	}
	return cfg, nil
}

// validate reports every problem at once, so a misconfigured service
// can be fixed in one go instead of one error per restart.
func (c *Config) validate() []error {
	var errs []error
	if c.KafkaBroker == "" {
		errs = append(errs, errors.New("KAFKA_BROKER must not be empty"))
	}
	if c.KafkaTopic == "" {
		errs = append(errs, errors.New("KAFKA_TOPIC must not be empty"))
	}
	if c.KafkaConsumerGroup == "" {
		errs = append(errs, errors.New("KAFKA_CONSUMER_GROUP must not be empty"))
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("LOG_LEVEL must be one of debug|info|warn|error, got %q", c.LogLevel))
	}
	return errs
}

func getString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}
