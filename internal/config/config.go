// Package config loads settings from environment variables, with defaults for docker-compose.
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
	DatabaseURL        string
	HTTPAddr           string
}

func Load() (*Config, error) {
	cfg := &Config{
		KafkaBroker:        getString("KAFKA_BROKER", "kafka:9092"),
		KafkaTopic:         getString("KAFKA_TOPIC", "reviews"),
		KafkaConsumerGroup: getString("KAFKA_CONSUMER_GROUP", "review-consumer-group"),
		CSVPath:            getString("CSV_PATH", "data/sample_reviews.csv"),
		LogLevel:           getString("LOG_LEVEL", "info"),
		// No password here: the Postgres driver reads it from PGPASSWORD.
		DatabaseURL: getString("DATABASE_URL", "postgres://reviewstream@postgres:5432/reviewstream?sslmode=disable"),
		HTTPAddr:    getString("HTTP_ADDR", ":8080"),
	}
	if errs := cfg.validate(); len(errs) > 0 {
		return nil, fmt.Errorf("invalid configuration: %w", errors.Join(errs...))
	}
	return cfg, nil
}

// validate reports every problem at once.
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
	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL must not be empty"))
	}
	if c.HTTPAddr == "" {
		errs = append(errs, errors.New("HTTP_ADDR must not be empty"))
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
