package config

import (
	"net/url"
	"os"
	"strings"
	"testing"
)

var keys = []string{
	"KAFKA_BROKER", "KAFKA_TOPIC", "KAFKA_CONSUMER_GROUP", "CSV_PATH",
	"LOG_LEVEL", "DATABASE_URL", "HTTP_ADDR",
}

// clearEnv unsets every setting for this test; t.Setenv restores the old values afterwards.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range keys {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.KafkaBroker != "kafka:9092" || cfg.KafkaTopic != "reviews" || cfg.LogLevel != "info" || cfg.HTTPAddr != ":8080" {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
	u, err := url.Parse(cfg.DatabaseURL)
	if err != nil {
		t.Fatalf("default database URL: %v", err)
	}
	if _, hasPassword := u.User.Password(); hasPassword {
		t.Errorf("default database URL must not contain a password: %s", cfg.DatabaseURL)
	}
}

func TestLoadFromEnvironment(t *testing.T) {
	clearEnv(t)
	t.Setenv("KAFKA_TOPIC", "other-topic")
	t.Setenv("LOG_LEVEL", "debug")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.KafkaTopic != "other-topic" || cfg.LogLevel != "debug" {
		t.Errorf("environment not applied: %+v", cfg)
	}
}

func TestLoadReportsEveryError(t *testing.T) {
	clearEnv(t)
	t.Setenv("KAFKA_TOPIC", "")
	t.Setenv("LOG_LEVEL", "loud")

	_, err := Load()
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"KAFKA_TOPIC", "LOG_LEVEL"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %s: %v", want, err)
		}
	}
}
