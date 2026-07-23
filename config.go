package main

import (
	"log"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

type Config struct {
	AWSRegion         string
	SQSQueueURL       string
	VisibilityTimeout int32
	WaitTimeSeconds   int32
	MaxMessages       int32
	MaxConcurrent     int
}

func loadConfig() Config {
	// Load .env if present — no-op in production where vars are injected directly.
	if err := godotenv.Load(); err != nil && !os.IsNotExist(err) {
		log.Printf("warning: could not load .env file: %v", err)
	}

	return Config{
		AWSRegion:         requireEnv("AWS_REGION"),
		SQSQueueURL:       requireEnv("SQS_QUEUE_URL"),
		VisibilityTimeout: int32(envInt("SQS_VISIBILITY_TIMEOUT", 60)),
		WaitTimeSeconds:   int32(envInt("SQS_WAIT_TIME_SECONDS", 20)),
		MaxMessages:       int32(envInt("SQS_MAX_MESSAGES", 10)),
		MaxConcurrent:     envInt("SQS_MAX_CONCURRENT", 20),
	}
}

func requireEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("required environment variable %q is not set", key)
	}
	return v
}

func envInt(key string, defaultVal int) int {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Fatalf("environment variable %q must be an integer, got %q", key, v)
	}
	return n
}
