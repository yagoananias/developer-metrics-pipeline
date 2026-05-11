package config

import (
	"os"
	"strconv"
)

type Configuracao struct {
	AWSEndpoint          string
	AWSRegion            string
	AWSAccessKeyID       string
	AWSSecretAccessKey   string
	ProcessedEventsQueue string
	EventsTable          string
	DeveloperSummaryTable string
	WorkerCount          int
	VisibilityTimeout    int32
	WaitTimeSeconds      int32
	MaxMessages          int32
	HTTPPort             string
}

func Carregar() Configuracao {
	return Configuracao{
		AWSEndpoint:           obterEnv("AWS_ENDPOINT_URL", "http://localstack:4566"),
		AWSRegion:             obterEnv("AWS_REGION", "us-east-1"),
		AWSAccessKeyID:        obterEnv("AWS_ACCESS_KEY_ID", "test"),
		AWSSecretAccessKey:    obterEnv("AWS_SECRET_ACCESS_KEY", "test"),
		ProcessedEventsQueue:  obterEnv("PROCESSED_EVENTS_QUEUE", "processed-events"),
		EventsTable:           obterEnv("EVENTS_TABLE", "events"),
		DeveloperSummaryTable: obterEnv("DEVELOPER_SUMMARY_TABLE", "developer_summary"),
		WorkerCount:           obterEnvInt("WORKER_COUNT", 5),
		VisibilityTimeout:     int32(obterEnvInt("VISIBILITY_TIMEOUT", 30)),
		WaitTimeSeconds:       int32(obterEnvInt("WAIT_TIME_SECONDS", 20)),
		MaxMessages:           int32(obterEnvInt("MAX_MESSAGES", 10)),
		HTTPPort:              obterEnv("HTTP_PORT", "8080"),
	}
}

func obterEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func obterEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return fallback
}
