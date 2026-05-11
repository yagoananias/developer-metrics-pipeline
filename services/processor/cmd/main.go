package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yagolima/developer-metrics/processor/internal/infra/config"
	"github.com/yagolima/developer-metrics/processor/internal/infra/queue"
	"github.com/yagolima/developer-metrics/processor/internal/infra/worker"
	"github.com/yagolima/developer-metrics/processor/internal/usecase"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg := config.Carregar()
	logger.Info("starting processor", "processor_id", cfg.ProcessorID, "workers", cfg.WorkerCount)

	clienteSQS, err := queue.NovoClienteSQS(cfg)
	if err != nil {
		logger.Error("failed to create SQS client", "error", err)
		os.Exit(1)
	}

	urlBruta, err := resolverURLDaFila(clienteSQS, cfg.RawEventsQueue, logger)
	if err != nil {
		os.Exit(1)
	}
	urlProcessados, err := resolverURLDaFila(clienteSQS, cfg.ProcessedEventsQueue, logger)
	if err != nil {
		os.Exit(1)
	}

	uc := usecase.NovoCasoDeUsoProcessamentoEvento(clienteSQS, urlProcessados, cfg.ProcessorID, logger)
	pool := worker.NovoPool(
		clienteSQS,
		uc,
		urlBruta,
		cfg.WorkerCount,
		cfg.MaxMessages,
		cfg.WaitTimeSeconds,
		cfg.VisibilityTimeout,
		logger,
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sinal := make(chan os.Signal, 1)
		signal.Notify(sinal, syscall.SIGINT, syscall.SIGTERM)
		<-sinal
		logger.Info("shutdown signal received, draining workers...")
		cancel()
	}()

	pool.Iniciar(ctx)
	logger.Info("processor exited")
}

func resolverURLDaFila(client queue.SQSClient, name string, logger *slog.Logger) (string, error) {
	const tentativas = 10
	for i := 0; i < tentativas; i++ {
		url, err := client.ObterURLDaFila(context.Background(), name)
		if err == nil {
			logger.Info("resolved queue URL", "queue", name, "url", url)
			return url, nil
		}
		logger.Warn("queue not ready, retrying...", "queue", name, "tentativa", i+1, "error", err)
		time.Sleep(3 * time.Second)
	}
	logger.Error("could not resolve queue URL", "queue", name)
	return "", os.ErrNotExist
}
