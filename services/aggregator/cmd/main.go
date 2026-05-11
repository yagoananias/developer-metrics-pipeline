package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yagolima/developer-metrics/aggregator/internal/infra/api"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/config"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/queue"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/repository"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/worker"
	"github.com/yagolima/developer-metrics/aggregator/internal/usecase"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg := config.Carregar()
	logger.Info("starting aggregator", "port", cfg.HTTPPort, "workers", cfg.WorkerCount)

	clienteSQS, err := queue.NovoClienteSQS(cfg)
	if err != nil {
		logger.Error("failed to create SQS client", "error", err)
		os.Exit(1)
	}

	repositorioEventos, err := repository.NovoRepositorioDeEventos(cfg)
	if err != nil {
		logger.Error("failed to create event repository", "error", err)
		os.Exit(1)
	}

	repositorioResumos, err := repository.NovoRepositorioDeResumos(cfg)
	if err != nil {
		logger.Error("failed to create summary repository", "error", err)
		os.Exit(1)
	}

	urlProcessados, err := resolverURLDaFila(clienteSQS, cfg.ProcessedEventsQueue, logger)
	if err != nil {
		os.Exit(1)
	}

	uc := usecase.NovoCasoDeUsoAgregacaoEvento(repositorioEventos, repositorioResumos, logger)
	pool := worker.NovoPool(
		clienteSQS,
		uc,
		urlProcessados,
		cfg.WorkerCount,
		cfg.MaxMessages,
		cfg.WaitTimeSeconds,
		cfg.VisibilityTimeout,
		logger,
	)

	manipulador := api.NovoHandler(repositorioEventos, repositorioResumos, clienteSQS)
	servidor := &http.Server{
		Addr:    ":" + cfg.HTTPPort,
		Handler: manipulador.Roteador(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sinal := make(chan os.Signal, 1)
		signal.Notify(sinal, syscall.SIGINT, syscall.SIGTERM)
		<-sinal
		logger.Info("shutdown signal received")
		cancel()

		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		if err := servidor.Shutdown(shutCtx); err != nil {
			logger.Error("HTTP server shutdown error", "error", err)
		}
	}()

	go func() {
		logger.Info("HTTP server listening", "addr", servidor.Addr)
		if err := servidor.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server error", "error", err)
			cancel()
		}
	}()

	pool.Iniciar(ctx)
	logger.Info("aggregator exited")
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
