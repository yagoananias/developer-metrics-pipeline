package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/yagolima/developer-metrics/aggregator/internal/infra/queue"
)

type Manipulador interface {
	Executar(ctx context.Context, msg queue.Mensagem) error
}

type Consumidor interface {
	ReceberMensagens(ctx context.Context, urlDaFila string, maxMensagens, segundosEspera, timeoutVisibilidade int32) ([]queue.Mensagem, error)
	DeletarMensagem(ctx context.Context, urlDaFila, receiptHandle string) error
}

type PoolDeWorkers struct {
	consumidor          Consumidor
	manipulador           Manipulador
	urlDaFila          string
	quantidadeWorkers       int
	maxMensagens       int32
	segundosEspera       int32
	timeoutVisibilidade int32
	logger            *slog.Logger
}

func NovoPool(
	consumidor Consumidor,
	manipulador Manipulador,
	urlDaFila string,
	quantidadeWorkers int,
	maxMensagens, segundosEspera, timeoutVisibilidade int32,
	logger *slog.Logger,
) *PoolDeWorkers {
	return &PoolDeWorkers{
		consumidor:          consumidor,
		manipulador:           manipulador,
		urlDaFila:          urlDaFila,
		quantidadeWorkers:       quantidadeWorkers,
		maxMensagens:       maxMensagens,
		segundosEspera:       segundosEspera,
		timeoutVisibilidade: timeoutVisibilidade,
		logger:            logger,
	}
}

func (p *PoolDeWorkers) Iniciar(ctx context.Context) {
	tarefas := make(chan queue.Mensagem, p.quantidadeWorkers*2)

	var wg sync.WaitGroup
	for i := 0; i < p.quantidadeWorkers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p.trabalhar(ctx, id, tarefas)
		}(i)
	}

	p.sondar(ctx, tarefas)
	close(tarefas)
	wg.Wait()
	p.logger.Info("aggregator worker pool shut down cleanly")
}

func (p *PoolDeWorkers) sondar(ctx context.Context, tarefas chan<- queue.Mensagem) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		mensagens, err := p.consumidor.ReceberMensagens(ctx, p.urlDaFila, p.maxMensagens, p.segundosEspera, p.timeoutVisibilidade)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.logger.Error("receive messages failed", "error", err)
			time.Sleep(2 * time.Second)
			continue
		}

		for _, m := range mensagens {
			select {
			case <-ctx.Done():
				return
			case tarefas <- m:
			}
		}
	}
}

func (p *PoolDeWorkers) trabalhar(ctx context.Context, id int, tarefas <-chan queue.Mensagem) {
	log := p.logger.With("worker_id", id)
	for msg := range tarefas {
		if err := p.manipulador.Executar(ctx, msg); err != nil {
			log.Warn("message not acknowledged, will be redelivered",
				"message_id", msg.ID, "error", err)
			continue
		}
		if err := p.consumidor.DeletarMensagem(ctx, p.urlDaFila, msg.ReceiptHandle); err != nil {
			log.Error("failed to delete message", "message_id", msg.ID, "error", err)
		}
	}
}
