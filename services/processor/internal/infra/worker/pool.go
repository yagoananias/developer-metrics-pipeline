package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/yagolima/developer-metrics/processor/internal/infra/queue"
)

// Manipulador processa uma única mensagem. Retornar um erro não-nulo mantém a
// mensagem em processamento para que o SQS a reentregue (e eventualmente envie para a DLQ).
// Retornar nil faz com que a mensagem seja deletada (confirmada).
type Manipulador interface {
	Executar(ctx context.Context, msg queue.Mensagem) error
}

// Consumidor busca mensagens de uma fila.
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

// Iniciar inicia o pool de workers e bloqueia até que o ctx seja cancelado.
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
	p.logger.Info("worker pool shut down cleanly")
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
		err := p.executarComRetentativa(ctx, msg, log)
		if err != nil {
			// Mantém a mensagem em processamento; o SQS a reenviará → DLQ após maxReceiveCount.
			log.Warn("message not acknowledged, will be redelivered or DLQ'd",
				"message_id", msg.ID, "error", err)
			continue
		}
		if delErr := p.consumidor.DeletarMensagem(ctx, p.urlDaFila, msg.ReceiptHandle); delErr != nil {
			log.Error("failed to delete message", "message_id", msg.ID, "error", delErr)
		}
	}
}

// executarComRetentativa executa o manipulador com atraso exponencial para erros transientes de infraestrutura.
// Erros de validação são retornados imediatamente sem nova tentativa.
func (p *PoolDeWorkers) executarComRetentativa(ctx context.Context, msg queue.Mensagem, log *slog.Logger) error {
	atraso := 500 * time.Millisecond
	const maxAttempts = 3

	for tentativa := 1; tentativa <= maxAttempts; tentativa++ {
		err := p.manipulador.Executar(ctx, msg)
		if err == nil {
			return nil
		}
		if tentativa == maxAttempts {
			return err
		}
		log.Warn("manipulador error, retrying",
			"tentativa", tentativa, "backoff_ms", atraso.Milliseconds(), "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(atraso):
		}
		atraso *= 2
	}
	return nil
}
