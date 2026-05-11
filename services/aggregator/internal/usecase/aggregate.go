package usecase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/yagolima/developer-metrics/aggregator/internal/domain"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/queue"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/repository"
)

// CasoDeUsoAgregacaoEvento consome um evento processado e atualiza o resumo do desenvolvedor.
type CasoDeUsoAgregacaoEvento struct {
	repositorioEventos   repository.RepositorioDeEventos
	repositorioResumos repository.RepositorioDeResumos
	logger      *slog.Logger
}

func NovoCasoDeUsoAgregacaoEvento(
	repositorioEventos repository.RepositorioDeEventos,
	repositorioResumos repository.RepositorioDeResumos,
	logger *slog.Logger,
) *CasoDeUsoAgregacaoEvento {
	return &CasoDeUsoAgregacaoEvento{
		repositorioEventos:   repositorioEventos,
		repositorioResumos: repositorioResumos,
		logger:      logger,
	}
}

// Executar processa uma única mensagem SQS.
// Retorna nil → mensagem é confirmada (deletada).
// Retorna erro → mensagem permanece em processamento (irá para a DLQ após as tentativas).
func (uc *CasoDeUsoAgregacaoEvento) Executar(ctx context.Context, msg queue.Mensagem) error {
	log := uc.logger.With("message_id", msg.ID)

	var event domain.EventoProcessado
	if err := json.Unmarshal([]byte(msg.Body), &event); err != nil {
		log.WarnContext(ctx, "failed to parse processed event", "error", err)
		return fmt.Errorf("parse: %w", err)
	}

	log = log.With("event_id", event.EventID, "developer_id", event.DeveloperID)

	// Idempotência: ignora se o evento já foi persistido.
	exists, err := uc.repositorioEventos.Existe(ctx, event.EventID)
	if err != nil {
		return fmt.Errorf("idempotency check: %w", err)
	}
	if exists {
		log.InfoContext(ctx, "duplicate event, skipping")
		return nil
	}

	if err := uc.repositorioEventos.SalvarEvento(ctx, event); err != nil {
		if errors.Is(err, repository.ErrDuplicado) {
			log.InfoContext(ctx, "race: duplicate event saved by another worker, skipping")
			return nil
		}
		return fmt.Errorf("save event: %w", err)
	}

	if err := uc.repositorioResumos.AtualizarResumo(ctx, event); err != nil {
		return fmt.Errorf("update summary: %w", err)
	}

	log.InfoContext(ctx, "event aggregated",
		"metric_type", string(event.MetricType),
		"value", event.Value)

	return nil
}
