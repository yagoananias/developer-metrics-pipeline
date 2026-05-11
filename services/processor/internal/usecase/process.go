package usecase

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/yagolima/developer-metrics/processor/internal/domain"
	"github.com/yagolima/developer-metrics/processor/internal/infra/queue"
)

// Publicador envia uma mensagem para uma fila.
type Publicador interface {
	EnviarMensagem(ctx context.Context, urlDaFila, body string) error
}

// CasoDeUsoProcessamentoEvento valida, enriquece e roteia um evento bruto.
type CasoDeUsoProcessamentoEvento struct {
	publicador          Publicador
	urlFilaProcessados  string
	idProcessador        string
	logger             *slog.Logger
}

func NovoCasoDeUsoProcessamentoEvento(publicador Publicador, urlFilaProcessados, idProcessador string, logger *slog.Logger) *CasoDeUsoProcessamentoEvento {
	return &CasoDeUsoProcessamentoEvento{
		publicador:         publicador,
		urlFilaProcessados: urlFilaProcessados,
		idProcessador:       idProcessador,
		logger:            logger,
	}
}

// Executar processa uma única mensagem bruta. Retorna erro apenas em falhas de infraestrutura.
// Falhas de validação são registradas e a mensagem é deixada para expirar na DLQ.
func (uc *CasoDeUsoProcessamentoEvento) Executar(ctx context.Context, msg queue.Mensagem) error {
	log := uc.logger.With("message_id", msg.ID)

	var raw domain.EventoBruto
	if err := json.Unmarshal([]byte(msg.Body), &raw); err != nil {
		log.WarnContext(ctx, "failed to parse raw event, routing to DLQ via visibility expiry",
			"error", err.Error())
		return fmt.Errorf("parse: %w", err)
	}

	log = log.With("event_id", raw.EventID, "developer_id", raw.DeveloperID)

	if err := raw.Validar(); err != nil {
		log.WarnContext(ctx, "event validation failed, routing to DLQ",
			"validation_error", err.Error())
		// Retorna o erro para que o worker NÃO delete a mensagem — o SQS irá retentar e
		// eventualmente movê-la para a DLQ após exceder o maxReceiveCount.
		return fmt.Errorf("validation: %w", err)
	}

	processed := raw.Enriquecer(uc.idProcessador)

	body, err := json.Marshal(processed)
	if err != nil {
		return fmt.Errorf("marshal processed event: %w", err)
	}

	if err := uc.publicador.EnviarMensagem(ctx, uc.urlFilaProcessados, string(body)); err != nil {
		return fmt.Errorf("publish processed event: %w", err)
	}

	log.InfoContext(ctx, "event processed and published",
		"metric_type", string(raw.MetricType),
		"value", raw.Value,
		"processor_id", uc.idProcessador)

	return nil
}
