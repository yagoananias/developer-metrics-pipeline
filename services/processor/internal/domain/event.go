package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

type TipoMetrica string

const (
	MetricaCommits           TipoMetrica = "commits"
	MetricaPullRequests      TipoMetrica = "pull_requests"
	MetricaMinutosRevisao TipoMetrica = "review_time_minutes"

	maxMinutosRevisao = 1440
)

var ErrIDEventoInvalido    = errors.New("event_id must be a valid UUID")
var ErrIDDesenvolvedorVazio  = errors.New("developer_id cannot be empty")
var ErrTipoMetricaInvalido = errors.New("metric_type must be commits, pull_requests, or review_time_minutes")
var ErrValorNegativo     = errors.New("value must be >= 0")
var ErrValorExcedeMaximo   = errors.New("value exceeds maximum for review_time_minutes (max 1440)")
var ErrTimestampFuturo   = errors.New("timestamp cannot be in the future")
var ErrTimestampAusente  = errors.New("timestamp is required")

// EventoBruto é a mensagem de entrada proveniente da fila raw-events.
type EventoBruto struct {
	EventID     string     `json:"event_id"`
	DeveloperID string     `json:"developer_id"`
	MetricType  TipoMetrica `json:"metric_type"`
	Value       float64    `json:"value"`
	Repository  string     `json:"repository"`
	Timestamp   time.Time  `json:"timestamp"`
}

// EventoProcessado é o evento enriquecido publicado na fila processed-events.
type EventoProcessado struct {
	EventID     string     `json:"event_id"`
	DeveloperID string     `json:"developer_id"`
	MetricType  TipoMetrica `json:"metric_type"`
	Value       float64    `json:"value"`
	Repository  string     `json:"repository"`
	Timestamp   time.Time  `json:"timestamp"`
	ProcessedAt time.Time  `json:"processed_at"`
	ProcessorID string     `json:"processor_id"`
}

// Validar verifica todas as regras de negócio de um EventoBruto.
func (e *EventoBruto) Validar() error {
	if _, err := uuid.Parse(e.EventID); err != nil {
		return ErrIDEventoInvalido
	}
	if e.DeveloperID == "" {
		return ErrIDDesenvolvedorVazio
	}
	switch e.MetricType {
	case MetricaCommits, MetricaPullRequests, MetricaMinutosRevisao:
	default:
		return ErrTipoMetricaInvalido
	}
	if e.Value < 0 {
		return ErrValorNegativo
	}
	if e.MetricType == MetricaMinutosRevisao && e.Value > maxMinutosRevisao {
		return ErrValorExcedeMaximo
	}
	if e.Timestamp.IsZero() {
		return ErrTimestampAusente
	}
	if e.Timestamp.After(time.Now().UTC()) {
		return ErrTimestampFuturo
	}
	return nil
}

// Enriquecer retorna um EventoProcessado com os campos de enriquecimento preenchidos.
func (e *EventoBruto) Enriquecer(idProcessador string) EventoProcessado {
	return EventoProcessado{
		EventID:     e.EventID,
		DeveloperID: e.DeveloperID,
		MetricType:  e.MetricType,
		Value:       e.Value,
		Repository:  e.Repository,
		Timestamp:   e.Timestamp,
		ProcessedAt: time.Now().UTC(),
		ProcessorID: idProcessador,
	}
}
