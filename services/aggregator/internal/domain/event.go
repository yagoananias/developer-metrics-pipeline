package domain

import "time"

type TipoMetrica string

const (
	MetricaCommits           TipoMetrica = "commits"
	MetricaPullRequests      TipoMetrica = "pull_requests"
	MetricaMinutosRevisao TipoMetrica = "review_time_minutes"
)

// EventoProcessado espelha o contrato de saída do Processor.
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

// ResumoDesenvolvedor armazena as métricas agregadas por desenvolvedor.
type ResumoDesenvolvedor struct {
	DeveloperID          string    `json:"developer_id"`
	TotalCommits         int64     `json:"total_commits"`
	TotalPullRequests    int64     `json:"total_pull_requests"`
	TotalReviewMinutes   float64   `json:"total_review_minutes"`
	ReviewEventCount     int64     `json:"review_event_count"`
	EventsProcessed      int64     `json:"events_processed"`
	LastActivity         time.Time `json:"last_activity"`
}

// MediaMinutosRevisao calcula a média de forma segura.
func (s ResumoDesenvolvedor) MediaMinutosRevisao() float64 {
	if s.ReviewEventCount == 0 {
		return 0
	}
	return s.TotalReviewMinutes / float64(s.ReviewEventCount)
}
