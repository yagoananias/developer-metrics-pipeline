package usecase_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/yagolima/developer-metrics/processor/internal/domain"
	"github.com/yagolima/developer-metrics/processor/internal/infra/queue"
	"github.com/yagolima/developer-metrics/processor/internal/usecase"
)

type mockPublisher struct {
	sent  []string
	err   error
}

func (m *mockPublisher) EnviarMensagem(_ context.Context, _, body string) error {
	if m.err != nil {
		return m.err
	}
	m.sent = append(m.sent, body)
	return nil
}

func newLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, nil))
}

func rawEventJSON(e domain.EventoBruto) string {
	b, _ := json.Marshal(e)
	return string(b)
}

func TestExecute_EventoValido_Publicado(t *testing.T) {
	pub := &mockPublisher{}
	uc := usecase.NovoCasoDeUsoProcessamentoEvento(pub, "http://queue/processed", "proc-1", newLogger())

	e := domain.EventoBruto{
		EventID:     "550e8400-e29b-41d4-a716-446655440000",
		DeveloperID: "dev-1",
		MetricType:  domain.MetricaCommits,
		Value:       3,
		Timestamp:   time.Now().UTC().Add(-time.Hour),
	}

	msg := queue.Mensagem{ID: "msg-1", Body: rawEventJSON(e)}
	if err := uc.Executar(context.Background(), msg); err != nil {
		t.Fatalf("erro inesperado: %v", err)
	}
	if len(pub.sent) != 1 {
		t.Fatalf("esperava 1 mensagem publicada, obteve %d", len(pub.sent))
	}

	var pe domain.EventoProcessado
	if err := json.Unmarshal([]byte(pub.sent[0]), &pe); err != nil {
		t.Fatal(err)
	}
	if pe.ProcessorID != "proc-1" {
		t.Errorf("ProcessorID = %q, esperado proc-1", pe.ProcessorID)
	}
	if pe.ProcessedAt.IsZero() {
		t.Error("ProcessedAt deveria estar preenchido")
	}
}

func TestExecute_EventoInvalido_NaoPublicado(t *testing.T) {
	pub := &mockPublisher{}
	uc := usecase.NovoCasoDeUsoProcessamentoEvento(pub, "http://queue/processed", "proc-1", newLogger())

	e := domain.EventoBruto{
		EventID:     "not-a-uuid",
		DeveloperID: "dev-1",
		MetricType:  domain.MetricaCommits,
		Value:       3,
		Timestamp:   time.Now().UTC().Add(-time.Hour),
	}

	msg := queue.Mensagem{ID: "msg-2", Body: rawEventJSON(e)}
	err := uc.Executar(context.Background(), msg)
	if err == nil {
		t.Fatal("era esperado erro de validação")
	}
	if len(pub.sent) != 0 {
		t.Error("evento inválido não deveria ser publicado")
	}
}

func TestExecute_JSONMalformado_Erro(t *testing.T) {
	pub := &mockPublisher{}
	uc := usecase.NovoCasoDeUsoProcessamentoEvento(pub, "http://queue/processed", "proc-1", newLogger())

	msg := queue.Mensagem{ID: "msg-3", Body: "{bad json"}
	err := uc.Executar(context.Background(), msg)
	if err == nil {
		t.Fatal("era esperado erro de parse")
	}
}

func TestExecute_ErroDoPublisher_Propagado(t *testing.T) {
	pub := &mockPublisher{err: errors.New("sqs down")}
	uc := usecase.NovoCasoDeUsoProcessamentoEvento(pub, "http://queue/processed", "proc-1", newLogger())

	e := domain.EventoBruto{
		EventID:     "550e8400-e29b-41d4-a716-446655440000",
		DeveloperID: "dev-1",
		MetricType:  domain.MetricaCommits,
		Value:       3,
		Timestamp:   time.Now().UTC().Add(-time.Hour),
	}

	msg := queue.Mensagem{ID: "msg-4", Body: rawEventJSON(e)}
	err := uc.Executar(context.Background(), msg)
	if err == nil {
		t.Fatal("era esperado erro do publicador")
	}
}
