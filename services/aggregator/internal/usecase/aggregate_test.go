package usecase_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/yagolima/developer-metrics/aggregator/internal/domain"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/queue"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/repository"
	"github.com/yagolima/developer-metrics/aggregator/internal/usecase"
)

// --- mocks (dublês de teste) ---

type mockEventRepo struct {
	exists    bool
	existsErr error
	saveErr   error
	saved     []domain.EventoProcessado
}

func (m *mockEventRepo) Existe(_ context.Context, _ string) (bool, error) {
	return m.exists, m.existsErr
}
func (m *mockEventRepo) SalvarEvento(_ context.Context, e domain.EventoProcessado) error {
	if m.saveErr != nil {
		return m.saveErr
	}
	m.saved = append(m.saved, e)
	return nil
}
func (m *mockEventRepo) BuscarEventosPorDesenvolvedor(_ context.Context, _ string) ([]domain.EventoProcessado, error) {
	return m.saved, nil
}

type mockSummaryRepo struct {
	updateErr error
	updated   []domain.EventoProcessado
}

func (m *mockSummaryRepo) BuscarResumo(_ context.Context, _ string) (*domain.ResumoDesenvolvedor, error) {
	return nil, nil
}
func (m *mockSummaryRepo) AtualizarResumo(_ context.Context, e domain.EventoProcessado) error {
	if m.updateErr != nil {
		return m.updateErr
	}
	m.updated = append(m.updated, e)
	return nil
}
func (m *mockSummaryRepo) Verificar(_ context.Context) error { return nil }

// --- auxiliares ---

func newLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, nil))
}

func processedEventMsg(eventID, developerID string, mt domain.TipoMetrica, val float64) queue.Mensagem {
	e := domain.EventoProcessado{
		EventID:     eventID,
		DeveloperID: developerID,
		MetricType:  mt,
		Value:       val,
		Timestamp:   time.Now().UTC().Add(-time.Hour),
		ProcessedAt: time.Now().UTC(),
		ProcessorID: "proc-1",
	}
	b, _ := json.Marshal(e)
	return queue.Mensagem{ID: "msg-1", Body: string(b)}
}

// --- testes ---

func TestExecute_EventoNovo_SalvoEAgregado(t *testing.T) {
	er := &mockEventRepo{}
	sr := &mockSummaryRepo{}
	uc := usecase.NovoCasoDeUsoAgregacaoEvento(er, sr, newLogger())

	msg := processedEventMsg("evt-uuid-1111-1111-1111", "dev-1", domain.MetricaCommits, 5)
	if err := uc.Executar(context.Background(), msg); err != nil {
		t.Fatalf("erro inesperado: %v", err)
	}
	if len(er.saved) != 1 {
		t.Error("o evento deveria ter sido salvo")
	}
	if len(sr.updated) != 1 {
		t.Error("o resumo deveria ter sido atualizado")
	}
}

func TestExecute_EventoDuplicado_Ignorado(t *testing.T) {
	er := &mockEventRepo{exists: true}
	sr := &mockSummaryRepo{}
	uc := usecase.NovoCasoDeUsoAgregacaoEvento(er, sr, newLogger())

	msg := processedEventMsg("evt-uuid-1111-1111-1111", "dev-1", domain.MetricaCommits, 5)
	if err := uc.Executar(context.Background(), msg); err != nil {
		t.Fatalf("erro inesperado: %v", err)
	}
	if len(er.saved) != 0 {
		t.Error("evento duplicado não deveria ser salvo")
	}
	if len(sr.updated) != 0 {
		t.Error("o resumo não deveria ser atualizado para evento duplicado")
	}
}

func TestExecute_DuplicataPorConcorrencia_Ignorada(t *testing.T) {
	er := &mockEventRepo{saveErr: repository.ErrDuplicado}
	sr := &mockSummaryRepo{}
	uc := usecase.NovoCasoDeUsoAgregacaoEvento(er, sr, newLogger())

	msg := processedEventMsg("evt-uuid-1111-1111-1111", "dev-1", domain.MetricaCommits, 5)
	if err := uc.Executar(context.Background(), msg); err != nil {
		t.Fatalf("erro inesperado em duplicata por concorrência: %v", err)
	}
	if len(sr.updated) != 0 {
		t.Error("o resumo não deveria ser atualizado para duplicata por concorrência")
	}
}

func TestExecute_JSONMalformado_Erro(t *testing.T) {
	er := &mockEventRepo{}
	sr := &mockSummaryRepo{}
	uc := usecase.NovoCasoDeUsoAgregacaoEvento(er, sr, newLogger())

	msg := queue.Mensagem{ID: "bad", Body: "{bad json"}
	if err := uc.Executar(context.Background(), msg); err == nil {
		t.Fatal("era esperado erro de parse")
	}
}

func TestExecute_ErroAtualizacaoResumo_Propagado(t *testing.T) {
	er := &mockEventRepo{}
	sr := &mockSummaryRepo{updateErr: errors.New("dynamo down")}
	uc := usecase.NovoCasoDeUsoAgregacaoEvento(er, sr, newLogger())

	msg := processedEventMsg("evt-uuid-2222-2222-2222", "dev-2", domain.MetricaCommits, 3)
	if err := uc.Executar(context.Background(), msg); err == nil {
		t.Fatal("era esperado erro na atualização do resumo")
	}
}
