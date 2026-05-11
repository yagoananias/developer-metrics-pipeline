package domain_test

import (
	"testing"
	"time"

	"github.com/yagolima/developer-metrics/processor/internal/domain"
)

func validEvent() domain.EventoBruto {
	return domain.EventoBruto{
		EventID:     "550e8400-e29b-41d4-a716-446655440000",
		DeveloperID: "dev-123",
		MetricType:  domain.MetricaCommits,
		Value:       5,
		Repository:  "org/repo",
		Timestamp:   time.Now().UTC().Add(-1 * time.Hour),
	}
}

func TestValidate_Valid(t *testing.T) {
	e := validEvent()
	if err := e.Validar(); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestValidate_InvalidUUID(t *testing.T) {
	e := validEvent()
	e.EventID = "not-a-uuid"
	if err := e.Validar(); err != domain.ErrIDEventoInvalido {
		t.Fatalf("expected ErrIDEventoInvalido, got %v", err)
	}
}

func TestValidate_EmptyDeveloperID(t *testing.T) {
	e := validEvent()
	e.DeveloperID = ""
	if err := e.Validar(); err != domain.ErrIDDesenvolvedorVazio {
		t.Fatalf("expected ErrIDDesenvolvedorVazio, got %v", err)
	}
}

func TestValidate_InvalidMetricType(t *testing.T) {
	e := validEvent()
	e.MetricType = "invalid"
	if err := e.Validar(); err != domain.ErrTipoMetricaInvalido {
		t.Fatalf("expected ErrTipoMetricaInvalido, got %v", err)
	}
}

func TestValidate_NegativeValue(t *testing.T) {
	e := validEvent()
	e.Value = -1
	if err := e.Validar(); err != domain.ErrValorNegativo {
		t.Fatalf("expected ErrValorNegativo, got %v", err)
	}
}

func TestValidate_ReviewTimeExceedsMax(t *testing.T) {
	e := validEvent()
	e.MetricType = domain.MetricaMinutosRevisao
	e.Value = 1441
	if err := e.Validar(); err != domain.ErrValorExcedeMaximo {
		t.Fatalf("expected ErrValorExcedeMaximo, got %v", err)
	}
}

func TestValidate_ReviewTimeAtMax(t *testing.T) {
	e := validEvent()
	e.MetricType = domain.MetricaMinutosRevisao
	e.Value = 1440
	if err := e.Validar(); err != nil {
		t.Fatalf("expected no error at max, got %v", err)
	}
}

func TestValidate_FutureTimestamp(t *testing.T) {
	e := validEvent()
	e.Timestamp = time.Now().UTC().Add(1 * time.Hour)
	if err := e.Validar(); err != domain.ErrTimestampFuturo {
		t.Fatalf("expected ErrTimestampFuturo, got %v", err)
	}
}

func TestValidate_ZeroTimestamp(t *testing.T) {
	e := validEvent()
	e.Timestamp = time.Time{}
	if err := e.Validar(); err != domain.ErrTimestampAusente {
		t.Fatalf("expected ErrTimestampAusente, got %v", err)
	}
}

func TestEnrich(t *testing.T) {
	e := validEvent()
	before := time.Now().UTC()
	pe := e.Enriquecer("proc-1")
	after := time.Now().UTC()

	if pe.EventID != e.EventID {
		t.Errorf("EventID mismatch")
	}
	if pe.ProcessorID != "proc-1" {
		t.Errorf("ProcessorID mismatch")
	}
	if pe.ProcessedAt.Before(before) || pe.ProcessedAt.After(after) {
		t.Errorf("ProcessedAt out of range")
	}
}
