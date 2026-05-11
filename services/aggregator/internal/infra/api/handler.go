package api

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/repository"
)

type verificadorSaude interface {
	Verificar(ctx context.Context) error
}

type Manipulador struct {
	repositorioEventos   repository.RepositorioDeEventos
	repositorioResumos repository.RepositorioDeResumos
	verificadorSQS   verificadorSaude
}

func NovoHandler(
	repositorioEventos repository.RepositorioDeEventos,
	repositorioResumos repository.RepositorioDeResumos,
	verificadorSQS verificadorSaude,
) *Manipulador {
	return &Manipulador{repositorioEventos: repositorioEventos, repositorioResumos: repositorioResumos, verificadorSQS: verificadorSQS}
}

func (h *Manipulador) Roteador() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)

	r.Get("/health", h.saude)
	r.Get("/metrics/{developer_id}", h.buscarEventos)
	r.Get("/metrics/{developer_id}/summary", h.buscarResumo)
	return r
}

func (h *Manipulador) saude(w http.ResponseWriter, r *http.Request) {
	type status struct {
		Status   string `json:"status"`
		DynamoDB string `json:"dynamodb"`
		SQS      string `json:"sqs"`
	}

	s := status{Status: "ok", DynamoDB: "ok", SQS: "ok"}
	code := http.StatusOK

	if err := h.repositorioResumos.Verificar(r.Context()); err != nil {
		s.DynamoDB = "error: " + err.Error()
		s.Status = "degraded"
		code = http.StatusServiceUnavailable
	}
	if err := h.verificadorSQS.Verificar(r.Context()); err != nil {
		s.SQS = "error: " + err.Error()
		s.Status = "degraded"
		code = http.StatusServiceUnavailable
	}

	escreverJSON(w, code, s)
}

func (h *Manipulador) buscarEventos(w http.ResponseWriter, r *http.Request) {
	developerID := chi.URLParam(r, "developer_id")
	events, err := h.repositorioEventos.BuscarEventosPorDesenvolvedor(r.Context(), developerID)
	if err != nil {
		escreverErro(w, http.StatusInternalServerError, err.Error())
		return
	}
	escreverJSON(w, http.StatusOK, events)
}

func (h *Manipulador) buscarResumo(w http.ResponseWriter, r *http.Request) {
	developerID := chi.URLParam(r, "developer_id")
	summary, err := h.repositorioResumos.BuscarResumo(r.Context(), developerID)
	if err != nil {
		escreverErro(w, http.StatusInternalServerError, err.Error())
		return
	}
	if summary == nil {
		escreverErro(w, http.StatusNotFound, "developer not found")
		return
	}

	type response struct {
		DeveloperID          string  `json:"developer_id"`
		TotalCommits         int64   `json:"total_commits"`
		TotalPullRequests    int64   `json:"total_pull_requests"`
		AvgReviewTimeMinutes float64 `json:"avg_review_time_minutes"`
		EventsProcessed      int64   `json:"events_processed"`
		LastActivity         string  `json:"last_activity"`
	}

	escreverJSON(w, http.StatusOK, response{
		DeveloperID:          summary.DeveloperID,
		TotalCommits:         summary.TotalCommits,
		TotalPullRequests:    summary.TotalPullRequests,
		AvgReviewTimeMinutes: summary.MediaMinutosRevisao(),
		EventsProcessed:      summary.EventsProcessed,
		LastActivity:         summary.LastActivity.Format("2006-01-02T15:04:05Z"),
	})
}

func escreverJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func escreverErro(w http.ResponseWriter, code int, msg string) {
	escreverJSON(w, code, map[string]string{"error": msg})
}

