package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/yagolima/developer-metrics/aggregator/internal/domain"
	"github.com/yagolima/developer-metrics/aggregator/internal/infra/config"
)

// RepositorioDeEventos persiste eventos processados e verifica idempotência.
type RepositorioDeEventos interface {
	Existe(ctx context.Context, eventID string) (bool, error)
	SalvarEvento(ctx context.Context, event domain.EventoProcessado) error
	BuscarEventosPorDesenvolvedor(ctx context.Context, developerID string) ([]domain.EventoProcessado, error)
}

// RepositorioDeResumos persiste e recupera os resumos dos desenvolvedores.
type RepositorioDeResumos interface {
	BuscarResumo(ctx context.Context, developerID string) (*domain.ResumoDesenvolvedor, error)
	AtualizarResumo(ctx context.Context, event domain.EventoProcessado) error
	Verificar(ctx context.Context) error
}

type repositorioDynamoEventos struct {
	client *dynamodb.Client
	table  string
}

type repositorioDynamoResumos struct {
	client *dynamodb.Client
	table  string
}

func novoClienteDynamo(cfg config.Configuracao) (*dynamodb.Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion(cfg.AWSRegion),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AWSAccessKeyID, cfg.AWSSecretAccessKey, ""),
		),
	)
	if err != nil {
		return nil, err
	}
	client := dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(cfg.AWSEndpoint)
	})
	return client, nil
}

func NovoRepositorioDeEventos(cfg config.Configuracao) (RepositorioDeEventos, error) {
	client, err := novoClienteDynamo(cfg)
	if err != nil {
		return nil, err
	}
	return &repositorioDynamoEventos{client: client, table: cfg.EventsTable}, nil
}

func NovoRepositorioDeResumos(cfg config.Configuracao) (RepositorioDeResumos, error) {
	client, err := novoClienteDynamo(cfg)
	if err != nil {
		return nil, err
	}
	return &repositorioDynamoResumos{client: client, table: cfg.DeveloperSummaryTable}, nil
}

// --- RepositorioDeEventos (repositório de eventos) ---

func (r *repositorioDynamoEventos) Existe(ctx context.Context, eventID string) (bool, error) {
	out, err := r.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(r.table),
		Key: map[string]types.AttributeValue{
			"event_id": &types.AttributeValueMemberS{Value: eventID},
		},
		ProjectionExpression: aws.String("event_id"),
	})
	if err != nil {
		return false, fmt.Errorf("exists check: %w", err)
	}
	return len(out.Item) > 0, nil
}

type itemEvento struct {
	EventID     string  `dynamodbav:"event_id"`
	DeveloperID string  `dynamodbav:"developer_id"`
	MetricType  string  `dynamodbav:"metric_type"`
	Value       float64 `dynamodbav:"value"`
	Repository  string  `dynamodbav:"repository"`
	Timestamp   string  `dynamodbav:"timestamp"`
	ProcessedAt string  `dynamodbav:"processed_at"`
	ProcessorID string  `dynamodbav:"processor_id"`
}

func (r *repositorioDynamoEventos) SalvarEvento(ctx context.Context, event domain.EventoProcessado) error {
	item := itemEvento{
		EventID:     event.EventID,
		DeveloperID: event.DeveloperID,
		MetricType:  string(event.MetricType),
		Value:       event.Value,
		Repository:  event.Repository,
		Timestamp:   event.Timestamp.Format("2006-01-02T15:04:05Z"),
		ProcessedAt: event.ProcessedAt.Format("2006-01-02T15:04:05Z"),
		ProcessorID: event.ProcessorID,
	}
	av, err := attributevalue.MarshalMap(item)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	_, err = r.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(r.table),
		Item:                av,
		ConditionExpression: aws.String("attribute_not_exists(event_id)"),
	})
	if err != nil {
		if _, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
			return ErrDuplicado
		}
		return fmt.Errorf("save event: %w", err)
	}
	return nil
}

var ErrDuplicado = errors.New("event already exists")

func (r *repositorioDynamoEventos) BuscarEventosPorDesenvolvedor(ctx context.Context, developerID string) ([]domain.EventoProcessado, error) {
	out, err := r.client.Scan(ctx, &dynamodb.ScanInput{
		TableName:        aws.String(r.table),
		FilterExpression: aws.String("developer_id = :did"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":did": &types.AttributeValueMemberS{Value: developerID},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("scan events: %w", err)
	}

	events := make([]domain.EventoProcessado, 0, len(out.Items))
	for _, item := range out.Items {
		var ei itemEvento
		if err := attributevalue.UnmarshalMap(item, &ei); err != nil {
			continue
		}
		events = append(events, paraEventoProcessado(ei))
	}
	return events, nil
}

func paraEventoProcessado(ei itemEvento) domain.EventoProcessado {
	ts, _ := parsearTempo(ei.Timestamp)
	pa, _ := parsearTempo(ei.ProcessedAt)
	return domain.EventoProcessado{
		EventID:     ei.EventID,
		DeveloperID: ei.DeveloperID,
		MetricType:  domain.TipoMetrica(ei.MetricType),
		Value:       ei.Value,
		Repository:  ei.Repository,
		Timestamp:   ts,
		ProcessedAt: pa,
		ProcessorID: ei.ProcessorID,
	}
}

// --- RepositorioDeResumos (repositório de resumos) ---

type itemResumo struct {
	DeveloperID        string  `dynamodbav:"developer_id"`
	TotalCommits       int64   `dynamodbav:"total_commits"`
	TotalPullRequests  int64   `dynamodbav:"total_pull_requests"`
	TotalReviewMinutes float64 `dynamodbav:"total_review_minutes"`
	ReviewEventCount   int64   `dynamodbav:"review_event_count"`
	EventsProcessed    int64   `dynamodbav:"events_processed"`
	LastActivity       string  `dynamodbav:"last_activity"`
}

func (r *repositorioDynamoResumos) Verificar(ctx context.Context) error {
	_, err := r.client.ListTables(ctx, &dynamodb.ListTablesInput{})
	return err
}

func (r *repositorioDynamoResumos) BuscarResumo(ctx context.Context, developerID string) (*domain.ResumoDesenvolvedor, error) {
	out, err := r.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(r.table),
		Key: map[string]types.AttributeValue{
			"developer_id": &types.AttributeValueMemberS{Value: developerID},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get summary: %w", err)
	}
	if len(out.Item) == 0 {
		return nil, nil
	}

	var si itemResumo
	if err := attributevalue.UnmarshalMap(out.Item, &si); err != nil {
		return nil, fmt.Errorf("unmarshal summary: %w", err)
	}

	la, _ := parsearTempo(si.LastActivity)
	return &domain.ResumoDesenvolvedor{
		DeveloperID:        si.DeveloperID,
		TotalCommits:       si.TotalCommits,
		TotalPullRequests:  si.TotalPullRequests,
		TotalReviewMinutes: si.TotalReviewMinutes,
		ReviewEventCount:   si.ReviewEventCount,
		EventsProcessed:    si.EventsProcessed,
		LastActivity:       la,
	}, nil
}

func (r *repositorioDynamoResumos) AtualizarResumo(ctx context.Context, event domain.EventoProcessado) error {
	expr := `SET events_processed = if_not_exists(events_processed, :zero) + :one,
		last_activity = :la`
	eav := map[string]types.AttributeValue{
		":zero": &types.AttributeValueMemberN{Value: "0"},
		":one":  &types.AttributeValueMemberN{Value: "1"},
		":la":   &types.AttributeValueMemberS{Value: event.Timestamp.Format("2006-01-02T15:04:05Z")},
	}

	switch event.MetricType {
	case domain.MetricaCommits:
		expr += `, total_commits = if_not_exists(total_commits, :zero) + :val`
		eav[":val"] = &types.AttributeValueMemberN{Value: fmt.Sprintf("%g", event.Value)}
	case domain.MetricaPullRequests:
		expr += `, total_pull_requests = if_not_exists(total_pull_requests, :zero) + :val`
		eav[":val"] = &types.AttributeValueMemberN{Value: fmt.Sprintf("%g", event.Value)}
	case domain.MetricaMinutosRevisao:
		expr += `, total_review_minutes = if_not_exists(total_review_minutes, :zero) + :val,
			review_event_count = if_not_exists(review_event_count, :zero) + :one`
		eav[":val"] = &types.AttributeValueMemberN{Value: fmt.Sprintf("%g", event.Value)}
	}

	_, err := r.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(r.table),
		Key: map[string]types.AttributeValue{
			"developer_id": &types.AttributeValueMemberS{Value: event.DeveloperID},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeValues: eav,
	})
	if err != nil {
		return fmt.Errorf("update summary: %w", err)
	}
	return nil
}

func parsearTempo(s string) (time.Time, error) {
	return time.Parse("2006-01-02T15:04:05Z", s)
}
