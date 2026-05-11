package queue

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/yagolima/developer-metrics/processor/internal/infra/config"
)

// Mensagem encapsula uma mensagem SQS para uso interno.
type Mensagem struct {
	ID            string
	ReceiptHandle string
	Body          string
}

// SQSClient abstrai as operações SQS para permitir mocking nos testes.
type SQSClient interface {
	ReceberMensagens(ctx context.Context, urlDaFila string, maxMensagens, segundosEspera, timeoutVisibilidade int32) ([]Mensagem, error)
	DeletarMensagem(ctx context.Context, urlDaFila, receiptHandle string) error
	EnviarMensagem(ctx context.Context, urlDaFila, body string) error
	ObterURLDaFila(ctx context.Context, name string) (string, error)
}

type clienteSQS struct {
	client *sqs.Client
}

func NovoClienteSQS(cfg config.Configuracao) (SQSClient, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion(cfg.AWSRegion),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AWSAccessKeyID, cfg.AWSSecretAccessKey, ""),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := sqs.NewFromConfig(awsCfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(cfg.AWSEndpoint)
	})

	return &clienteSQS{client: client}, nil
}

func (s *clienteSQS) ObterURLDaFila(ctx context.Context, name string) (string, error) {
	out, err := s.client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(name)})
	if err != nil {
		return "", fmt.Errorf("get queue url %s: %w", name, err)
	}
	return *out.QueueUrl, nil
}

func (s *clienteSQS) ReceberMensagens(ctx context.Context, urlDaFila string, maxMensagens, segundosEspera, timeoutVisibilidade int32) ([]Mensagem, error) {
	out, err := s.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(urlDaFila),
		MaxNumberOfMessages: maxMensagens,
		WaitTimeSeconds:     segundosEspera,
		VisibilityTimeout:   timeoutVisibilidade,
		AttributeNames:      []types.QueueAttributeName{types.QueueAttributeNameAll},
	})
	if err != nil {
		return nil, fmt.Errorf("receive messages: %w", err)
	}

	mensagens := make([]Mensagem, 0, len(out.Messages))
	for _, m := range out.Messages {
		mensagens = append(mensagens, Mensagem{
			ID:            aws.ToString(m.MessageId),
			ReceiptHandle: aws.ToString(m.ReceiptHandle),
			Body:          aws.ToString(m.Body),
		})
	}
	return mensagens, nil
}

func (s *clienteSQS) DeletarMensagem(ctx context.Context, urlDaFila, receiptHandle string) error {
	_, err := s.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(urlDaFila),
		ReceiptHandle: aws.String(receiptHandle),
	})
	if err != nil {
		return fmt.Errorf("delete message: %w", err)
	}
	return nil
}

func (s *clienteSQS) EnviarMensagem(ctx context.Context, urlDaFila, body string) error {
	_, err := s.client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    aws.String(urlDaFila),
		MessageBody: aws.String(body),
	})
	if err != nil {
		return fmt.Errorf("send message: %w", err)
	}
	return nil
}
