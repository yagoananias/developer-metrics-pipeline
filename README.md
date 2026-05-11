# 📊 Developer Metrics Pipeline

É uma solução composta por dois microsserviços em Go que processam e agregam métricas de produtividade de desenvolvedores via filas AWS SQS e DynamoDB, rodando inteiramente no LocalStack.

```mermaid
flowchart LR
    subgraph Input
        SQS_RAW["📨 SQS\nraw-events"]
        SQS_DLQ_RAW["💀 raw-events-dlq"]
    end

    subgraph Processor["🔧 Processor (Worker Pool)"]
        direction TB
        VAL["Validação"]
        ENR["Enriquecimento"]
        VAL --> ENR
    end

    subgraph Output
        SQS_PROC["📨 SQS\nprocessed-events"]
        SQS_DLQ_PROC["💀 processed-events-dlq"]
    end

    subgraph Aggregator["📦 Aggregator (Worker Pool)"]
        direction TB
        IDEM["Idempotência\n(event_id)"]
        AGG["Agregação"]
        IDEM --> AGG
    end

    subgraph DynamoDB["🗄️ DynamoDB"]
        TBL_EVT[("events")]
        TBL_SUM[("developer_summary")]
    end

    API["🌐 REST API\n:8080"]

    SQS_RAW -->|"poll"| Processor
    Processor -->|"❌ 3x falha"| SQS_DLQ_RAW
    Processor -->|"✅ válido"| SQS_PROC
    SQS_PROC -->|"poll"| Aggregator
    Aggregator -->|"❌ 3x falha"| SQS_DLQ_PROC
    Aggregator -->|"✅ novo evento"| TBL_EVT
    Aggregator -->|"✅ atualiza resumo"| TBL_SUM
    TBL_EVT & TBL_SUM --> API
```

## ✅ Requisitos

- Docker & Docker Compose v2+
- AWS CLI (apenas para o `seed.sh`) — `brew install awscli`

## 🚀 Executando

```bash
# Inicia tudo (LocalStack + Processor + Aggregator)
docker-compose up --build

# Ou com make
make up
```

O LocalStack sobe primeiro. O script `init-aws.sh` é executado automaticamente via hooks de inicialização do LocalStack e cria todas as filas e tabelas do DynamoDB. Ambos os serviços aguardam (com retentativas) até que o LocalStack esteja pronto.

## 🌱 Populando Dados de Teste

Com a solução em execução, em um terminal separado, execute:

```bash
bash scripts/seed.sh
```

A automação publica 20 mensagens na fila SQS `raw-events`:
- 15 eventos válidos de 3 desenvolvedores (`fulano-dev`, `ciclano-dev`, `beltrano-dev`)
- 2 eventos duplicados (com o mesmo `event_id` — testa idempotência implementada no Aggregator)
- 5 eventos inválidos (UUID inválido, timestamp futuro, valor fora do intervalo, `metric_type` desconhecido, `developer_id` vazio — esses vão para `raw-events-dlq` após 3 reentregas pelo SQS)

## 🌐 API

O Aggregator expõe uma REST API na porta `8080`.

### 🏥 Health check
```
GET /health
```
Retorna `200 OK` quando SQS e DynamoDB estão acessíveis.

### 📋 Listar todos os eventos de um desenvolvedor
```
GET /metrics/developer_id
```
```bash
curl http://localhost:8080/metrics/fulano-dev
```

### 📈 Resumo agregado de um desenvolvedor
```
GET /metrics/developer_id/summary
```
```bash
curl http://localhost:8080/metrics/fulano-dev/summary
```
Resposta:
```json
{
  "developer_id": "fulano-dev",
  "total_commits": 19,
  "total_pull_requests": 3,
  "avg_review_time_minutes": 67.5,
  "events_processed": 5,
  "last_activity": "2026-04-14T13:00:00Z"
}
```

## 🏛️ Decisões de Arquitetura

### 🧱 Camadas da Clean Architecture

Cada serviço segue a mesma estrutura de camadas:

| Camada | Pacote | Responsabilidade |
|--------|--------|-----------------|
| Domínio | `internal/domain` | Entidades e regras de negócio puras (sem dependências externas) |
| Caso de Uso | `internal/usecase` | Orquestra a lógica de domínio; depende apenas de interfaces |
| Infraestrutura | `internal/infra/...` | Adaptadores para SQS, DynamoDB e HTTP; implementa as interfaces dos casos de uso |

O domínio não possui dependências externas. Os casos de uso são testados com implementações mock — sem necessidade de LocalStack ou Docker para testes unitários.

### 🔁 Idempotência

O Aggregator realiza uma verificação de idempotência em duas fases:

1. **Leitura antes da escrita**: `GetItem` na tabela `events` para detectar `event_id` já conhecido.
2. **PutItem condicional**: condição `attribute_not_exists(event_id)` — protege contra a race condition TOCTOU quando múltiplos workers processam a mesma mensagem simultaneamente. Um `ConditionalCheckFailedException` é tratado como duplicata benigna, não como erro.

### 💀 Estratégia de DLQ

- **Processor**: falhas de validação retornam erro, mantendo a mensagem SQS em voo. Após 3 entregas (configurado via `maxReceiveCount`), o SQS move a mensagem para `raw-events-dlq`. O processor nunca envia explicitamente para a DLQ — esse é o comportamento nativo do SQS.
- **Aggregator**: mesmo padrão com a `processed-events-dlq`.

### ⚙️ Pool de Workers

Ambos os serviços executam um pool configurável de goroutines (`WORKER_COUNT`, padrão 5). Uma única goroutine de polling alimenta um canal com buffer; as goroutines worker consomem a partir dele. Ao receber `SIGTERM`/`SIGINT`, o contexto é cancelado, o poller para de alimentar e o pool drena o trabalho em andamento antes de encerrar (Graceful Shutdown).

### 🔄 Retentativa com Backoff Exponencial

O worker do Processor retenta falhas transitórias de infraestrutura (publicação no SQS) até 3 vezes com intervalos de 500ms → 1s → 2s. Erros de validação não são retentados — são retornados imediatamente para que o SQS possa contabilizar as reentregas no limite da DLQ.

## 🧪 Executando os Testes

```bash
# Executa todos os testes unitários (sem Docker)
make test

# Ou por serviço
cd services/processor && go test ./...
cd services/aggregator && go test ./...
```

Os testes cobrem:
- Todas as regras de validação em `domain.EventoBruto.Validar()`
- `CasoDeUsoProcessamentoEvento.Executar()` (válido, inválido, erro do publicador, JSON malformado)
- `CasoDeUsoAgregacaoEvento.Executar()` (novo evento, duplicata, duplicata em race condition, erro de resumo)

## ⚙️ Variáveis de Ambiente

### 🔧 Processor

| Variável | Padrão | Descrição |
|----------|--------|-----------|
| `AWS_ENDPOINT_URL` | `http://localstack:4566` | Endpoint do LocalStack |
| `AWS_REGION` | `us-east-1` | Região AWS |
| `RAW_EVENTS_QUEUE` | `raw-events` | Nome da fila de origem |
| `PROCESSED_EVENTS_QUEUE` | `processed-events` | Nome da fila de destino |
| `PROCESSOR_ID` | `processor-1` | Identificador adicionado aos eventos enriquecidos |
| `WORKER_COUNT` | `5` | Número de workers concorrentes |
| `VISIBILITY_TIMEOUT` | `30` | Timeout de visibilidade do SQS (segundos) |
| `WAIT_TIME_SECONDS` | `5` | Duração do long-poll do SQS |
| `MAX_MESSAGES` | `10` | Máximo de mensagens por chamada de recebimento SQS |

### 🔧 Aggregator

Mesmas variáveis AWS, adicionalmente:

| Variável | Padrão | Descrição |
|----------|--------|-----------|
| `PROCESSED_EVENTS_QUEUE` | `processed-events` | Nome da fila de origem |
| `EVENTS_TABLE` | `events` | Tabela de eventos no DynamoDB |
| `DEVELOPER_SUMMARY_TABLE` | `developer_summary` | Tabela de resumo no DynamoDB |
| `HTTP_PORT` | `8080` | Porta da API |

## 🚧 O que eu faria diferente com mais tempo

1. **Segregaria responsabilidades** — Dividiria o Processor em dois serviços: Um serviço somente para cuidar das métricas do tipo "commit" (maior volume) e outro para as outras métricas, evitando interromper o processamento como um todo em caso de indisponibilidade e abrindo margem para a realização de manutenção em paralelo por parte dos desenvolvedores. Para isso, implementaria o padrão Fan-Out (um SNS que recebe as métricas e de acordo com o tipo direciona para o SQS correspondente) Removeria a responsabilidade do Aggregator de servir um endpoint REST, criando um serviço apartado que consulta o DynamoDB. Dividir validação e enriquecimento em dois workers distintos, com filas intermediárias, para isolar falhas e melhorar a escalabilidade.
2. **Monitoração da solução de ponta a ponta** — Criaria um dashboard no Grafana (com Prometheus) para métricas como: eventos processados por minuto, latência média de processamento, contagem de mensagens na fila, taxa de erros, etc.
3. **Paginação no endpoint Listar todos os Eventos de um Desenvolvedor** — para evitar retornos massivos.
4. **Documentação Swagger/OpenAPI** — gerada automaticamente a partir de anotações nos handlers.
5. **Armazenamento de eventos em um DataMesh** — Para posterior consulta e geração de relatórios com o Amazon QuickSight utilizando queries SQL como por exemplo dados do dia anterior (desenvolvedores com mais commit, etc). 
