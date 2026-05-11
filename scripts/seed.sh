#!/bin/bash
set -e

ENDPOINT="${AWS_ENDPOINT_URL:-http://localhost:4566}"
REGION="${AWS_REGION:-us-east-1}"
QUEUE_URL="$ENDPOINT/000000000000/raw-events"

send() {
  local msg="$1"
  aws --endpoint-url="$ENDPOINT" --region="$REGION" sqs send-message \
    --queue-url "$QUEUE_URL" \
    --message-body "$msg"
  echo "Sent: $(echo "$msg" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d.get("event_id","?"), d.get("metric_type","?"))')"
}

echo "==> Seeding raw-events queue..."

# ---- Eventos válidos: múltiplos desenvolvedores e tipos de métrica ----
send '{"event_id":"aaaaaaaa-0001-4000-a000-000000000001","developer_id":"fulano-dev","metric_type":"commits","value":12,"repository":"org/backend","timestamp":"2026-04-14T09:00:00Z"}'
send '{"event_id":"aaaaaaaa-0002-4000-a000-000000000002","developer_id":"fulano-dev","metric_type":"pull_requests","value":3,"repository":"org/backend","timestamp":"2026-04-14T10:00:00Z"}'
send '{"event_id":"aaaaaaaa-0003-4000-a000-000000000003","developer_id":"fulano-dev","metric_type":"review_time_minutes","value":45,"repository":"org/backend","timestamp":"2026-04-14T11:00:00Z"}'
send '{"event_id":"aaaaaaaa-0004-4000-a000-000000000004","developer_id":"fulano-dev","metric_type":"commits","value":7,"repository":"org/frontend","timestamp":"2026-04-14T12:00:00Z"}'
send '{"event_id":"aaaaaaaa-0005-4000-a000-000000000005","developer_id":"fulano-dev","metric_type":"review_time_minutes","value":90,"repository":"org/frontend","timestamp":"2026-04-14T13:00:00Z"}'

send '{"event_id":"bbbbbbbb-0001-4000-b000-000000000001","developer_id":"ciclano-dev","metric_type":"commits","value":20,"repository":"org/infra","timestamp":"2026-04-14T09:30:00Z"}'
send '{"event_id":"bbbbbbbb-0002-4000-b000-000000000002","developer_id":"ciclano-dev","metric_type":"pull_requests","value":5,"repository":"org/infra","timestamp":"2026-04-14T10:30:00Z"}'
send '{"event_id":"bbbbbbbb-0003-4000-b000-000000000003","developer_id":"ciclano-dev","metric_type":"review_time_minutes","value":120,"repository":"org/infra","timestamp":"2026-04-14T11:30:00Z"}'
send '{"event_id":"bbbbbbbb-0004-4000-b000-000000000004","developer_id":"ciclano-dev","metric_type":"commits","value":4,"repository":"org/backend","timestamp":"2026-04-14T14:00:00Z"}'

send '{"event_id":"cccccccc-0001-4000-c000-000000000001","developer_id":"beltrano-dev","metric_type":"commits","value":30,"repository":"org/ml","timestamp":"2026-04-15T08:00:00Z"}'
send '{"event_id":"cccccccc-0002-4000-c000-000000000002","developer_id":"beltrano-dev","metric_type":"pull_requests","value":8,"repository":"org/ml","timestamp":"2026-04-15T09:00:00Z"}'
send '{"event_id":"cccccccc-0003-4000-c000-000000000003","developer_id":"beltrano-dev","metric_type":"review_time_minutes","value":200,"repository":"org/ml","timestamp":"2026-04-15T10:00:00Z"}'
send '{"event_id":"cccccccc-0004-4000-c000-000000000004","developer_id":"beltrano-dev","metric_type":"commits","value":15,"repository":"org/backend","timestamp":"2026-04-15T11:00:00Z"}'
send '{"event_id":"cccccccc-0005-4000-c000-000000000005","developer_id":"beltrano-dev","metric_type":"review_time_minutes","value":60,"repository":"org/frontend","timestamp":"2026-04-15T12:00:00Z"}'

# ---- Eventos duplicados (teste de idempotência — mesmo event_id do primeiro evento) ----
echo ""
echo "==> Enviando Eventos duplicados (teste de idempotencia)..."
send '{"event_id":"aaaaaaaa-0001-4000-a000-000000000001","developer_id":"fulano-dev","metric_type":"commits","value":12,"repository":"org/backend","timestamp":"2026-04-14T09:00:00Z"}'
send '{"event_id":"bbbbbbbb-0001-4000-b000-000000000001","developer_id":"ciclano-dev","metric_type":"commits","value":20,"repository":"org/infra","timestamp":"2026-04-14T09:30:00Z"}'

# ---- Eventos inválidos (teste de validação) ----
echo ""
echo "==> Enviando Eventos invalidos (devera ir para a DLQ)..."

# Inválido: UUID malformado
send '{"event_id":"not-a-valid-uuid","developer_id":"fulano-dev","metric_type":"commits","value":5,"repository":"org/repo","timestamp":"2026-04-14T09:00:00Z"}'

# Inválido: timestamp no futuro
send '{"event_id":"dddddddd-0001-4000-d000-000000000001","developer_id":"fulano-dev","metric_type":"commits","value":5,"repository":"org/repo","timestamp":"2099-01-01T00:00:00Z"}'

# Inválido: review_time_minutes excede 1440
send '{"event_id":"dddddddd-0002-4000-d000-000000000002","developer_id":"ciclano-dev","metric_type":"review_time_minutes","value":1500,"repository":"org/repo","timestamp":"2026-04-14T09:00:00Z"}'

# Inválido: metric_type desconhecido
send '{"event_id":"dddddddd-0003-4000-d000-000000000003","developer_id":"beltrano-dev","metric_type":"unknown_metric","value":10,"repository":"org/repo","timestamp":"2026-04-14T09:00:00Z"}'

# Inválido: developer_id vazio
send '{"event_id":"dddddddd-0004-4000-d000-000000000004","developer_id":"","metric_type":"commits","value":10,"repository":"org/repo","timestamp":"2026-04-14T09:00:00Z"}'

echo ""
echo "==> Seed finalizado. Consulta os endpoints:"
echo "    API: http://localhost:8080/metrics/fulano-dev"
echo "    API: http://localhost:8080/metrics/fulano-dev/summary"
