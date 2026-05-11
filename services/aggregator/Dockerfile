FROM golang:1.26.3-alpine AS builder
WORKDIR /app
COPY go.mod ./
COPY . .
RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /aggregator ./cmd/main.go

FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /aggregator /aggregator
ENTRYPOINT ["/aggregator"]
