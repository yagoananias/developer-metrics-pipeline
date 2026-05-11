.PHONY: up down build test lint seed logs clean

up:
	docker-compose up --build

down:
	docker-compose down -v

build:
	docker-compose build

test:
	cd services/processor && go test ./...
	cd services/aggregator && go test ./...

lint:
	cd services/processor && go vet ./...
	cd services/aggregator && go vet ./...

seed:
	bash scripts/seed.sh

logs:
	docker-compose logs -f processor aggregator

clean:
	docker-compose down -v --rmi local
