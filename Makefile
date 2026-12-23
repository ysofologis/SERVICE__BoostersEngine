.PHONY: up down test build migrate fmt vet

up:
	docker compose -f deployments/docker-compose.yml up -d

down:
	docker compose -f deployments/docker-compose.yml down

migrate:
	for f in 001_init.sql 002_catalog.sql 003_settlement.sql 004_fix_postings_index.sql; do \
		docker compose -f deployments/docker-compose.yml exec -T postgres \
		psql -U boosters -d boosters -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/$$f || exit 1; \
	done

test:
	go test ./... -race -count=1

build:
	go build ./...

fmt:
	gofmt -w cmd internal

vet:
	go vet ./...
