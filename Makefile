.PHONY: up down deps migrate-up migrate-down test run k6

up:
	docker compose up -d --build

deps:
	docker compose up -d postgres redis redpanda migrate

down:
	docker compose down -v

migrate-up:
	docker compose run --rm migrate -path=/migrations -database=postgres://ledger:ledger_secret@postgres:5432/ledger_db?sslmode=disable up

migrate-down:
	docker compose run --rm migrate -path=/migrations -database=postgres://ledger:ledger_secret@postgres:5432/ledger_db?sslmode=disable down -all

test:
	go test -v -race ./...

run:
	go run ./cmd/api

k6:
	k6 run scripts/load_test.js
