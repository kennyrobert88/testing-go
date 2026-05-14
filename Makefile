.PHONY: up down produce consume pipeline test

up:
	docker compose up -d

down:
	docker compose down

produce:
	go run cmd/producer/main.go

consume:
	go run cmd/consumer/main.go

pipeline:
	go run cmd/pipeline/main.go

test:
	go test -v -count=1 -timeout 120s .
