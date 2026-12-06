.PHONY: up down logs build vet test test-integration dev-consumer psql

GO_IMAGE := golang:1.27.4-trixie
# Runs Go in a container, so only Docker is needed locally.
GO_RUN := docker run --rm -v "$(CURDIR)":/src -w /src -v rs-gomod:/go/pkg/mod -v rs-gobuild:/root/.cache/go-build

up:            ## start everything (Kafka, Postgres, consumer, API) and replay the sample CSV
	docker compose up -d --build

down:          ## stop everything and delete Kafka and database data
	docker compose down -v

logs:          ## follow consumer logs
	docker compose logs -f consumer

build:         ## build all three images
	docker compose build

vet:           ## static checks
	$(GO_RUN) $(GO_IMAGE) go vet ./...

test:          ## unit tests, with the race detector
	$(GO_RUN) $(GO_IMAGE) go test -race -cover ./...

test-integration: ## database tests against a throwaway Postgres
	GO_IMAGE=$(GO_IMAGE) ./scripts/test-integration.sh

dev-consumer:  ## run the consumer from source on the Compose network (needs `make up`)
	$(GO_RUN) -it --network reviewstream_default -e KAFKA_BROKER=kafka:9092 -e KAFKA_CONSUMER_GROUP=dev -e LOG_LEVEL=debug -e PGPASSWORD="$$POSTGRES_PASSWORD" \
		$(GO_IMAGE) sh -c "go build -o /tmp/consumer ./cmd/consumer && exec /tmp/consumer"

psql:          ## open a SQL prompt on the reviews database
	docker compose exec postgres psql -U reviewstream
