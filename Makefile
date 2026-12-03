.PHONY: up down logs replay-full build vet dev-consumer

GO_IMAGE := golang:1.27.4-trixie
# Runs Go inside a container: no Go or C toolchain needed on your machine.
# The two named volumes cache downloads and compiled packages between runs.
GO_RUN := docker run --rm -v "$(CURDIR)":/src -w /src -v rs-gomod:/go/pkg/mod -v rs-gobuild:/root/.cache/go-build

up:            ## start Kafka + consumer and replay the sample CSV
	docker compose up -d --build

down:          ## stop everything and delete Kafka data
	docker compose down -v

logs:          ## follow consumer logs
	docker compose logs -f consumer

replay-full:   ## replay the full dataset (needs data/reviews.csv)
	REVIEWS_FILE=reviews.csv docker compose run --rm producer

build:         ## build both images
	docker compose build

vet:           ## static checks
	$(GO_RUN) $(GO_IMAGE) go vet ./...

dev-consumer:  ## run the consumer from source on the Compose network (needs `make up`)
	$(GO_RUN) -it --network reviewstream_default -e KAFKA_BROKER=kafka:9092 -e KAFKA_CONSUMER_GROUP=dev -e LOG_LEVEL=debug \
		$(GO_IMAGE) sh -c "go build -o /tmp/consumer ./cmd/consumer && exec /tmp/consumer"
