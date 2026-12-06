# reviewstream

[![CI](https://github.com/anjalijp/reviewstream/actions/workflows/ci.yml/badge.svg)](https://github.com/anjalijp/reviewstream/actions/workflows/ci.yml)

A small streaming pipeline in Go. A producer replays Airbnb guest reviews from a CSV into
Kafka, a consumer stores them in Postgres, and a read-only HTTP API serves them.

```
data/*.csv ──► producer ──► Kafka topic "reviews" ──► consumer ──► Postgres ──► API :8080
                            (3 partitions,                (upsert by
                             keyed by listing_id)          review id)
```

Everything runs in Docker. The only port opened on your machine is the API's, 8080, and only on localhost:
the API has no authentication, so it isn't reachable from other machines on your network.

## Try it

You need **Docker** (with Compose v2), **make** and **curl**. No Go installation is needed.
Port 8080 must be free.

```bash
git clone https://github.com/anjalijp/reviewstream.git
cd reviewstream
export POSTGRES_PASSWORD=choose-any-password   # never stored in the repo; every Compose command needs it
make up
```

`make up` builds the images, starts Kafka, Postgres, the consumer and the API, and replays
a 2,000-review sample. The first run takes a few minutes to download images; give it
about 20 seconds after it returns for the consumer to store everything.

```bash
curl localhost:8080/healthz
# {"status":"ok"}

curl localhost:8080/listings/483384/stats
# {"listing_id":"483384","review_count":456,"unique_reviewers":450,"first_review":"2014-09-29","last_review":"2020-08-18"}

curl 'localhost:8080/listings/483384/reviews?limit=2'
# {"listing_id":"483384","reviews":[{"listing_id":"483384","id":"653193459","date":"2020-08-18",...}, ...]}
```

Other listings in the sample: `make psql`, then
`select listing_id, count(*) from reviews group by 1 order by 2 desc;` (`\q` to leave).

When you're done:

```bash
make down   # stops everything and deletes the Kafka and Postgres data
```

## API

| Endpoint | Returns |
|---|---|
| `GET /listings/{id}/reviews?limit=N` | Newest reviews first. `limit` is 1–100, default 20 |
| `GET /listings/{id}/stats` | Review count, unique reviewers, first and last review date |
| `GET /healthz` | `200` if the API can reach Postgres, otherwise `503` |

Errors are JSON (`{"error": "..."}`): `400` for a bad id or limit, `404` for a listing with no
reviews. IDs are strings in JSON because Airbnb ids are larger than JavaScript numbers can
hold exactly.

## Tests and CI

```bash
make test               # unit tests, with the race detector
make test-integration   # database tests against a throwaway Postgres (removed afterwards)
make vet                # static checks
```

Both run inside a `golang` container, so only Docker is needed.

- **Unit tests** cover CSV and message parsing, configuration, and every API response
  (using a fake database).
- **Integration tests** run the real SQL against Postgres: idempotent upserts, ordering, stats.
- **GitHub Actions** runs on every pull request and on `main`: gofmt, go vet and govulncheck;
  all tests with a Postgres service container; and a build of each image. `main` only accepts
  changes through pull requests with green checks.

The Kafka paths (producer, consumer loop) have no automated test yet; they are checked by
running the stack as above.

## Configuration

Settings are environment variables with defaults that match `docker-compose.yaml`
(see `internal/config`).

| Variable | Default | Used by |
|---|---|---|
| `POSTGRES_PASSWORD` | *(required)* | Compose: sets the database password and passes it to the services as `PGPASSWORD` |
| `KAFKA_BROKER` | `kafka:9092` | producer, consumer |
| `KAFKA_TOPIC` | `reviews` | producer, consumer |
| `KAFKA_CONSUMER_GROUP` | `review-consumer-group` | consumer |
| `CSV_PATH` | `data/sample_reviews.csv` | producer |
| `DATABASE_URL` | `postgres://reviewstream@postgres:5432/reviewstream?sslmode=disable` | consumer, API (password comes from `PGPASSWORD`) |
| `HTTP_ADDR` | `:8080` | API |
| `LOG_LEVEL` | `info` | all; `debug` logs every stored review |

The topic (3 partitions) is created by the one-shot `kafka-init` service and the table by
`internal/database/schema.sql`, which Postgres runs on first start.

**Full dataset.** Only the 2,000-row sample is committed. If you have the full file
(about 336k reviews), put it at `data/reviews.csv` and run
`REVIEWS_FILE=reviews.csv docker compose run --rm producer`.

## Design notes

- **Keyed by `listing_id`**: a listing's reviews always go to the same partition, so they stay in order.
- **Idempotent producer**: client retries can't create duplicates on the broker. Delivery reports are counted, and the producer exits non-zero if anything wasn't delivered.
- **At-least-once consumer**: the offset is saved only after the database write succeeds. A crash can replay messages but never lose one, which is why writes are upserts.
- **Skip vs stop**: a message that can't be parsed is logged and skipped, since retrying would block its partition forever. A failed database write stops the consumer instead, so the message is read again after the restart.
- **No secrets in the repo**: the database password comes from your shell; Compose refuses to start without it.
- **Small, non-root images**: one multi-stage Dockerfile builds all three services onto distroless Debian.
- **Kept simple on purpose**: one Kafka broker in KRaft mode, library defaults, the standard library HTTP router, no migrations tool.

## Project layout

```
cmd/producer, cmd/consumer, cmd/api   entrypoints: config, logging, signal handling
internal/producer                     CSV → Kafka
internal/consumer                     Kafka → database
internal/database                     Postgres queries and schema.sql
internal/api                          HTTP handlers
internal/models                       Review type, CSV and JSON parsing
internal/config, internal/logging     environment config, JSON logs
scripts/test-integration.sh           throwaway Postgres for the database tests
.github/workflows/ci.yml              CI pipeline
```

## Development

```bash
make dev-consumer   # run the consumer from your working copy on the Compose network (needs make up)
make psql           # SQL prompt on the reviews database
make build          # rebuild the images
```

Kafka isn't exposed on the host; tools run inside the Compose network instead, for example:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group review-consumer-group
```

Go runs in a container because the Kafka client wraps the C library librdkafka and needs a
C toolchain to build.
