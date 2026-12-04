-- Applied once by the Postgres image, on first start with an empty volume.

CREATE TABLE reviews (
    id            BIGINT PRIMARY KEY,  -- makes replays idempotent
    listing_id    BIGINT      NOT NULL,
    review_date   DATE        NOT NULL,
    reviewer_id   BIGINT      NOT NULL,
    reviewer_name TEXT        NOT NULL,
    comments      TEXT        NOT NULL,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX reviews_listing_date_idx ON reviews (listing_id, review_date DESC);
