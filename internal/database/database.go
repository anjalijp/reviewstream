// Package database reads and writes reviews in Postgres.
package database

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/anjalijp/reviewstream/internal/models"
)

type DB struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, url string) (*DB, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	return &DB{pool: pool}, nil
}

func (db *DB) Close() { db.pool.Close() }

func (db *DB) Ping(ctx context.Context) error { return db.pool.Ping(ctx) }

// UpsertReview inserts or overwrites a review by id, so a duplicate delivery
// still leaves exactly one row.
func (db *DB) UpsertReview(ctx context.Context, r models.Review) error {
	date, err := time.Parse(models.DateLayout, r.Date)
	if err != nil {
		return fmt.Errorf("parse date: %w", err)
	}
	_, err = db.pool.Exec(ctx, `
		INSERT INTO reviews (id, listing_id, review_date, reviewer_id, reviewer_name, comments)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (id) DO UPDATE SET
			listing_id    = EXCLUDED.listing_id,
			review_date   = EXCLUDED.review_date,
			reviewer_id   = EXCLUDED.reviewer_id,
			reviewer_name = EXCLUDED.reviewer_name,
			comments      = EXCLUDED.comments`,
		r.ID, r.ListingID, date, r.ReviewerID, r.ReviewerName, r.Comments)
	if err != nil {
		return fmt.Errorf("upsert review %d: %w", r.ID, err)
	}
	return nil
}

func (db *DB) ListingReviews(ctx context.Context, listingID int64, limit int) ([]models.Review, error) {
	rows, err := db.pool.Query(ctx, `
		SELECT id, listing_id, to_char(review_date, 'YYYY-MM-DD'), reviewer_id, reviewer_name, comments
		FROM reviews
		WHERE listing_id = $1
		ORDER BY review_date DESC, id DESC
		LIMIT $2`, listingID, limit)
	if err != nil {
		return nil, fmt.Errorf("query reviews: %w", err)
	}
	defer rows.Close()

	reviews := []models.Review{}
	for rows.Next() {
		var r models.Review
		if err := rows.Scan(&r.ID, &r.ListingID, &r.Date, &r.ReviewerID, &r.ReviewerName, &r.Comments); err != nil {
			return nil, fmt.Errorf("scan review: %w", err)
		}
		reviews = append(reviews, r)
	}
	return reviews, rows.Err()
}

type Stats struct {
	ListingID       int64  `json:"listing_id,string"`
	ReviewCount     int64  `json:"review_count"`
	UniqueReviewers int64  `json:"unique_reviewers"`
	FirstReview     string `json:"first_review"`
	LastReview      string `json:"last_review"`
}

// ListingStats reports found=false when the listing has no reviews.
func (db *DB) ListingStats(ctx context.Context, listingID int64) (st Stats, found bool, err error) {
	st.ListingID = listingID
	err = db.pool.QueryRow(ctx, `
		SELECT count(*),
		       count(DISTINCT reviewer_id),
		       coalesce(to_char(min(review_date), 'YYYY-MM-DD'), ''),
		       coalesce(to_char(max(review_date), 'YYYY-MM-DD'), '')
		FROM reviews
		WHERE listing_id = $1`, listingID).
		Scan(&st.ReviewCount, &st.UniqueReviewers, &st.FirstReview, &st.LastReview)
	if err != nil {
		return Stats{}, false, fmt.Errorf("query stats: %w", err)
	}
	return st, st.ReviewCount > 0, nil
}
