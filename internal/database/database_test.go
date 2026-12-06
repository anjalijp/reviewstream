package database

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/anjalijp/reviewstream/internal/models"
)

// Integration tests: they need a real, empty Postgres and are skipped unless
// TEST_DATABASE_URL is set. `make test-integration` starts one and sets it.
func openTestDB(t *testing.T) *DB {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; run make test-integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, err := Open(ctx, url)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(db.Close)

	// Start every test from the real schema with an empty table.
	schema, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(ctx, "DROP TABLE IF EXISTS reviews"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(ctx, string(schema)); err != nil {
		t.Fatalf("apply schema: %v", err)
	}
	return db
}

func review(id, listing int64, date, comment string) models.Review {
	return models.Review{ID: id, ListingID: listing, Date: date, ReviewerID: id * 10, ReviewerName: "Guest", Comments: comment}
}

func countRows(t *testing.T, db *DB) int {
	t.Helper()
	var n int
	if err := db.pool.QueryRow(context.Background(), "SELECT count(*) FROM reviews").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestUpsertIsIdempotent(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	r := review(1, 42, "2024-01-01", "first version")
	for range 3 {
		if err := db.UpsertReview(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d after writing the same review 3 times, want 1", n)
	}

	// A redelivered review with changed content overwrites the stored one.
	r.Comments = "edited"
	if err := db.UpsertReview(ctx, r); err != nil {
		t.Fatal(err)
	}
	got, err := db.ListingReviews(ctx, 42, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Comments != "edited" {
		t.Fatalf("got %+v, want one review with the edited comment", got)
	}
}

func TestListingReviewsNewestFirstWithLimit(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	for _, r := range []models.Review{
		review(1, 42, "2020-05-01", "old"),
		review(2, 42, "2024-03-01", "newest"),
		review(3, 42, "2022-01-15", "middle"),
		review(4, 99, "2025-01-01", "other listing"),
	} {
		if err := db.UpsertReview(ctx, r); err != nil {
			t.Fatal(err)
		}
	}

	got, err := db.ListingReviews(ctx, 42, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != 2 || got[1].ID != 3 {
		t.Fatalf("got ids %v, want [2 3] (newest first, limit 2)", ids(got))
	}
	if got[0].Date != "2024-03-01" {
		t.Errorf("date = %q, want YYYY-MM-DD", got[0].Date)
	}

	none, err := db.ListingReviews(ctx, 7, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(none) != 0 {
		t.Errorf("unknown listing returned %d reviews", len(none))
	}
}

func TestListingStats(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	same := review(3, 42, "2023-06-01", "")
	same.ReviewerID = 10 // same reviewer as review 1
	for _, r := range []models.Review{review(1, 42, "2021-01-01", ""), review(2, 42, "2024-12-31", ""), same} {
		if err := db.UpsertReview(ctx, r); err != nil {
			t.Fatal(err)
		}
	}

	st, found, err := db.ListingStats(ctx, 42)
	if err != nil {
		t.Fatal(err)
	}
	want := Stats{ListingID: 42, ReviewCount: 3, UniqueReviewers: 2, FirstReview: "2021-01-01", LastReview: "2024-12-31"}
	if !found || st != want {
		t.Fatalf("got %+v (found=%v), want %+v", st, found, want)
	}

	if _, found, err := db.ListingStats(ctx, 7); err != nil || found {
		t.Errorf("unknown listing: found=%v err=%v, want found=false", found, err)
	}
}

func ids(rs []models.Review) []int64 {
	out := make([]int64, len(rs))
	for i, r := range rs {
		out[i] = r.ID
	}
	return out
}
