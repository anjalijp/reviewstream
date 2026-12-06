package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anjalijp/reviewstream/internal/database"
	"github.com/anjalijp/reviewstream/internal/models"
)

// fakeDB stands in for Postgres: it knows one listing, 42, and can be told to fail.
type fakeDB struct {
	err       error // returned by every method when set
	lastLimit int   // limit passed to the last ListingReviews call
}

func (f *fakeDB) Ping(context.Context) error { return f.err }

func (f *fakeDB) ListingReviews(_ context.Context, id int64, limit int) ([]models.Review, error) {
	f.lastLimit = limit
	if f.err != nil {
		return nil, f.err
	}
	if id != 42 {
		return []models.Review{}, nil
	}
	return []models.Review{{ListingID: 42, ID: 2, Date: "2024-01-02"}, {ListingID: 42, ID: 1, Date: "2024-01-01"}}, nil
}

func (f *fakeDB) ListingStats(_ context.Context, id int64) (database.Stats, bool, error) {
	if f.err != nil {
		return database.Stats{}, false, f.err
	}
	if id != 42 {
		return database.Stats{ListingID: id}, false, nil
	}
	return database.Stats{ListingID: 42, ReviewCount: 2, UniqueReviewers: 2, FirstReview: "2024-01-01", LastReview: "2024-01-02"}, true, nil
}

func serve(t *testing.T, db Reader, path string) *httptest.ResponseRecorder {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	rec := httptest.NewRecorder()
	NewHandler(db, log).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestEndpoints(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		dbErr      error
		wantStatus int
		wantBody   string // substring of the response body
	}{
		{"health ok", "/healthz", nil, 200, `"status":"ok"`},
		{"health with database down", "/healthz", errors.New("connection refused"), 503, `"status":"unavailable"`},

		{"reviews", "/listings/42/reviews", nil, 200, `"id":"2"`},
		{"reviews with limit", "/listings/42/reviews?limit=5", nil, 200, `"listing_id":"42"`},
		{"reviews of unknown listing", "/listings/7/reviews", nil, 404, "no reviews"},
		{"non-numeric listing id", "/listings/abc/reviews", nil, 400, "positive number"},
		{"negative listing id", "/listings/-1/reviews", nil, 400, "positive number"},
		{"limit zero", "/listings/42/reviews?limit=0", nil, 400, "limit"},
		{"limit too large", "/listings/42/reviews?limit=500", nil, 400, "limit"},
		{"limit not a number", "/listings/42/reviews?limit=ten", nil, 400, "limit"},

		{"stats", "/listings/42/stats", nil, 200, `"review_count":2`},
		{"stats of unknown listing", "/listings/7/stats", nil, 404, "no reviews"},

		{"unknown path", "/nope", nil, 404, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := serve(t, &fakeDB{err: tt.dbErr}, tt.path)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tt.wantStatus, rec.Body)
			}
			if !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Errorf("body %q does not contain %q", rec.Body, tt.wantBody)
			}
		})
	}
}

func TestDatabaseErrorIsHiddenFromClient(t *testing.T) {
	secret := errors.New(`relation "reviews" does not exist`)
	for _, path := range []string{"/listings/42/reviews", "/listings/42/stats"} {
		rec := serve(t, &fakeDB{err: secret}, path)
		if rec.Code != 500 {
			t.Errorf("%s: status = %d, want 500", path, rec.Code)
		}
		if strings.Contains(rec.Body.String(), "relation") {
			t.Errorf("%s: response leaks the database error: %s", path, rec.Body)
		}
	}
}

func TestReviewsLimit(t *testing.T) {
	tests := []struct {
		query string
		want  int
	}{
		{"", 20},
		{"?limit=1", 1},
		{"?limit=100", 100},
	}
	for _, tt := range tests {
		db := &fakeDB{}
		serve(t, db, "/listings/42/reviews"+tt.query)
		if db.lastLimit != tt.want {
			t.Errorf("query %q: limit passed to database = %d, want %d", tt.query, db.lastLimit, tt.want)
		}
	}
}

func TestResponsesAreJSON(t *testing.T) {
	rec := serve(t, &fakeDB{}, "/listings/42/stats")
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var st database.Stats
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("body is not valid JSON: %v", err)
	}
	if st.ListingID != 42 {
		t.Errorf("listing_id = %d, want 42", st.ListingID)
	}
}
