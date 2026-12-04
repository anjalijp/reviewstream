// Package api serves read-only HTTP endpoints over the stored reviews.
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/anjalijp/reviewstream/internal/database"
	"github.com/anjalijp/reviewstream/internal/models"
)

const (
	defaultLimit = 20
	maxLimit     = 100
)

// Reader is the database access the API needs.
type Reader interface {
	Ping(ctx context.Context) error
	ListingReviews(ctx context.Context, listingID int64, limit int) ([]models.Review, error)
	ListingStats(ctx context.Context, listingID int64) (database.Stats, bool, error)
}

func NewHandler(db Reader, log *slog.Logger) http.Handler {
	h := &handler{db: db, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.health)
	mux.HandleFunc("GET /listings/{id}/reviews", h.reviews)
	mux.HandleFunc("GET /listings/{id}/stats", h.stats)
	return logRequests(mux, log)
}

type handler struct {
	db  Reader
	log *slog.Logger
}

func (h *handler) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.db.Ping(ctx); err != nil {
		h.log.Warn("health check failed", "err", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) reviews(w http.ResponseWriter, r *http.Request) {
	id, ok := listingID(w, r)
	if !ok {
		return
	}
	limit := defaultLimit
	if s := r.URL.Query().Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxLimit {
			writeError(w, http.StatusBadRequest, "limit must be a number from 1 to 100")
			return
		}
		limit = n
	}
	reviews, err := h.db.ListingReviews(r.Context(), id, limit)
	if err != nil {
		h.internalError(w, err)
		return
	}
	if len(reviews) == 0 {
		writeError(w, http.StatusNotFound, "no reviews for this listing")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"listing_id": strconv.FormatInt(id, 10), "reviews": reviews})
}

func (h *handler) stats(w http.ResponseWriter, r *http.Request) {
	id, ok := listingID(w, r)
	if !ok {
		return
	}
	st, found, err := h.db.ListingStats(r.Context(), id)
	if err != nil {
		h.internalError(w, err)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "no reviews for this listing")
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func listingID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "listing id must be a positive number")
		return 0, false
	}
	return id, true
}

// internalError logs the error but hides database details from the client.
func (h *handler) internalError(w http.ResponseWriter, err error) {
	h.log.Error("request failed", "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func logRequests(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Info("request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds())
	})
}
