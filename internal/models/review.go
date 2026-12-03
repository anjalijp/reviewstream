package models

import (
	"fmt"
	"strings"
)

// Review is one guest review of an Airbnb listing.
type Review struct {
	ListingID    string `json:"listing_id"`
	ID           string `json:"id"`
	Date         string `json:"date"`
	ReviewerID   string `json:"reviewer_id"`
	ReviewerName string `json:"reviewer_name"`
	Comments     string `json:"comments"`
}

// CSVColumns is the header the producer expects in the input file.
var CSVColumns = []string{"listing_id", "id", "date", "reviewer_id", "reviewer_name", "comments"}

// ReviewFromRecord converts one CSV row into a Review.
// It rejects rows with the wrong number of columns or missing IDs, since
// those can't be keyed or de-duplicated downstream.
func ReviewFromRecord(record []string) (Review, error) {
	if len(record) != len(CSVColumns) {
		return Review{}, fmt.Errorf("expected %d columns, got %d", len(CSVColumns), len(record))
	}
	r := Review{
		ListingID:    strings.TrimSpace(record[0]),
		ID:           strings.TrimSpace(record[1]),
		Date:         strings.TrimSpace(record[2]),
		ReviewerID:   strings.TrimSpace(record[3]),
		ReviewerName: record[4],
		Comments:     record[5],
	}
	if r.ListingID == "" || r.ID == "" {
		return Review{}, fmt.Errorf("listing_id and id are required")
	}
	return r, nil
}

// ValidateHeader checks that the CSV header matches CSVColumns.
func ValidateHeader(header []string) error {
	if len(header) != len(CSVColumns) {
		return fmt.Errorf("expected header %v, got %v", CSVColumns, header)
	}
	for i, col := range CSVColumns {
		// The first column may carry a UTF-8 BOM if the file was exported from Excel.
		if strings.TrimPrefix(strings.TrimSpace(header[i]), "\ufeff") != col {
			return fmt.Errorf("expected header %v, got %v", CSVColumns, header)
		}
	}
	return nil
}
