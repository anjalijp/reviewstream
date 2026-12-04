package models

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const DateLayout = "2006-01-02"

// Review is one guest review. IDs are strings in JSON because they exceed 2^53,
// which JavaScript numbers cannot represent exactly.
type Review struct {
	ListingID    int64  `json:"listing_id,string"`
	ID           int64  `json:"id,string"`
	Date         string `json:"date"`
	ReviewerID   int64  `json:"reviewer_id,string"`
	ReviewerName string `json:"reviewer_name"`
	Comments     string `json:"comments"`
}

var CSVColumns = []string{"listing_id", "id", "date", "reviewer_id", "reviewer_name", "comments"}

// ReviewFromRecord parses and validates one CSV row.
func ReviewFromRecord(record []string) (Review, error) {
	if len(record) != len(CSVColumns) {
		return Review{}, fmt.Errorf("expected %d columns, got %d", len(CSVColumns), len(record))
	}
	var r Review
	var err error
	if r.ListingID, err = parseID("listing_id", record[0]); err != nil {
		return Review{}, err
	}
	if r.ID, err = parseID("id", record[1]); err != nil {
		return Review{}, err
	}
	if r.ReviewerID, err = parseID("reviewer_id", record[3]); err != nil {
		return Review{}, err
	}
	r.Date = strings.TrimSpace(record[2])
	r.ReviewerName = record[4]
	r.Comments = record[5]
	return r, r.Validate()
}

// Validate checks the IDs are positive and the date is YYYY-MM-DD.
func (r Review) Validate() error {
	if r.ID <= 0 || r.ListingID <= 0 {
		return errors.New("id and listing_id must be positive")
	}
	if _, err := time.Parse(DateLayout, r.Date); err != nil {
		return fmt.Errorf("invalid date %q", r.Date)
	}
	return nil
}

func parseID(name, s string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s %q is not a valid id", name, s)
	}
	return n, nil
}

func ValidateHeader(header []string) error {
	if len(header) != len(CSVColumns) {
		return fmt.Errorf("expected header %v, got %v", CSVColumns, header)
	}
	for i, col := range CSVColumns {
		// Excel exports may start with a byte-order mark.
		if strings.TrimPrefix(strings.TrimSpace(header[i]), "\ufeff") != col {
			return fmt.Errorf("expected header %v, got %v", CSVColumns, header)
		}
	}
	return nil
}
