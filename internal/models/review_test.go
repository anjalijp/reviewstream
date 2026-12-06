package models

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestReviewFromRecord(t *testing.T) {
	valid := []string{"155305", "409437", "2011-07-31", "844309", "Jillian", "Lovely stay"}

	// with returns a copy of valid with one column replaced.
	with := func(i int, v string) []string {
		r := append([]string(nil), valid...)
		r[i] = v
		return r
	}

	tests := []struct {
		name    string
		record  []string
		wantErr string
	}{
		{"valid row", valid, ""},
		{"spaces around ids are trimmed", with(0, " 155305 "), ""},
		{"too few columns", valid[:5], "expected 6 columns"},
		{"non-numeric listing id", with(0, "abc"), "listing_id"},
		{"empty review id", with(1, ""), "id"},
		{"non-numeric reviewer id", with(3, "x1"), "reviewer_id"},
		{"bad date", with(2, "31/07/2011"), "invalid date"},
		{"impossible date", with(2, "2011-02-30"), "invalid date"},
		{"zero id", with(1, "0"), "must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ReviewFromRecord(tt.record)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got.ListingID != 155305 || got.ID != 409437 || got.ReviewerID != 844309 {
					t.Errorf("ids not parsed: %+v", got)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestValidateHeader(t *testing.T) {
	tests := []struct {
		name    string
		header  []string
		wantErr bool
	}{
		{"exact header", CSVColumns, false},
		{"Excel byte-order mark on first column", append([]string{"\ufefflisting_id"}, CSVColumns[1:]...), false},
		{"wrong column name", []string{"listing", "id", "date", "reviewer_id", "reviewer_name", "comments"}, true},
		{"missing column", CSVColumns[:5], true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateHeader(tt.header); (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// IDs above 2^53 must survive a JSON round trip exactly, and appear as strings.
func TestReviewJSONKeepsLargeIDsAsStrings(t *testing.T) {
	in := Review{ListingID: 1234748296503132740, ID: 1247242404286026944, Date: "2024-09-09", ReviewerID: 7}

	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"id":"1247242404286026944"`) {
		t.Errorf("id not encoded as a string: %s", b)
	}

	var out Review
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if out != in {
		t.Errorf("round trip changed the review:\n got %+v\nwant %+v", out, in)
	}
}
