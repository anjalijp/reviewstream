package consumer

import (
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func TestDecode(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		wantErr bool
	}{
		{"valid review", `{"listing_id":"155305","id":"409437","date":"2011-07-31","reviewer_id":"844309","reviewer_name":"Jillian","comments":"Nice"}`, false},
		{"not JSON", `not json`, true},
		{"id is not a number", `{"listing_id":"155305","id":"abc","date":"2011-07-31","reviewer_id":"1"}`, true},
		{"missing id", `{"listing_id":"155305","date":"2011-07-31","reviewer_id":"1"}`, true},
		{"bad date", `{"listing_id":"155305","id":"1","date":"yesterday","reviewer_id":"1"}`, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			review, err := decode(&kafka.Message{Value: []byte(tt.value)})
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && review.ID != 409437 {
				t.Errorf("id = %d, want 409437", review.ID)
			}
		})
	}
}
