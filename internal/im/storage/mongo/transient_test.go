package mongostore

import (
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/fyerfyer/nonoka-im/internal/transient"
)

func TestMarkTransientClassifiesMongoAvailabilityErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "primary stepdown", err: mongo.CommandError{Code: 10107, Message: "not primary"}, want: true},
		{name: "shutdown", err: mongo.CommandError{Code: 91, Message: "shutdown in progress"}, want: true},
		{name: "max time expired", err: mongo.CommandError{Code: 50, Message: "maxTimeMS expired"}, want: true},
		{name: "duplicate key", err: mongo.CommandError{Code: 11000, Message: "duplicate key"}, want: false},
		{name: "data error", err: errors.New("invalid document"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := transient.Is(markTransient(tt.err)); got != tt.want {
				t.Fatalf("markTransient(%v) transient = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestMarkTransientPreservesExistingSentinel(t *testing.T) {
	err := transient.Mark(errors.New("server selection failed"))
	if got := markTransient(err); !errors.Is(got, err) {
		t.Fatalf("markTransient wrapped an already transient error: %v", got)
	}
}
