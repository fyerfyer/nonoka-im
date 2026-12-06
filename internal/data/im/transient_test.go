package imdata

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/fyerfyer/nonoka-im/internal/transient"
)

func TestMarkTransientClassifiesPostgresAvailabilityErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "deadlock", err: &pgconn.PgError{Code: "40P01"}, want: true},
		{name: "serialization", err: &pgconn.PgError{Code: "40001"}, want: true},
		{name: "connection exception", err: &pgconn.PgError{Code: "08006"}, want: true},
		{name: "admin shutdown", err: &pgconn.PgError{Code: "57P01"}, want: true},
		{name: "too many connections", err: &pgconn.PgError{Code: "53300"}, want: true},
		{name: "unique violation", err: &pgconn.PgError{Code: "23505"}, want: false},
		{name: "wrapped sentinel", err: fmt.Errorf("query: %w", transient.ErrTransient), want: true},
		{name: "plain error", err: errors.New("invalid query"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := transient.Is(markTransient(tt.err)); got != tt.want {
				t.Fatalf("markTransient(%v) transient = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
