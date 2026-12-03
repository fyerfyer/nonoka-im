package authn

import (
	"encoding/json"
	"math"
	"testing"

	jwt "github.com/golang-jwt/jwt/v5"
)

func TestInt64AcceptsStringAndLegacyNumbers(t *testing.T) {
	const aboveFloatPrecision = int64(1<<53 + 1)
	cases := []struct {
		name  string
		value any
		want  int64
		ok    bool
	}{
		{name: "string", value: "9007199254740993", want: aboveFloatPrecision, ok: true},
		{name: "json number", value: json.Number("9007199254740993"), want: aboveFloatPrecision, ok: true},
		{name: "int64", value: aboveFloatPrecision, want: aboveFloatPrecision, ok: true},
		{name: "int", value: 42, want: 42, ok: true},
		{name: "float64", value: float64(42), want: 42, ok: true},
		{name: "fractional float", value: 42.5, ok: false},
		{name: "zero", value: "0", ok: false},
		{name: "negative", value: "-1", ok: false},
		{name: "bad string", value: "abc", ok: false},
		{name: "overflow", value: uint64(math.MaxUint64), ok: false},
		{name: "nil", value: nil, ok: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			claims := jwt.MapClaims{"user_id": tc.value}
			got, ok := Int64(claims, "user_id")
			if ok != tc.ok || got != tc.want {
				t.Fatalf("Int64(%v) = (%d, %v), want (%d, %v)", tc.value, got, ok, tc.want, tc.ok)
			}
		})
	}
	if _, ok := Int64(nil, "user_id"); ok {
		t.Fatal("nil claims must not contain a user ID")
	}
	if _, ok := Int64(jwt.MapClaims{}, "user_id"); ok {
		t.Fatal("missing claim must not contain a user ID")
	}
}
