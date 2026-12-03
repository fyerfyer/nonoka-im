// Package authn contains small JWT claim helpers shared by the HTTP, gRPC and
// WebSocket authentication paths. Keeping the numeric parsing in one place
// avoids the float64 precision trap when the same token is inspected by
// different transports.
package authn

import (
	"encoding/json"
	"math"
	"strconv"

	jwt "github.com/golang-jwt/jwt/v5"
)

// Int64 returns a positive int64 claim. Tokens are issued with string user and
// agent IDs so values above 2^53 remain exact, but numeric claims and legacy
// float64 tokens are accepted for compatibility.
func Int64(claims jwt.MapClaims, key string) (int64, bool) {
	if claims == nil {
		return 0, false
	}
	value, ok := claims[key]
	if !ok {
		return 0, false
	}
	switch v := value.(type) {
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 {
			return 0, false
		}
		return n, true
	case json.Number:
		n, err := v.Int64()
		if err != nil || n <= 0 {
			return 0, false
		}
		return n, true
	case float64:
		if v <= 0 || v > math.MaxInt64 || math.Trunc(v) != v {
			return 0, false
		}
		return int64(v), true
	case float32:
		if v <= 0 || math.Trunc(float64(v)) != float64(v) {
			return 0, false
		}
		return int64(v), true
	case int:
		if v <= 0 {
			return 0, false
		}
		return int64(v), true
	case int32:
		if v <= 0 {
			return 0, false
		}
		return int64(v), true
	case int64:
		if v <= 0 {
			return 0, false
		}
		return v, true
	case uint:
		if v == 0 || uint64(v) > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case uint64:
		if v == 0 || v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
}

// String returns a non-empty string claim.
func String(claims jwt.MapClaims, key string) (string, bool) {
	if claims == nil {
		return "", false
	}
	value, ok := claims[key].(string)
	if !ok || value == "" {
		return "", false
	}
	return value, true
}
