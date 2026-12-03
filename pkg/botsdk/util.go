package botsdk

import (
	"crypto/rand"
	"encoding/hex"
)

// randHex returns n cryptographically random bytes as hex. Callers propagate
// the error instead of falling back to a predictable identifier.
func randHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
