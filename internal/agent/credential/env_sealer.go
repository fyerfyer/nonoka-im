package credential

import (
	"encoding/base64"
	"fmt"
)

// EnvSealer implements the credential Sealer interface using the deployment
// AGENT_SECRET_KEY. Credentials are sealed with AES-256-GCM and base64 encoded
// for storage in a text column.
type EnvSealer struct{ Key []byte }

func (s EnvSealer) Seal(plain string) (string, error) {
	if len(s.Key) < 32 {
		return "", fmt.Errorf("AGENT_SECRET_KEY must contain at least 32 bytes")
	}
	sealed, err := Seal(s.Key, []byte(plain))
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(sealed), nil
}

func (s EnvSealer) Open(sealed string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(sealed)
	if err != nil {
		return "", err
	}
	if len(s.Key) < 32 {
		return "", fmt.Errorf("AGENT_SECRET_KEY must contain at least 32 bytes")
	}
	plain, err := Open(s.Key, raw)
	if err != nil {
		return "", err
	}
	return string(plain), nil
}
