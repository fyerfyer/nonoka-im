// Package envguard validates deployment secrets that are injected through the
// environment. The demo values published in the repository are convenient for
// local stacks but must never be used in a production deployment.
package envguard

import (
	"fmt"
	"os"
	"strings"
)

// Options controls how a validation pass reads and reports values.
type Options struct {
	// Env is the value of NONOKA_ENV. Empty or any value other than
	// "production" keeps the warning-only local/demo behavior.
	Env string
	// Getenv defaults to os.Getenv.
	Getenv func(string) string
	// Warnf defaults to a no-op. Pass a logger helper to surface local/demo
	// warnings without failing startup.
	Warnf func(format string, args ...any)
}

// Secret describes one environment value required by a worker.
type Secret struct {
	// Name is the primary environment variable.
	Name string
	// Fallback is an alternative variable used when Name is empty, such as
	// BOT_SECRET_KEY falling back to AGENT_SECRET_KEY.
	Fallback string
	// Required rejects an empty effective value when NONOKA_ENV=production.
	Required bool
	// MinLength is the minimum effective value length in bytes; 0 disables it.
	MinLength int
}

// Validate checks the supplied secrets. In production it returns an error for
// missing required secrets and for published demo or weak values. Outside
// production it warns and continues so local/demo stacks keep working.
func (o Options) Validate(secrets ...Secret) error {
	getenv := o.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	warnf := o.Warnf
	if warnf == nil {
		warnf = func(string, ...any) {}
	}
	production := IsProduction(o.Env)

	for _, spec := range secrets {
		name := spec.Name
		value := strings.TrimSpace(getenv(name))
		if value == "" && spec.Fallback != "" {
			if fallback := strings.TrimSpace(getenv(spec.Fallback)); fallback != "" {
				name, value = spec.Fallback, fallback
			}
		}
		if value == "" {
			msg := fmt.Sprintf("%s is empty", name)
			if production && spec.Required {
				return fmt.Errorf("%s; set a strong value before NONOKA_ENV=production", msg)
			}
			warnf("%s; local/demo mode continues", msg)
			continue
		}
		if Weak(value) {
			msg := fmt.Sprintf("%s is a published demo or weak value", name)
			if production {
				return fmt.Errorf("%s; set a random value of at least %d bytes before NONOKA_ENV=production", msg, max(spec.MinLength, 32))
			}
			warnf("%s; local/demo mode continues", msg)
			continue
		}
		if spec.MinLength > 0 && len(value) < spec.MinLength {
			msg := fmt.Sprintf("%s must contain at least %d bytes", name, spec.MinLength)
			if production {
				return fmt.Errorf("%s; set a strong value before NONOKA_ENV=production", msg)
			}
			warnf("%s; local/demo mode continues", msg)
		}
	}
	return nil
}

// IsProduction reports whether env selects the production profile.
func IsProduction(env string) bool {
	return strings.EqualFold(strings.TrimSpace(env), "production")
}

// Weak reports whether value is one of the demo defaults, a placeholder that
// still says "change-me"/"do-not-use", or otherwise obviously unsuitable for a
// production secret.
func Weak(value string) bool {
	lower := strings.ToLower(strings.TrimSpace(value))
	if lower == "" {
		return true
	}
	if strings.HasPrefix(lower, "nonoka-local-") {
		return true
	}
	for _, marker := range []string{"change-me", "changeme", "do-not-use-in-production"} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}
