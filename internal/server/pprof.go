package server

import (
	"crypto/subtle"
	"net/http"
	"net/http/pprof"
	"os"
	"strings"
)

// pprofHandlers returns the standard CPU/heap profile endpoints. Production
// deployments can require a token with OBSERVABILITY_PPROF_TOKEN, or disable
// the endpoints entirely with OBSERVABILITY_PPROF_DISABLED=1. An unset token
// keeps the historical local-development behavior.
func pprofHandlers() map[string]http.HandlerFunc {
	if truthy(os.Getenv("OBSERVABILITY_PPROF_DISABLED")) {
		return nil
	}
	token := strings.TrimSpace(os.Getenv("OBSERVABILITY_PPROF_TOKEN"))
	wrap := func(handler http.HandlerFunc) http.HandlerFunc {
		if token == "" {
			return handler
		}
		return func(w http.ResponseWriter, r *http.Request) {
			if !pprofTokenMatches(r, token) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="pprof"`)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			handler(w, r)
		}
	}
	return map[string]http.HandlerFunc{
		"/debug/pprof/":        wrap(pprof.Index),
		"/debug/pprof/cmdline": wrap(pprof.Cmdline),
		"/debug/pprof/profile": wrap(pprof.Profile),
		"/debug/pprof/symbol":  wrap(pprof.Symbol),
		"/debug/pprof/trace":   wrap(pprof.Trace),
	}
}

func pprofTokenMatches(r *http.Request, want string) bool {
	got := strings.TrimSpace(r.Header.Get("X-Observability-Token"))
	if got == "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if len(auth) > 7 && strings.EqualFold(auth[:7], "bearer ") {
			got = strings.TrimSpace(auth[7:])
		}
	}
	if got == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func truthy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}
