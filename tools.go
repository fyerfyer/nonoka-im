//go:build tools

// Package tools pins code-generation binaries so `go mod tidy` keeps their
// transitive checksums. Build-tagged out of every normal build and test.
package tools

import _ "github.com/google/wire/cmd/wire"
