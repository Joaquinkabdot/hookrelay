// Package id generates opaque, prefixed identifiers and secrets.
package id

import (
	"crypto/rand"
	"strings"
)

// New returns a random identifier such as "evt_x3k9...": the prefix, an
// underscore and 128 bits of crypto/rand entropy in lowercase base32.
func New(prefix string) string {
	return prefix + "_" + strings.ToLower(rand.Text())
}
