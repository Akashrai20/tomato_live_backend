package ids

import (
	"regexp"

	"github.com/google/uuid"
)

var validIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

// New returns a new UUIDv4 string.
func New() string {
	return uuid.NewString()
}

// Prefixed returns a readable unique ID with a prefix, e.g. ord_<uuid>.
func Prefixed(prefix string) string {
	return prefix + "_" + uuid.NewString()
}

// IsValid checks that an external identifier is safe, bounded, and non-empty.
func IsValid(id string) bool {
	return validIDPattern.MatchString(id)
}
