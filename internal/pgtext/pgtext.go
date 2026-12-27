// Package pgtext fits text to what Postgres can store.
package pgtext

import (
	"strings"
	"unicode/utf8"
)

// Storable replaces what a Postgres text value refuses: NUL and invalid UTF-8.
func Storable(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", "\uFFFD"), "\uFFFD")
}

// Cut returns at most n bytes of s, cut between runes.
func Cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
