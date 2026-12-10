package server

import "unicode/utf8"

// PasswordCharacters returns the length of password in characters, the unit
// the password minimum is documented in. Bytes would count a two-byte
// character twice, so the CLI and the offline reset both call this and cannot
// disagree about a non-ASCII password.
func PasswordCharacters(password string) int {
	return utf8.RuneCountInString(password)
}
