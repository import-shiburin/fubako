package store

import (
	"sort"
	"strings"
)

const (
	FlagSeen     = `\Seen`
	FlagAnswered = `\Answered`
	FlagFlagged  = `\Flagged`
	FlagDeleted  = `\Deleted`
	FlagDraft    = `\Draft`
)

var systemFlags = map[string]string{
	`\seen`:     FlagSeen,
	`\answered`: FlagAnswered,
	`\flagged`:  FlagFlagged,
	`\deleted`:  FlagDeleted,
	`\draft`:    FlagDraft,
}

// CanonicalFlags fixes the case of system flags, drops duplicates (flags are
// case-insensitive) and flags IMAP can't carry, and sorts.
func CanonicalFlags(flags []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(flags))
	for _, f := range flags {
		if !validFlag(f) {
			continue
		}
		if c, ok := systemFlags[strings.ToLower(f)]; ok {
			f = c
		} else if strings.HasPrefix(f, `\`) {
			// RFC 9051 §9: servers must not generate flag-extensions
			continue
		}
		k := strings.ToLower(f)
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, f)
	}
	sort.Strings(out)
	return out
}

// validFlag reports whether f is an atom, optionally after a backslash
// (RFC 9051 §9 flag); Sieve flags built from header values may be anything.
func validFlag(f string) bool {
	f = strings.TrimPrefix(f, `\`)
	if f == "" {
		return false
	}
	for i := 0; i < len(f); i++ {
		if c := f[i]; c <= ' ' || c >= 0x7f || strings.IndexByte(`(){%*"\]`, c) >= 0 {
			return false
		}
	}
	return true
}

func splitFlags(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, " ")
}

func HasFlag(flags []string, f string) bool {
	for _, x := range flags {
		if strings.EqualFold(x, f) {
			return true
		}
	}
	return false
}

type StoreOp int

const (
	FlagsSet StoreOp = iota
	FlagsAdd
	FlagsRemove
)

func applyFlags(cur []string, op StoreOp, flags []string) []string {
	switch op {
	case FlagsSet:
		return CanonicalFlags(flags)
	case FlagsAdd:
		return CanonicalFlags(append(append([]string{}, cur...), flags...))
	}
	var out []string
	for _, f := range cur {
		if !HasFlag(flags, f) {
			out = append(out, f)
		}
	}
	return CanonicalFlags(out)
}
