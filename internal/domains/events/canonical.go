package events

import (
	"encoding/json"
	"slices"
)

// appendCanonicalJSON appends the canonical form of raw to dst: the bytes that
// json.Marshal produces after json.Unmarshal into an interface value (object
// keys sorted, insignificant whitespace removed, numbers re-formatted from
// float64, strings re-escaped). That form is part of the payload hash, which
// identifies conflicts and replays, so it must never change: the fast path
// below only accepts input whose canonical form it can write without decoding,
// and everything else goes through the original decode and encode. Invalid JSON
// is hashed as the raw bytes, as before.
func appendCanonicalJSON(dst []byte, raw json.RawMessage) []byte {
	if len(raw) == 0 {
		return dst
	}
	if out, ok := appendCanonicalFlat(dst, raw); ok {
		return out
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return append(dst, raw...)
	}
	b, err := json.Marshal(v) // map keys are emitted sorted
	if err != nil {
		return append(dst, raw...)
	}
	return append(dst, b...)
}

// canonicalJSON is appendCanonicalJSON as a string.
func canonicalJSON(raw json.RawMessage) string { return string(appendCanonicalJSON(nil, raw)) }

// flatMember is one "key": value pair of a flat object, as offsets into the
// input: both the key (without quotes) and the value are copied verbatim.
type flatMember struct{ k0, k1, v0, v1 int }

// maxFlatMembers bounds the members kept on the stack; larger objects take the
// slow path.
const maxFlatMembers = 32

// appendCanonicalFlat handles the common shape of event properties: one flat
// object whose keys and string values are printable ASCII that json.Marshal
// writes unchanged, and whose other values are true, false, null or integers
// small enough to round-trip exactly through float64. For such input the
// canonical form is the members sorted by key, without whitespace, each copied
// byte for byte. It reports false, leaving dst unchanged, for anything else:
// nesting, escapes, non-ASCII, fractions, exponents, long integers, duplicate
// keys, invalid JSON.
func appendCanonicalFlat(dst, raw []byte) ([]byte, bool) {
	var stack [maxFlatMembers]flatMember
	members := stack[:0]
	i := skipSpace(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return dst, false
	}
	i = skipSpace(raw, i+1)
	if i < len(raw) && raw[i] == '}' {
		if skipSpace(raw, i+1) != len(raw) {
			return dst, false
		}
		return append(dst, '{', '}'), true
	}
	for {
		var m flatMember
		var ok bool
		if m.k0, m.k1, i, ok = scanPlainString(raw, i); !ok {
			return dst, false
		}
		i = skipSpace(raw, i)
		if i >= len(raw) || raw[i] != ':' {
			return dst, false
		}
		i = skipSpace(raw, i+1)
		if m.v0, i, ok = scanPlainValue(raw, i); !ok {
			return dst, false
		}
		m.v1 = i
		if len(members) == maxFlatMembers {
			return dst, false
		}
		members = append(members, m)
		i = skipSpace(raw, i)
		if i >= len(raw) {
			return dst, false
		}
		if raw[i] == '}' {
			break
		}
		if raw[i] != ',' {
			return dst, false
		}
		i = skipSpace(raw, i+1)
	}
	if skipSpace(raw, i+1) != len(raw) {
		return dst, false
	}

	key := func(m flatMember) []byte { return raw[m.k0:m.k1] }
	slices.SortFunc(members, func(a, b flatMember) int { return compareBytes(key(a), key(b)) })
	for j := 1; j < len(members); j++ {
		if compareBytes(key(members[j-1]), key(members[j])) == 0 {
			return dst, false // duplicate key: Unmarshal keeps the last one; leave that to the slow path
		}
	}

	dst = append(dst, '{')
	for j, m := range members {
		if j > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, raw[m.k0:m.k1]...)
		dst = append(dst, '"', ':')
		dst = append(dst, raw[m.v0:m.v1]...)
	}
	return append(dst, '}'), true
}

func compareBytes(a, b []byte) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	return len(a) - len(b)
}

func skipSpace(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// plainByte reports whether json.Marshal writes c inside a string unchanged:
// printable ASCII except the quote, the backslash and the HTML characters it
// escapes (<, >, &).
func plainByte(c byte) bool {
	return c >= 0x20 && c < 0x7f && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&'
}

// scanPlainString scans a string at b[i] made only of plain bytes and returns
// the offsets of its content and the index after the closing quote.
func scanPlainString(b []byte, i int) (start, end, next int, ok bool) {
	if i >= len(b) || b[i] != '"' {
		return 0, 0, 0, false
	}
	start = i + 1
	for j := start; j < len(b); j++ {
		c := b[j]
		if c == '"' {
			return start, j, j + 1, true
		}
		if !plainByte(c) {
			return 0, 0, 0, false
		}
	}
	return 0, 0, 0, false
}

// maxPlainIntDigits keeps integers below 10^15, which float64 represents
// exactly and json.Marshal prints with the same digits.
const maxPlainIntDigits = 15

// scanPlainValue scans a plain string, true, false, null or a plain integer at
// b[i] and returns its start and the index after it.
func scanPlainValue(b []byte, i int) (start, next int, ok bool) {
	if i >= len(b) {
		return 0, 0, false
	}
	switch c := b[i]; {
	case c == '"':
		_, _, next, ok := scanPlainString(b, i)
		return i, next, ok
	case c == 't':
		return literal(b, i, "true")
	case c == 'f':
		return literal(b, i, "false")
	case c == 'n':
		return literal(b, i, "null")
	case c == '-' || (c >= '0' && c <= '9'):
		j := i
		if c == '-' {
			j++
		}
		d := j
		for j < len(b) && b[j] >= '0' && b[j] <= '9' {
			j++
		}
		digits := j - d
		if digits == 0 || digits > maxPlainIntDigits || (digits > 1 && b[d] == '0') {
			return 0, 0, false
		}
		if j < len(b) && (b[j] == '.' || b[j] == 'e' || b[j] == 'E') {
			return 0, 0, false
		}
		return i, j, true
	}
	return 0, 0, false
}

func literal(b []byte, i int, lit string) (int, int, bool) {
	if len(b)-i < len(lit) || string(b[i:i+len(lit)]) != lit {
		return 0, 0, false
	}
	return i, i + len(lit), true
}
