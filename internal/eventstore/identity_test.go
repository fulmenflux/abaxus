package eventstore

import (
	"bytes"
	"strings"
	"testing"
)

// The 16-byte identity must stay the prefix of KeyHash: stored keys written
// before and after any change to how it is computed have to compare equal.
func TestIdentityKeyMatchesKeyHash(t *testing.T) {
	cases := []struct{ name, source, id string }{
		{"empty", "", ""},
		{"typical", "svc", "evt-12345"},
		{"unicode", "dienst/äöü", "ereignis-€"},
		{"separator in id", "a", "b\x1fc"},
		{"fills the stack buffer", strings.Repeat("s", 127), strings.Repeat("i", 128)},
		{"longer than the stack buffer", strings.Repeat("s", 300), strings.Repeat("i", 700)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := storedKey(KeyHash(tc.source, tc.id))
			if got := IdentityKey(tc.source, tc.id); !bytes.Equal(got, want) {
				t.Fatalf("IdentityKey = %x, want %x", got, want)
			}
			if got := keyBytes(tc.source, tc.id); !bytes.Equal(got, want) {
				t.Fatalf("keyBytes = %x, want %x", got, want)
			}
			prefix := []byte("proj\x00")
			got := AppendIdentityKey(append([]byte(nil), prefix...), tc.source, tc.id)
			if !bytes.Equal(got, append(prefix, want...)) {
				t.Fatalf("AppendIdentityKey = %x, want prefix then %x", got, want)
			}
		})
	}
}

// Each keyBytes result is stored separately in the statement arguments, so
// two calls must not share memory.
func TestKeyBytesResultsAreIndependent(t *testing.T) {
	a := keyBytes("svc", "a")
	b := keyBytes("svc", "b")
	keep := append([]byte(nil), a...)
	b[0] ^= 0xff
	if !bytes.Equal(a, keep) {
		t.Fatal("keyBytes results alias each other")
	}
}

func TestAppendIdentityKeyAllocations(t *testing.T) {
	buf := make([]byte, 0, 64)
	if n := testing.AllocsPerRun(100, func() {
		_ = AppendIdentityKey(buf[:0], "svc", "evt-12345")
	}); n != 0 {
		t.Fatalf("AppendIdentityKey into a large enough buffer: %v allocations, want 0", n)
	}
}
