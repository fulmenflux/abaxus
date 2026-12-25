package events

import (
	"encoding/json"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// canonicalJSONReference is the original canonicalisation, kept as the
// definition the fast path must match byte for byte. Do not change it: the
// payload hash of every stored event depends on it.
func canonicalJSONReference(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return string(raw)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return string(raw)
	}
	return string(b)
}

// canonicalCorpus covers the fast path, every reason to leave it, and inputs
// that are not JSON at all.
var canonicalCorpus = []string{
	``,
	`{}`,
	` { } `,
	`{"region":"eu","model":"x","user_id":"u1"}`,
	`{"user_id":"u1","region":"eu","model":"x"}`,
	"{\n\t\"b\" : 1 ,\r\n \"a\" : true }",
	`{"a":null,"b":false,"c":true,"d":0,"e":-0,"f":-12,"g":999999999999999}`,
	`{"big":9999999999999999}`,
	`{"big":12345678901234567890}`,
	`{"f":1.0}`, `{"f":1.50}`, `{"f":1e3}`, `{"f":1E-7}`, `{"f":0.000001}`, `{"f":-0.0}`,
	`{"lead":01}`, `{"neg":-}`, `{"x":+1}`,
	`{"html":"<b>&amp;</b>"}`,
	`{"esc":"a\"b"}`, `{"esc":"a\\b"}`, `{"u":"\u00e9"}`, `{"u":"é"}`, `{"u":"\u2028"}`,
	`{"tab":"a	b"}`,
	`{"del":""}`,
	`{"dup":1,"dup":2}`, `{"b":1,"a":2,"b":3}`,
	`{"nested":{"b":1,"a":2}}`, `{"arr":[3,1,2]}`, `{"a":"x","n":{"k":[1,{"z":0,"y":1}]}}`,
	`[1,2,3]`, `"string"`, `42`, `true`, `null`,
	`{"a":1}x`, `{"a":1}}`, `{"a":1,}`, `{,"a":1}`, `{"a"}`, `{"a":}`, `{"a" 1}`, `{a:1}`,
	`{"a":tru}`, `{"a":truex}`, `{"a":nul}`, `{"a":"unterminated}`,
	"{\"bad\":\"\xff\"}", "\xef\xbb\xbf{\"bom\":1}",
	`{"":""}`, `{" ":" "}`, `{"A":1,"a":2,"B":3,"_":4,"0":5}`,
}

func TestCanonicalJSONMatchesReference(t *testing.T) {
	for _, in := range canonicalCorpus {
		if got, want := canonicalJSON(json.RawMessage(in)), canonicalJSONReference(json.RawMessage(in)); got != want {
			t.Errorf("canonicalJSON(%q) = %q, want %q", in, got, want)
		}
	}
}

func FuzzCanonicalJSON(f *testing.F) {
	for _, in := range canonicalCorpus {
		f.Add([]byte(in))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		if got, want := canonicalJSON(in), canonicalJSONReference(in); got != want {
			t.Fatalf("canonicalJSON(%q) = %q, want %q", in, got, want)
		}
	})
}

// TestPayloadHashPinned pins hashes computed by the implementation before the
// fast path (commit 9dd4d8a). A change here means stored events would no
// longer match their re-sends: retries would turn into conflicts.
func TestPayloadHashPinned(t *testing.T) {
	in := func(props string) domain.EventInput {
		return domain.EventInput{Type: "api_calls", Subject: "cust-7",
			Data: domain.EventData{SubscriptionID: "sub_1", Value: decimal.RequireFromString("3.50"), Properties: json.RawMessage(props)}}
	}
	for props, want := range pinnedPayloadHashes {
		if got := payloadHash(in(props)); got != want {
			t.Errorf("payloadHash(properties %q) = %s, want %s", props, got, want)
		}
	}
}

// pinnedPayloadHashes: properties of the event in TestPayloadHashPinned and the
// hash the implementation before the fast path computed for them.
var pinnedPayloadHashes = map[string]string{
	"":   "8de8f5801be1f6986d52593181fea7f3",
	"{}": "2bd6051bba636ae4be211ed2c240bb7e",
	`{"region":"eu","model":"x","user_id":"u1"}`: "d1cf936e4cfb3e0305701f5786727d0f",
	`{"user_id":"u1","model":"x","region":"eu"}`: "d1cf936e4cfb3e0305701f5786727d0f",
	`{"a":1.50,"b":[2,1],"c":{"z":0,"y":"<&>"}}`: "7c37b062af67ef294059e56c10ee7d66",
	`{"n":12345678901234567890,"u":"\u00e9"}`:    "b710f123038d180496d9d5792c48e236",
	`not json`:          "14743c9436eb28f8030ba5a54b3c0c5f",
	`{"dup":1,"dup":2}`: "547bf6c79e4307c4637058380644e658",
}
