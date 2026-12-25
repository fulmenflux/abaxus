package pipeline

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

func recordCorpus(t testing.TB) map[string]domain.Event {
	at := time.Date(2026, 12, 25, 10, 30, 15, 123456789, time.UTC)
	cet := time.Date(2026, 7, 1, 23, 59, 59, 1, time.FixedZone("", 2*3600))
	neg := time.Date(2026, 1, 1, 0, 0, 0, 0, time.FixedZone("", -(9*3600+30*60)))
	override := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	dec := func(s string) decimal.Decimal {
		d, err := decimal.NewFromString(s)
		require.NoError(t, err)
		return d
	}
	base := benchEvent(1)
	full := base
	full.Time, full.ReceivedAt = at, at

	withOverride := full
	withOverride.AggregationPeriodOverride = &override

	offsets := full
	offsets.Time, offsets.ReceivedAt = cet, neg

	trailingZeros := full
	trailingZeros.Data.Value = dec("3.500") // the JSON record writes 3.5

	big := full
	big.Data.Value = dec("-123456789012345678901234567890.000000000001")

	unicode := full
	unicode.ID, unicode.Subject, unicode.Source = "évt-ß-日本", "cust\x00with nul", "svc/\"quoted\""
	unicode.Data.Properties = json.RawMessage(`{"name":"Zoë","emoji":"😀","nested":{"a":[1,2.5,null,true]}}`)

	noProps := full
	noProps.Data.Properties = nil
	noProps.Data.SubscriptionID = ""
	noProps.PayloadHash = ""

	return map[string]domain.Event{
		"full":           full,
		"override":       withOverride,
		"offsets":        offsets,
		"trailing zeros": trailingZeros,
		"big decimal":    big,
		"unicode":        unicode,
		"no properties":  noProps,
		"zero event":     {},
	}
}

// The binary record must decode to the event the JSON record decodes to: the
// sink then writes the same row whichever format the gateway used. Compared
// through the JSON encoding, which shows the time offset and the decimal text.
func TestBinaryRecordDecodesLikeJSON(t *testing.T) {
	for name, e := range recordCorpus(t) {
		t.Run(name, func(t *testing.T) {
			viaJSON, err := EncodeRecord(&e, RecordFormatJSON)
			require.NoError(t, err)
			viaBinary, err := EncodeRecord(&e, RecordFormatBinary)
			require.NoError(t, err)
			require.True(t, IsBinaryRecord(viaBinary))
			require.False(t, IsBinaryRecord(viaJSON))

			var fromJSON, fromBinary domain.Event
			require.NoError(t, DecodeRecord(viaJSON, &fromJSON))
			require.NoError(t, DecodeRecord(viaBinary, &fromBinary))

			a, err := json.Marshal(fromJSON)
			require.NoError(t, err)
			b, err := json.Marshal(fromBinary)
			require.NoError(t, err)
			require.JSONEq(t, string(a), string(b))
			require.Equal(t, string(a), string(b), "byte-identical re-encoding")
			require.True(t, fromJSON.Data.Value.Equal(fromBinary.Data.Value))
			require.Equal(t, fromJSON.Data.Value.Exponent(), fromBinary.Data.Value.Exponent(), "same scale reaches PostgreSQL")
			require.True(t, fromJSON.Time.Equal(fromBinary.Time))
			require.Equal(t, fromJSON.AggregationPeriodOverride == nil, fromBinary.AggregationPeriodOverride == nil)
		})
	}
}

// A raw-log value written by the previous version (JSON, produced by
// json.Marshal of domain.Event at bdfc547) must still be read.
func TestDecodeRecordReadsTheOldJSONRecord(t *testing.T) {
	old := []byte(`{"seq":"01HZ0000000000000000000000","id":"evt-1","source":"svc","specversion":"1.0","type":"api_calls",` +
		`"subject":"cust-7","time":"2026-12-25T10:30:15.123456789Z","received_at":"2026-12-25T10:30:16Z","project_id":"proj_1",` +
		`"data":{"subscription_id":"sub_1","value":"3.5","properties":{"region":"eu"}},"payload_hash":"0123"}`)
	var e domain.Event
	require.NoError(t, DecodeRecord(old, &e))
	require.Equal(t, "evt-1", e.ID)
	require.Equal(t, "proj_1", e.ProjectID)
	require.Equal(t, "3.5", e.Data.Value.String())
	require.JSONEq(t, `{"region":"eu"}`, string(e.Data.Properties))
	require.True(t, e.Time.Equal(time.Date(2026, 12, 25, 10, 30, 15, 123456789, time.UTC)))
	require.Nil(t, e.AggregationPeriodOverride)

	// Leading whitespace is still JSON, not an unknown tag.
	require.NoError(t, DecodeRecord(append([]byte(" \n"), old...), &e))
}

func TestDecodeRecordRefusesDamage(t *testing.T) {
	e := recordCorpus(t)["override"]
	rec := AppendBinaryRecord(nil, &e)
	for n := range len(rec) {
		var out domain.Event
		require.Error(t, DecodeRecord(rec[:n], &out), "prefix of %d bytes", n)
	}
	var out domain.Event
	require.Error(t, DecodeRecord(append(bytes.Clone(rec), 0), &out), "trailing byte")
	require.ErrorContains(t, DecodeRecord([]byte{0x02, 1, 2}, &out), "unknown record format tag 0x02")
}

func TestDecodedRecordDoesNotAliasTheMessage(t *testing.T) {
	e := recordCorpus(t)["unicode"]
	rec := AppendBinaryRecord(nil, &e)
	var out domain.Event
	require.NoError(t, DecodeRecord(rec, &out))
	for i := range rec {
		rec[i] = 'x'
	}
	require.Equal(t, e.ID, out.ID)
	require.Equal(t, e.Subject, out.Subject)
	require.JSONEq(t, string(e.Data.Properties), string(out.Data.Properties))
}

func TestRecordJSON(t *testing.T) {
	e := recordCorpus(t)["offsets"]
	j, err := EncodeRecord(&e, RecordFormatJSON)
	require.NoError(t, err)

	got, ok := RecordJSON(j)
	require.True(t, ok)
	require.Equal(t, j, got, "a JSON record is returned as it is")

	got, ok = RecordJSON(AppendBinaryRecord(nil, &e))
	require.True(t, ok)
	require.Equal(t, string(j), string(got), "a binary record becomes the JSON record of the same event")

	bad := []byte{recordTagV1, 0xff}
	got, ok = RecordJSON(bad)
	require.False(t, ok)
	require.Equal(t, bad, got)
}

// The anomaly payload of a conflicting binary record is the event as JSON.
func TestRawJSONOfBinaryRecord(t *testing.T) {
	e := recordCorpus(t)["full"]
	want, err := json.Marshal(&e)
	require.NoError(t, err)
	require.Equal(t, string(want), string(rawJSON(AppendBinaryRecord(nil, &e))))
}

func TestEncodeRecordAppendsIntoCallerBuffer(t *testing.T) {
	e := recordCorpus(t)["full"]
	prefix := []byte("keep")
	out := AppendBinaryRecord(prefix, &e)
	require.Equal(t, "keep", string(out[:4]))
	var got domain.Event
	require.NoError(t, DecodeRecord(out[4:], &got))
	require.Equal(t, e.ID, got.ID)
}

// FuzzDecodeRecord: no input makes the decoder panic, and whatever a binary
// record decodes to encodes back to a record that decodes to the same event.
func FuzzDecodeRecord(f *testing.F) {
	for _, e := range recordCorpus(f) {
		f.Add(AppendBinaryRecord(nil, &e))
		j, _ := json.Marshal(&e)
		f.Add(j)
	}
	f.Add([]byte{recordTagV1})
	f.Add([]byte{recordTagV1, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01})
	f.Fuzz(func(t *testing.T, b []byte) {
		var e domain.Event
		if err := DecodeRecord(b, &e); err != nil || !IsBinaryRecord(b) {
			return
		}
		var again domain.Event
		require.NoError(t, DecodeRecord(AppendBinaryRecord(nil, &e), &again))
		x, err1 := json.Marshal(e)
		y, err2 := json.Marshal(again)
		require.Equal(t, err1 == nil, err2 == nil)
		require.Equal(t, string(x), string(y))
	})
}
