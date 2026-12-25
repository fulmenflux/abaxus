package pipeline

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func openStore(t *testing.T, dir string) *KeyStore {
	t.Helper()
	s, err := OpenKeyStore(dir, 8)
	require.NoError(t, err)
	return s
}

func TestKeyStoreCommitsKeysAndOffsetTogether(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)

	_, ok, err := s.Get("p", []byte("k1"))
	require.NoError(t, err)
	require.False(t, ok, "a key never written must read as absent")

	off, err := s.Offset("raw", 3)
	require.NoError(t, err)
	require.Zero(t, off)

	require.NoError(t, s.Apply(Commit{Topic: "raw", Partition: 3, Next: 42,
		Keys: []CommitKey{{Project: "p", Key: []byte("k1"), Entry: Entry{PayloadHash: "h1", FirstSeen: 7}}}}))
	require.NoError(t, s.Close())

	// A restart sees both, or neither: here, both.
	s = openStore(t, dir)
	defer func() { _ = s.Close() }()
	e, ok, err := s.Get("p", []byte("k1"))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, Entry{PayloadHash: "h1", FirstSeen: 7}, e)
	off, err = s.Offset("raw", 3)
	require.NoError(t, err)
	require.EqualValues(t, 42, off)

	// Projects and partitions are separate namespaces.
	_, ok, _ = s.Get("other", []byte("k1"))
	require.False(t, ok)
	off, _ = s.Offset("raw", 4)
	require.Zero(t, off)
}

func evMsg(t *testing.T, project, id, hash string) kafka.Message {
	t.Helper()
	m, err := RawMessage(&domain.Event{ID: id, Source: "src", ProjectID: project, Subject: "cust", Type: "m", PayloadHash: hash}, RecordFormatJSON)
	require.NoError(t, err)
	return m
}

func testStage(t *testing.T) *Stage {
	t.Helper()
	return &Stage{store: openStore(t, t.TempDir()), now: func() time.Time { return time.Unix(1000, 0) }}
}

func TestDecideNewDuplicateConflictUndecodable(t *testing.T) {
	s := testStage(t)
	defer func() { _ = s.store.Close() }()

	d, err := s.decide([]kafka.Message{
		evMsg(t, "p", "a", "h1"),
		evMsg(t, "p", "a", "h1"), // copy inside the batch: duplicate
		evMsg(t, "p", "a", "h2"), // same id, other content: conflict
		evMsg(t, "p", "b", "h3"),
		evMsg(t, "q", "a", "h1"), // other project: independent
		{Value: []byte("{not json")},
	})
	require.NoError(t, err)
	require.Len(t, d.accepted, 3, "a, b, and a of project q")
	require.Equal(t, 1, d.dups)
	require.Equal(t, 1, d.conflicts)
	require.Equal(t, 1, d.undecoded)
	require.Len(t, d.anomalies, 2)
	require.Len(t, d.keys, 3)

	// Output is keyed by customer and carries where it came from.
	require.Equal(t, "p\x00cust", string(d.accepted[0].Key))
	require.Len(t, d.accepted[0].Headers, 2)

	var a Anomaly
	require.NoError(t, json.Unmarshal(d.anomalies[0].Value, &a))
	require.Equal(t, KindPayloadConflict, a.Kind)
	require.Equal(t, "h1", a.ExistingHash)
	require.Equal(t, "h2", a.IncomingHash)
}

func TestDecideAgainstCommittedKeys(t *testing.T) {
	s := testStage(t)
	defer func() { _ = s.store.Close() }()

	first, err := s.decide([]kafka.Message{evMsg(t, "p", "a", "h1")})
	require.NoError(t, err)
	require.NoError(t, s.store.Apply(Commit{Topic: "raw", Next: 1, Keys: first.keys}))

	// The same decision after "restart": the key is known, so it is a duplicate.
	again, err := s.decide([]kafka.Message{evMsg(t, "p", "a", "h1"), evMsg(t, "p", "a", "zzz")})
	require.NoError(t, err)
	require.Empty(t, again.accepted)
	require.Equal(t, 1, again.dups)
	require.Equal(t, 1, again.conflicts)

	// A replay of a batch whose keys were NOT committed decides the same again.
	s2 := testStage(t)
	defer func() { _ = s2.store.Close() }()
	r1, _ := s2.decide([]kafka.Message{evMsg(t, "p", "a", "h1")})
	r2, _ := s2.decide([]kafka.Message{evMsg(t, "p", "a", "h1")})
	require.Equal(t, len(r1.accepted), len(r2.accepted))
	require.Len(t, r2.accepted, 1)
}

func TestParsePartitions(t *testing.T) {
	got, err := ParsePartitions("", 3)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, got)
	got, err = ParsePartitions("0-2, 5,1", 8)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2, 5}, got)
	for _, bad := range []string{"9", "2-1", "x", "-1", "0-8"} {
		_, err = ParsePartitions(bad, 8)
		require.Error(t, err, bad)
	}
}

func TestRawKeyGroupsCopiesOfOneIdentity(t *testing.T) {
	require.Equal(t, RawKey("p", "s", "1"), RawKey("p", "s", "1"))
	require.NotEqual(t, RawKey("p", "s", "1"), RawKey("q", "s", "1"))
	require.NotEqual(t, RawKey("p", "s", "1"), RawKey("p", "s", "2"))
}
