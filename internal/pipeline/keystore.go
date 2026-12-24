package pipeline

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/sstable"
)

// KeyStore is the dedup stage's local, durable map from event identity to the
// payload hash first seen for it (ADR-021). It is an embedded LSM tree: a
// lookup of a key that was never written is answered by the per-table Bloom
// filters without touching disk, which is the common case for new events.
//
// Keys and the consumed log offsets live in the same database, and a batch of
// both is committed with ONE synced write. After a crash the store therefore
// holds exactly the keys of the offsets it says it has consumed, never more,
// never fewer. A replayed batch finds no keys of its own and decides the same
// way again.
type KeyStore struct {
	db *pebble.DB
}

// OpenKeyStore opens (creating it if needed) the store in dir. cacheMB sizes
// the block cache; 0 uses 64 MB.
func OpenKeyStore(dir string, cacheMB int) (*KeyStore, error) {
	if cacheMB <= 0 {
		cacheMB = 64
	}
	cache := pebble.NewCache(int64(cacheMB) << 20)
	defer cache.Unref()
	opts := &pebble.Options{
		Cache: cache,
		// Writes arrive in large batches: a big memtable means few flushes,
		// few L0 files, and so few tables to probe on every lookup.
		MemTableSize:                64 << 20,
		MemTableStopWritesThreshold: 4,
	}
	for i := range opts.Levels {
		// 10 bits per key: about 1% false positives, never a false negative.
		opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		// Keys are random hashes: compressing them costs CPU and saves nothing.
		opts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.NoCompression }
	}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, fmt.Errorf("open key store %s: %w", dir, err)
	}
	return &KeyStore{db: db}, nil
}

// Close flushes and closes the store.
func (s *KeyStore) Close() error { return s.db.Close() }

// Entry is what the store keeps for one identity.
type Entry struct {
	PayloadHash string
	// FirstSeen is the unix time (seconds) the key was first accepted. It
	// lets a later compaction drop keys past the idempotency horizon.
	FirstSeen int64
}

func entryKey(project string, key []byte) []byte {
	k := make([]byte, 0, 2+len(project)+len(key))
	k = append(k, 'k')
	k = append(k, project...)
	k = append(k, 0)
	return append(k, key...)
}

func offsetKey(topic string, partition int) []byte {
	k := make([]byte, 0, 6+len(topic))
	k = append(k, 'o')
	k = append(k, topic...)
	k = append(k, 0)
	return binary.BigEndian.AppendUint32(k, uint32(partition))
}

// Get returns the entry for an identity, if any.
func (s *KeyStore) Get(project string, key []byte) (Entry, bool, error) {
	v, closer, err := s.db.Get(entryKey(project, key))
	if errors.Is(err, pebble.ErrNotFound) {
		return Entry{}, false, nil
	}
	if err != nil {
		return Entry{}, false, err
	}
	defer func() { _ = closer.Close() }()
	if len(v) < 8 {
		return Entry{}, false, fmt.Errorf("corrupt key entry (%d bytes)", len(v))
	}
	return Entry{FirstSeen: int64(binary.BigEndian.Uint64(v)), PayloadHash: string(v[8:])}, true, nil
}

// Offset returns the next offset to read for a partition (0 when none was
// ever committed).
func (s *KeyStore) Offset(topic string, partition int) (int64, error) {
	v, closer, err := s.db.Get(offsetKey(topic, partition))
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = closer.Close() }()
	if len(v) != 8 {
		return 0, fmt.Errorf("corrupt offset (%d bytes)", len(v))
	}
	return int64(binary.BigEndian.Uint64(v)), nil
}

// Commit is one atomic unit: new keys plus the offset to resume from.
type Commit struct {
	Topic     string
	Partition int
	// Next is the offset after the last message of the batch.
	Next int64
	Keys []CommitKey
	// Sync false skips the fsync. Only the tests and the benchmark's tmpfs
	// runs turn it off; production keeps it on.
	NoSync bool
}

// CommitKey is a key to record.
type CommitKey struct {
	Project string
	Key     []byte
	Entry   Entry
}

// Apply writes the keys and the offset in one batch.
func (s *KeyStore) Apply(c Commit) error {
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, k := range c.Keys {
		v := make([]byte, 8, 8+len(k.Entry.PayloadHash))
		binary.BigEndian.PutUint64(v, uint64(k.Entry.FirstSeen))
		v = append(v, k.Entry.PayloadHash...)
		if err := b.Set(entryKey(k.Project, k.Key), v, nil); err != nil {
			return err
		}
	}
	off := binary.BigEndian.AppendUint64(nil, uint64(c.Next))
	if err := b.Set(offsetKey(c.Topic, c.Partition), off, nil); err != nil {
		return err
	}
	wo := pebble.Sync
	if c.NoSync {
		wo = pebble.NoSync
	}
	return b.Commit(wo)
}
