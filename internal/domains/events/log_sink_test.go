package events

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/stretchr/testify/require"
)

type fakeLog struct {
	mu   sync.Mutex
	got  []domain.Event
	fail error
}

func (f *fakeLog) Publish(_ context.Context, e []domain.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	f.got = append(f.got, e...)
	return nil
}

func ev(id, hash string) domain.Event {
	return domain.Event{ID: id, Source: "s", ProjectID: "p", PayloadHash: hash}
}

func TestLogSinkPublishesOnceAndHintsDuplicates(t *testing.T) {
	f := &fakeLog{}
	s := newLogSink(f)

	out, err := s.submit(context.Background(), []domain.Event{ev("a", "h"), ev("b", "h"), ev("a", "h")})
	require.NoError(t, err)
	require.Equal(t, StatusAccepted, out[0].status)
	require.Equal(t, StatusAccepted, out[1].status)
	require.Equal(t, StatusIdempotent, out[2].status, "second copy in the same request")
	require.Len(t, f.got, 2)

	out, err = s.submit(context.Background(), []domain.Event{ev("a", "h"), ev("a", "other"), ev("c", "h")})
	require.NoError(t, err)
	require.Equal(t, StatusIdempotent, out[0].status, "retry of a published identity")
	require.Equal(t, StatusConflict, out[1].status, "same identity, different content")
	require.Equal(t, StatusAccepted, out[2].status)
	require.Len(t, f.got, 4, "a duplicate is not published again; a conflict is, so it is recorded")
	require.Equal(t, "other", f.got[2].PayloadHash)
}

func TestLogSinkRemembersNothingThatWasNotDurable(t *testing.T) {
	f := &fakeLog{fail: errors.New("broker down")}
	s := newLogSink(f)

	_, err := s.submit(context.Background(), []domain.Event{ev("a", "h")})
	require.Error(t, err, "the producer must be told the write failed")

	f.fail = nil
	out, err := s.submit(context.Background(), []domain.Event{ev("a", "h")})
	require.NoError(t, err)
	require.Equal(t, StatusAccepted, out[0].status, "the retry is not mistaken for a duplicate")
	require.Len(t, f.got, 1)
}

func TestKeyHintIsBounded(t *testing.T) {
	h := newKeyHint(4)
	for i := 0; i < 10000; i++ {
		h.put(string(rune('a'+i%26))+string(rune(i)), "x")
	}
	total := 0
	for i := range h.shards {
		total += len(h.shards[i].cur) + len(h.shards[i].prev)
	}
	require.LessOrEqual(t, total, hintShards*2*4)
}

// hintKey runs twice per event on the log path; the key string is its only
// allocation, and it keeps the project apart from the identity.
func TestHintKey(t *testing.T) {
	e := ev("evt-1", "h")
	want := "p\x00" + string(eventstore.IdentityKey("s", "evt-1"))
	require.Equal(t, want, hintKey(&e))

	other := e
	other.ProjectID = "q"
	require.NotEqual(t, hintKey(&e), hintKey(&other))

	long := e
	long.ProjectID = strings.Repeat("p", 200) // past the stack buffer
	require.Equal(t, long.ProjectID+"\x00"+string(eventstore.IdentityKey("s", "evt-1")), hintKey(&long))

	require.Equal(t, 1.0, testing.AllocsPerRun(100, func() { _ = hintKey(&e) }))
}
