package webhooks

import (
	"testing"
	"time"
)

func TestBackoffFor(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{1, 30 * time.Second},
		{2, 60 * time.Second},
		{3, 120 * time.Second},
		{4, 240 * time.Second},
		{5, 480 * time.Second},
		{6, 960 * time.Second},
		{7, 1920 * time.Second},
		{8, time.Hour}, // uncapped would be 3840s; capped to 1h
		{9, time.Hour},
	}
	for _, c := range cases {
		if got := backoffFor(c.attempt); got != c.want {
			t.Errorf("backoffFor(%d) = %v, want %v", c.attempt, got, c.want)
		}
	}
}

func TestSignBody(t *testing.T) {
	sig := signBody([]byte("secret"), []byte("body"))
	if len(sig) != 64 { // hex-encoded SHA-256 = 32 bytes = 64 hex chars
		t.Errorf("signBody length = %d, want 64", len(sig))
	}
	if signBody([]byte("secret"), []byte("body")) != sig {
		t.Error("signBody must be deterministic for identical inputs")
	}
	if signBody([]byte("other-secret"), []byte("body")) == sig {
		t.Error("signBody must differ when the secret differs")
	}
}
