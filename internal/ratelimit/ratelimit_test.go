package ratelimit

import (
	"testing"
	"time"
)

func TestTokenBucket(t *testing.T) {
	now := time.Unix(0, 0)
	l := New(2, 3) // 2 tokens/s, burst 3
	l.now = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		if !l.Allow("k").Allowed {
			t.Fatalf("request %d within burst was refused", i)
		}
	}
	r := l.Allow("k")
	if r.Allowed {
		t.Fatal("request past burst was allowed")
	}
	if r.RetryAfter != 500*time.Millisecond {
		t.Fatalf("RetryAfter = %s, want 500ms", r.RetryAfter)
	}
	if !l.Allow("other").Allowed {
		t.Fatal("keys are not isolated")
	}
	now = now.Add(500 * time.Millisecond)
	if !l.Allow("k").Allowed {
		t.Fatal("token did not refill")
	}
	now = now.Add(time.Hour)
	if r := l.Allow("k"); !r.Allowed || r.Remaining != 2 {
		t.Fatalf("bucket should cap at burst: %+v", r)
	}
}

func TestGCDropsIdleBuckets(t *testing.T) {
	now := time.Unix(0, 0)
	l := New(1, 1)
	l.now = func() time.Time { return now }
	l.Allow("a")
	now = now.Add(2 * time.Minute)
	l.Allow("b")
	if _, ok := l.buckets["a"]; ok {
		t.Fatal("idle bucket was not collected")
	}
}
