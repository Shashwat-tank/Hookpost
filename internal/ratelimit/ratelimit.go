// Package ratelimit is an in-memory token-bucket rate limiter keyed by caller.
package ratelimit

import (
	"math"
	"sync"
	"time"
)

// Limiter hands out tokens per key at Rate per second, up to Burst saved tokens.
type Limiter struct {
	Rate  float64
	Burst float64
	now   func() time.Time

	mu      sync.Mutex
	buckets map[string]*bucket
	lastGC  time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// New returns a Limiter.
func New(rate, burst float64) *Limiter {
	return &Limiter{Rate: rate, Burst: burst, now: time.Now, buckets: map[string]*bucket{}}
}

// Result says whether a request may proceed and what to tell the client.
type Result struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration
}

// Allow takes one token for key if available.
func (l *Limiter) Allow(key string) Result {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.gc(now)
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.Burst, last: now}
		l.buckets[key] = b
	}
	b.tokens = math.Min(l.Burst, b.tokens+now.Sub(b.last).Seconds()*l.Rate)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return Result{Allowed: true, Remaining: int(b.tokens)}
	}
	wait := time.Duration((1 - b.tokens) / l.Rate * float64(time.Second))
	return Result{Allowed: false, RetryAfter: wait}
}

// gc drops buckets that have refilled completely, so memory stays bounded by active callers.
func (l *Limiter) gc(now time.Time) {
	if now.Sub(l.lastGC) < time.Minute {
		return
	}
	l.lastGC = now
	full := time.Duration(l.Burst / l.Rate * float64(time.Second))
	for k, b := range l.buckets {
		if now.Sub(b.last) > full {
			delete(l.buckets, k)
		}
	}
}
