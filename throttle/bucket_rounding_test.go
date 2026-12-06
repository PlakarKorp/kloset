package throttle

import (
	"context"
	"testing"
	"time"
)

// With a very high rate, a tiny deficit is repaid in under a nanosecond: the
// computed delay rounds down to zero and wait must return immediately rather
// than arm a zero timer or error out.
func TestBucketWaitSubNanosecondDeficit(t *testing.T) {
	b := newBucket(4_000_000_000, 0)
	b.last = time.Now().Add(time.Hour) // no refill can happen

	start := time.Now()
	if err := b.wait(context.Background(), 1); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("wait slept %s for a sub-nanosecond deficit", d)
	}
	if got := b.drain(); got != 1 {
		t.Fatalf("consumed = %d, want 1", got)
	}
}
