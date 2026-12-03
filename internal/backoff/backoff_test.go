package backoff_test

import (
	"testing"
	"time"

	"github.com/celados/convex-go/internal/backoff"
)

func TestBackoffExponentialAndOverflowSafe(t *testing.T) {
	b := backoff.New(100*time.Millisecond, 15*time.Second, func() float64 { return 0.5 })
	want := []time.Duration{
		50 * time.Millisecond,
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
	}
	for i, w := range want {
		got := b.Fail()
		if got != w {
			t.Fatalf("step %d: got %v, want %v", i, got, w)
		}
	}

	// Large failure count must saturate cleanly at max without int64 shift overflow.
	b.SetFailures(1000)
	if got := b.Fail(); got != 7500*time.Millisecond {
		t.Fatalf("saturated delay = %v, want 7.5s", got)
	}

	b.Reset()
	if b.Failures() != 0 {
		t.Fatalf("expected Failures() == 0 after Reset, got %d", b.Failures())
	}
}
