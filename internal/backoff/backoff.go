package backoff

import (
	"math"
	"time"
)

// Backoff implements exponential backoff with full jitter using an injected RNG.
type Backoff struct {
	initial     time.Duration
	max         time.Duration
	numFailures uint32
	randFloat   func() float64
}

// New constructs a Backoff with initial <= max durations and injected randFloat in [0.0, 1.0).
func New(initial, maxDur time.Duration, randFloat func() float64) Backoff {
	return Backoff{
		initial:   initial,
		max:       maxDur,
		randFloat: randFloat,
	}
}

// Failures returns the current consecutive failure count.
func (b Backoff) Failures() uint32 {
	return b.numFailures
}

// Reset restores the failure counter to 0.
func (b *Backoff) Reset() {
	b.numFailures = 0
}

// SetFailures sets the failure count (for testing).
func (b *Backoff) SetFailures(n uint32) {
	b.numFailures = n
}

// Fail increments failure count and returns the jittered exponential delay in [0, max].
func (b *Backoff) Fail() time.Duration {
	exp := b.numFailures
	b.numFailures++

	capped := b.max
	if exp < 62 {
		mult := uint64(1) << exp
		if b.initial <= 0 {
			capped = 0
		} else if mult <= uint64(math.MaxInt64/int64(b.initial)) {
			candidate := time.Duration(uint64(b.initial) * mult)
			if candidate < capped {
				capped = candidate
			}
		}
	}

	jitter := 0.5
	if b.randFloat != nil {
		jitter = b.randFloat()
		if jitter < 0 {
			jitter = 0
		} else if jitter >= 1 {
			jitter = math.Nextafter(1.0, 0)
		}
	}
	return time.Duration(float64(capped) * jitter)
}
