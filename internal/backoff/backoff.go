// Package backoff computes retry delays using capped exponential backoff with
// jitter.
package backoff

import "time"

// Policy describes a capped exponential backoff: the n-th retry waits roughly
// Base * 2^(n-1), never more than Max.
type Policy struct {
	Base time.Duration
	Max  time.Duration
}

// Delay returns how long to wait after the given failed attempt (1-based)
// before trying again.
//
// jitter must be a uniformly distributed value in [0, 1); callers pass
// rand.Float64() in production and a fixed value in tests. The delay is spread
// over [d/2, d) ("equal jitter"), which keeps a guaranteed minimum wait while
// de-synchronising retries of deliveries that failed at the same moment, so a
// recovering subscriber is not hit by a thundering herd.
func (p Policy) Delay(attempt int, jitter float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if jitter < 0 || jitter >= 1 {
		jitter = 0
	}
	d := p.Max
	// Compare against Max shifted right instead of shifting Base left, so a
	// large attempt number can never overflow.
	if shift := attempt - 1; shift < 63 && p.Base <= p.Max>>shift {
		d = p.Base << shift
	}
	half := d / 2
	return half + time.Duration(jitter*float64(d-half))
}
