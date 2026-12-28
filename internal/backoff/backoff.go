// Package backoff computes how long to wait before retrying a failed job.
package backoff

import (
	"math/rand/v2"
	"time"
)

// Policy is exponential backoff with equal jitter: the delay is drawn from the
// upper half of an exponentially growing window. The random half stops jobs
// that failed together from retrying together; the fixed half guarantees that a
// struggling dependency always gets some room to recover.
type Policy struct {
	Base time.Duration // ceiling for the first retry
	Max  time.Duration // ceiling for every retry
}

// Delay returns the wait after the given failed attempt (1-based).
func (p Policy) Delay(attempt int) time.Duration {
	ceiling := min(p.Base, p.Max)
	for i := 1; i < attempt && ceiling < p.Max; i++ {
		if ceiling > p.Max/2 { // doubling would pass Max, or overflow
			ceiling = p.Max
			break
		}
		ceiling *= 2
	}
	half := ceiling / 2
	return half + rand.N(ceiling-half+1)
}
