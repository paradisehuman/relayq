package backoff

import (
	"testing"
	"time"
)

func TestDelayStaysWithinTheExponentialCeiling(t *testing.T) {
	p := Policy{Base: 100 * time.Millisecond, Max: 5 * time.Second}
	ceilings := map[int]time.Duration{
		1: 100 * time.Millisecond,
		2: 200 * time.Millisecond,
		4: 800 * time.Millisecond,
		7: 5 * time.Second, // 6.4s, capped
	}
	for attempt, ceiling := range ceilings {
		for range 1000 {
			d := p.Delay(attempt)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("attempt %d: delay %v outside [%v, %v]", attempt, d, ceiling/2, ceiling)
			}
		}
	}
}

func TestDelayIsJittered(t *testing.T) {
	p := Policy{Base: time.Second, Max: time.Minute}
	seen := map[time.Duration]bool{}
	for range 50 {
		seen[p.Delay(3)] = true
	}
	if len(seen) < 10 {
		t.Fatalf("only %d distinct delays in 50 draws", len(seen))
	}
}

func TestDelayDoesNotOverflowOnHugeAttempts(t *testing.T) {
	p := Policy{Base: time.Second, Max: time.Hour}
	for _, attempt := range []int{40, 64, 1000, 1 << 30} {
		if d := p.Delay(attempt); d < 30*time.Minute || d > time.Hour {
			t.Fatalf("attempt %d: delay %v", attempt, d)
		}
	}
}
