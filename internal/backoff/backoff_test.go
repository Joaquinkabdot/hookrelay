package backoff

import (
	"fmt"
	"testing"
	"time"
)

func TestDelay(t *testing.T) {
	p := Policy{Base: time.Second, Max: time.Minute}
	tests := []struct {
		attempt int
		jitter  float64
		want    time.Duration
	}{
		{1, 0, 500 * time.Millisecond},
		{1, 0.5, 750 * time.Millisecond},
		{2, 0, time.Second},
		{3, 0, 2 * time.Second},
		{4, 0.25, 5 * time.Second},
		{6, 0, 16 * time.Second},
		{7, 0, 30 * time.Second}, // 64s capped to 60s, halved
		{1000, 0, 30 * time.Second},
		{0, 0, 500 * time.Millisecond},  // clamped to attempt 1
		{-5, 0, 500 * time.Millisecond}, // clamped to attempt 1
		{2, 1.5, time.Second},           // out-of-range jitter treated as 0
		{2, -1, time.Second},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("attempt=%d,jitter=%v", tt.attempt, tt.jitter), func(t *testing.T) {
			if got := p.Delay(tt.attempt, tt.jitter); got != tt.want {
				t.Errorf("Delay(%d, %v) = %v, want %v", tt.attempt, tt.jitter, got, tt.want)
			}
		})
	}
}

func TestDelayIsBoundedAndMonotonic(t *testing.T) {
	p := Policy{Base: 10 * time.Second, Max: 6 * time.Hour}
	prev := time.Duration(0)
	for attempt := 1; attempt <= 200; attempt++ {
		lo, hi := p.Delay(attempt, 0), p.Delay(attempt, 0.999999999)
		if lo <= 0 || hi > p.Max || lo > hi {
			t.Fatalf("attempt %d: bounds [%v, %v] invalid for max %v", attempt, lo, hi, p.Max)
		}
		if lo < prev {
			t.Fatalf("attempt %d: lower bound %v decreased from %v", attempt, lo, prev)
		}
		prev = lo
	}
}
