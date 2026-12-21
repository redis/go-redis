package routing

import (
	"math"
	"testing"
)

// TestRoundRobinPickerHighCounter pins that Next stays in [0,total) once the
// counter passes math.MaxInt32. Where int is 32 bits the counter used to be
// converted to a negative int, and the cluster client indexed a slice with it.
func TestRoundRobinPickerHighCounter(t *testing.T) {
	const total = 3
	p := &RoundRobinPicker{}
	p.cnt.Store(math.MaxInt32)

	prev := -1
	for i := 0; i < 2*total; i++ {
		got := p.Next(total)
		if got < 0 || got >= total {
			t.Fatalf("Next(%d) = %d, want an index in [0,%d)", total, got, total)
		}
		if prev >= 0 && got != (prev+1)%total {
			t.Fatalf("Next(%d) = %d after %d, want %d", total, got, prev, (prev+1)%total)
		}
		prev = got
	}
}

// A negative static index used to pass through Next untouched (only the
// >= total side was clamped), and pickNode then indexed Masters[-1].
func TestStaticShardPickerNegativeIndex(t *testing.T) {
	for _, index := range []int{-1, -100} {
		if got := NewStaticShardPicker(index).Next(3); got != 0 {
			t.Fatalf("NewStaticShardPicker(%d).Next(3) = %d, want 0", index, got)
		}
	}
	if got := NewStaticShardPicker(2).Next(3); got != 2 {
		t.Fatalf("NewStaticShardPicker(2).Next(3) = %d, want 2", got)
	}
}

// Next promises an index in [0,total); a non-positive total has no such
// index, so every picker falls back to 0 instead of panicking in rand.Intn
// or wrapping through uint32.
func TestShardPickersNonPositiveTotal(t *testing.T) {
	pickers := []ShardPicker{
		NewStaticShardPicker(1),
		&RoundRobinPicker{},
		RandomPicker{},
	}
	for _, total := range []int{0, -1} {
		for _, p := range pickers {
			if got := p.Next(total); got != 0 {
				t.Fatalf("%T.Next(%d) = %d, want 0", p, total, got)
			}
		}
	}
}
