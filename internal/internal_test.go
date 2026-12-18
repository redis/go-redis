package internal

import (
	"testing"
	"time"

	. "github.com/bsm/gomega"
)

func TestRetryBackoff(t *testing.T) {
	RegisterTestingT(t)

	for i := 0; i <= 16; i++ {
		backoff := RetryBackoff(i, time.Millisecond, 512*time.Millisecond)
		Expect(backoff >= 0).To(BeTrue())
		Expect(backoff <= 512*time.Millisecond).To(BeTrue())
	}

	// A negative min backoff disables backoff instead of panicking in
	// the jitter draw.
	Expect(RetryBackoff(0, -time.Second, time.Second)).To(Equal(time.Duration(0)))
	Expect(RetryBackoff(3, -time.Second, -time.Second)).To(Equal(time.Duration(0)))
}
