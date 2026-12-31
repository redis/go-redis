package routing

import (
	"errors"
	"math"
	"net"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestSuccessAggregatorsMixedErrors(t *testing.T) {
	for _, policy := range []ResponsePolicy{RespAllSucceeded, RespOneSucceeded} {
		t.Run(policy.String(), func(t *testing.T) {
			agg := NewResponseAggregator(policy, "")
			nodeErrors := []error{
				proto.RedisError("NOTBUSY No scripts in execution right now."),
				&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")},
			}
			var wg sync.WaitGroup
			for _, err := range nodeErrors {
				wg.Add(1)
				go func(err error) {
					defer wg.Done()
					if err := agg.Add(nil, err); err != nil {
						t.Errorf("Add: %v", err)
					}
				}(err)
			}
			wg.Wait()
			_, err := agg.Aggregate()
			if err != nodeErrors[0] && err != nodeErrors[1] {
				t.Fatalf("Aggregate error = %v, want one of the shard errors", err)
			}
			if err := agg.Add("OK", nil); err != nil {
				t.Fatal(err)
			}
			result, afterSuccess := agg.Aggregate()
			if result != "OK" || (policy == RespOneSucceeded && afterSuccess != nil) ||
				(policy == RespAllSucceeded && afterSuccess != err) {
				t.Fatalf("Aggregate after success = (%v, %v)", result, afterSuccess)
			}
		})
	}
}

func TestAggLogicalAndAggregator(t *testing.T) {
	t.Run("all true values", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalAnd, "")

		err := agg.Add(true, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(int64(1), nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(1, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != true {
			t.Errorf("expected true, got %v", result)
		}
	})

	t.Run("one false value", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalAnd, "")

		err := agg.Add(true, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(false, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(true, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != false {
			t.Errorf("expected false, got %v", result)
		}
	})

	t.Run("no results", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalAnd, "")

		_, err := agg.Aggregate()
		if err != ErrAndAggregation {
			t.Errorf("expected ErrAndAggregation, got %v", err)
		}
	})

	t.Run("with error", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalAnd, "")

		testErr := errors.New("test error")
		err := agg.Add(nil, testErr)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		_, err = agg.Aggregate()
		if err != testErr {
			t.Errorf("expected test error, got %v", err)
		}
	})
}

func TestAggLogicalOrAggregator(t *testing.T) {
	t.Run("all false values", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalOr, "")

		err := agg.Add(false, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(int64(0), nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(0, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != false {
			t.Errorf("expected false, got %v", result)
		}
	})

	t.Run("one true value", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalOr, "")

		err := agg.Add(false, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(true, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		err = agg.Add(false, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != true {
			t.Errorf("expected true, got %v", result)
		}
	})

	t.Run("no results", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalOr, "")

		_, err := agg.Aggregate()
		if err != ErrOrAggregation {
			t.Errorf("expected ErrOrAggregation, got %v", err)
		}
	})

	t.Run("with error", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalOr, "")

		testErr := errors.New("test error")
		err := agg.Add(nil, testErr)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		_, err = agg.Aggregate()
		if err != testErr {
			t.Errorf("expected test error, got %v", err)
		}
	})
}

func TestNumericAggregatorsPreserveExactIntegers(t *testing.T) {
	tests := []struct {
		name   string
		policy ResponsePolicy
		values []AggregatorResErr
		want   int64
	}{
		{
			name:   "sum above float precision",
			policy: RespAggSum,
			values: []AggregatorResErr{{Result: int64(1 << 53)}, {Result: int64(1)}},
			want:   int64(1<<53) + 1,
		},
		{
			name:   "minimum above float precision",
			policy: RespAggMin,
			values: []AggregatorResErr{{Result: int64(1<<53) + 1}, {Result: int64(1 << 53)}},
			want:   int64(1 << 53),
		},
		{
			name:   "maximum above float precision",
			policy: RespAggMax,
			values: []AggregatorResErr{{Result: int64(1<<53) + 1}, {Result: int64(1 << 53)}},
			want:   int64(1<<53) + 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agg := NewResponseAggregator(tt.policy, "")
			if err := agg.BatchSlice(tt.values); err != nil {
				t.Fatal(err)
			}
			got, err := agg.Aggregate()
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("result=%v (%T), want %d (int64)", got, got, tt.want)
			}
		})
	}
}

func TestAggLogicalAndBatchAdd(t *testing.T) {
	t.Run("batch add all true", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalAnd, "")

		results := map[string]AggregatorResErr{
			"key1": {Result: true, Err: nil},
			"key2": {Result: int64(1), Err: nil},
			"key3": {Result: 1, Err: nil},
		}

		err := agg.BatchAdd(results)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != true {
			t.Errorf("expected true, got %v", result)
		}
	})

	t.Run("batch add with false", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalAnd, "")

		results := map[string]AggregatorResErr{
			"key1": {Result: true, Err: nil},
			"key2": {Result: false, Err: nil},
			"key3": {Result: true, Err: nil},
		}

		err := agg.BatchAdd(results)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != false {
			t.Errorf("expected false, got %v", result)
		}
	})
}

func TestAggLogicalOrBatchAdd(t *testing.T) {
	t.Run("batch add all false", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalOr, "")

		results := map[string]AggregatorResErr{
			"key1": {Result: false, Err: nil},
			"key2": {Result: int64(0), Err: nil},
			"key3": {Result: 0, Err: nil},
		}

		err := agg.BatchAdd(results)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != false {
			t.Errorf("expected false, got %v", result)
		}
	})

	t.Run("batch add with true", func(t *testing.T) {
		agg := NewResponseAggregator(RespAggLogicalOr, "")

		results := map[string]AggregatorResErr{
			"key1": {Result: false, Err: nil},
			"key2": {Result: true, Err: nil},
			"key3": {Result: false, Err: nil},
		}

		err := agg.BatchAdd(results)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		result, err := agg.Aggregate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result != true {
			t.Errorf("expected true, got %v", result)
		}
	})
}

func TestNumericAggregatorsNonNumericReply(t *testing.T) {
	policies := map[string]ResponsePolicy{
		"sum": RespAggSum,
		"min": RespAggMin,
		"max": RespAggMax,
	}

	for name, policy := range policies {
		t.Run(name, func(t *testing.T) {
			agg := NewResponseAggregator(policy, "")

			addErr := agg.Add("not a number", nil)
			if addErr == nil {
				t.Fatal("Add accepted a non-numeric reply")
			}

			if _, err := agg.Aggregate(); err != addErr {
				t.Fatalf("Aggregate error = %v, want Add error %v", err, addErr)
			}
		})
	}
}

func TestSuccessAggregatorsMixedResultTypes(t *testing.T) {
	for _, policy := range []ResponsePolicy{RespAllSucceeded, RespOneSucceeded} {
		agg := NewResponseAggregator(policy, "")
		if err := agg.Add("OK", nil); err != nil {
			t.Fatal(err)
		}
		if err := agg.Add(int64(1), nil); err != nil {
			t.Fatal(err)
		}
		if got, err := agg.Aggregate(); got != "OK" || err != nil {
			t.Fatalf("%s aggregate=%v, %v; want the first reply", policy, got, err)
		}
	}
}

func TestLogicalAggregatorsMixedErrors(t *testing.T) {
	first := proto.RedisError("ERR first")
	for _, policy := range []ResponsePolicy{RespAggLogicalAnd, RespAggLogicalOr} {
		agg := NewResponseAggregator(policy, "")
		if err := agg.Add(nil, first); err != nil {
			t.Fatal(err)
		}
		if err := agg.Add(nil, &net.OpError{Op: "read"}); err != nil {
			t.Fatal(err)
		}
		if _, err := agg.Aggregate(); err != first {
			t.Fatalf("%s aggregate error=%v, want the first error", policy, err)
		}
	}
}

func TestNumericAggregatorsUnsignedReplies(t *testing.T) {
	for policy, want := range map[ResponsePolicy]int64{RespAggSum: 5, RespAggMin: 2, RespAggMax: 3} {
		agg := NewResponseAggregator(policy, "")
		if err := agg.BatchSlice([]AggregatorResErr{{Result: uint64(2)}, {Result: uint64(3)}}); err != nil {
			t.Fatal(err)
		}
		if got, err := agg.Aggregate(); got != want || err != nil {
			t.Fatalf("%s unsigned aggregate=%v, %v; want %d", policy, got, err, want)
		}
		if err := agg.Add(uint64(math.MaxInt64)+1, nil); err == nil {
			t.Fatalf("%s accepted integer outside Redis integer range", policy)
		}
	}
}

func TestAggLogicalEmptyBatch(t *testing.T) {
	tests := []struct {
		desc    string
		policy  ResponsePolicy
		wantErr error
	}{
		{desc: "and", policy: RespAggLogicalAnd, wantErr: ErrAndAggregation},
		{desc: "or", policy: RespAggLogicalOr, wantErr: ErrOrAggregation},
	}

	for _, tt := range tests {
		t.Run(tt.desc+"_BatchAdd", func(t *testing.T) {
			agg := NewResponseAggregator(tt.policy, "")
			if err := agg.BatchAdd(nil); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if _, err := agg.Aggregate(); err != tt.wantErr {
				t.Fatalf("Aggregate error = %v, want %v", err, tt.wantErr)
			}
		})

		t.Run(tt.desc+"_BatchSlice", func(t *testing.T) {
			agg := NewResponseAggregator(tt.policy, "")
			if err := agg.BatchSlice(nil); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if _, err := agg.Aggregate(); err != tt.wantErr {
				t.Fatalf("Aggregate error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
