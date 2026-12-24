package redis_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
)

// firstScanPageHook answers every queued SCAN with a first page that has more
// to come, so no server is needed.
type firstScanPageHook struct{}

func (firstScanPageHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (firstScanPageHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (firstScanPageHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if scan, ok := cmd.(*redis.ScanCmd); ok {
				scan.SetVal([]string{"k1", "k2"}, 7)
			}
		}
		return nil
	}
}

// An iterator fetches later pages through the function that built its command.
// For a pipelined command that only queues the page, so the iterator must stop
// with an error instead of repeating the first page forever.
func TestScanIteratorPipelined(t *testing.T) {
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer client.Close()
	client.AddHook(firstScanPageHook{})

	// Each loop gives up after a few keys, so a regression fails and does not hang.
	const limit = 5
	walks := map[string]func(*redis.ScanIterator) []string{
		"Next": func(it *redis.ScanIterator) (keys []string) {
			for len(keys) < limit && it.Next(ctx) {
				keys = append(keys, it.Val())
			}
			return keys
		},
		"Vals": func(it *redis.ScanIterator) (keys []string) {
			for key := range it.Vals(ctx) {
				if keys = append(keys, key); len(keys) == limit {
					break
				}
			}
			return keys
		},
	}
	pipes := map[string]func() redis.Pipeliner{
		"Pipeline":   client.Pipeline,
		"TxPipeline": client.TxPipeline,
	}

	for pipeName, newPipe := range pipes {
		for walkName, walk := range walks {
			t.Run(pipeName+"/"+walkName, func(t *testing.T) {
				pipe := newPipe()
				scan := pipe.Scan(ctx, 0, "", 0)
				if _, err := pipe.Exec(ctx); err != nil {
					t.Fatal(err)
				}

				it := scan.Iterator()
				if keys := walk(it); fmt.Sprint(keys) != "[k1 k2]" {
					t.Errorf("keys = %v, want the first page only", keys)
				}
				if it.Err() == nil {
					t.Error("Err() = nil, want an error: there are pages left")
				}
				if n := pipe.Len(); n != 0 {
					t.Errorf("iterator left %d commands queued in the pipeline", n)
				}
			})
		}
	}
}
