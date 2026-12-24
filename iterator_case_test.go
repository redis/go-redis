package redis_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/redis/go-redis/v9"
)

// The iterator writes the next cursor into the command arguments. The command
// name is matched in any case everywhere else, so SCAN must be too.
func TestScanIteratorCommandNameCase(t *testing.T) {
	ctx := context.Background()

	for _, name := range []string{"scan", "SCAN", "Scan"} {
		newCmd := func(sent *[][]interface{}) *redis.ScanCmd {
			pages := 0
			process := func(_ context.Context, cmd redis.Cmder) error {
				*sent = append(*sent, append([]interface{}(nil), cmd.Args()...))
				pages++
				scan := cmd.(*redis.ScanCmd)
				if pages == 1 {
					scan.SetVal([]string{"k1"}, 7)
				} else {
					scan.SetVal([]string{"k2"}, 0)
				}
				return nil
			}
			cmd := redis.NewScanCmd(ctx, process, name, 0, "match", "k*")
			_ = process(ctx, cmd)
			return cmd
		}
		want := [][]interface{}{
			{name, 0, "match", "k*"},
			{name, uint64(7), "match", "k*"},
		}

		t.Run(name+"/Next", func(t *testing.T) {
			var sent [][]interface{}
			it := newCmd(&sent).Iterator()
			var keys []string
			for it.Next(ctx) {
				keys = append(keys, it.Val())
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(keys) != "[k1 k2]" {
				t.Errorf("keys = %v, want [k1 k2]", keys)
			}
			if !reflect.DeepEqual(sent, want) {
				t.Errorf("sent %v, want %v", sent, want)
			}
		})

		t.Run(name+"/Vals", func(t *testing.T) {
			var sent [][]interface{}
			it := newCmd(&sent).Iterator()
			var keys []string
			for key := range it.Vals(ctx) {
				keys = append(keys, key)
			}
			if fmt.Sprint(keys) != "[k1 k2]" {
				t.Errorf("keys = %v, want [k1 k2]", keys)
			}
			if !reflect.DeepEqual(sent, want) {
				t.Errorf("sent %v, want %v", sent, want)
			}
		})
	}
}

func TestScanIteratorUpperCaseNoArgs(t *testing.T) {
	ctx := context.Background()
	pages := 0
	process := func(_ context.Context, cmd redis.Cmder) error {
		pages++
		scan := cmd.(*redis.ScanCmd)
		if pages == 1 {
			scan.SetVal([]string{"k1"}, 7)
		} else {
			scan.SetVal(nil, 0)
		}
		return nil
	}
	cmd := redis.NewScanCmd(ctx, process, "SCAN", 0)
	_ = process(ctx, cmd)

	it := cmd.Iterator()
	n := 0
	for it.Next(ctx) {
		n++
	}
	if n != 1 || pages != 2 {
		t.Errorf("got %d keys from %d pages, want 1 key from 2 pages", n, pages)
	}
}
