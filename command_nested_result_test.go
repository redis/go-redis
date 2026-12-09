package redis

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestClusterSlotsCmdReadsEveryRange(t *testing.T) {
	for _, count := range []int{1, 4} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var reply strings.Builder
			fmt.Fprintf(&reply, "*%d\r\n", count)
			for i := range count {
				fmt.Fprintf(&reply, "*3\r\n:%d\r\n:%d\r\n*3\r\n$9\r\n127.0.0.1\r\n:%d\r\n$4\r\nnode\r\n", i*4096, (i+1)*4096-1, 7000+i)
			}
			rd := proto.NewReader(strings.NewReader(reply.String()))
			cmd := NewClusterSlotsCmd(context.Background())
			if err := cmd.readReply(rd); err != nil {
				t.Fatal(err)
			}
			if len(cmd.val) != count {
				t.Fatalf("slot count = %d, want %d", len(cmd.val), count)
			}
			for i, slot := range cmd.val {
				if slot.Start != i*4096 || slot.End != (i+1)*4096-1 || len(slot.Nodes) != 1 ||
					slot.Nodes[0].Addr != fmt.Sprintf("127.0.0.1:%d", 7000+i) || slot.Nodes[0].ID != "node" {
					t.Fatalf("slot %d: %+v", i, slot)
				}
			}
		})
	}
}

func TestIntPointerSliceCmdPreservesNumbersAndNulls(t *testing.T) {
	for name, null := range map[string]string{"RESP2": "$-1\r\n", "RESP3": "_\r\n"} {
		t.Run(name, func(t *testing.T) {
			cmd := NewIntPointerSliceCmd(context.Background())
			rd := proto.NewReader(strings.NewReader("*3\r\n:5\r\n" + null + ":0\r\n"))
			if err := cmd.readReply(rd); err != nil {
				t.Fatal(err)
			}
			got := cmd.val
			if len(got) != 3 || got[0] == nil || *got[0] != 5 || got[1] != nil || got[2] == nil || *got[2] != 0 {
				t.Fatalf("expected integer 5, null, and integer 0; got %v", got)
			}
		})
	}
}
