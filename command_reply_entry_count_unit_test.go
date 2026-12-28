package redis

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func replyEntryBulk(s string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)
}

// A CLUSTER LINKS entry with all six fields must produce exactly one
// ClusterLink, not one partial link per field.
func TestClusterLinksCmdSingleEntryPerReplyElement(t *testing.T) {
	var b strings.Builder
	b.WriteString("*1\r\n%6\r\n")
	b.WriteString(replyEntryBulk("direction") + replyEntryBulk("outgoing"))
	b.WriteString(replyEntryBulk("node") + replyEntryBulk("node1"))
	b.WriteString(replyEntryBulk("create-time") + ":1700000000\r\n")
	b.WriteString(replyEntryBulk("events") + replyEntryBulk("foo"))
	b.WriteString(replyEntryBulk("send-buffer-allocated") + ":1024\r\n")
	b.WriteString(replyEntryBulk("send-buffer-used") + ":512\r\n")

	cmd := NewClusterLinksCmd(context.Background())
	if err := cmd.readReply(proto.NewReader(strings.NewReader(b.String()))); err != nil {
		t.Fatalf("readReply: %v", err)
	}
	if len(cmd.val) != 1 {
		t.Fatalf("len(val) = %d, want 1", len(cmd.val))
	}
	link := cmd.val[0]
	if link.Direction != "outgoing" || link.Node != "node1" ||
		link.CreateTime != 1700000000 || link.Events != "foo" ||
		link.SendBufferAllocated != 1024 || link.SendBufferUsed != 512 {
		t.Fatalf("unexpected link: %+v", link)
	}
}

// An ACL LOG entry with several fields must produce exactly one entry,
// not one reference appended per field.
func TestACLLogCmdSingleEntryPerReplyElement(t *testing.T) {
	var b strings.Builder
	b.WriteString("*1\r\n%5\r\n")
	b.WriteString(replyEntryBulk("count") + ":7\r\n")
	b.WriteString(replyEntryBulk("reason") + replyEntryBulk("auth"))
	b.WriteString(replyEntryBulk("username") + replyEntryBulk("alice"))
	b.WriteString(replyEntryBulk("entry-id") + ":42\r\n")
	b.WriteString(replyEntryBulk("timestamp-created") + ":1700000000\r\n")

	cmd := NewACLLogCmd(context.Background())
	if err := cmd.readReply(proto.NewReader(strings.NewReader(b.String()))); err != nil {
		t.Fatalf("readReply: %v", err)
	}
	if len(cmd.val) != 1 {
		t.Fatalf("len(val) = %d, want 1", len(cmd.val))
	}
	entry := cmd.val[0]
	if entry.Count != 7 || entry.Reason != "auth" || entry.Username != "alice" ||
		entry.EntryID != 42 || entry.TimestampCreated != 1700000000 {
		t.Fatalf("unexpected entry: %+v", entry)
	}
}
