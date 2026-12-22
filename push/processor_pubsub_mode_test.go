package push

import (
	"context"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestProcessorHandlesUnexpectedPubSubPushOutsidePubSubMode(t *testing.T) {
	const stream = ">3\r\n$7\r\nmessage\r\n$7\r\nchannel\r\n$5\r\nhello\r\n+OK\r\n"

	rd := proto.NewReader(strings.NewReader(stream))
	p := NewProcessor()
	h := NewTestHandler("message")
	if err := p.RegisterHandler("message", h, false); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}

	if err := p.ProcessPendingNotifications(context.Background(), NotificationHandlerContext{}, rd); err != nil {
		t.Fatalf("ProcessPendingNotifications: %v", err)
	}
	if got := len(h.GetHandledNotifications()); got != 1 {
		t.Fatalf("message handler called %d times, want 1", got)
	}
	reply, err := rd.ReadReply()
	if err != nil {
		t.Fatalf("ReadReply: %v", err)
	}
	if reply != "OK" {
		t.Fatalf("reply after drain = %#v, want OK", reply)
	}
}

func TestVoidProcessorConsumesUnexpectedPubSubPushOutsidePubSubMode(t *testing.T) {
	const stream = ">3\r\n$7\r\nmessage\r\n$7\r\nchannel\r\n$5\r\nhello\r\n+OK\r\n"

	rd := proto.NewReader(strings.NewReader(stream))
	if err := NewVoidProcessor().ProcessPendingNotifications(
		context.Background(), NotificationHandlerContext{}, rd,
	); err != nil {
		t.Fatalf("ProcessPendingNotifications: %v", err)
	}
	reply, err := rd.ReadReply()
	if err != nil {
		t.Fatalf("ReadReply: %v", err)
	}
	if reply != "OK" {
		t.Fatalf("reply after drain = %#v, want OK", reply)
	}
}
