package redis

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

func TestXInfoStreamFullConsumerActiveTime(t *testing.T) {
	const prefix = "*2\r\n$6\r\ngroups\r\n*1\r\n" +
		"*2\r\n$9\r\nconsumers\r\n*1\r\n" +
		"*6\r\n$4\r\nname\r\n$5\r\nalice\r\n" +
		"$9\r\nseen-time\r\n:1700000000123\r\n" +
		"$11\r\nactive-time\r\n"

	tests := []struct {
		name  string
		reply string
		want  time.Time
	}{
		{"active", ":1700000000456\r\n", time.UnixMilli(1700000000456)},
		{"never active", ":-1\r\n", time.Time{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := NewXInfoStreamFullCmd(context.Background(), "xinfo", "stream", "s", "full")
			if err := cmd.readReply(proto.NewReader(strings.NewReader(prefix + tt.reply))); err != nil {
				t.Fatalf("readReply: %v", err)
			}

			consumer := cmd.Val().Groups[0].Consumers[0]
			if !consumer.ActiveTime.Equal(tt.want) {
				t.Errorf("ActiveTime = %v, want %v", consumer.ActiveTime, tt.want)
			}
			if want := time.UnixMilli(1700000000123); !consumer.SeenTime.Equal(want) {
				t.Errorf("SeenTime = %v, want %v", consumer.SeenTime, want)
			}
		})
	}
}
