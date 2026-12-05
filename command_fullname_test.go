package redis_test

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
)

// FullName is lower case like Name, whatever case the caller used.
func TestCmdFullNameLowerCase(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		args []interface{}
		want string
	}{
		{[]interface{}{"cluster", "info"}, "cluster info"},
		{[]interface{}{"CLUSTER", "INFO"}, "cluster info"},
		{[]interface{}{"Command", "Count"}, "command count"},
		{[]interface{}{"GET", "Key"}, "get"},
	} {
		if got := redis.NewCmd(ctx, tt.args...).FullName(); got != tt.want {
			t.Errorf("FullName(%v) = %q, want %q", tt.args, got, tt.want)
		}
	}
}
