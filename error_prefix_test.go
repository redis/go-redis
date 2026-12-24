package redis_test

import (
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/internal/proto"
)

func TestHasErrorPrefixERR(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		prefix string
		want   bool
	}{
		{"ERR code", proto.RedisError("ERR value is not an integer or out of range"), "ERR", true},
		{"ERR code and message", proto.RedisError("ERR value is not an integer or out of range"), "ERR value is not an integer", true},
		{"wrapped ERR code", fmt.Errorf("incr: %w", proto.RedisError("ERR syntax error")), "ERR syntax", true},
		{"message after ERR", proto.RedisError("ERR syntax error"), "syntax error", true},
		{"other code", proto.RedisError("NOSCRIPT No matching script. Please use EVAL."), "NOSCRIPT", true},
		{"KVRocks ERR before code", proto.RedisError("ERR NOSCRIPT No matching script"), "NOSCRIPT", true},
		{"no match", proto.RedisError("ERR syntax error"), "WRONGTYPE", false},
		{"not a redis error", fmt.Errorf("ERR syntax error"), "ERR", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := redis.HasErrorPrefix(tt.err, tt.prefix); got != tt.want {
				t.Errorf("HasErrorPrefix(%q, %q) = %v, want %v", tt.err, tt.prefix, got, tt.want)
			}
		})
	}
}
