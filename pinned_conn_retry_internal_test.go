package redis

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// TestPinnedConnDropIsNotRetried is a regression test for
// https://github.com/redis/go-redis/issues/3540: initConn runs the handshake
// on a SingleConnPool, and Conn and Tx run on a StickyConnPool. Once their
// connection is dropped, every Get fails with the same error, so retrying
// with MaxRetries and the retry backoff only delayed the caller.
func TestPinnedConnDropIsNotRetried(t *testing.T) {
	helloOK := "*4\r\n$6\r\nserver\r\n$5\r\nredis\r\n$5\r\nproto\r\n:2\r\n"
	initConn := func(ctx context.Context, rdb *Client) error {
		cn, err := rdb.connPool.NewConn(ctx)
		if err != nil {
			return err
		}
		return rdb.initConn(ctx, cn)
	}

	for _, tc := range []struct {
		name    string
		db      int
		replies []string
		run     func(context.Context, *Client) error
	}{
		{name: "handshake dropped on HELLO", run: initConn},
		{name: "handshake dropped on SELECT", db: 1, replies: []string{helloOK}, run: initConn},
		{name: "Conn dropped on PING", replies: []string{helloOK}, run: func(ctx context.Context, rdb *Client) error {
			cn := rdb.Conn()
			defer cn.Close()
			return cn.Ping(ctx).Err()
		}},
		{name: "Conn pipeline dropped on PING", replies: []string{helloOK}, run: func(ctx context.Context, rdb *Client) error {
			cn := rdb.Conn()
			defer cn.Close()
			pipe := cn.Pipeline()
			pipe.Ping(ctx)
			_, err := pipe.Exec(ctx)
			return err
		}},
		{name: "Watch dropped on WATCH", replies: []string{helloOK}, run: func(ctx context.Context, rdb *Client) error {
			return rdb.Watch(ctx, func(*Tx) error { return nil }, "key")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			defer ln.Close()
			go func() {
				for {
					conn, err := ln.Accept()
					if err != nil {
						return
					}
					go func() {
						defer conn.Close()
						r := bufio.NewReader(conn)
						for _, reply := range tc.replies {
							if _, err := readRESPArray(r); err != nil {
								return
							}
							if _, err := io.WriteString(conn, reply); err != nil {
								return
							}
						}
						// Read the next command and close the connection.
						_, _ = readRESPArray(r)
					}()
				}
			}()

			rdb := NewClient(&Options{
				Addr:            ln.Addr().String(),
				Protocol:        2,
				DB:              tc.db,
				MaxRetries:      3,
				MinRetryBackoff: time.Minute,
				MaxRetryBackoff: time.Minute,
				DisableIdentity: true,
			})
			defer rdb.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := tc.run(ctx, rdb); !errors.Is(err, io.EOF) {
				t.Fatalf("error = %v, want io.EOF", err)
			}
		})
	}
}
