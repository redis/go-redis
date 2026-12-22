package redis

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A rediss:// failover URL names a sentinel, but the master and replicas it
// reports live on other hosts. With tls_verify_node_host=true each of them is
// verified against the host it is dialed at.
func TestParseFailoverURLTLSNodeVerification(t *testing.T) {
	masterCert, masterLeaf := newClusterTLSTestCertificate(t, "127.0.0.1")
	master := newFakeRESPTLSServer(t, masterCert, func(args []string) string {
		if strings.EqualFold(args[0], "ping") {
			return "+PONG\r\n"
		}
		return "+OK\r\n"
	})
	masterHost, masterPort, err := net.SplitHostPort(master.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	sentinelCert, sentinelLeaf := newClusterTLSTestCertificate(t, "localhost")
	sentinel := newFakeRESPTLSServer(t, sentinelCert, func(args []string) string {
		switch {
		case len(args) >= 2 && strings.EqualFold(args[0], "sentinel") &&
			strings.EqualFold(args[1], "get-master-addr-by-name"):
			return respArray(masterHost, masterPort)
		case strings.EqualFold(args[0], "sentinel"):
			return "*0\r\n"
		case strings.EqualFold(args[0], "subscribe"):
			return "*3\r\n$9\r\nsubscribe\r\n$" + strconv.Itoa(len(args[1])) + "\r\n" + args[1] + "\r\n:1\r\n"
		}
		return "+OK\r\n"
	})
	_, sentinelPort, err := net.SplitHostPort(sentinel.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	roots := x509.NewCertPool()
	roots.AddCert(masterLeaf)
	roots.AddCert(sentinelLeaf)
	url := "rediss://" + net.JoinHostPort("localhost", sentinelPort) + "?master_name=mymaster&protocol=2"

	for _, tc := range []struct {
		name      string
		query     string
		hostError bool
	}{
		// By default every node is verified against the first sentinel's host,
		// which the master's certificate does not cover.
		{name: "default pins sentinel host", hostError: true},
		{name: "per node host", query: "&tls_verify_node_host=true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt, err := ParseFailoverURL(url + tc.query)
			if err != nil {
				t.Fatal(err)
			}
			opt.TLSConfig.RootCAs = roots
			opt.DialTimeout = time.Second
			opt.MaxRetries = -1
			client := NewFailoverClient(opt)
			defer client.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = client.Ping(ctx).Err()
			if tc.hostError {
				var hostErr x509.HostnameError
				if !errors.As(err, &hostErr) {
					t.Fatalf("Ping: got %v, want hostname verification error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Ping: %v", err)
			}
			if opt.TLSConfig.ServerName != "" {
				t.Error("dialing a node mutated the shared TLS config")
			}
		})
	}
}

func respArray(items ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(items))
	for _, it := range items {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(it), it)
	}
	return b.String()
}

// newFakeRESPTLSServer serves RESP2 over TLS, answering each command with the
// raw reply that handle returns. HELLO is rejected, as by a RESP2-only server.
func newFakeRESPTLSServer(t *testing.T, cert tls.Certificate, handle func(args []string) string) net.Listener {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeRESP(conn, handle)
		}
	}()
	return ln
}

func serveFakeRESP(conn net.Conn, handle func(args []string) string) {
	defer conn.Close()
	rd := bufio.NewReader(conn)
	for {
		args, err := readRESPCommand(rd)
		if err != nil || len(args) == 0 {
			return
		}
		reply := "-ERR unknown command 'hello'\r\n"
		if !strings.EqualFold(args[0], "hello") {
			reply = handle(args)
		}
		if _, err := io.WriteString(conn, reply); err != nil {
			return
		}
	}
}
