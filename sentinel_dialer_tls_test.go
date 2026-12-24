package redis

import (
	"context"
	"crypto/tls"
	"net"
	"reflect"
	"testing"
)

func funcPointer(fn any) uintptr {
	return reflect.ValueOf(fn).Pointer()
}

func TestFailoverOptionsSentinelDialerAndTLS(t *testing.T) {
	noop := func(context.Context, string, string) (net.Conn, error) { return nil, nil }
	sentinelOnly := func(context.Context, string, string) (net.Conn, error) { return nil, nil }
	dataTLS := &tls.Config{ServerName: "data"}
	sentinelTLS := &tls.Config{ServerName: "sentinel"}

	opt := &FailoverOptions{
		MasterName:        "mymaster",
		SentinelAddrs:     []string{"127.0.0.1:26379"},
		Dialer:            noop,
		TLSConfig:         dataTLS,
		SentinelDialer:    sentinelOnly,
		SentinelTLSConfig: sentinelTLS,
	}

	sentinelOpt := opt.sentinelOptions("127.0.0.1:26379")
	if got, want := funcPointer(sentinelOpt.Dialer), funcPointer(sentinelOnly); got != want {
		t.Errorf("sentinel dialer = %x, want the sentinel-specific dialer %x", got, want)
	}
	if sentinelOpt.TLSConfig != sentinelTLS {
		t.Errorf("sentinel TLS config = %p, want the sentinel-specific one %p", sentinelOpt.TLSConfig, sentinelTLS)
	}

	dataOpt := opt.clientOptions()
	if got, want := funcPointer(dataOpt.Dialer), funcPointer(noop); got != want {
		t.Errorf("data-node dialer = %x, want the shared dialer %x", got, want)
	}
	if dataOpt.TLSConfig != dataTLS {
		t.Errorf("data-node TLS config = %p, want the shared one %p", dataOpt.TLSConfig, dataTLS)
	}
}

func TestFailoverOptionsSentinelDialerAndTLSDefaults(t *testing.T) {
	noop := func(context.Context, string, string) (net.Conn, error) { return nil, nil }
	dataTLS := &tls.Config{ServerName: "data"}

	opt := &FailoverOptions{
		MasterName:    "mymaster",
		SentinelAddrs: []string{"127.0.0.1:26379"},
		Dialer:        noop,
		TLSConfig:     dataTLS,
	}

	sentinelOpt := opt.sentinelOptions("127.0.0.1:26379")
	if got, want := funcPointer(sentinelOpt.Dialer), funcPointer(noop); got != want {
		t.Errorf("sentinel dialer = %x, want the shared dialer %x", got, want)
	}
	if sentinelOpt.TLSConfig != dataTLS {
		t.Errorf("sentinel TLS config = %p, want the shared one %p", sentinelOpt.TLSConfig, dataTLS)
	}
}

func TestUniversalOptionsCarrySentinelDialerAndTLS(t *testing.T) {
	noop := func(context.Context, string, string) (net.Conn, error) { return nil, nil }
	sentinelOnly := func(context.Context, string, string) (net.Conn, error) { return nil, nil }
	sentinelTLS := &tls.Config{ServerName: "sentinel"}

	opt := (&UniversalOptions{
		MasterName:        "mymaster",
		Addrs:             []string{"127.0.0.1:26379"},
		Dialer:            noop,
		SentinelDialer:    sentinelOnly,
		SentinelTLSConfig: sentinelTLS,
	}).Failover()

	if got, want := funcPointer(opt.SentinelDialer), funcPointer(sentinelOnly); got != want {
		t.Errorf("FailoverOptions.SentinelDialer = %x, want %x", got, want)
	}
	if opt.SentinelTLSConfig != sentinelTLS {
		t.Errorf("FailoverOptions.SentinelTLSConfig = %p, want %p", opt.SentinelTLSConfig, sentinelTLS)
	}
}

func TestFailoverOptionsSentinelOnConnect(t *testing.T) {
	dataOnConnect := func(context.Context, *Conn) error { return nil }
	sentinelOnConnect := func(context.Context, *Conn) error { return nil }

	opt := &FailoverOptions{
		MasterName:        "mymaster",
		SentinelAddrs:     []string{"127.0.0.1:26379"},
		OnConnect:         dataOnConnect,
		SentinelOnConnect: sentinelOnConnect,
	}

	if got, want := funcPointer(opt.sentinelOptions("127.0.0.1:26379").OnConnect), funcPointer(sentinelOnConnect); got != want {
		t.Errorf("sentinel OnConnect = %x, want the sentinel-specific one %x", got, want)
	}
	if got, want := funcPointer(opt.clientOptions().OnConnect), funcPointer(dataOnConnect); got != want {
		t.Errorf("data-node OnConnect = %x, want the shared one %x", got, want)
	}
}

func TestFailoverOptionsSentinelOnConnectDefault(t *testing.T) {
	dataOnConnect := func(context.Context, *Conn) error { return nil }

	opt := &FailoverOptions{
		MasterName:    "mymaster",
		SentinelAddrs: []string{"127.0.0.1:26379"},
		OnConnect:     dataOnConnect,
	}

	if got, want := funcPointer(opt.sentinelOptions("127.0.0.1:26379").OnConnect), funcPointer(dataOnConnect); got != want {
		t.Errorf("sentinel OnConnect = %x, want the shared one %x", got, want)
	}
}

func TestUniversalOptionsCarrySentinelOnConnect(t *testing.T) {
	sentinelOnConnect := func(context.Context, *Conn) error { return nil }

	opt := (&UniversalOptions{
		MasterName:        "mymaster",
		Addrs:             []string{"127.0.0.1:26379"},
		SentinelOnConnect: sentinelOnConnect,
	}).Failover()

	if got, want := funcPointer(opt.SentinelOnConnect), funcPointer(sentinelOnConnect); got != want {
		t.Errorf("FailoverOptions.SentinelOnConnect = %x, want %x", got, want)
	}
}
