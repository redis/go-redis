package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/maintnotifications"
)

func TestParseURLConnectionValidation(t *testing.T) {
	parsers := []struct {
		name  string
		parse func(string) (*Options, error)
	}{
		{"standalone", func(query string) (*Options, error) {
			return ParseURL("redis://localhost:6379?" + query)
		}},
		{"cluster", func(query string) (*Options, error) {
			o, err := ParseClusterURL("redis://localhost:6379?" + query)
			if err != nil {
				return nil, err
			}
			o.init()
			return o.clientOptions(), nil
		}},
		{"failover", func(query string) (*Options, error) {
			o, err := ParseFailoverURL("redis://localhost:6379?master_name=mymaster&" + query)
			if err != nil {
				return nil, err
			}
			return o.clientOptions(), nil
		}},
	}
	for _, parser := range parsers {
		t.Run(parser.name, func(t *testing.T) {
			t.Run("omitted retry delay", func(t *testing.T) {
				o, err := parser.parse("")
				if err != nil {
					t.Fatal(err)
				}
				o.init()
				if o.DialerRetryTimeout != 100*time.Millisecond || o.DialerRetryBackoff != nil {
					t.Fatal("omitted retry delay must retain the default backoff")
				}
			})
			for _, value := range []string{"", "0", "0s", "1", "250ms", "-1", "-1s", "-1ns", "-0.1ns", "bad", "9223372036854775807"} {
				t.Run("retry/"+value, func(t *testing.T) {
					o, err := parser.parse("dialer_retry_timeout=" + value)
					if strings.HasPrefix(value, "-") || value == "bad" || value == "9223372036854775807" {
						if err == nil || !strings.Contains(err.Error(), "dialer_retry_timeout") {
							t.Fatalf("expected dialer_retry_timeout error, got %v", err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					o.init()
					want := 100 * time.Millisecond
					switch value {
					case "0", "0s":
						want = 0
					case "1":
						want = time.Second
					case "250ms":
						want = 250 * time.Millisecond
					}
					got := o.DialerRetryTimeout
					if o.DialerRetryBackoff != nil {
						got = o.DialerRetryBackoff(0)
					}
					if got != want {
						t.Fatalf("retry delay = %v, want %v", got, want)
					}
				})
			}
			// A negative pool size is not a capacity: the pool builds a
			// semaphore and an idle slice of that size, so NewClient panicked
			// with "makechan: size out of range" before it could connect.
			for _, value := range []string{"-1", "-10", "bad"} {
				t.Run("pool_size/"+value, func(t *testing.T) {
					if _, err := parser.parse("pool_size=" + value); err == nil || !strings.Contains(err.Error(), "pool_size") {
						t.Fatalf("expected a pool_size error, got %v", err)
					}
				})
			}
			for _, value := range []string{"0", "10"} {
				t.Run("pool_size/"+value, func(t *testing.T) {
					if _, err := parser.parse("pool_size=" + value); err != nil {
						t.Fatal(err)
					}
				})
			}
			for _, field := range []string{"read_buffer_size", "write_buffer_size"} {
				for _, value := range []string{"-1", "bad", "0", "65536"} {
					t.Run(field+"/"+value, func(t *testing.T) {
						o, err := parser.parse(field + "=" + value)
						if value == "-1" || value == "bad" {
							if err == nil || !strings.Contains(err.Error(), field) {
								t.Fatalf("expected %s error, got %v", field, err)
							}
							return
						}
						if err != nil {
							t.Fatal(err)
						}
						o.init()
						want := 32768
						if value == "65536" {
							want = 65536
						}
						got := o.ReadBufferSize
						if field == "write_buffer_size" {
							got = o.WriteBufferSize
						}
						if got != want {
							t.Fatalf("%s = %d, want %d", field, got, want)
						}
					})
				}
			}
		})
	}
}

// A pool size set on Options directly, rather than through a URL, is the
// caller's value and no longer goes through ParseURL's validation. A negative
// one cannot be a capacity, so init gives it the default like it does for 0.
func TestOptionsNegativePoolSizeUsesDefault(t *testing.T) {
	want := 10 * runtime.GOMAXPROCS(0)

	opt := &Options{PoolSize: -1}
	opt.init()
	if opt.PoolSize != want {
		t.Fatalf("PoolSize = %d, want %d", opt.PoolSize, want)
	}

	// The client allocates the pool from PoolSize, so construction is where the
	// negative value used to panic.
	c := NewClient(&Options{Addr: "localhost:6379", PoolSize: -1})
	defer func() {
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	if got := c.Options().PoolSize; got != want {
		t.Fatalf("client PoolSize = %d, want %d", got, want)
	}
}

// ClusterOptions sizes one pool per node, and init leaves the value to be
// copied into each node's Options. A negative PoolSize therefore has to be
// normalized here as well, or every node inherits a pool size it cannot use.
func TestClusterOptionsNegativePoolSizeUsesDefault(t *testing.T) {
	want := 5 * runtime.GOMAXPROCS(0)

	opt := &ClusterOptions{Addrs: []string{"localhost:7000"}, PoolSize: -1}
	opt.init()
	if opt.PoolSize != want {
		t.Fatalf("cluster PoolSize = %d, want %d", opt.PoolSize, want)
	}

	node := opt.clientOptions()
	node.init()
	if node.PoolSize != want {
		t.Fatalf("node PoolSize = %d, want %d", node.PoolSize, want)
	}
}

// Failing() compares the age of the failing mark against
// FailingTimeoutSeconds, so a negative value is already expired the moment a
// node is marked: the mark is cleared on the first check and the node is
// never avoided. There is no documented "disable" value for this option, so
// init gives a negative value the default like it does for 0.
func TestNegativeFailingTimeoutSecondsUsesDefault(t *testing.T) {
	opt := &Options{FailingTimeoutSeconds: -1}
	opt.init()
	if opt.FailingTimeoutSeconds != 15 {
		t.Fatalf("Options FailingTimeoutSeconds = %d, want 15", opt.FailingTimeoutSeconds)
	}

	copt := &ClusterOptions{Addrs: []string{"localhost:7000"}, FailingTimeoutSeconds: -1}
	copt.init()
	if copt.FailingTimeoutSeconds != 15 {
		t.Fatalf("ClusterOptions FailingTimeoutSeconds = %d, want 15", copt.FailingTimeoutSeconds)
	}
	if node := copt.clientOptions(); node.FailingTimeoutSeconds != 15 {
		t.Fatalf("node FailingTimeoutSeconds = %d, want 15", node.FailingTimeoutSeconds)
	}
}

func TestParseURL(t *testing.T) {
	cases := []struct {
		url string
		o   *Options // expected value
		err error
	}{
		{
			url: "redis://localhost:123/1",
			o:   &Options{Addr: "localhost:123", DB: 1},
		}, {
			url: "redis://localhost:123",
			o:   &Options{Addr: "localhost:123"},
		}, {
			url: "redis://localhost/1",
			o:   &Options{Addr: "localhost:6379", DB: 1},
		}, {
			url: "redis://12345",
			o:   &Options{Addr: "12345:6379"},
		}, {
			// IPv6 literal without a port keeps a single pair of brackets
			url: "redis://[::1]",
			o:   &Options{Addr: "[::1]:6379"},
		}, {
			// IPv6 literal with a port
			url: "redis://[::1]:6380",
			o:   &Options{Addr: "[::1]:6380"},
		}, {
			// IPv6 literal without a port, with a db number
			url: "redis://[2001:db8::1]/2",
			o:   &Options{Addr: "[2001:db8::1]:6379", DB: 2},
		}, {
			url: "rediss://localhost:123",
			o:   &Options{Addr: "localhost:123", TLSConfig: &tls.Config{ /* no deep comparison */ }},
		}, {
			url: "rediss://localhost:123/?skip_verify=true",
			o:   &Options{Addr: "localhost:123", TLSConfig: &tls.Config{InsecureSkipVerify: true}},
		}, {
			url: "redis://:bar@localhost:123",
			o:   &Options{Addr: "localhost:123", Password: "bar"},
		}, {
			url: "redis://foo@localhost:123",
			o:   &Options{Addr: "localhost:123", Username: "foo"},
		}, {
			url: "redis://foo:bar@localhost:123",
			o:   &Options{Addr: "localhost:123", Username: "foo", Password: "bar"},
		}, {
			// multiple params
			url: "redis://localhost:123/?db=2&read_timeout=2&pool_fifo=true",
			o:   &Options{Addr: "localhost:123", DB: 2, ReadTimeout: 2 * time.Second, PoolFIFO: true},
		}, {
			// special case handling for disabled timeouts
			url: "redis://localhost:123/?db=2&conn_max_idle_time=0",
			o:   &Options{Addr: "localhost:123", DB: 2, ConnMaxIdleTime: -1},
		}, {
			// negative values disable timeouts as well
			url: "redis://localhost:123/?db=2&conn_max_idle_time=-1",
			o:   &Options{Addr: "localhost:123", DB: 2, ConnMaxIdleTime: -1},
		}, {
			// a zero or negative duration written with a unit disables the timeout,
			// the same as the plain "0" / "-1" forms above
			url: "redis://localhost:123/?db=2&conn_max_idle_time=0s",
			o:   &Options{Addr: "localhost:123", DB: 2, ConnMaxIdleTime: -1},
		}, {
			url: "redis://localhost:123/?db=2&conn_max_idle_time=-1s",
			o:   &Options{Addr: "localhost:123", DB: 2, ConnMaxIdleTime: -1},
		}, {
			// absent timeout values will use defaults
			url: "redis://localhost:123/?db=2&conn_max_idle_time=",
			o:   &Options{Addr: "localhost:123", DB: 2, ConnMaxIdleTime: 0},
		}, {
			url: "redis://localhost:123/?db=2&conn_max_idle_time", // missing "=" at the end
			o:   &Options{Addr: "localhost:123", DB: 2, ConnMaxIdleTime: 0},
		}, {
			url: "redis://localhost:123/?db=2&client_name=hi", // client name
			o:   &Options{Addr: "localhost:123", DB: 2, ClientName: "hi"},
		}, {
			url: "redis://localhost:123/?db=2&protocol=2", // RESP Protocol
			o:   &Options{Addr: "localhost:123", DB: 2, Protocol: 2},
		}, {
			url: "redis://localhost:123/?max_concurrent_dials=5", // MaxConcurrentDials parameter
			o:   &Options{Addr: "localhost:123", MaxConcurrentDials: 5},
		}, {
			url: "redis://localhost:123/?max_concurrent_dials=0", // MaxConcurrentDials zero value
			o:   &Options{Addr: "localhost:123", MaxConcurrentDials: 0},
		}, {
			url: "redis://localhost:123/?conn_max_lifetime=1h&conn_max_lifetime_jitter=6m",
			o:   &Options{Addr: "localhost:123", ConnMaxLifetime: time.Hour, ConnMaxLifetimeJitter: 6 * time.Minute},
		}, {
			// jitter > lifetime should be capped
			url: "redis://localhost:123/?conn_max_lifetime=30m&conn_max_lifetime_jitter=1h",
			o:   &Options{Addr: "localhost:123", ConnMaxLifetime: 30 * time.Minute, ConnMaxLifetimeJitter: 30 * time.Minute},
		}, {
			// jitter without lifetime should be capped to 0
			url: "redis://localhost:123/?conn_max_lifetime_jitter=6m",
			o:   &Options{Addr: "localhost:123", ConnMaxLifetimeJitter: 0},
		}, {
			url: "redis://localhost:123/?conn_max_lifetime=1h&conn_max_lifetime_reap_interval=30s",
			o:   &Options{Addr: "localhost:123", ConnMaxLifetime: time.Hour, ConnMaxLifetimeReapInterval: 30 * time.Second},
		}, {
			url: "unix:///tmp/redis.sock",
			o:   &Options{Addr: "/tmp/redis.sock"},
		}, {
			url: "unix://foo:bar@/tmp/redis.sock",
			o:   &Options{Addr: "/tmp/redis.sock", Username: "foo", Password: "bar"},
		}, {
			url: "unix://foo:bar@/tmp/redis.sock?db=3",
			o:   &Options{Addr: "/tmp/redis.sock", Username: "foo", Password: "bar", DB: 3},
		}, {
			// invalid db format
			url: "unix://foo:bar@/tmp/redis.sock?db=test",
			err: errors.New(`redis: invalid database number: strconv.Atoi: parsing "test": invalid syntax`),
		}, {
			// invalid int value
			url: "redis://localhost/?pool_size=five",
			err: errors.New(`redis: invalid pool_size number: strconv.Atoi: parsing "five": invalid syntax`),
		}, {
			// invalid bool value
			url: "redis://localhost/?pool_fifo=yes",
			err: errors.New(`redis: invalid pool_fifo boolean: expected true/false/1/0 or an empty string, got "yes"`),
		}, {
			// invalid skip_verify value
			url: "rediss://localhost/?skip_verify=yes",
			err: errors.New(`redis: invalid skip_verify boolean: expected true/false/1/0 or an empty string, got "yes"`),
		}, {
			// it returns first error
			url: "redis://localhost/?db=foo&pool_size=five",
			err: errors.New(`redis: invalid database number: strconv.Atoi: parsing "foo": invalid syntax`),
		}, {
			url: "redis://localhost/?abc=123",
			err: errors.New("redis: unexpected option: abc"),
		}, {
			url: "redis://foo@localhost/?username=bar",
			err: errors.New("redis: unexpected option: username"),
		}, {
			url: "redis://localhost/?wrte_timout=10s&abc=123",
			err: errors.New("redis: unexpected option: abc, wrte_timout"),
		}, {
			url: "http://google.com",
			err: errors.New("redis: invalid URL scheme: http"),
		}, {
			url: "redis://localhost/1/2/3/4",
			err: errors.New("redis: invalid URL path: /1/2/3/4"),
		}, {
			url: "12345",
			err: errors.New("redis: invalid URL scheme: "),
		}, {
			url: "redis://localhost/iamadatabase",
			err: errors.New(`redis: invalid database number: "iamadatabase"`),
		}, {
			// a negative db parses as an int but fails on every SELECT
			url: "redis://localhost/-1",
			err: errors.New(`redis: invalid database number: "-1"`),
		}, {
			url: "redis://localhost/?db=-1",
			err: errors.New(`redis: invalid database number: "-1"`),
		}, {
			// a plain number is seconds; an oversized one must error out
			// instead of wrapping into a negative duration
			url: "redis://localhost/?dial_timeout=10000000000",
			err: errors.New(`redis: invalid dial_timeout duration: value out of range`),
		},
	}

	for i := range cases {
		tc := cases[i]
		t.Run(tc.url, func(t *testing.T) {
			t.Parallel()

			actual, err := ParseURL(tc.url)
			if tc.err == nil && err != nil {
				t.Fatalf("unexpected error: %q", err)
				return
			}
			if tc.err != nil && err != nil {
				if tc.err.Error() != err.Error() {
					t.Fatalf("got %q, expected %q", err, tc.err)
				}
				return
			}
			comprareOptions(t, actual, tc.o)
		})
	}
}

func TestParseURLPlainNumberDurations(t *testing.T) {
	t.Parallel()

	// Oversized seconds must be rejected for every duration parameter.
	// 9223372037s overflows int64 nanoseconds; parse with ParseInt so this
	// expectation holds on both 32-bit and 64-bit hosts.
	for _, name := range []string{"dial_timeout", "read_timeout", "write_timeout", "pool_timeout", "conn_max_lifetime"} {
		if _, err := ParseURL("redis://localhost/?" + name + "=9223372037"); err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("%s: expected overflow error, got %v", name, err)
		}
	}

	o, err := ParseURL("redis://localhost/?dial_timeout=9223372036&read_timeout=60")
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Duration(9223372036) * time.Second; o.DialTimeout != want {
		t.Fatalf("dial_timeout = %v, want %v", o.DialTimeout, want)
	}
	if o.ReadTimeout != time.Minute {
		t.Fatalf("read_timeout = %v, want 1m", o.ReadTimeout)
	}

	// Zero and negative values still disable the timeout, including large
	// negatives that would overflow as a ParseDuration string.
	for _, raw := range []string{"-5", "-10000000000", "0"} {
		o, err = ParseURL("redis://localhost/?write_timeout=" + raw)
		if err != nil {
			t.Fatalf("write_timeout=%s: unexpected error: %v", raw, err)
		}
		if o.WriteTimeout != -1 {
			t.Fatalf("write_timeout=%s => %v, want -1 (disabled)", raw, o.WriteTimeout)
		}
	}
}

func TestParseURLIPv6TLSServerName(t *testing.T) {
	// For rediss:// the TLS SNI ServerName must be the bare IPv6 host, not the
	// bracketed form, otherwise the handshake is attempted with an invalid
	// server name.
	o, err := ParseURL("rediss://[2001:db8::1]")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if o.Addr != "[2001:db8::1]:6379" {
		t.Errorf("Addr: got %q, want %q", o.Addr, "[2001:db8::1]:6379")
	}
	if o.TLSConfig == nil {
		t.Fatal("expected a TLSConfig for the rediss scheme")
	}
	if got, want := o.TLSConfig.ServerName, "2001:db8::1"; got != want {
		t.Errorf("TLSConfig.ServerName: got %q, want %q", got, want)
	}
}

func comprareOptions(t *testing.T, actual, expected *Options) {
	t.Helper()

	if actual.Addr != expected.Addr {
		t.Errorf("got %q, want %q", actual.Addr, expected.Addr)
	}
	if actual.DB != expected.DB {
		t.Errorf("DB: got %d, expected %d", actual.DB, expected.DB)
	}
	if actual.TLSConfig == nil && expected.TLSConfig != nil {
		t.Errorf("got nil TLSConfig, expected a TLSConfig")
	}
	if actual.TLSConfig != nil && expected.TLSConfig == nil {
		t.Errorf("got TLSConfig, expected no TLSConfig")
	}
	if actual.Username != expected.Username {
		t.Errorf("Username: got %q, expected %q", actual.Username, expected.Username)
	}
	if actual.Password != expected.Password {
		t.Errorf("Password: got %q, expected %q", actual.Password, expected.Password)
	}
	if actual.MaxRetries != expected.MaxRetries {
		t.Errorf("MaxRetries: got %v, expected %v", actual.MaxRetries, expected.MaxRetries)
	}
	if actual.MinRetryBackoff != expected.MinRetryBackoff {
		t.Errorf("MinRetryBackoff: got %v, expected %v", actual.MinRetryBackoff, expected.MinRetryBackoff)
	}
	if actual.MaxRetryBackoff != expected.MaxRetryBackoff {
		t.Errorf("MaxRetryBackoff: got %v, expected %v", actual.MaxRetryBackoff, expected.MaxRetryBackoff)
	}
	if actual.DialTimeout != expected.DialTimeout {
		t.Errorf("DialTimeout: got %v, expected %v", actual.DialTimeout, expected.DialTimeout)
	}
	if actual.ReadTimeout != expected.ReadTimeout {
		t.Errorf("ReadTimeout: got %v, expected %v", actual.ReadTimeout, expected.ReadTimeout)
	}
	if actual.WriteTimeout != expected.WriteTimeout {
		t.Errorf("WriteTimeout: got %v, expected %v", actual.WriteTimeout, expected.WriteTimeout)
	}
	if actual.PoolFIFO != expected.PoolFIFO {
		t.Errorf("PoolFIFO: got %v, expected %v", actual.PoolFIFO, expected.PoolFIFO)
	}
	if actual.PoolSize != expected.PoolSize {
		t.Errorf("PoolSize: got %v, expected %v", actual.PoolSize, expected.PoolSize)
	}
	if actual.PoolTimeout != expected.PoolTimeout {
		t.Errorf("PoolTimeout: got %v, expected %v", actual.PoolTimeout, expected.PoolTimeout)
	}
	if actual.MinIdleConns != expected.MinIdleConns {
		t.Errorf("MinIdleConns: got %v, expected %v", actual.MinIdleConns, expected.MinIdleConns)
	}
	if actual.MaxIdleConns != expected.MaxIdleConns {
		t.Errorf("MaxIdleConns: got %v, expected %v", actual.MaxIdleConns, expected.MaxIdleConns)
	}
	if actual.ConnMaxIdleTime != expected.ConnMaxIdleTime {
		t.Errorf("ConnMaxIdleTime: got %v, expected %v", actual.ConnMaxIdleTime, expected.ConnMaxIdleTime)
	}
	if actual.ConnMaxLifetime != expected.ConnMaxLifetime {
		t.Errorf("ConnMaxLifetime: got %v, expected %v", actual.ConnMaxLifetime, expected.ConnMaxLifetime)
	}
	if actual.ConnMaxLifetimeJitter != expected.ConnMaxLifetimeJitter {
		t.Errorf("ConnMaxLifetimeJitter: got %v, expected %v", actual.ConnMaxLifetimeJitter, expected.ConnMaxLifetimeJitter)
	}
	if actual.MaxConcurrentDials != expected.MaxConcurrentDials {
		t.Errorf("MaxConcurrentDials: got %v, expected %v", actual.MaxConcurrentDials, expected.MaxConcurrentDials)
	}
}

var parseURLFuncs = map[string]func(string) error{
	"ParseURL":         func(u string) error { _, err := ParseURL(u); return err },
	"ParseClusterURL":  func(u string) error { _, err := ParseClusterURL(u); return err },
	"ParseFailoverURL": func(u string) error { _, err := ParseFailoverURL(u); return err },
}

// Every query option name the three parsers read. A new option that quotes its
// value in an error without hiding it is caught by
// TestParseURLQueryOptionErrorsHidePassword.
var parseURLQueryOptions = []string{
	"addr",
	"auth_empty_password",
	"client_name",
	"conn_max_idle_time",
	"conn_max_lifetime",
	"conn_max_lifetime_jitter",
	"conn_max_lifetime_reap_interval",
	"context_timeout_enabled",
	"db",
	"dial_timeout",
	"dialer_retries",
	"dialer_retry_timeout",
	"disable_identity",
	"disableIdentity",
	"failing_timeout_seconds",
	"identity_suffix",
	"identitySuffix",
	"idle_timeout",
	"master_name",
	"max_active_conns",
	"max_concurrent_dials",
	"max_conn_age",
	"max_idle_conns",
	"max_redirects",
	"max_retries",
	"max_retry_backoff",
	"min_idle_conns",
	"min_retry_backoff",
	"password",
	"pipeline_min_idle_conns",
	"pipeline_pool_size",
	"pipeline_read_buffer_size",
	"pipeline_write_buffer_size",
	"pool_fifo",
	"pool_size",
	"pool_timeout",
	"protocol",
	"read_buffer_size",
	"read_only",
	"read_timeout",
	"replica_only",
	"route_by_latency",
	"route_by_latency_tolerance",
	"route_randomly",
	"sentinel_auth_empty_password",
	"skip_verify",
	"tls_verify_node_host",
	"unstable_resp3",
	"use_disconnected_replicas",
	"username",
	"write_buffer_size",
	"write_timeout",
}

func TestParseURLErrorRedactsPassword(t *testing.T) {
	urls := []string{
		"redis://user:s3cr3t@localhost:6379x/0",
		"rediss://:s3cr3t@[::1/0",
		"redis://user:s3cr3t%zz@localhost/0",
		"redis://user:s3/cr@t@localhost:bad/0",
		"redis://user:s3#cr@localhost:bad/0",
		"redis://user:%s3@localhost/0",
		"redis://sentinel:pass@localhost:bad?password=s3cr3t",
		"redis://sentinel:pass@localhost:bad?password=app@s3cr3t",
		"redis://user:/s3cr3t@localhost/0",
		"redis://user:/s3cr3t@localhost",
		"redis://user:?s3cr3t@localhost/0",
		"redis://user:6379?s3=cr3t@localhost/0",
		"redis:/%zz?password=s3cr3t://foo",
		"redis://localhost?password=s3&cr3t",
		"redis://user:6379?max_retries=s3cr3t@localhost/0",
		"redis://user:6379?max_retries=s3&x=cr3t@localhost/0",
		"redis://user:?read_timeout=s3cr3t@localhost/0",
		"redis://user:?pool_fifo=s3cr3t@localhost/0",
		"redis://user:?db=s3cr3t@localhost/0",
		"redis://user:?addr=s3cr3t@localhost/0",
		"redis://localhost?password=s3&db=cr3t",
		"redis://localhost?password=s3&max_retries=cr3t",
		"redis://localhost?password=s3&read_timeout=cr3t",
		"redis://localhost?password=s3&pool_fifo=cr3t",
		"redis://localhost?password=s3&addr=cr3t",
		"redis://user:/s3cr3t?x@localhost/0",
		"redis://user:s3@dummy:cr3t#x@localhost/0",
		"redis://localhost?%70assword=s3&cr3t",
		"redis://localhost?password=s3&dialer_retry_timeout=cr3t",
		"redis://localhost:6379?password=s3#%zzcr3t&db=x",
	}
	for name, parse := range parseURLFuncs {
		for _, u := range urls {
			err := parse(u)
			if err == nil && name == "ParseClusterURL" {
				continue // ParseClusterURL ignores the path
			}
			if err == nil {
				t.Fatalf("%s(%q): expected an error", name, u)
			}
			if msg := err.Error(); strings.Contains(msg, "s3") || strings.Contains(msg, "cr3t") {
				t.Errorf("%s(%q): error leaks the password: %s", name, u, msg)
			}
		}
	}
}

// An unescaped '&' in a query password turns the rest of it into a key, and a
// known option then gets a password fragment as its value. No error may quote
// it, whichever option it lands on.
func TestParseURLQueryOptionErrorsHidePassword(t *testing.T) {
	for _, option := range parseURLQueryOptions {
		// Both schemes, since skip_verify and tls_verify_node_host are only
		// read when TLS is on.
		for _, scheme := range []string{"redis", "rediss"} {
			rawURL := scheme + "://localhost:6379?password=s3&" + option + "=cr3t"
			for name, parse := range parseURLFuncs {
				err := parse(rawURL)
				if err == nil {
					continue // the value is valid for this option
				}
				if msg := err.Error(); strings.Contains(msg, "cr3t") {
					t.Errorf("%s(%q): error leaks the password: %s", name, rawURL, msg)
				}
			}
		}
	}
}

func TestParseURLHiddenValueKeepsNumError(t *testing.T) {
	_, err := ParseURL("redis://localhost?db=oops&client_name=a@b")
	var numErr *strconv.NumError
	if !errors.As(err, &numErr) || !errors.Is(err, strconv.ErrSyntax) {
		t.Fatalf("expected a *strconv.NumError, got %v", err)
	}
	if strings.Contains(err.Error(), "a@b") {
		t.Fatalf("error quotes the query: %v", err)
	}
}

// Test ReadTimeout option initialization, including special values -1 and 0.
// And also test behaviour of WriteTimeout option, when it is not explicitly set and use
// ReadTimeout value.
func TestReadTimeoutOptions(t *testing.T) {
	testDataInputOutputMap := map[time.Duration]time.Duration{
		-1: 0 * time.Second,
		0:  5 * time.Second,
		1:  1 * time.Nanosecond,
		3:  3 * time.Nanosecond,
	}

	for in, out := range testDataInputOutputMap {
		o := &Options{ReadTimeout: in}
		o.init()
		if o.ReadTimeout != out {
			t.Errorf("got %d instead of %d as ReadTimeout option", o.ReadTimeout, out)
		}

		if o.WriteTimeout != o.ReadTimeout {
			t.Errorf("got %d instead of %d as WriteTimeout option", o.WriteTimeout, o.ReadTimeout)
		}
	}
}

// Pin the retry backoff defaults shared by Options, ClusterOptions and
// RingOptions, including the -1 escape hatch.
func TestRetryBackoffOptions(t *testing.T) {
	check := func(t *testing.T, kind string, min, max time.Duration) {
		t.Helper()
		if min != 10*time.Millisecond {
			t.Errorf("%s: got %s as default MinRetryBackoff, want 10ms", kind, min)
		}
		if max != time.Second {
			t.Errorf("%s: got %s as default MaxRetryBackoff, want 1s", kind, max)
		}
	}

	o := &Options{}
	o.init()
	check(t, "Options", o.MinRetryBackoff, o.MaxRetryBackoff)

	co := &ClusterOptions{}
	co.init()
	check(t, "ClusterOptions", co.MinRetryBackoff, co.MaxRetryBackoff)

	ro := &RingOptions{}
	ro.init()
	check(t, "RingOptions", ro.MinRetryBackoff, ro.MaxRetryBackoff)

	disabled := &Options{MinRetryBackoff: -1, MaxRetryBackoff: -1}
	disabled.init()
	if disabled.MinRetryBackoff != 0 || disabled.MaxRetryBackoff != 0 {
		t.Errorf("-1 must disable backoff, got min=%s max=%s",
			disabled.MinRetryBackoff, disabled.MaxRetryBackoff)
	}

	// A negative duration (not just the -1 sentinel) must disable backoff
	// too: left as-is it reaches internal.RetryBackoff, where the jitter
	// draw panics on a negative bound.
	neg := &Options{MinRetryBackoff: -time.Second, MaxRetryBackoff: -time.Second}
	neg.init()
	if neg.MinRetryBackoff != 0 || neg.MaxRetryBackoff != 0 {
		t.Errorf("negative backoff must disable backoff, got min=%s max=%s",
			neg.MinRetryBackoff, neg.MaxRetryBackoff)
	}

	negCluster := &ClusterOptions{MinRetryBackoff: -time.Second, MaxRetryBackoff: -time.Second}
	negCluster.init()
	if negCluster.MinRetryBackoff != 0 || negCluster.MaxRetryBackoff != 0 {
		t.Errorf("negative cluster backoff must disable backoff, got min=%s max=%s",
			negCluster.MinRetryBackoff, negCluster.MaxRetryBackoff)
	}

	negRing := &RingOptions{MinRetryBackoff: -time.Second, MaxRetryBackoff: -time.Second}
	negRing.init()
	if negRing.MinRetryBackoff != 0 || negRing.MaxRetryBackoff != 0 {
		t.Errorf("negative ring backoff must disable backoff, got min=%s max=%s",
			negRing.MinRetryBackoff, negRing.MaxRetryBackoff)
	}
}

func TestClusterStateReloadIntervalOption(t *testing.T) {
	o := &ClusterOptions{}
	o.init()
	if o.ClusterStateReloadInterval != 60*time.Second {
		t.Errorf("got %s as default ClusterStateReloadInterval, want 60s",
			o.ClusterStateReloadInterval)
	}

	o = &ClusterOptions{ClusterStateReloadInterval: 5 * time.Minute}
	o.init()
	if o.ClusterStateReloadInterval != 5*time.Minute {
		t.Errorf("explicit ClusterStateReloadInterval overridden: got %s",
			o.ClusterStateReloadInterval)
	}
}

// The keep-alive policy is shared by the default dialer (options.go) and the
// sentinel master/replica dialer (sentinel.go); pin it so a change shows up
// in review instead of drifting silently.
func TestDefaultKeepAliveConfig(t *testing.T) {
	want := net.KeepAliveConfig{
		Enable:   true,
		Idle:     30 * time.Second,
		Interval: 5 * time.Second,
		Count:    3,
	}
	if defaultKeepAliveConfig != want {
		t.Errorf("defaultKeepAliveConfig = %+v, want %+v", defaultKeepAliveConfig, want)
	}
}

func TestProtocolOptions(t *testing.T) {
	testCasesMap := map[int]int{
		0: 3,
		1: 3,
		2: 2,
		3: 3,
	}

	o := &Options{}
	o.init()
	if o.Protocol != 3 {
		t.Errorf("got %d instead of %d as protocol option", o.Protocol, 3)
	}

	for set, want := range testCasesMap {
		o := &Options{Protocol: set}
		o.init()
		if o.Protocol != want {
			t.Errorf("got %d instead of %d as protocol option", o.Protocol, want)
		}
	}
}

func TestMaxConcurrentDialsOptions(t *testing.T) {
	// Test cases for MaxConcurrentDials initialization logic
	testCases := []struct {
		name                    string
		poolSize                int
		maxConcurrentDials      int
		expectedConcurrentDials int
	}{
		// Edge cases and invalid values - negative/zero values set to PoolSize
		{
			name:                    "negative value gets set to pool size",
			poolSize:                10,
			maxConcurrentDials:      -1,
			expectedConcurrentDials: 10, // negative values are set to PoolSize
		},
		// Zero value tests - MaxConcurrentDials should be set to PoolSize
		{
			name:                    "zero value with positive pool size",
			poolSize:                1,
			maxConcurrentDials:      0,
			expectedConcurrentDials: 1, // MaxConcurrentDials = PoolSize when 0
		},
		// Explicit positive value tests
		{
			name:                    "explicit value within limit",
			poolSize:                10,
			maxConcurrentDials:      3,
			expectedConcurrentDials: 3, // should remain unchanged when < PoolSize
		},
		// Capping tests - values exceeding PoolSize should be capped
		{
			name:                    "value exceeding pool size",
			poolSize:                5,
			maxConcurrentDials:      10,
			expectedConcurrentDials: 5, // should be capped at PoolSize
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := &Options{
				PoolSize:           tc.poolSize,
				MaxConcurrentDials: tc.maxConcurrentDials,
			}
			opts.init()

			if opts.MaxConcurrentDials != tc.expectedConcurrentDials {
				t.Errorf("MaxConcurrentDials: got %v, expected %v (PoolSize=%v)",
					opts.MaxConcurrentDials, tc.expectedConcurrentDials, opts.PoolSize)
			}

			// Ensure MaxConcurrentDials never exceeds PoolSize (for all inputs)
			if opts.MaxConcurrentDials > opts.PoolSize {
				t.Errorf("MaxConcurrentDials (%v) should not exceed PoolSize (%v)",
					opts.MaxConcurrentDials, opts.PoolSize)
			}

			// Ensure MaxConcurrentDials is always positive (for all inputs)
			if opts.MaxConcurrentDials <= 0 {
				t.Errorf("MaxConcurrentDials should be positive, got %v", opts.MaxConcurrentDials)
			}
		})
	}
}

func TestClusterOptionsDialerRetries(t *testing.T) {
	clusterOpt := &ClusterOptions{
		DialerRetries:      10,
		DialerRetryTimeout: 200 * time.Millisecond,
	}

	opt := clusterOpt.clientOptions()

	if opt.DialerRetries != 10 {
		t.Errorf("expected DialerRetries=10, got %d", opt.DialerRetries)
	}
	if opt.DialerRetryTimeout != 200*time.Millisecond {
		t.Errorf("expected DialerRetryTimeout=200ms, got %v", opt.DialerRetryTimeout)
	}
}

func TestClusterOptionsNodeTimeouts(t *testing.T) {
	cases := []struct {
		timeout time.Duration
		want    time.Duration
	}{
		{timeout: -1, want: 0},
		{timeout: -2, want: -1},
		{timeout: 0, want: 5 * time.Second},
		{timeout: 3 * time.Second, want: 3 * time.Second},
	}

	for _, tc := range cases {
		opt := &ClusterOptions{
			ReadTimeout:  tc.timeout,
			WriteTimeout: tc.timeout,
		}
		opt.init()
		nodes := newClusterNodes(opt)

		node, err := nodes.GetOrCreate("127.0.0.1:7000")
		if err != nil {
			t.Fatalf("GetOrCreate failed: %v", err)
		}

		nodeOpt := node.Client.Options()
		if nodeOpt.ReadTimeout != tc.want {
			t.Errorf("timeout %v: expected node ReadTimeout=%v, got %v", tc.timeout, tc.want, nodeOpt.ReadTimeout)
		}
		if nodeOpt.WriteTimeout != tc.want {
			t.Errorf("timeout %v: expected node WriteTimeout=%v, got %v", tc.timeout, tc.want, nodeOpt.WriteTimeout)
		}
		_ = nodes.Close()
	}
}

func TestRingOptionsDialerRetries(t *testing.T) {
	ringOpt := &RingOptions{
		DialerRetries:      10,
		DialerRetryTimeout: 200 * time.Millisecond,
	}

	opt := ringOpt.clientOptions()

	if opt.DialerRetries != 10 {
		t.Errorf("expected DialerRetries=10, got %d", opt.DialerRetries)
	}
	if opt.DialerRetryTimeout != 200*time.Millisecond {
		t.Errorf("expected DialerRetryTimeout=200ms, got %v", opt.DialerRetryTimeout)
	}
}

func TestFailoverOptionsDialerRetries(t *testing.T) {
	failoverOpt := &FailoverOptions{
		DialerRetries:      10,
		DialerRetryTimeout: 200 * time.Millisecond,
	}

	opt := failoverOpt.clientOptions()

	if opt.DialerRetries != 10 {
		t.Errorf("expected DialerRetries=10, got %d", opt.DialerRetries)
	}
	if opt.DialerRetryTimeout != 200*time.Millisecond {
		t.Errorf("expected DialerRetryTimeout=200ms, got %v", opt.DialerRetryTimeout)
	}

	// Also verify sentinelOptions passes them through
	sentinelOpt := failoverOpt.sentinelOptions("localhost:26379")
	if sentinelOpt.DialerRetries != 10 {
		t.Errorf("expected sentinel DialerRetries=10, got %d", sentinelOpt.DialerRetries)
	}
	if sentinelOpt.DialerRetryTimeout != 200*time.Millisecond {
		t.Errorf("expected sentinel DialerRetryTimeout=200ms, got %v", sentinelOpt.DialerRetryTimeout)
	}
}

func TestUniversalOptionsDialerRetryBackoff(t *testing.T) {
	u := &UniversalOptions{
		DialerRetryBackoff: func(int) time.Duration { return 42 * time.Millisecond },
	}

	for name, backoff := range map[string]func(int) time.Duration{
		"Simple":   u.Simple().DialerRetryBackoff,
		"Cluster":  u.Cluster().DialerRetryBackoff,
		"Failover": u.Failover().DialerRetryBackoff,
	} {
		if backoff == nil || backoff(0) != 42*time.Millisecond {
			t.Errorf("UniversalOptions.%s dropped DialerRetryBackoff", name)
		}
	}
}

// TestOptionsCloneMaintNotificationsRace verifies that cloning options via
// baseClient is safe when initConn concurrently writes MaintNotificationsConfig.Mode.
// Run with -race to detect the data race.
func TestOptionsCloneMaintNotificationsRace(t *testing.T) {
	opt := &Options{
		Addr: "localhost:6379",
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeAuto,
		},
	}

	bc := baseClient{opt: opt}

	var wg sync.WaitGroup
	const iterations = 1000

	// Writer: simulates initConn toggling MaintNotificationsConfig.Mode under optLock
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			bc.optLock.Lock()
			bc.opt.MaintNotificationsConfig.Mode = maintnotifications.ModeDisabled
			bc.optLock.Unlock()

			bc.optLock.Lock()
			bc.opt.MaintNotificationsConfig.Mode = maintnotifications.ModeAuto
			bc.optLock.Unlock()
		}
	}()

	// Reader: simulates newTx / withTimeout calling cloneOpt() (acquires RLock)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			cloned := bc.cloneOpt()
			_ = cloned
		}
	}()

	wg.Wait()
}

// TestOptionsInitSkipsEndpointDetectWhenMaintDisabled ensures Options.init does
// not call DetectEndpointType when maintenance notifications are disabled.
// DetectEndpointType never returns EndpointTypeAuto, so leaving Auto unchanged
// is a deterministic signal that detection was skipped (no wall-clock bound).
func TestOptionsInitSkipsEndpointDetectWhenMaintDisabled(t *testing.T) {
	const addr = "go-redis-maint-disabled-must-not-resolve.invalid:6379"

	t.Run("disabled leaves EndpointTypeAuto", func(t *testing.T) {
		opt := &Options{
			Addr: addr,
			MaintNotificationsConfig: &maintnotifications.Config{
				Mode:         maintnotifications.ModeDisabled,
				EndpointType: maintnotifications.EndpointTypeAuto,
			},
		}
		opt.init()
		if got := opt.MaintNotificationsConfig.EndpointType; got != maintnotifications.EndpointTypeAuto {
			t.Fatalf("EndpointType = %q, want %q (unchanged when ModeDisabled)", got, maintnotifications.EndpointTypeAuto)
		}
	})

	t.Run("auto replaces EndpointTypeAuto", func(t *testing.T) {
		opt := &Options{
			Addr: addr,
			MaintNotificationsConfig: &maintnotifications.Config{
				Mode:         maintnotifications.ModeAuto,
				EndpointType: maintnotifications.EndpointTypeAuto,
			},
		}
		opt.init()
		if got := opt.MaintNotificationsConfig.EndpointType; got == "" || got == maintnotifications.EndpointTypeAuto {
			t.Fatalf("EndpointType = %q, want a concrete type after DetectEndpointType", got)
		}
	})

	t.Run("explicit EndpointType is preserved", func(t *testing.T) {
		opt := &Options{
			Addr: addr,
			MaintNotificationsConfig: &maintnotifications.Config{
				Mode:         maintnotifications.ModeAuto,
				EndpointType: maintnotifications.EndpointTypeInternalFQDN,
			},
		}
		opt.init()
		if got := opt.MaintNotificationsConfig.EndpointType; got != maintnotifications.EndpointTypeInternalFQDN {
			t.Fatalf("EndpointType = %q, want %q", got, maintnotifications.EndpointTypeInternalFQDN)
		}
	})
}

func TestNewClientSkipsEndpointDetectWhenMaintDisabled(t *testing.T) {
	c := NewClient(&Options{
		Addr: "go-redis-maint-disabled-must-not-resolve.invalid:6379",
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode:         maintnotifications.ModeDisabled,
			EndpointType: maintnotifications.EndpointTypeAuto,
		},
	})
	defer c.Close()

	if got := c.Options().MaintNotificationsConfig.EndpointType; got != maintnotifications.EndpointTypeAuto {
		t.Fatalf("EndpointType = %q, want %q", got, maintnotifications.EndpointTypeAuto)
	}
}

func TestClientSideCacheRESP2Warning(t *testing.T) {
	origLogger := internal.Logger.Load()
	defer func() { internal.Logger.Store(origLogger) }()

	cases := []struct {
		name     string
		opt      *Options
		wantWarn bool
	}{
		{
			name:     "RESP2 with cache config warns",
			opt:      &Options{Protocol: 2, ClientSideCacheConfig: &ClientSideCacheConfig{}},
			wantWarn: true,
		},
		{
			name:     "RESP2 with explicit cache warns",
			opt:      &Options{Protocol: 2, ClientSideCache: NewLocalCache(CacheConfig{})},
			wantWarn: true,
		},
		{
			name:     "RESP2 without cache does not warn",
			opt:      &Options{Protocol: 2},
			wantWarn: false,
		},
		{
			name:     "RESP3 with cache config does not warn",
			opt:      &Options{Protocol: 3, ClientSideCacheConfig: &ClientSideCacheConfig{}},
			wantWarn: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger := &capturingLogger{}
			internal.Logger.Store(logger)

			tc.opt.init()

			if got := logger.contains("client-side caching requires Protocol: 3"); got != tc.wantWarn {
				t.Errorf("warning logged = %v, want %v (logs: %v)", got, tc.wantWarn, logger.logs)
			}
		})
	}
}

func TestUniversalOptionsSimpleCopiesClientSideCache(t *testing.T) {
	cfg := &ClientSideCacheConfig{MaxEntries: 10}
	cache := NewLocalCache(CacheConfig{MaxEntries: 20})
	const strategy = CSCStrategy(42)

	opt := (&UniversalOptions{
		ClientSideCacheConfig:   cfg,
		ClientSideCache:         cache,
		ClientSideCacheStrategy: strategy,
	}).Simple()

	if opt.ClientSideCacheConfig != cfg {
		t.Fatal("Simple did not copy ClientSideCacheConfig")
	}
	if opt.ClientSideCache != cache {
		t.Fatal("Simple did not copy ClientSideCache")
	}
	if opt.ClientSideCacheStrategy != strategy {
		t.Fatal("Simple did not copy ClientSideCacheStrategy")
	}
}

// TestParseURLPipelinePoolOptions verifies the URL parsers accept the pipeline
// pool settings — notably pipeline_pool_size=-1 to opt out of the now-default
// dedicated pipeline pool — instead of rejecting them as unexpected options
// (#3959). Covers ParseURL, ParseClusterURL and ParseFailoverURL.
func TestParseURLPipelinePoolOptions(t *testing.T) {
	const q = "pipeline_pool_size=-1&pipeline_read_buffer_size=131072&pipeline_write_buffer_size=65536"

	o, err := ParseURL("redis://localhost:6379?" + q)
	if err != nil {
		t.Fatalf("ParseURL: %v", err)
	}
	if o.PipelinePoolSize != -1 || o.PipelineReadBufferSize != 131072 || o.PipelineWriteBufferSize != 65536 {
		t.Fatalf("ParseURL pipeline opts: size=%d rbuf=%d wbuf=%d", o.PipelinePoolSize, o.PipelineReadBufferSize, o.PipelineWriteBufferSize)
	}

	co, err := ParseClusterURL("redis://localhost:6379?" + q)
	if err != nil {
		t.Fatalf("ParseClusterURL: %v", err)
	}
	if co.PipelinePoolSize != -1 || co.PipelineReadBufferSize != 131072 || co.PipelineWriteBufferSize != 65536 {
		t.Fatalf("ParseClusterURL pipeline opts: size=%d rbuf=%d wbuf=%d", co.PipelinePoolSize, co.PipelineReadBufferSize, co.PipelineWriteBufferSize)
	}

	fo, err := ParseFailoverURL("redis://localhost:6379?master_name=mymaster&" + q)
	if err != nil {
		t.Fatalf("ParseFailoverURL: %v", err)
	}
	if fo.PipelinePoolSize != -1 || fo.PipelineReadBufferSize != 131072 || fo.PipelineWriteBufferSize != 65536 {
		t.Fatalf("ParseFailoverURL pipeline opts: size=%d rbuf=%d wbuf=%d", fo.PipelinePoolSize, fo.PipelineReadBufferSize, fo.PipelineWriteBufferSize)
	}

	const mi = "pipeline_min_idle_conns=2"
	if o, err := ParseURL("redis://localhost:6379?" + mi); err != nil || o.PipelineMinIdleConns != 2 {
		t.Fatalf("ParseURL pipeline_min_idle_conns: %v, %+v", err, o)
	}
	if co, err := ParseClusterURL("redis://localhost:6379?" + mi); err != nil || co.PipelineMinIdleConns != 2 {
		t.Fatalf("ParseClusterURL pipeline_min_idle_conns: %v, %+v", err, co)
	}
	if fo, err := ParseFailoverURL("redis://localhost:6379?master_name=mymaster&" + mi); err != nil || fo.PipelineMinIdleConns != 2 {
		t.Fatalf("ParseFailoverURL pipeline_min_idle_conns: %v, %+v", err, fo)
	}
}

func TestParseClusterURLSkipVerify(t *testing.T) {
	opt, err := ParseClusterURL("rediss://localhost:6379?skip_verify=true")
	if err != nil {
		t.Fatalf("ParseClusterURL(skip_verify=true): unexpected error: %v", err)
	}
	if opt.TLSConfig == nil || !opt.TLSConfig.InsecureSkipVerify {
		t.Fatalf("expected TLSConfig.InsecureSkipVerify=true, got %+v", opt.TLSConfig)
	}

	optFalse, err := ParseClusterURL("rediss://localhost:6379?skip_verify=false")
	if err != nil {
		t.Fatalf("ParseClusterURL(skip_verify=false): unexpected error: %v", err)
	}
	if optFalse.TLSConfig == nil || optFalse.TLSConfig.InsecureSkipVerify {
		t.Fatalf("expected TLSConfig.InsecureSkipVerify=false, got %+v", optFalse.TLSConfig)
	}

	_, err = ParseClusterURL("rediss://localhost:6379?skip_verify=yes")
	if err == nil {
		t.Fatal("expected error for invalid skip_verify value, got nil")
	}
	wantErr := `redis: invalid skip_verify boolean: expected true/false/1/0 or an empty string, got "yes"`
	if err.Error() != wantErr {
		t.Fatalf("got error %q, want %q", err.Error(), wantErr)
	}

	_, err = ParseClusterURL("redis://localhost?skip_verify=true")
	if err == nil {
		t.Fatal("expected error for skip_verify without TLS, got nil")
	}
	wantErr = "redis: unexpected option: skip_verify"
	if err.Error() != wantErr {
		t.Fatalf("got error %q, want %q", err.Error(), wantErr)
	}
}

// TestParseURLConnectionOptions verifies that the URL parsers accept the
// connection settings that ParseURL, ParseClusterURL and ParseFailoverURL
// previously rejected as unexpected options, and that omitting them keeps the
// zero values.
func TestParseURLConnectionOptions(t *testing.T) {
	const q = "dialer_retries=3&dialer_retry_timeout=2s&context_timeout_enabled=true" +
		"&read_buffer_size=65536&write_buffer_size=32768&disable_identity=true&identity_suffix=app"

	o, err := ParseURL("redis://localhost:6379?" + q)
	if err != nil {
		t.Fatalf("ParseURL: %v", err)
	}
	if o.DialerRetries != 3 || o.DialerRetryTimeout != 2*time.Second || !o.ContextTimeoutEnabled ||
		o.ReadBufferSize != 65536 || o.WriteBufferSize != 32768 || !o.DisableIdentity || o.IdentitySuffix != "app" {
		t.Fatalf("ParseURL connection opts: %+v", o)
	}

	co, err := ParseClusterURL("redis://localhost:6379?" + q)
	if err != nil {
		t.Fatalf("ParseClusterURL: %v", err)
	}
	if co.DialerRetries != 3 || co.DialerRetryTimeout != 2*time.Second || !co.ContextTimeoutEnabled ||
		co.ReadBufferSize != 65536 || co.WriteBufferSize != 32768 || !co.DisableIdentity || co.IdentitySuffix != "app" {
		t.Fatalf("ParseClusterURL connection opts: %+v", co)
	}

	fo, err := ParseFailoverURL("redis://localhost:6379?master_name=mymaster&" + q)
	if err != nil {
		t.Fatalf("ParseFailoverURL: %v", err)
	}
	if fo.DialerRetries != 3 || fo.DialerRetryTimeout != 2*time.Second || !fo.ContextTimeoutEnabled ||
		fo.ReadBufferSize != 65536 || fo.WriteBufferSize != 32768 || !fo.DisableIdentity || fo.IdentitySuffix != "app" {
		t.Fatalf("ParseFailoverURL connection opts: %+v", fo)
	}

	// ParseFailoverURL keeps accepting the original camelCase spellings.
	fo, err = ParseFailoverURL("redis://localhost:6379?master_name=mymaster&disableIdentity=true&identitySuffix=legacy")
	if err != nil {
		t.Fatalf("ParseFailoverURL camelCase: %v", err)
	}
	if !fo.DisableIdentity || fo.IdentitySuffix != "legacy" {
		t.Fatalf("ParseFailoverURL camelCase opts: disable=%v suffix=%q", fo.DisableIdentity, fo.IdentitySuffix)
	}
	// Both spellings of one option are rejected, like idle_timeout + conn_max_idle_time.
	if _, err = ParseFailoverURL("redis://localhost:6379?master_name=mymaster&disable_identity=true&disableIdentity=true"); err == nil {
		t.Fatal("ParseFailoverURL accepted both disable_identity and disableIdentity")
	}

	// Without the parameters every field keeps its zero value.
	o, err = ParseURL("redis://localhost:6379")
	if err != nil {
		t.Fatalf("ParseURL defaults: %v", err)
	}
	if o.DialerRetries != 0 || o.DialerRetryTimeout != 0 || o.ContextTimeoutEnabled ||
		o.ReadBufferSize != 0 || o.WriteBufferSize != 0 || o.DisableIdentity || o.IdentitySuffix != "" {
		t.Fatalf("ParseURL defaults changed: %+v", o)
	}

	// Invalid values are reported, not ignored.
	if _, err = ParseURL("redis://localhost:6379?context_timeout_enabled=maybe"); err == nil {
		t.Fatal("ParseURL accepted an invalid context_timeout_enabled")
	}
	if _, err = ParseClusterURL("redis://localhost:6379?read_buffer_size=big"); err == nil {
		t.Fatal("ParseClusterURL accepted an invalid read_buffer_size")
	}
}

// A retry budget below -1 must disable retries like -1 does. It must not skip
// the first attempt: the command would then report success without being sent.
func TestNegativeRetryBudgetStillExecutes(t *testing.T) {
	ctx := context.Background()
	errDial := errors.New("dial refused")
	dialer := func(context.Context, string, string) (net.Conn, error) { return nil, errDial }
	pipelined := func(p Pipeliner) error { p.Set(ctx, "k", "v", 0); return nil }

	client := NewClient(&Options{Dialer: dialer, MaxRetries: -2, DialerRetries: 1})
	defer client.Close()
	if _, err := client.Pipelined(ctx, pipelined); err == nil {
		t.Error("Client pipeline with MaxRetries=-2 reported success without sending")
	}
	if _, err := client.TxPipelined(ctx, pipelined); err == nil {
		t.Error("Client tx pipeline with MaxRetries=-2 reported success without sending")
	}

	ring := NewRing(&RingOptions{
		Addrs: map[string]string{"a": "127.0.0.1:1"}, Dialer: dialer, MaxRetries: -2, DialerRetries: 1,
	})
	defer ring.Close()
	if err := ring.Set(ctx, "k", "v", 0).Err(); err == nil {
		t.Error("Ring command with MaxRetries=-2 reported success without sending")
	}

	cluster := NewClusterClient(&ClusterOptions{
		Addrs: []string{"127.0.0.1:1"}, Dialer: dialer, MaxRedirects: -2, DialerRetries: 1,
	})
	defer cluster.Close()
	if err := cluster.Set(ctx, "k", "v", 0).Err(); err == nil {
		t.Error("ClusterClient command with MaxRedirects=-2 reported success without sending")
	}
	if _, err := cluster.Pipelined(ctx, pipelined); err == nil {
		t.Error("ClusterClient pipeline with MaxRedirects=-2 reported success without sending")
	}
}
