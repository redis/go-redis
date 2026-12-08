// Package e2e contains end-to-end tests for redis.MultiDBClient driven by
// a fault-injector HTTP contract (POST /action, GET /action/{id}) shared
// with redis-developer/cae-client-testing's real Redis Enterprise
// fault-injector service. Test code talks to whichever implements that
// contract:
//
//   - Real mode: REDIS_ENDPOINTS_CONFIG_PATH + FAULT_INJECTION_API_URL point
//     at a real Active-Active database and its fault-injector service
//     (cae-client-testing sets both).
//   - Mock mode (default, no env needed): a local MockFaultInjector
//     (faultinjector_mock.go) starts in-process, backed by the compose
//     "multidb" profile's three per-member RESP proxies, and drives faults
//     via docker stop/start (default) or iptables (opt-in, see
//     faultinjector_mock.go).
//
// A few scenarios have no real-FI equivalent (docker-pause hang semantics
// under the default mechanism, or timing choreography too jitter-sensitive
// for real mode) and stay mock-only — see scenarios_test.go and the design
// doc for the full partition.
//
// Run via `make test.multidb.e2e`, or manually:
//
//	docker compose --profile multidb up -d
//	E2E_MULTIDB_TESTS=true go test -race ./multidb/e2e/...
package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	fi "github.com/redis/go-redis/v9/maintnotifications/e2e"
)

var (
	e2eTopology   Topology
	faultInjector *fi.FaultInjectorClient
)

func TestMain(m *testing.M) {
	if os.Getenv("E2E_MULTIDB_TESTS") != "true" {
		// Silent gated skip: the suite only runs when explicitly requested
		// (make test.multidb.e2e), and direct logging is against repository
		// conventions.
		os.Exit(0)
	}

	topo, err := LoadTopology()
	if err != nil {
		os.Stderr.WriteString("multidb/e2e: " + err.Error() + "\n")
		os.Exit(1)
	}
	e2eTopology = topo

	var mockServer interface{ Close() }
	if url := os.Getenv("FAULT_INJECTION_API_URL"); url != "" {
		// Real mode: cae-client-testing (or a manually pointed run) already
		// has a fault-injector service up.
		faultInjector = fi.NewFaultInjectorClient(url)
	} else {
		// Mock mode: start the in-process mock, wired to the local compose
		// Topology it also owns (MockMembers), independent of e2eTopology
		// (which could in principle be overridden without FAULT_INJECTION_API_URL,
		// though the default config-free path uses the same addresses for both).
		mech := SelectNetworkFaultMechanism(os.Getenv)
		mock := NewMockFaultInjector(MockBDBID, MockMembers, mech)
		srv := mock.Start()
		mockServer = srv
		faultInjector = fi.NewFaultInjectorClient(srv.URL)
	}

	// os.Exit does not run deferred calls, so the mock server (if any) is
	// closed explicitly before exiting rather than via defer.
	code := m.Run()
	if mockServer != nil {
		mockServer.Close()
	}
	os.Exit(code)
}

func TestLoadTopologyAcceptsNumericAndQuotedBDBID(t *testing.T) {
	for _, tc := range []struct {
		body string
		want int
	}{
		{`{"a":{"bdb_id":1,"endpoints":["redis://h:1","redis://h:2"]}}`, 1},
		{`{"a":{"bdb_id":"7","endpoints":["redis://h:1","redis://h:2"]}}`, 7},
	} {
		path := t.TempDir() + "/endpoints.json"
		if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("REDIS_ENDPOINTS_CONFIG_PATH", path)
		t.Setenv("REDIS_ENDPOINT_NAME", "")
		topo, err := LoadTopology()
		if err != nil || topo.BDBID != tc.want {
			t.Fatalf("%s: BDBID %d, err %v; want %d", tc.body, topo.BDBID, err, tc.want)
		}
	}
	t.Setenv("REDIS_ENDPOINTS_CONFIG_PATH", "testdata/endpoints.example.json")
	if _, err := LoadTopology(); err != nil {
		t.Fatalf("testdata/endpoints.example.json: %v", err)
	}
}

// noopFaultMechanism changes nothing; the sleeps keep each action running
// while the test polls its status.
type noopFaultMechanism struct{}

func (noopFaultMechanism) name() string { return "noop" }

func (noopFaultMechanism) Sever(context.Context, string) error {
	time.Sleep(2 * time.Millisecond)
	return nil
}

func (noopFaultMechanism) Restore(context.Context, string, string) error {
	time.Sleep(2 * time.Millisecond)
	return nil
}

func (noopFaultMechanism) StopContainer(context.Context, string) error {
	time.Sleep(2 * time.Millisecond)
	return nil
}

func (noopFaultMechanism) StartContainer(context.Context, string, string) error {
	time.Sleep(2 * time.Millisecond)
	return nil
}

// The status handler must read an action under the mock's mutex: run with
// -race while the action changes state.
func TestMockFaultInjectorStatusWhileRunning(t *testing.T) {
	mock := NewMockFaultInjector(MockBDBID, []MockMember{{Container: "c", Addr: "127.0.0.1:1"}}, noopFaultMechanism{})
	srv := mock.Start()
	defer srv.Close()

	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("race-%d", i)
		mock.mu.Lock()
		mock.actions[id] = &mockAction{status: fi.StatusPending}
		mock.mu.Unlock()

		done := make(chan struct{})
		go func() {
			defer close(done)
			mock.execute(id, mock.members[0], 0)
		}()
		for polling := true; polling; {
			select {
			case <-done:
				polling = false
			default:
			}
			resp, err := http.Get(srv.URL + "/action/" + id)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}
}

// network_failure's delay is whole seconds; a positive sub-second outage must
// round up to 1 instead of truncating to 0, which restores immediately.
func TestNetworkFailureDelaySeconds(t *testing.T) {
	for _, tc := range []struct {
		in   time.Duration
		want int
	}{
		{0, 0},
		{-time.Second, 0},
		{time.Nanosecond, 1},
		{500 * time.Millisecond, 1},
		{time.Second, 1},
		{1500 * time.Millisecond, 2},
		// Whole values the matrix passes today must not drift.
		{10 * time.Second, 10},
		{30 * time.Second, 30},
	} {
		if got := networkFailureDelaySeconds(tc.in); got != tc.want {
			t.Errorf("networkFailureDelaySeconds(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
