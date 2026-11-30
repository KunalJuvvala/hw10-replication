package kv

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

// startCluster runs 5 real HTTP nodes in-process and returns their URLs.
// In lf mode, urls[0] is the leader and urls[1:] are the followers.
func startCluster(t *testing.T, mode string, w, r int) []string {
	t.Helper()
	const n = 5
	lns := make([]net.Listener, n)
	urls := make([]string, n)
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i] = ln
		urls[i] = "http://" + ln.Addr().String()
	}
	for i := 0; i < n; i++ {
		var peers []string
		for j, u := range urls {
			if j != i {
				peers = append(peers, u)
			}
		}
		node := NewNode(Config{
			Mode: mode, Leader: mode == ModeLeaderFollower && i == 0,
			Self: urls[i], Peers: peers, W: w, R: r, Delays: DefaultDelays,
		})
		srv := httptest.NewUnstartedServer(node.Handler())
		srv.Listener.Close()
		srv.Listener = lns[i]
		srv.Start()
		t.Cleanup(srv.Close)
	}
	return urls
}

var client = &http.Client{Timeout: 15 * time.Second}

func set(base, key, value string) (int, Entry, error) {
	b, _ := json.Marshal(map[string]string{"key": key, "value": value})
	resp, err := client.Post(base+"/set", "application/json", bytes.NewReader(b))
	if err != nil {
		return 0, Entry{}, err
	}
	defer resp.Body.Close()
	var e Entry
	_ = json.NewDecoder(resp.Body).Decode(&e)
	return resp.StatusCode, e, nil
}

// read calls path ("/get" or "/local_read") on base.
func read(base, path, key string) (int, Entry, error) {
	resp, err := client.Get(base + path + "?key=" + url.QueryEscape(key))
	if err != nil {
		return 0, Entry{}, err
	}
	defer resp.Body.Close()
	var e Entry
	if resp.StatusCode == http.StatusOK {
		_ = json.NewDecoder(resp.Body).Decode(&e)
	}
	return resp.StatusCode, e, nil
}

func mustSet(t *testing.T, base, key, value string) Entry {
	t.Helper()
	status, e, err := set(base, key, value)
	if err != nil || status != http.StatusCreated {
		t.Fatalf("set %s=%s on %s: status %d err %v", key, value, base, status, err)
	}
	return e
}

func expectValue(t *testing.T, base, path, key, want string) {
	t.Helper()
	status, e, err := read(base, path, key)
	if err != nil || status != http.StatusOK || e.Value != want {
		t.Fatalf("%s%s?key=%s: status %d value %q err %v, want %q", base, path, key, status, e.Value, err, want)
	}
}

// After the leader acknowledges a write, reads from the leader AND from any
// follower must return the new value, in all three configurations.
func TestLeaderFollowerConsistentAfterAck(t *testing.T) {
	configs := []struct{ w, r int }{{5, 1}, {1, 5}, {3, 3}}
	for _, c := range configs {
		c := c
		t.Run(fmt.Sprintf("W%dR%d", c.w, c.r), func(t *testing.T) {
			urls := startCluster(t, ModeLeaderFollower, c.w, c.r)
			mustSet(t, urls[0], "color", "red")
			e := mustSet(t, urls[0], "color", "blue") // second write: tests "most recent version"
			if e.Version != 2 {
				t.Fatalf("version = %d, want 2", e.Version)
			}
			expectValue(t, urls[0], "/get", "color", "blue")
			for _, f := range urls[1:] {
				expectValue(t, f, "/get", "color", "blue")
			}
		})
	}
}

// During a write, local_read on followers exposes nodes that are not updated yet.
func TestLeaderFollowerInconsistencyWindow(t *testing.T) {
	urls := startCluster(t, ModeLeaderFollower, 5, 1)
	done := make(chan error, 1)
	go func() {
		status, _, err := set(urls[0], "k", "new")
		if err == nil && status != http.StatusCreated {
			err = fmt.Errorf("status %d", status)
		}
		done <- err
	}()

	time.Sleep(50 * time.Millisecond) // inside the update window
	stale := 0
	for _, f := range urls[1:] {
		status, e, err := read(f, "/local_read", "k")
		if err != nil {
			t.Fatal(err)
		}
		if status == http.StatusNotFound || e.Value != "new" {
			stale++
		}
	}
	if stale == 0 {
		t.Fatalf("expected at least one stale follower inside the update window")
	}
	t.Logf("inside the window: %d of 4 followers were stale", stale)

	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, f := range urls[1:] { // W=5: once acknowledged, every follower has it
		expectValue(t, f, "/local_read", "k", "new")
	}
}

// With W=1 the leader acknowledges immediately, so followers are stale AFTER the ack.
func TestLeaderFollowerW1StaleAfterAck(t *testing.T) {
	urls := startCluster(t, ModeLeaderFollower, 1, 5)
	mustSet(t, urls[0], "k", "new")
	stale := 0
	for _, f := range urls[1:] {
		status, e, _ := read(f, "/local_read", "k")
		if status == http.StatusNotFound || e.Value != "new" {
			stale++
		}
	}
	if stale == 0 {
		t.Fatalf("expected stale followers right after a W=1 acknowledgement")
	}
	// ...but a normal R=5 read still returns the latest value.
	expectValue(t, urls[4], "/get", "k", "new")
}

// Leaderless W=N, R=1: inconsistent inside the window, consistent after the ack.
func TestLeaderlessInconsistencyWindow(t *testing.T) {
	urls := startCluster(t, ModeLeaderless, 5, 1)
	coord := rand.Intn(len(urls)) // a random node becomes the Write Coordinator
	done := make(chan error, 1)
	go func() {
		status, _, err := set(urls[coord], "k", "new")
		if err == nil && status != http.StatusCreated {
			err = fmt.Errorf("status %d", status)
		}
		done <- err
	}()

	time.Sleep(50 * time.Millisecond)
	stale := 0
	for i, u := range urls {
		if i == coord {
			continue
		}
		status, e, err := read(u, "/get", "k")
		if err != nil {
			t.Fatal(err)
		}
		if status == http.StatusNotFound || e.Value != "new" {
			stale++
		}
	}
	if stale == 0 {
		t.Fatalf("expected inconsistent reads inside the update window")
	}
	t.Logf("inside the window: %d of 4 non-coordinators were stale", stale)

	if err := <-done; err != nil {
		t.Fatal(err)
	}
	expectValue(t, urls[coord], "/get", "k", "new")                // the coordinator
	expectValue(t, urls[(coord+1)%len(urls)], "/get", "k", "new") // another node
}

func TestValidation(t *testing.T) {
	urls := startCluster(t, ModeLeaderFollower, 5, 1)
	if status, _, _ := set(urls[0], "", "x"); status != http.StatusBadRequest {
		t.Fatalf("empty key: status %d, want 400", status)
	}
	if status, _, _ := set(urls[1], "k", "x"); status != http.StatusForbidden {
		t.Fatalf("write to follower: status %d, want 403", status)
	}
	mustSet(t, urls[0], "empty", "") // the empty string is a valid value
	expectValue(t, urls[0], "/get", "empty", "")
	if status, _, _ := read(urls[0], "/get", "missing"); status != http.StatusNotFound {
		t.Fatalf("missing key: status %d, want 404", status)
	}
}
