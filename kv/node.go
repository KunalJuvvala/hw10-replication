// Package kv implements an in-memory key-value node that can run as part of a
// Leader-Follower cluster or a Leaderless cluster, with configurable W and R.
package kv

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const (
	ModeLeaderFollower = "lf"
	ModeLeaderless     = "leaderless"
)

// Delays simulate storage/network time so the inconsistency window is visible.
type Delays struct {
	PerFollowerSend time.Duration // coordinator sleeps after each message to a replica
	ReplicaApply    time.Duration // replica sleeps before applying an update
	ReplicaRead     time.Duration // replica sleeps before answering an internal read
}

// DefaultDelays are the values required by the assignment.
var DefaultDelays = Delays{
	PerFollowerSend: 200 * time.Millisecond,
	ReplicaApply:    100 * time.Millisecond,
	ReplicaRead:     50 * time.Millisecond,
}

// Config describes one node.
type Config struct {
	Mode   string   // "lf" or "leaderless"
	Leader bool     // true only for the leader in lf mode
	Self   string   // this node's base URL
	Peers  []string // every OTHER node's base URL
	W, R   int
	Delays Delays
}

// Entry is one stored value with its logical version.
type Entry struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	Version int64  `json:"version"`
}

// Node is one member of the cluster.
type Node struct {
	mu   sync.RWMutex
	data map[string]Entry

	cfgMu sync.RWMutex
	w, r  int

	mode   string
	leader bool
	self   string
	peers  []string
	delays Delays
	client *http.Client
}

// NewNode creates a node from its config.
func NewNode(c Config) *Node {
	return &Node{
		data:   make(map[string]Entry),
		w:      c.W,
		r:      c.R,
		mode:   c.Mode,
		leader: c.Leader,
		self:   c.Self,
		peers:  c.Peers,
		delays: c.Delays,
		client: &http.Client{
			Timeout:   10 * time.Second,
			Transport: &http.Transport{MaxIdleConnsPerHost: 100},
		},
	}
}

func (n *Node) quorum() (int, int) {
	n.cfgMu.RLock()
	defer n.cfgMu.RUnlock()
	return n.w, n.r
}

// Handler returns the HTTP routes for this node.
func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/set", n.handleSet)
	mux.HandleFunc("/get", n.handleGet)
	mux.HandleFunc("/local_read", n.handleLocalRead)
	mux.HandleFunc("/internal/replicate", n.handleReplicate)
	mux.HandleFunc("/internal/read", n.handleInternalRead)
	mux.HandleFunc("/config", n.handleConfig)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func errJSON(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (n *Node) local(key string) (Entry, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	e, ok := n.data[key]
	return e, ok
}

// apply stores e only if it is newer than what this node already has.
func (n *Node) apply(e Entry) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if cur, ok := n.data[e.Key]; !ok || e.Version > cur.Version {
		n.data[e.Key] = e
	}
}

// ---------- write path ----------

func (n *Node) handleSet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		errJSON(w, http.StatusMethodNotAllowed, "use POST")
		return
	}
	var req struct {
		Key   string  `json:"key"`
		Value *string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		errJSON(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.Key == "" {
		errJSON(w, http.StatusBadRequest, "key must not be empty")
		return
	}
	if req.Value == nil {
		errJSON(w, http.StatusBadRequest, "value is required (empty string is allowed)")
		return
	}
	if n.mode == ModeLeaderFollower && !n.leader {
		errJSON(w, http.StatusForbidden, "writes must go to the leader")
		return
	}

	wq, _ := n.quorum()
	e := Entry{Key: req.Key, Value: *req.Value}

	// This node is the coordinator: assign the version and write locally first.
	n.mu.Lock()
	cur := n.data[req.Key]
	if n.mode == ModeLeaderFollower {
		e.Version = cur.Version + 1 // the leader is the single source of versions
	} else {
		e.Version = time.Now().UnixNano() // no leader: timestamp version (last writer wins)
		if e.Version <= cur.Version {
			e.Version = cur.Version + 1
		}
	}
	n.data[req.Key] = e
	n.mu.Unlock()

	if err := n.replicate(e, wq); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": err.Error(), "version": e.Version})
		return
	}
	writeJSON(w, http.StatusCreated, e)
}

// replicate sends e to every peer, one after another, sleeping after each send.
// It returns as soon as W-1 peers have acknowledged (the local write counts as 1).
// Peers that are not updated yet keep being updated in the background: that
// background tail is the inconsistency window.
func (n *Node) replicate(e Entry, w int) error {
	need := w - 1
	if need < 0 {
		need = 0
	}
	if need > len(n.peers) {
		need = len(n.peers)
	}
	done := make(chan error, 1)
	go func() {
		acks, signaled := 0, false
		if need == 0 {
			done <- nil
			signaled = true
		}
		for _, p := range n.peers {
			err := n.postJSON(p+"/internal/replicate", e)
			time.Sleep(n.delays.PerFollowerSend)
			if err == nil {
				acks++
			}
			if !signaled && acks >= need {
				done <- nil
				signaled = true
			}
		}
		if !signaled {
			done <- fmt.Errorf("write quorum not reached: %d of %d replica acks", acks, need)
		}
	}()
	return <-done
}

func (n *Node) postJSON(u string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	resp, err := n.client.Post(u, "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %d", u, resp.StatusCode)
	}
	return nil
}

func (n *Node) handleReplicate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errJSON(w, http.StatusMethodNotAllowed, "use POST")
		return
	}
	var e Entry
	if err := json.NewDecoder(r.Body).Decode(&e); err != nil || e.Key == "" {
		errJSON(w, http.StatusBadRequest, "invalid entry")
		return
	}
	time.Sleep(n.delays.ReplicaApply) // replica sleeps 100ms before acknowledging
	n.apply(e)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// ---------- read path ----------

func (n *Node) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" {
		errJSON(w, http.StatusBadRequest, "key must not be empty")
		return
	}
	_, rq := n.quorum()
	best, found := n.local(key) // this node's own copy counts as 1 of R

	need := rq - 1
	if need > len(n.peers) {
		need = len(n.peers)
	}
	if need > 0 {
		type res struct {
			e     Entry
			found bool
			err   error
		}
		ch := make(chan res, need)
		for _, p := range n.peers[:need] {
			go func(p string) {
				e, f, err := n.fetch(p, key)
				ch <- res{e, f, err}
			}(p)
		}
		ok := 0
		for i := 0; i < need; i++ {
			x := <-ch
			if x.err != nil {
				continue
			}
			ok++
			// "Return the most recent version": highest logical version wins.
			if x.found && (!found || x.e.Version > best.Version) {
				best, found = x.e, true
			}
		}
		if ok < need {
			errJSON(w, http.StatusServiceUnavailable, "read quorum not reached")
			return
		}
	}
	if !found {
		errJSON(w, http.StatusNotFound, "key not found")
		return
	}
	writeJSON(w, http.StatusOK, best)
}

func (n *Node) fetch(peer, key string) (Entry, bool, error) {
	resp, err := n.client.Get(peer + "/internal/read?key=" + url.QueryEscape(key))
	if err != nil {
		return Entry{}, false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotFound:
		return Entry{}, false, nil
	case http.StatusOK:
		var e Entry
		if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
			return Entry{}, false, err
		}
		return e, true, nil
	default:
		return Entry{}, false, fmt.Errorf("%s returned %d", peer, resp.StatusCode)
	}
}

func (n *Node) handleInternalRead(w http.ResponseWriter, r *http.Request) {
	if !(n.mode == ModeLeaderFollower && n.leader) {
		time.Sleep(n.delays.ReplicaRead) // a replica asked to read sleeps 50ms
	}
	e, ok := n.local(r.URL.Query().Get("key"))
	if !ok {
		errJSON(w, http.StatusNotFound, "key not found")
		return
	}
	writeJSON(w, http.StatusOK, e)
}

// handleLocalRead is the test-only "sneaky" endpoint: it returns exactly what
// this node holds right now, with no quorum and no delay.
func (n *Node) handleLocalRead(w http.ResponseWriter, r *http.Request) {
	e, ok := n.local(r.URL.Query().Get("key"))
	if !ok {
		errJSON(w, http.StatusNotFound, "key not found")
		return
	}
	writeJSON(w, http.StatusOK, e)
}

// ---------- config ----------

func (n *Node) handleConfig(w http.ResponseWriter, r *http.Request) {
	total := len(n.peers) + 1
	if r.Method == http.MethodPost {
		var req struct {
			W int `json:"w"`
			R int `json:"r"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			errJSON(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if req.W < 1 || req.W > total || req.R < 1 || req.R > total {
			errJSON(w, http.StatusBadRequest, fmt.Sprintf("W and R must be between 1 and %d", total))
			return
		}
		n.cfgMu.Lock()
		n.w, n.r = req.W, req.R
		n.cfgMu.Unlock()
	}
	wq, rq := n.quorum()
	writeJSON(w, http.StatusOK, map[string]any{
		"mode": n.mode, "leader": n.leader, "self": n.self, "n": total, "w": wq, "r": rq,
	})
}
