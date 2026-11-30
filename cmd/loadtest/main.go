// Load tester for the replicated KV store.
//
// Keys are drawn from a Zipf distribution over a small key space, so a few
// "hot" keys receive most requests. That makes reads and writes to the same key
// land close together in time ("local-in-time"), which is what exposes stale
// reads and exercises the "return the most recent version" logic.
package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type result struct {
	op, key, node string
	start         time.Time
	latency       time.Duration
	status        int
	version       int64
	expected      int64
	primary       bool // read served by the leader (lf) or by the last write's coordinator (leaderless)
	stale         bool // older than a version the client had already SEEN (acked write or another read)
	staleAcked    bool // older than a version the client had already seen ACKNOWLEDGED
	intervalMs    float64 // time since the last operation of the OTHER type on the same key; -1 if none
}

type tracker struct {
	mu        sync.Mutex
	acked     map[string]int64     // highest version the client has seen acknowledged by a write
	seen      map[string]int64     // highest version the client has seen anywhere (write ack or read)
	coord     map[string]string    // node that coordinated that write
	lastRead  map[string]time.Time // when the last read of each key was issued
	lastWrite map[string]time.Time // when the last write of each key was issued
}

func main() {
	mode := flag.String("mode", "lf", "lf or leaderless")
	nodesFlag := flag.String("nodes", "http://localhost:8081,http://localhost:8082,http://localhost:8083,http://localhost:8084,http://localhost:8085", "comma-separated node URLs; in lf mode the FIRST is the leader")
	writes := flag.Float64("writes", 0.1, "fraction of operations that are writes (0..1)")
	ops := flag.Int("ops", 400, "total operations")
	workers := flag.Int("workers", 8, "concurrent clients")
	keys := flag.Int("keys", 50, "number of distinct keys")
	zipfS := flag.Float64("zipf", 1.2, "Zipf skew s (>1); larger = hotter hot keys")
	seed := flag.Int64("seed", 42, "random seed")
	out := flag.String("out", "results/run.csv", "CSV output path")
	flag.Parse()

	nodes := strings.Split(*nodesFlag, ",")
	client := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	tr := &tracker{acked: map[string]int64{}, seen: map[string]int64{}, coord: map[string]string{}, lastRead: map[string]time.Time{}, lastWrite: map[string]time.Time{}}

	var issued int64
	var resMu sync.Mutex
	var results []result
	var wg sync.WaitGroup
	begin := time.Now()

	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(*seed + int64(id)))
			zipf := rand.NewZipf(rng, *zipfS, 1, uint64(*keys-1))
			for atomic.AddInt64(&issued, 1) <= int64(*ops) {
				key := fmt.Sprintf("k%d", zipf.Uint64())
				isWrite := rng.Float64() < *writes
				now := time.Now()

				tr.mu.Lock()
				interval := -1.0
				if isWrite {
					if t, ok := tr.lastRead[key]; ok {
						interval = float64(now.Sub(t).Microseconds()) / 1000
					}
					tr.lastWrite[key] = now
				} else {
					if t, ok := tr.lastWrite[key]; ok {
						interval = float64(now.Sub(t).Microseconds()) / 1000
					}
					tr.lastRead[key] = now
				}
				ackedVer := tr.acked[key]
				expected := ackedVer
				if tr.seen[key] > expected {
					expected = tr.seen[key]
				}
				coord := tr.coord[key]
				tr.mu.Unlock()

				var r result
				if isWrite {
					target := nodes[0]
					if *mode == "leaderless" {
						target = nodes[rng.Intn(len(nodes))]
					}
					val := fmt.Sprintf("v-%d-%d", id, rng.Int63())
					body, _ := json.Marshal(map[string]string{"key": key, "value": val})
					status, ver, lat := do(client, http.MethodPost, target+"/set", body)
					if status == http.StatusCreated {
						tr.mu.Lock()
						if ver > tr.acked[key] {
							tr.acked[key] = ver
							tr.coord[key] = target
						}
						if ver > tr.seen[key] {
							tr.seen[key] = ver
						}
						tr.mu.Unlock()
					}
					r = result{op: "write", key: key, node: target, start: now, latency: lat, status: status, version: ver, expected: expected, primary: true}
				} else {
					target := nodes[rng.Intn(len(nodes))]
					status, ver, lat := do(client, http.MethodGet, target+"/get?key="+url.QueryEscape(key), nil)
					primary := (*mode == "lf" && target == nodes[0]) || (*mode == "leaderless" && target == coord)
					if status == http.StatusOK {
						tr.mu.Lock()
						if ver > tr.seen[key] {
							tr.seen[key] = ver
						}
						tr.mu.Unlock()
					}
					// A read is stale if a non-primary node returned a version older than
					// one the client had already seen BEFORE this read was issued.
					answered := status == http.StatusOK || status == http.StatusNotFound
					stale := !primary && answered && ver < expected
					staleAcked := !primary && answered && ver < ackedVer
					r = result{op: "read", key: key, node: target, start: now, latency: lat, status: status, version: ver, expected: expected, primary: primary, stale: stale, staleAcked: staleAcked}
				}
				r.intervalMs = interval
				resMu.Lock()
				results = append(results, r)
				resMu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(begin)

	if err := writeCSV(*out, begin, results); err != nil {
		log.Fatal(err)
	}
	summarize(*out, elapsed, results)
}

// do sends one request and returns status, the version in the JSON body, and latency.
func do(c *http.Client, method, u string, body []byte) (int, int64, time.Duration) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, _ := http.NewRequest(method, u, rd)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	start := time.Now()
	resp, err := c.Do(req)
	if err != nil {
		return 0, 0, time.Since(start)
	}
	var v struct {
		Version int64 `json:"version"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&v)
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode, v.Version, time.Since(start)
}

func writeCSV(path string, begin time.Time, rs []result) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"op", "key", "node", "start_ms", "latency_ms", "status", "version", "expected_version", "primary", "stale", "stale_acked", "interval_ms"})
	for _, r := range rs {
		_ = w.Write([]string{
			r.op, r.key, r.node,
			strconv.FormatFloat(float64(r.start.Sub(begin).Microseconds())/1000, 'f', 3, 64),
			strconv.FormatFloat(float64(r.latency.Microseconds())/1000, 'f', 3, 64),
			strconv.Itoa(r.status),
			strconv.FormatInt(r.version, 10),
			strconv.FormatInt(r.expected, 10),
			strconv.FormatBool(r.primary),
			strconv.FormatBool(r.stale),
			strconv.FormatBool(r.staleAcked),
			strconv.FormatFloat(r.intervalMs, 'f', 3, 64),
		})
	}
	w.Flush()
	return w.Error()
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p * float64(len(sorted)-1))
	return sorted[i]
}

func summarize(out string, elapsed time.Duration, rs []result) {
	lat := map[string][]float64{}
	errs, staleReads, staleAcked, replicaReads := 0, 0, 0, 0
	for _, r := range rs {
		lat[r.op] = append(lat[r.op], float64(r.latency.Microseconds())/1000)
		if r.status != http.StatusOK && r.status != http.StatusCreated && r.status != http.StatusNotFound {
			errs++
		}
		if r.op == "read" && !r.primary {
			replicaReads++
			if r.stale {
				staleReads++
			}
			if r.staleAcked {
				staleAcked++
			}
		}
	}
	fmt.Printf("%s: %d ops in %.1fs, errors=%d\n", out, len(rs), elapsed.Seconds(), errs)
	for _, op := range []string{"read", "write"} {
		l := lat[op]
		sort.Float64s(l)
		fmt.Printf("  %-5s n=%-4d p50=%7.1fms p95=%7.1fms p99=%7.1fms\n", op, len(l), pct(l, .50), pct(l, .95), pct(l, .99))
	}
	fmt.Printf("  stale reads: %d of %d non-primary reads (%d older than an ACKNOWLEDGED write)\n", staleReads, replicaReads, staleAcked)
}
