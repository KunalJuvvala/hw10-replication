package main

import (
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"

	"kvreplication/kv"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v, err := strconv.Atoi(env(key, strconv.Itoa(def)))
	if err != nil {
		log.Fatalf("%s must be an integer", key)
	}
	return v
}

// Configuration (environment variables):
//
//	MODE   lf | leaderless
//	ROLE   leader | follower        (lf mode only)
//	SELF   this node's URL, e.g. http://node1:8080
//	NODES  comma-separated URLs of ALL nodes (including SELF)
//	W, R   write and read quorum sizes
//	PORT   port to listen on (default 8080)
func main() {
	mode := env("MODE", kv.ModeLeaderFollower)
	self := env("SELF", "")
	var peers []string
	for _, u := range strings.Split(env("NODES", ""), ",") {
		u = strings.TrimSpace(u)
		if u != "" && u != self {
			peers = append(peers, u)
		}
	}
	cfg := kv.Config{
		Mode:   mode,
		Leader: mode == kv.ModeLeaderFollower && env("ROLE", "follower") == "leader",
		Self:   self,
		Peers:  peers,
		W:      envInt("W", 5),
		R:      envInt("R", 1),
		Delays: kv.DefaultDelays,
	}
	port := env("PORT", "8080")
	log.Printf("node %s mode=%s leader=%v W=%d R=%d peers=%v", self, cfg.Mode, cfg.Leader, cfg.W, cfg.R, peers)
	log.Fatal(http.ListenAndServe(":"+port, kv.NewNode(cfg).Handler()))
}
