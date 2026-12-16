package server

import (
	"fmt"
	"strings"
	"testing"
)

func TestKeyspaceStatsIntegration(t *testing.T) {
	addr, stop := newWatchTestServer(t)
	defer stop()

	client := dialResp(t, addr)
	defer client.close()

	// Writes do not affect keyspace hit/miss counters.
	requireOK(t, client.do(t, "SET", "stats:str", "a"))
	requireInt(t, client.do(t, "HSET", "stats:hash", "f", "v"), 1)
	requireInt(t, client.do(t, "RPUSH", "stats:list", "a"), 1)
	requireInt(t, client.do(t, "SADD", "stats:set", "m"), 1)
	requireInt(t, client.do(t, "ZADD", "stats:zset", "1", "m"), 1)

	// String reads: hit 1, miss 1.
	requireBulk(t, client.do(t, "GET", "stats:str"), "a")
	requireNullBulk(t, client.do(t, "GET", "stats:missing"))

	// Hash reads: hit 2, miss 2.
	requireBulk(t, client.do(t, "HGET", "stats:hash", "f"), "v")
	requireNullBulk(t, client.do(t, "HGET", "stats:hash", "nope"))

	// List reads: hit 3, hit 4.
	requireBulk(t, client.do(t, "LINDEX", "stats:list", "0"), "a")
	requireArray(t, client.do(t, "LRANGE", "stats:list", "0", "-1"), "a")

	// Set reads: hit 5, miss 3.
	requireInt(t, client.do(t, "SISMEMBER", "stats:set", "m"), 1)
	requireInt(t, client.do(t, "SISMEMBER", "stats:set", "nope"), 0)

	// Sorted set reads: hit 6, miss 4, hit 7, miss 5.
	requireBulk(t, client.do(t, "ZSCORE", "stats:zset", "m"), "1")
	requireNullBulk(t, client.do(t, "ZSCORE", "stats:zset", "nope"))
	requireInt(t, client.do(t, "ZRANK", "stats:zset", "m"), 0)
	requireNullBulk(t, client.do(t, "ZRANK", "stats:zset", "nope"))

	// Generic key reads: hit 8, miss 6, hit 9, miss 7.
	requireInt(t, client.do(t, "EXISTS", "stats:str"), 1)
	requireInt(t, client.do(t, "EXISTS", "stats:missing"), 0)
	if reply := client.do(t, "TYPE", "stats:str"); reply.kind != '+' || reply.str != "string" {
		t.Fatalf("TYPE reply = %#v, want +string", reply)
	}
	requireInt(t, client.do(t, "TTL", "stats:missing"), -2)

	// Reads inside MULTI/EXEC use a transaction-bound store and must still
	// reach the runtime stats receiver: hit 10, miss 8.
	requireOK(t, client.do(t, "MULTI"))
	requireQueued(t, client.do(t, "GET", "stats:str"))
	requireQueued(t, client.do(t, "GET", "stats:missing"))
	requireArray(t, client.do(t, "EXEC"), "a", "<nil>")

	// Internal pre-reads performed by write commands do not count.
	requireOK(t, client.do(t, "LTRIM", "stats:list", "0", "0"))
	requireInt(t, client.do(t, "PERSIST", "stats:str"), 0)

	infoReply := client.do(t, "INFO", "stats")
	if infoReply.kind != '$' || infoReply.null {
		t.Fatalf("INFO stats reply = %#v, want bulk string", infoReply)
	}
	hits, misses := parseKeyspaceStats(t, infoReply.str)
	if hits != 10 {
		t.Fatalf("keyspace_hits = %d, want 10", hits)
	}
	if misses != 8 {
		t.Fatalf("keyspace_misses = %d, want 8", misses)
	}
}

func parseKeyspaceStats(t *testing.T, info string) (hits, misses int) {
	t.Helper()
	for _, line := range strings.Split(info, "\r\n") {
		switch {
		case strings.HasPrefix(line, "keyspace_hits:"):
			fmt.Sscanf(strings.TrimPrefix(line, "keyspace_hits:"), "%d", &hits)
		case strings.HasPrefix(line, "keyspace_misses:"):
			fmt.Sscanf(strings.TrimPrefix(line, "keyspace_misses:"), "%d", &misses)
		}
	}
	return hits, misses
}
