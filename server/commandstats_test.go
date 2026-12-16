package server

import (
	"strings"
	"testing"
)

func TestInfoCommandStatsIntegration(t *testing.T) {
	addr, stop := newWatchTestServer(t)
	defer stop()

	client := dialResp(t, addr)
	defer client.close()

	requireOK(t, client.do(t, "SET", "stats:key", "a"))
	requireBulk(t, client.do(t, "GET", "stats:key"), "a")
	if reply := client.do(t, "CONFIG", "GET", "port"); reply.kind != '*' {
		t.Fatalf("CONFIG GET reply = %#v, want array", reply)
	}

	// Queued commands count when EXEC runs them, not when they are queued.
	requireOK(t, client.do(t, "MULTI"))
	requireQueued(t, client.do(t, "SET", "stats:key", "b"))
	requireQueued(t, client.do(t, "INCR", "stats:key"))
	execReply := client.do(t, "EXEC")
	if execReply.kind != '*' || len(execReply.arr) != 2 {
		t.Fatalf("EXEC reply = %#v, want two replies", execReply)
	}
	if execReply.arr[1].kind != '-' {
		t.Fatalf("INCR reply = %#v, want error", execReply.arr[1])
	}

	// Wrong arity is rejected before execution.
	if reply := client.do(t, "GET"); reply.kind != '-' {
		t.Fatalf("GET wrong arity reply = %#v, want error", reply)
	}

	// Unknown commands do not appear in commandstats.
	if reply := client.do(t, "NOTACOMMAND"); reply.kind != '-' {
		t.Fatalf("unknown command reply = %#v, want error", reply)
	}

	// A command discarded with DISCARD is never executed.
	requireOK(t, client.do(t, "MULTI"))
	requireQueued(t, client.do(t, "SET", "stats:discarded", "x"))
	requireOK(t, client.do(t, "DISCARD"))

	infoReply := client.do(t, "INFO", "commandstats")
	if infoReply.kind != '$' || infoReply.null {
		t.Fatalf("INFO commandstats reply = %#v, want bulk string", infoReply)
	}
	stats := parseCommandStats(t, infoReply.str)

	check := func(name, field, want string) {
		t.Helper()
		if got := stats[name][field]; got != want {
			t.Fatalf("cmdstat_%s %s = %q, want %q (fields=%#v)",
				name, field, got, want, stats[name])
		}
	}

	check("set", "calls", "2")
	check("set", "failed_calls", "0")
	check("get", "calls", "1")
	check("get", "rejected_calls", "1")
	check("get", "failed_calls", "0")
	check("config|get", "calls", "1")
	check("multi", "calls", "2")
	check("exec", "calls", "1")
	check("incr", "calls", "1")
	check("incr", "failed_calls", "1")
	check("discard", "calls", "1")

	if _, ok := stats["notacommand"]; ok {
		t.Fatalf("unknown command appeared in commandstats: %#v", stats["notacommand"])
	}
	if _, ok := stats["set"]; !ok {
		t.Fatal("set missing from commandstats")
	}

	if reply := client.do(t, "INFO", "all"); !strings.Contains(reply.str, "# Commandstats") {
		t.Fatal("INFO all does not include commandstats")
	}
	if reply := client.do(t, "INFO"); strings.Contains(reply.str, "# Commandstats") {
		t.Fatal("default INFO includes commandstats")
	}
}

func parseCommandStats(t *testing.T, text string) map[string]map[string]string {
	t.Helper()

	result := make(map[string]map[string]string)
	for _, line := range strings.Split(text, "\r\n") {
		if !strings.HasPrefix(line, "cmdstat_") {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			t.Fatalf("malformed commandstats line %q", line)
		}

		name := strings.TrimPrefix(parts[0], "cmdstat_")
		fields := make(map[string]string)
		for _, field := range strings.Split(parts[1], ",") {
			kv := strings.SplitN(field, "=", 2)
			if len(kv) == 2 {
				fields[kv[0]] = kv[1]
			}
		}
		result[name] = fields
	}
	return result
}
