package server

import (
	"strings"
	"testing"
)

func TestPersistenceStatsIntegration(t *testing.T) {
	addr, stop := newWatchTestServer(t)
	defer stop()

	client := dialResp(t, addr)
	defer client.close()

	requireOK(t, client.do(t, "SET", "persist:str", "a"))
	requireInt(t, client.do(t, "HSET", "persist:hash", "f", "v"), 1)

	info := client.do(t, "INFO", "persistence")
	if info.kind != '$' || info.null {
		t.Fatalf("INFO persistence reply = %#v, want bulk string", info)
	}
	fields := parsePersistenceFields(t, info.str)
	check := func(name, want string) {
		t.Helper()
		if got := fields[name]; got != want {
			t.Fatalf("%s = %q, want %q", name, got, want)
		}
	}
	check("rdb_changes_since_last_save", "2")
	check("rdb_saves", "0")
	check("rdb_last_bgsave_status", "ok")
	check("db_dialect", "sqlite")
	check("db_path", ":memory:")
	check("db_size", "0")
	if fields["rdb_last_save_time"] == "0" {
		t.Fatal("rdb_last_save_time = 0, want startup timestamp")
	}

	requireOK(t, client.do(t, "SAVE"))

	info = client.do(t, "INFO", "persistence")
	fields = parsePersistenceFields(t, info.str)
	check("rdb_changes_since_last_save", "0")
	check("rdb_saves", "1")
	check("rdb_last_bgsave_status", "ok")
	if fields["rdb_last_save_time"] == "0" {
		t.Fatal("rdb_last_save_time = 0 after SAVE")
	}

	// Reads do not increase the dirty counter.
	requireBulk(t, client.do(t, "GET", "persist:str"), "a")
	info = client.do(t, "INFO", "persistence")
	fields = parsePersistenceFields(t, info.str)
	check("rdb_changes_since_last_save", "0")

	// Each write command inside MULTI counts once.
	requireOK(t, client.do(t, "MULTI"))
	requireQueued(t, client.do(t, "SET", "persist:str", "b"))
	requireQueued(t, client.do(t, "HSET", "persist:hash", "g", "v"))
	requireArray(t, client.do(t, "EXEC"), "OK", "1")
	info = client.do(t, "INFO", "persistence")
	fields = parsePersistenceFields(t, info.str)
	check("rdb_changes_since_last_save", "2")
}

func parsePersistenceFields(t *testing.T, text string) map[string]string {
	t.Helper()
	fields := make(map[string]string)
	for _, line := range strings.Split(text, "\r\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		fields[parts[0]] = parts[1]
	}
	return fields
}
