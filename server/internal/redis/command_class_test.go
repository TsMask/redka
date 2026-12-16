package redis

import "testing"

func TestIsWriteCommand(t *testing.T) {
	writes := []string{
		"set", "mset", "getset", "incr", "hset", "hdel", "lpush",
		"rpop", "sadd", "spop", "zadd", "zrem", "del", "expire",
		"rename", "flushdb", "flushall",
	}
	for _, name := range writes {
		if !IsWriteCommand(name) {
			t.Errorf("IsWriteCommand(%q) = false, want true", name)
		}
	}

	reads := []string{
		"get", "mget", "strlen", "hget", "hgetall", "lrange",
		"smembers", "zscore", "exists", "ttl", "type", "info",
		"save", "multi", "exec", "discard",
	}
	for _, name := range reads {
		if IsWriteCommand(name) {
			t.Errorf("IsWriteCommand(%q) = true, want false", name)
		}
	}
}
