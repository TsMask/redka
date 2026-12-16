package redis

import "strings"

// writeCommands lists commands that modify the dataset. Commands such as
// SAVE and CONFIG SET change server state but not the keyspace, so they are
// intentionally not included.
var writeCommands = map[string]struct{}{
	// strings
	"append": {}, "decr": {}, "decrby": {}, "getset": {}, "incr": {},
	"incrby": {}, "incrbyfloat": {}, "mset": {}, "psetex": {}, "set": {},
	"setex": {}, "setnx": {}, "setrange": {},
	// hashes
	"hdel": {}, "hincrby": {}, "hincrbyfloat": {}, "hmset": {},
	"hset": {}, "hsetnx": {},
	// lists
	"linsert": {}, "lpop": {}, "lpush": {}, "lrem": {}, "lset": {},
	"ltrim": {}, "rpop": {}, "rpoplpush": {}, "rpush": {},
	// sets
	"sadd": {}, "sdiffstore": {}, "sinterstore": {}, "smove": {},
	"spop": {}, "srem": {}, "sunionstore": {},
	// sorted sets
	"zadd": {}, "zincrby": {}, "zinterstore": {}, "zrem": {},
	"zremrangebyrank": {}, "zremrangebyscore": {}, "zunionstore": {},
	// keys
	"del": {}, "expire": {}, "expireat": {}, "persist": {},
	"pexpire": {}, "pexpireat": {}, "rename": {}, "renamenx": {},
	"flushdb": {}, "flushall": {},
}

// IsWriteCommand reports whether the command modifies the dataset.
func IsWriteCommand(name string) bool {
	_, ok := writeCommands[strings.ToLower(name)]
	return ok
}
