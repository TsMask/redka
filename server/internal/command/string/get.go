package string

import (
	"github.com/tsmask/redka/internal/core"
	"github.com/tsmask/redka/server/internal/redis"
)

// Get returns the string value of a key.
// GET key
// https://redis.io/commands/get
type Get struct {
	redis.BaseCmd
	key string
}

func ParseGet(b redis.BaseCmd) (Get, error) {
	cmd := Get{BaseCmd: b}
	if len(cmd.Args()) != 1 {
		return Get{}, redis.ErrInvalidArgNum
	}
	cmd.key = string(cmd.Args()[0])
	return cmd, nil
}

func (cmd Get) Run(w redis.Writer, red redis.Redka) (any, error) {
	val, err := red.Str().Get(cmd.key)
	if err == core.ErrNotFound {
		redis.RecordKeyspaceMiss(w)
		w.WriteNull()
		return val, nil
	}
	if err != nil {
		w.WriteError(cmd.Error(err))
		return nil, err
	}
	redis.RecordKeyspaceHit(w)
	w.WriteBulk(val)
	return val, nil
}
