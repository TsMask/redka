package key

import (
	"github.com/tsmask/redka/internal/core"
	"github.com/tsmask/redka/server/internal/redis"
)

// Removes the expiration time of a key.
// PERSIST key
// https://redis.io/commands/persist
type Persist struct {
	redis.BaseCmd
	key string
}

func ParsePersist(b redis.BaseCmd) (Persist, error) {
	cmd := Persist{BaseCmd: b}
	if len(cmd.Args()) != 1 {
		return Persist{}, redis.ErrInvalidArgNum
	}
	cmd.key = string(cmd.Args()[0])
	return cmd, nil
}

func (cmd Persist) Run(w redis.Writer, red redis.Redka) (any, error) {
	key, err := red.WithoutKeyspaceStats().Key().Get(cmd.key)
	if err == core.ErrNotFound {
		w.WriteInt(0)
		return false, nil
	}
	if err != nil {
		w.WriteError(cmd.Error(err))
		return nil, err
	}
	if key.ETime == nil {
		w.WriteInt(0)
		return false, nil
	}

	err = red.Key().Persist(cmd.key)
	if err != nil && err != core.ErrNotFound {
		w.WriteError(cmd.Error(err))
		return nil, err
	}
	if err == core.ErrNotFound {
		w.WriteInt(0)
		return false, nil

	}
	w.WriteInt(1)
	return true, nil
}
