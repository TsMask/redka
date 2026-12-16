package redis

import (
	"crypto/rand"
	"encoding/hex"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// CommandStats holds live per-command counters for INFO commandstats.
type CommandStats struct {
	Name          string
	Calls         int64
	Usec          int64
	RejectedCalls int64
	FailedCalls   int64
}

// commandStat stores atomic counters for a single command stats key.
type commandStat struct {
	calls         atomic.Int64
	usec          atomic.Int64
	rejectedCalls atomic.Int64
	failedCalls   atomic.Int64
}

// RuntimeStats stores live server counters shared across connections.
type RuntimeStats struct {
	startedAtUnix int64
	runID         string

	totalConnections atomic.Int64
	connectedClients atomic.Int64
	totalCommands    atomic.Int64

	opsSecond   atomic.Int64
	opsInSecond atomic.Int64

	// Network I/O
	totalNetInput  atomic.Int64
	totalNetOutput atomic.Int64

	// Per-second network bytes tracking (for instantaneous_input_kbps/output_kbps)
	netInputSecond    atomic.Int64
	netInputInSecond  atomic.Int64
	netOutputSecond   atomic.Int64
	netOutputInSecond atomic.Int64

	// Client tracking
	rejectedConnections atomic.Int64

	// Keyspace stats
	expiredKeys    atomic.Int64
	keyspaceHits   atomic.Int64
	keyspaceMisses atomic.Int64
	evictedKeys    atomic.Int64

	// Error stats: error type -> count
	errorStats   map[string]int64
	errorStatsMu sync.RWMutex

	// Per-command stats for INFO commandstats, keyed by the name returned by
	// CommandStatsName (for example "config|get").
	commandStats sync.Map // map[string]*commandStat

	// Memory stats
	peakMemoryMu sync.Mutex
	peakMemory   int64

	// Persistence stats
	dirtyChanges     atomic.Int64
	totalWrites      atomic.Int64
	saveMu           sync.Mutex
	saveCount        int64
	lastSaveTime     int64
	lastSaveDuration time.Duration
	lastSaveStatus   string
}

// RuntimeSnapshot is a point-in-time view of runtime counters.
type RuntimeSnapshot struct {
	RunID                    string
	UptimeInSeconds          int64
	UptimeInDays             int64
	ConnectedClients         int64
	TotalConnectionsReceived int64
	TotalCommandsProcessed   int64
	InstantaneousOpsPerSec   int64
	TotalNetInputBytes       int64
	TotalNetOutputBytes      int64
	InstantaneousInputKbps   float64
	InstantaneousOutputKbps  float64
	RejectedConnections      int64
	ExpiredKeys              int64
	KeyspaceHits             int64
	KeyspaceMisses           int64
	EvictedKeys              int64
	LruClock                 int64
	ServerTimeUsec           int64
	ErrorStats               map[string]int64
	CommandStats             []CommandStats
	PeakMemory               int64
	TotalWritesProcessed     int64
	ChangesSinceLastSave     int64
	SaveCount                int64
	LastSaveTime             int64
	LastSaveDurationUsec     int64
	LastSaveStatus           string
}

// NewRuntimeStats creates an initialized runtime stats container.
func NewRuntimeStats(startedAt time.Time, runID string) *RuntimeStats {
	stats := &RuntimeStats{
		startedAtUnix:  startedAt.Unix(),
		runID:          runID,
		errorStats:     make(map[string]int64),
		lastSaveTime:   startedAt.Unix(),
		lastSaveStatus: "ok",
	}
	stats.opsSecond.Store(startedAt.Unix())
	return stats
}

// NewRuntimeRunID returns a random run_id string similar to Redis.
func NewRuntimeRunID() string {
	const n = 20
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(buf)
}

// OnAccept records a successful client connection.
func (s *RuntimeStats) OnAccept() {
	s.totalConnections.Add(1)
	s.connectedClients.Add(1)
}

// OnClose records client disconnection.
func (s *RuntimeStats) OnClose() {
	s.connectedClients.Add(-1)
}

// OnCommand records one received command.
func (s *RuntimeStats) OnCommand(now time.Time) {
	s.totalCommands.Add(1)
	sec := now.Unix()

	for {
		cur := s.opsSecond.Load()
		if cur == sec {
			s.opsInSecond.Add(1)
			return
		}
		if sec > cur {
			if s.opsSecond.CompareAndSwap(cur, sec) {
				s.opsInSecond.Store(1)
				return
			}
			continue
		}

		// Clock skew fallback.
		s.opsInSecond.Add(1)
		return
	}
}

// OnWriteCommand records a command that modifies the dataset.
func (s *RuntimeStats) OnWriteCommand() {
	s.totalWrites.Add(1)
	s.dirtyChanges.Add(1)
}

// OnSave records a SAVE attempt and clears pending changes on success.
func (s *RuntimeStats) OnSave(duration time.Duration, err error) {
	s.saveMu.Lock()
	s.saveCount++
	s.lastSaveTime = time.Now().Unix()
	s.lastSaveDuration = duration
	if err != nil {
		s.lastSaveStatus = "err"
	} else {
		s.lastSaveStatus = "ok"
	}
	s.saveMu.Unlock()
	if err == nil {
		s.dirtyChanges.Store(0)
	}
}

// Snapshot returns current runtime counters.
func (s *RuntimeStats) Snapshot(now time.Time) RuntimeSnapshot {
	uptime := now.Unix() - s.startedAtUnix
	if uptime < 0 {
		uptime = 0
	}

	ops := int64(0)
	if s.opsSecond.Load() == now.Unix() {
		ops = s.opsInSecond.Load()
	}

	// Instantaneous network bytes per second (kbps = bytes/1024)
	netInputKbps := 0.0
	if s.netInputSecond.Load() == now.Unix() {
		netInputKbps = float64(s.netInputInSecond.Load()) / 1024.0
	}

	netOutputKbps := 0.0
	if s.netOutputSecond.Load() == now.Unix() {
		netOutputKbps = float64(s.netOutputInSecond.Load()) / 1024.0
	}

	s.saveMu.Lock()
	saveCount := s.saveCount
	lastSaveTime := s.lastSaveTime
	lastSaveDuration := s.lastSaveDuration
	lastSaveStatus := s.lastSaveStatus
	s.saveMu.Unlock()

	return RuntimeSnapshot{
		RunID:                    s.runID,
		UptimeInSeconds:          uptime,
		UptimeInDays:             uptime / 86400,
		ConnectedClients:         s.connectedClients.Load(),
		TotalConnectionsReceived: s.totalConnections.Load(),
		TotalCommandsProcessed:   s.totalCommands.Load(),
		InstantaneousOpsPerSec:   ops,
		TotalNetInputBytes:       s.totalNetInput.Load(),
		TotalNetOutputBytes:      s.totalNetOutput.Load(),
		InstantaneousInputKbps:   netInputKbps,
		InstantaneousOutputKbps:  netOutputKbps,
		RejectedConnections:      s.rejectedConnections.Load(),
		ExpiredKeys:              s.expiredKeys.Load(),
		KeyspaceHits:             s.keyspaceHits.Load(),
		KeyspaceMisses:           s.keyspaceMisses.Load(),
		EvictedKeys:              s.evictedKeys.Load(),
		LruClock:                 int64(now.Unix() % (1 << 31)),
		ServerTimeUsec:           now.UnixNano() / 1000,
		ErrorStats:               s.GetErrorStats(),
		CommandStats:             s.GetCommandStats(),
		PeakMemory:               s.GetPeakMemory(),
		TotalWritesProcessed:     s.totalWrites.Load(),
		ChangesSinceLastSave:     s.dirtyChanges.Load(),
		SaveCount:                saveCount,
		LastSaveTime:             lastSaveTime,
		LastSaveDurationUsec:     lastSaveDuration.Microseconds(),
		LastSaveStatus:           lastSaveStatus,
	}
}

// commandStatsContainers are commands whose first argument is part of the
// INFO commandstats key, for example CONFIG GET -> config|get. Only known
// subcommands are tracked, so arbitrary input cannot grow the stats table.
var commandStatsContainers = map[string]map[string]struct{}{
	"client": {
		"id": {}, "info": {}, "list": {}, "kill": {}, "getname": {},
		"setname": {}, "setinfo": {}, "pause": {}, "unpause": {},
		"reply": {}, "tracking": {}, "trackinginfo": {}, "unblock": {},
		"caching": {}, "getredir": {}, "no-evict": {}, "no-touch": {},
	},
	"command": {
		"count": {}, "docs": {}, "getkeys": {}, "help": {}, "info": {}, "list": {},
	},
	"config": {
		"get": {}, "set": {}, "resetstat": {}, "rewrite": {}, "help": {},
	},
	"memory": {
		"doctor": {}, "help": {}, "malloc-stats": {}, "purge": {}, "stats": {}, "usage": {},
	},
	"slowlog": {
		"get": {}, "len": {}, "reset": {}, "help": {},
	},
}

// CommandStatsName returns the INFO commandstats key for a command.
func CommandStatsName(name string, args [][]byte) string {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return ""
	}
	subcommands, ok := commandStatsContainers[name]
	if !ok || len(args) == 0 {
		return name
	}
	sub := strings.ToLower(strings.TrimSpace(string(args[0])))
	if sub == "" {
		return name
	}
	if _, ok := subcommands[sub]; !ok {
		return name
	}
	return name + "|" + sub
}

// OnCommandCall records one executed command with its duration in microseconds.
func (s *RuntimeStats) OnCommandCall(name string, usec int64, failed bool) {
	if name == "" {
		return
	}
	stat := s.loadCommandStat(name)
	stat.calls.Add(1)
	if usec > 0 {
		stat.usec.Add(usec)
	}
	if failed {
		stat.failedCalls.Add(1)
	}
}

// OnCommandRejected records a command rejected before execution.
func (s *RuntimeStats) OnCommandRejected(name string) {
	if name == "" {
		return
	}
	s.loadCommandStat(name).rejectedCalls.Add(1)
}

func (s *RuntimeStats) loadCommandStat(name string) *commandStat {
	if v, ok := s.commandStats.Load(name); ok {
		return v.(*commandStat)
	}
	v, _ := s.commandStats.LoadOrStore(name, &commandStat{})
	return v.(*commandStat)
}

// GetCommandStats returns a copy of all per-command stats sorted by name.
func (s *RuntimeStats) GetCommandStats() []CommandStats {
	stats := make([]CommandStats, 0)
	s.commandStats.Range(func(key, value any) bool {
		cs := value.(*commandStat)
		stats = append(stats, CommandStats{
			Name:          key.(string),
			Calls:         cs.calls.Load(),
			Usec:          cs.usec.Load(),
			RejectedCalls: cs.rejectedCalls.Load(),
			FailedCalls:   cs.failedCalls.Load(),
		})
		return true
	})
	sort.Slice(stats, func(i, j int) bool {
		return stats[i].Name < stats[j].Name
	})
	return stats
}

// AddNetInput adds bytes to the network input counter.
func (s *RuntimeStats) AddNetInput(bytes int64) {
	s.totalNetInput.Add(bytes)
	sec := time.Now().Unix()
	for {
		cur := s.netInputSecond.Load()
		if cur == sec {
			s.netInputInSecond.Add(bytes)
			return
		}
		if sec > cur {
			if s.netInputSecond.CompareAndSwap(cur, sec) {
				s.netInputInSecond.Store(bytes)
				return
			}
			continue
		}
		// Clock skew fallback
		s.netInputInSecond.Add(bytes)
		return
	}
}

// AddNetOutput adds bytes to the network output counter.
func (s *RuntimeStats) AddNetOutput(bytes int64) {
	s.totalNetOutput.Add(bytes)
	sec := time.Now().Unix()
	for {
		cur := s.netOutputSecond.Load()
		if cur == sec {
			s.netOutputInSecond.Add(bytes)
			return
		}
		if sec > cur {
			if s.netOutputSecond.CompareAndSwap(cur, sec) {
				s.netOutputInSecond.Store(bytes)
				return
			}
			continue
		}
		// Clock skew fallback
		s.netOutputInSecond.Add(bytes)
		return
	}
}

// OnRejectedConnection increments the rejected connections counter.
func (s *RuntimeStats) OnRejectedConnection() {
	s.rejectedConnections.Add(1)
}

// OnExpiredKey increments the expired keys counter.
func (s *RuntimeStats) OnExpiredKey() {
	s.expiredKeys.Add(1)
}

// OnKeyspaceHit increments the keyspace hits counter.
func (s *RuntimeStats) OnKeyspaceHit() {
	s.keyspaceHits.Add(1)
}

// OnKeyspaceMiss increments the keyspace misses counter.
func (s *RuntimeStats) OnKeyspaceMiss() {
	s.keyspaceMisses.Add(1)
}

// OnEvictedKey increments the evicted keys counter.
func (s *RuntimeStats) OnEvictedKey() {
	s.evictedKeys.Add(1)
}

// OnError records an error occurrence for errorstats.
func (s *RuntimeStats) OnError(errMsg string) {
	if errMsg == "" {
		return
	}
	// Extract error type prefix (e.g., "ERR" from "ERR something")
	parts := strings.SplitN(errMsg, " ", 2)
	errType := parts[0]
	if errType == "" {
		return
	}

	s.errorStatsMu.Lock()
	s.errorStats[errType]++
	s.errorStatsMu.Unlock()
}

// GetErrorStats returns a copy of error statistics.
func (s *RuntimeStats) GetErrorStats() map[string]int64 {
	s.errorStatsMu.RLock()
	defer s.errorStatsMu.RUnlock()

	result := make(map[string]int64, len(s.errorStats))
	for k, v := range s.errorStats {
		result[k] = v
	}
	return result
}

// UpdatePeakMemory updates the peak memory if the current allocation is higher.
func (s *RuntimeStats) UpdatePeakMemory(currentAlloc int64) {
	s.peakMemoryMu.Lock()
	defer s.peakMemoryMu.Unlock()
	if currentAlloc > s.peakMemory {
		s.peakMemory = currentAlloc
	}
}

// GetPeakMemory returns the peak memory usage.
func (s *RuntimeStats) GetPeakMemory() int64 {
	s.peakMemoryMu.Lock()
	defer s.peakMemoryMu.Unlock()
	return s.peakMemory
}
