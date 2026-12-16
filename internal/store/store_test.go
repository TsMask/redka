package store

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"
)

type keyspaceStatsRecorder struct {
	hits   atomic.Int64
	misses atomic.Int64
}

func (r *keyspaceStatsRecorder) OnKeyspaceHit()  { r.hits.Add(1) }
func (r *keyspaceStatsRecorder) OnKeyspaceMiss() { r.misses.Add(1) }

func TestStoreKeyspaceStats(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer db.Close()

	rec := &keyspaceStatsRecorder{}
	db.SetKeyspaceStats(rec)

	db.KeyspaceHit()
	db.KeyspaceMiss()
	db.KeyspaceHits(3)
	db.KeyspaceMisses(2)
	db.KeyspaceHits(0)
	db.KeyspaceMisses(-1)

	// A request-scoped copy keeps the receiver.
	db.WithContext(context.Background()).KeyspaceHit()

	// A store created around a transaction starts without a receiver,
	// but accepts one explicitly.
	txStore := FromTx(db.Dialect, db.DB)
	txStore.KeyspaceHit()
	txStore.SetKeyspaceStats(rec)
	txStore.KeyspaceHit()

	if got := rec.hits.Load(); got != 6 {
		t.Fatalf("hits = %d, want 6", got)
	}
	if got := rec.misses.Load(); got != 3 {
		t.Fatalf("misses = %d, want 3", got)
	}
}

func TestExclusiveTransactionWaitsForWriteCommitter(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer db.Close()

	batchStarted := make(chan struct{})
	releaseBatch := make(chan struct{})
	writeDone := make(chan error, 1)
	write := func() {
		writeDone <- db.TransactionWriteItems(context.Background(), "barrier", true,
			func(_ *gorm.DB, _ Dialect, _ []any) error {
				close(batchStarted)
				<-releaseBatch
				return nil
			})
	}
	go write()

	select {
	case <-batchStarted:
	case <-time.After(time.Second):
		t.Fatal("write batch did not start")
	}

	exclusiveDone := make(chan error, 1)
	exclusive := func() {
		exclusiveDone <- db.ExclusiveTransaction(context.Background(),
			func(_ *gorm.DB, _ Dialect) error { return nil })
	}
	go exclusive()

	select {
	case err := <-exclusiveDone:
		t.Fatalf("exclusive transaction completed while write was active: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseBatch)
	if err := <-writeDone; err != nil {
		t.Fatalf("write batch: %v", err)
	}

	select {
	case err := <-exclusiveDone:
		if err != nil {
			t.Fatalf("exclusive transaction: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("exclusive transaction did not finish after write batch")
	}
}

func TestCloseConcurrentWithCleanupStartIsSafe(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				db.StartCleanupTicker(time.Hour)
			} else {
				_ = db.Close()
			}
		}(i)
	}
	wg.Wait()

	if err := db.Close(); err != nil {
		t.Fatalf("final close: %v", err)
	}
	sqlDB, err := db.DB.DB()
	if err != nil {
		t.Fatalf("get SQL handle: %v", err)
	}
	if err := sqlDB.Ping(); err == nil {
		t.Fatal("database connection is still alive")
	}
}
