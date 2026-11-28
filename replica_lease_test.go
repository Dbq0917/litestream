package litestream_test

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal/testingutil"
	"github.com/benbjohnson/litestream/mock"
)

// leaseTestHarness bundles a replica wired to a mock client and mock leaser.
type leaseTestHarness struct {
	replica *litestream.Replica
	leaser  *mock.Leaser

	acquireCount atomic.Int64
	renewCount   atomic.Int64
	releaseCount atomic.Int64
	writeCount   atomic.Int64

	mu              sync.Mutex
	acquiredBeforeW bool // acquire happened before first write
	writeBeforeAcq  bool // a write occurred without a held lease
	leaseHeld       atomic.Bool
}

func newLeaseTestHarness(t *testing.T) *leaseTestHarness {
	t.Helper()

	db, sqldb := testingutil.MustOpenDBs(t)
	t.Cleanup(func() { testingutil.MustCloseDBs(t, db, sqldb) })

	if _, err := sqldb.Exec(`CREATE TABLE t (x)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	h := &leaseTestHarness{}

	newLease := func() *litestream.Lease {
		return &litestream.Lease{
			Generation: 1,
			ExpiresAt:  time.Now().Add(time.Hour),
			Owner:      "test",
			ETag:       `"etag"`,
		}
	}

	h.leaser = &mock.Leaser{
		AcquireLeaseFunc: func(ctx context.Context) (*litestream.Lease, error) {
			h.acquireCount.Add(1)
			h.leaseHeld.Store(true)
			return newLease(), nil
		},
		RenewLeaseFunc: func(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
			h.renewCount.Add(1)
			return newLease(), nil
		},
		ReleaseLeaseFunc: func(ctx context.Context, lease *litestream.Lease) error {
			h.releaseCount.Add(1)
			h.leaseHeld.Store(false)
			return nil
		},
	}

	client := &mock.ReplicaClient{
		LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			return ltx.NewFileInfoSliceIterator(nil), nil
		},
		WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
			h.mu.Lock()
			if h.acquireCount.Load() > 0 && h.leaseHeld.Load() {
				h.acquiredBeforeW = true
			} else {
				h.writeBeforeAcq = true
			}
			h.mu.Unlock()
			h.writeCount.Add(1)
			_, _ = io.Copy(io.Discard, r)
			return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, CreatedAt: time.Now()}, nil
		},
	}

	h.replica = litestream.NewReplicaWithClient(db, client)
	h.replica.SyncInterval = 10 * time.Millisecond
	h.replica.Leaser = h.leaser
	h.replica.LeaseRenewInterval = 20 * time.Millisecond

	return h
}

func waitForLeaseCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func TestReplica_LeaseLifecycle(t *testing.T) {
	h := newLeaseTestHarness(t)

	if err := h.replica.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Replication should begin and the lease should be renewed periodically.
	waitForLeaseCondition(t, 5*time.Second, func() bool {
		return h.writeCount.Load() > 0
	}, "replication to begin")
	waitForLeaseCondition(t, 5*time.Second, func() bool {
		return h.renewCount.Load() > 0
	}, "lease renewal")

	if err := h.replica.Stop(false); err != nil {
		t.Fatal(err)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.writeBeforeAcq {
		t.Error("replica wrote to destination without holding the lease")
	}
	if !h.acquiredBeforeW {
		t.Error("expected lease acquisition before first write")
	}
	if got := h.releaseCount.Load(); got != 1 {
		t.Errorf("expected lease to be released once on stop, got %d", got)
	}
}

func TestReplica_LeaseHeldByAnother(t *testing.T) {
	h := newLeaseTestHarness(t)

	// Another node holds the lease until allowAcquire is flipped.
	var allowAcquire atomic.Bool
	h.leaser.AcquireLeaseFunc = func(ctx context.Context) (*litestream.Lease, error) {
		h.acquireCount.Add(1)
		if !allowAcquire.Load() {
			return nil, &litestream.LeaseExistsError{Owner: "other-node", ExpiresAt: time.Now().Add(time.Minute)}
		}
		h.leaseHeld.Store(true)
		return &litestream.Lease{Generation: 2, ExpiresAt: time.Now().Add(time.Hour), Owner: "test", ETag: `"etag"`}, nil
	}

	if err := h.replica.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.replica.Stop(false) }()

	// Wait for several failed acquisition attempts; no writes may occur.
	waitForLeaseCondition(t, 5*time.Second, func() bool {
		return h.acquireCount.Load() >= 3
	}, "lease acquisition retries")
	if got := h.writeCount.Load(); got != 0 {
		t.Fatalf("replica wrote %d files while lease held by another node", got)
	}

	// Once the other node releases, this replica takes over and replicates.
	allowAcquire.Store(true)
	waitForLeaseCondition(t, 5*time.Second, func() bool {
		return h.writeCount.Load() > 0
	}, "replication to begin after takeover")
}

func TestReplica_LeaseLostStopsReplication(t *testing.T) {
	h := newLeaseTestHarness(t)

	// Renewals succeed initially, then the lease is lost. Subsequent
	// acquisition attempts fail so we can observe the stopped state.
	h.leaser.RenewLeaseFunc = func(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
		if h.renewCount.Add(1) >= 3 {
			return nil, litestream.ErrLeaseNotHeld
		}
		return &litestream.Lease{Generation: 1, ExpiresAt: time.Now().Add(time.Hour), Owner: "test", ETag: `"etag"`}, nil
	}
	h.leaser.AcquireLeaseFunc = func(ctx context.Context) (*litestream.Lease, error) {
		h.acquireCount.Add(1)
		if h.renewCount.Load() >= 3 {
			return nil, &litestream.LeaseExistsError{Owner: "other-node", ExpiresAt: time.Now().Add(time.Minute)}
		}
		h.leaseHeld.Store(true)
		return &litestream.Lease{Generation: 1, ExpiresAt: time.Now().Add(time.Hour), Owner: "test", ETag: `"etag"`}, nil
	}

	if err := h.replica.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.replica.Stop(false) }()

	// Wait for replication to begin, then for the lease to be lost.
	waitForLeaseCondition(t, 5*time.Second, func() bool {
		return h.writeCount.Load() > 0
	}, "replication to begin")
	waitForLeaseCondition(t, 5*time.Second, func() bool {
		return !h.leaseHeld.Load() && h.acquireCount.Load() >= 2
	}, "lease loss and re-acquisition attempt")

	// Keep syncing data; nothing may be written while the lease is lost.
	writesAtLoss := h.writeCount.Load()
	time.Sleep(300 * time.Millisecond)
	if got := h.writeCount.Load(); got != writesAtLoss {
		t.Fatalf("replica wrote %d files after losing lease", got-writesAtLoss)
	}
}
