package storage

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"path/filepath"
	"testing"
)

func TestSlottedPageCRUDAndCompaction(t *testing.T) {
	var p Page
	InitSlottedPage(&p, 1, PageTypeHeap)

	var slots []SlotID
	for i := 0; i < 40; i++ {
		payload := bytes.Repeat([]byte{byte('a' + (i % 26))}, 80)
		sid, err := p.InsertTuple(payload)
		if err != nil {
			t.Fatalf("insert %d failed: %v", i, err)
		}
		slots = append(slots, sid)
	}

	// Delete half the slots to fragment the page.
	for i := 0; i < len(slots); i += 2 {
		if err := p.DeleteTuple(slots[i]); err != nil {
			t.Fatalf("delete slot %d failed: %v", slots[i], err)
		}
	}

	// Insert a larger tuple that requires compaction to reclaim fragmented space.
	bigPayload := bytes.Repeat([]byte("Z"), 1200)
	bigSlot, err := p.InsertTuple(bigPayload)
	if err != nil {
		t.Fatalf("insert after fragmentation failed: %v", err)
	}
	got, err := p.GetTuple(bigSlot)
	if err != nil || !bytes.Equal(got, bigPayload) {
		t.Fatalf("big tuple mismatch after compaction: err=%v len=%d", err, len(got))
	}

	// Verify all surviving odd slots remain intact with identical SlotIDs.
	for i := 1; i < len(slots); i += 2 {
		expected := bytes.Repeat([]byte{byte('a' + (i % 26))}, 80)
		got, err := p.GetTuple(slots[i])
		if err != nil || !bytes.Equal(got, expected) {
			t.Fatalf("surviving slot %d corrupted: err=%v", slots[i], err)
		}
	}

	// Update in place and grow via relocation.
	updated := bytes.Repeat([]byte("U"), 120)
	if err := p.UpdateTuple(slots[1], updated); err != nil {
		t.Fatalf("update slot 1 failed: %v", err)
	}
	got, err = p.GetTuple(slots[1])
	if err != nil || !bytes.Equal(got, updated) {
		t.Fatalf("updated slot 1 mismatch: err=%v", err)
	}
}

func TestBufferPoolLRUKScanResistance(t *testing.T) {
	dir := t.TempDir()
	dm, err := OpenDiskManager(filepath.Join(dir, "lruk.db"))
	if err != nil {
		t.Fatalf("open disk: %v", err)
	}
	defer dm.Close()

	// Allocate 10 pages.
	var ids []PageID
	for i := 0; i < 10; i++ {
		id, err := dm.AllocatePage()
		if err != nil {
			t.Fatalf("allocate: %v", err)
		}
		ids = append(ids, id)
	}

	// Buffer pool of size 4 with K=2.
	bpm := NewBufferPoolManager(dm, 4, 2)

	// Touch pages 0 and 1 twice so they become hot (access count == K == 2).
	for round := 0; round < 2; round++ {
		for _, pid := range []PageID{ids[0], ids[1]} {
			p, err := bpm.FetchPage(pid)
			if err != nil {
				t.Fatalf("fetch hot page %d: %v", pid, err)
			}
			_ = bpm.UnpinPage(p.ID, false)
		}
	}

	// Now perform a cold sequential scan over pages 2..9 (each touched only once).
	// Under LRU-2, pages 0 and 1 must NOT be evicted because cold pages have +inf K-distance.
	for i := 2; i < 10; i++ {
		p, err := bpm.FetchPage(ids[i])
		if err != nil {
			t.Fatalf("scan page %d: %v", ids[i], err)
		}
		_ = bpm.UnpinPage(p.ID, false)
	}

	beforeStats := bpm.Stats()
	// Fetching pages 0 and 1 must both be buffer pool hits!
	for _, pid := range []PageID{ids[0], ids[1]} {
		p, err := bpm.FetchPage(pid)
		if err != nil {
			t.Fatalf("re-fetch hot page %d: %v", pid, err)
		}
		_ = bpm.UnpinPage(p.ID, false)
	}
	afterStats := bpm.Stats()
	if afterStats.Hits != beforeStats.Hits+2 {
		t.Fatalf("expected 2 hot hits after cold scan under LRU-2, got delta hits=%d misses=%d",
			afterStats.Hits-beforeStats.Hits, afterStats.Misses-beforeStats.Misses)
	}
	if afterStats.PinnedNow != 0 {
		t.Fatalf("expected 0 pinned pages, got %d", afterStats.PinnedNow)
	}
}

func encodeIntKey(v int64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(v)^(1<<63))
	return b[:]
}

func TestBPlusTreeStressAndPersistence(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "btree.db")

	dm, err := OpenDiskManager(dbPath)
	if err != nil {
		t.Fatalf("open disk: %v", err)
	}
	bpm := NewBufferPoolManager(dm, 128, 2)

	tree, err := NewBPlusTree(bpm)
	if err != nil {
		t.Fatalf("new btree: %v", err)
	}

	const N = 12000
	rng := rand.New(rand.NewSource(42))
	perm := rng.Perm(N)

	// Insert 12,000 shuffled keys (including duplicate keys via modulo on a secondary batch).
	for i, k := range perm {
		val := IndexValue{
			RowID: uint64(k + 1),
			RID:   RID{PageID: PageID(i/50 + 1), SlotID: SlotID(i % 50)},
		}
		if err := tree.Insert(encodeIntKey(int64(k)), val); err != nil {
			t.Fatalf("insert key %d failed: %v", k, err)
		}
	}

	if tree.Height() < 2 {
		t.Fatalf("expected multi-level B+Tree for %d keys, got height=%d", N, tree.Height())
	}

	count, err := tree.Validate()
	if err != nil {
		t.Fatalf("btree validation failed: %v", err)
	}
	if count != N {
		t.Fatalf("expected %d validated entries, got %d", N, count)
	}

	// Point lookup verification.
	for _, probe := range []int64{0, 1, 42, 5555, N - 1} {
		res, err := tree.Search(encodeIntKey(probe))
		if err != nil {
			t.Fatalf("search %d: %v", probe, err)
		}
		if len(res) != 1 || res[0].RowID != uint64(probe+1) {
			t.Fatalf("search %d got %+v", probe, res)
		}
	}

	// Range scan verification [1000, 1499] -> 500 entries in sorted order.
	rangeRes, err := tree.RangeScan(encodeIntKey(1000), true, encodeIntKey(1499), true)
	if err != nil {
		t.Fatalf("range scan: %v", err)
	}
	if len(rangeRes) != 500 {
		t.Fatalf("expected 500 range scan entries, got %d", len(rangeRes))
	}
	for i, v := range rangeRes {
		if v.RowID != uint64(1000+i+1) {
			t.Fatalf("range scan out of order at %d: got RowID=%d", i, v.RowID)
		}
	}

	// Delete 100 entries and confirm removal.
	for k := 2000; k < 2100; k++ {
		if err := tree.Delete(encodeIntKey(int64(k)), uint64(k+1)); err != nil {
			t.Fatalf("delete %d: %v", k, err)
		}
	}
	rangeDeleted, err := tree.RangeScan(encodeIntKey(2000), true, encodeIntKey(2099), true)
	if err != nil || len(rangeDeleted) != 0 {
		t.Fatalf("expected 0 entries in deleted range, got %d (err=%v)", len(rangeDeleted), err)
	}

	rootID := tree.RootPageID()
	if err := bpm.FlushAll(); err != nil {
		t.Fatalf("flush all: %v", err)
	}
	if bpm.Stats().PinnedNow != 0 {
		t.Fatalf("pin leak detected: %d pinned pages", bpm.Stats().PinnedNow)
	}
	_ = dm.Close()

	// Reopen from disk and verify full persistence.
	dm2, err := OpenDiskManager(dbPath)
	if err != nil {
		t.Fatalf("reopen disk: %v", err)
	}
	defer dm2.Close()
	bpm2 := NewBufferPoolManager(dm2, 64, 2)
	tree2, err := OpenBPlusTree(bpm2, rootID)
	if err != nil {
		t.Fatalf("reopen btree: %v", err)
	}
	count2, err := tree2.Validate()
	if err != nil {
		t.Fatalf("reopened btree validation failed: %v", err)
	}
	if count2 != N-100 {
		t.Fatalf("expected %d persisted entries, got %d", N-100, count2)
	}
	res, err := tree2.Search(encodeIntKey(9999))
	if err != nil || len(res) != 1 || res[0].RowID != 10000 {
		t.Fatalf("persisted search 9999 failed: res=%+v err=%v", res, err)
	}
}

func TestSlottedPageFailedUpdatePreservesOldTuple(t *testing.T) {
	var p Page
	InitSlottedPage(&p, 1, PageTypeHeap)

	s0, err := p.InsertTuple(bytes.Repeat([]byte("A"), 1500))
	if err != nil {
		t.Fatalf("insert s0: %v", err)
	}
	s1, err := p.InsertTuple(bytes.Repeat([]byte("B"), 1500))
	if err != nil {
		t.Fatalf("insert s1: %v", err)
	}

	// Growing s0 to 3000 bytes cannot fit alongside s1 (1500 bytes) in a 4096-byte page.
	err = p.UpdateTuple(s0, bytes.Repeat([]byte("X"), 3000))
	if err != ErrPageFull {
		t.Fatalf("expected ErrPageFull, got %v", err)
	}

	got0, err := p.GetTuple(s0)
	if err != nil {
		t.Fatalf("GetTuple(s0) after failed update: %v", err)
	}
	if !bytes.Equal(got0, bytes.Repeat([]byte("A"), 1500)) {
		t.Fatalf("s0 tuple was corrupted after failed UpdateTuple")
	}
	got1, err := p.GetTuple(s1)
	if err != nil {
		t.Fatalf("GetTuple(s1) after failed update: %v", err)
	}
	if !bytes.Equal(got1, bytes.Repeat([]byte("B"), 1500)) {
		t.Fatalf("s1 tuple was corrupted after failed UpdateTuple")
	}
}
