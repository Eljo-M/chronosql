package mvcc

import (
	"errors"
	"sync"
	"testing"

	"github.com/Eljo-M/chronosql/internal/storage"
	"github.com/Eljo-M/chronosql/internal/types"
)

func TestMVCCNoDirtyReadAndNoNonRepeatableRead(t *testing.T) {
	mgr := NewManager()
	mgr.EnsureTable("accounts")

	// Seed row 1 with balance = 1000.
	t0 := mgr.Begin()
	if err := mgr.Insert(t0, "accounts", 1, types.Row{types.IntValue(1), types.IntValue(1000)}, storage.RID{PageID: 1, SlotID: 0}); err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.Commit(t0)
	if err != nil {
		t.Fatal(err)
	}

	// Reader T1 starts at v1.
	t1 := mgr.Begin()
	// Writer T2 starts and updates balance to 2000 (uncommitted).
	t2 := mgr.Begin()
	if _, err := mgr.Update(t2, "accounts", 1, types.Row{types.IntValue(1), types.IntValue(2000)}, storage.RID{PageID: 1, SlotID: 1}); err != nil {
		t.Fatal(err)
	}

	// Dirty Read Check: T1 must still see 1000 while T2 is uncommitted.
	r, ok := mgr.GetVisibleRow("accounts", 1, t1.Snapshot)
	if !ok || r.Row[1].Int != 1000 {
		t.Fatalf("dirty read occurred: T1 saw %+v (ok=%v)", r.Row, ok)
	}

	// T2 commits at v2.
	v2, err := mgr.Commit(t2)
	if err != nil {
		t.Fatal(err)
	}

	// Non-Repeatable Read Check: T1 must STILL see 1000 even after T2 committed!
	r, ok = mgr.GetVisibleRow("accounts", 1, t1.Snapshot)
	if !ok || r.Row[1].Int != 1000 {
		t.Fatalf("non-repeatable read occurred: T1 saw %+v after T2 commit", r.Row)
	}
	_, _ = mgr.Commit(t1)

	// New transaction T3 sees 2000.
	t3 := mgr.Begin()
	r, ok = mgr.GetVisibleRow("accounts", 1, t3.Snapshot)
	if !ok || r.Row[1].Int != 2000 {
		t.Fatalf("T3 expected 2000, got %+v", r.Row)
	}
	_, _ = mgr.Commit(t3)

	// Time-travel AS OF VERSION v1 sees 1000; AS OF VERSION v2 sees 2000.
	rOld, ok := mgr.GetVisibleRow("accounts", 1, mgr.SnapshotAt(v1))
	if !ok || rOld.Row[1].Int != 1000 {
		t.Fatalf("AS OF VERSION %d expected 1000, got %+v", v1, rOld.Row)
	}
	rNew, ok := mgr.GetVisibleRow("accounts", 1, mgr.SnapshotAt(v2))
	if !ok || rNew.Row[1].Int != 2000 {
		t.Fatalf("AS OF VERSION %d expected 2000, got %+v", v2, rNew.Row)
	}
}

func TestMVCCFirstCommitterWinsLostUpdatePrevention(t *testing.T) {
	mgr := NewManager()
	mgr.EnsureTable("budgets")

	t0 := mgr.Begin()
	_ = mgr.Insert(t0, "budgets", 1, types.Row{types.IntValue(1), types.IntValue(500)}, storage.RID{})
	_, _ = mgr.Commit(t0)

	// Two concurrent transactions read the same snapshot and both try to update row 1.
	t1 := mgr.Begin()
	t2 := mgr.Begin()

	// T1 updates and commits first.
	if _, err := mgr.Update(t1, "budgets", 1, types.Row{types.IntValue(1), types.IntValue(600)}, storage.RID{}); err != nil {
		t.Fatalf("T1 update failed: %v", err)
	}
	if _, err := mgr.Commit(t1); err != nil {
		t.Fatalf("T1 commit failed: %v", err)
	}

	// T2 attempts to update row 1 based on stale snapshot -> must fail with ErrWriteConflict.
	_, err := mgr.Update(t2, "budgets", 1, types.Row{types.IntValue(1), types.IntValue(700)}, storage.RID{})
	if !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("expected ErrWriteConflict for T2, got %v", err)
	}
	_ = mgr.Abort(t2)

	// Verify final value is T1's 600.
	t3 := mgr.Begin()
	r, ok := mgr.GetVisibleRow("budgets", 1, t3.Snapshot)
	if !ok || r.Row[1].Int != 600 {
		t.Fatalf("expected 600, got %+v", r.Row)
	}
	_, _ = mgr.Commit(t3)
}

func TestMVCCVacuumAndConcurrentReadersWriters(t *testing.T) {
	mgr := NewManager()
	mgr.EnsureTable("metrics")

	t0 := mgr.Begin()
	_ = mgr.Insert(t0, "metrics", 1, types.Row{types.IntValue(1), types.IntValue(0)}, storage.RID{})
	_, _ = mgr.Commit(t0)

	// Create 20 historical versions.
	for i := int64(1); i <= 20; i++ {
		tx := mgr.Begin()
		if _, err := mgr.Update(tx, "metrics", 1, types.Row{types.IntValue(1), types.IntValue(i)}, storage.RID{}); err != nil {
			t.Fatal(err)
		}
		_, _ = mgr.Commit(tx)
	}

	// Vacuum all versions strictly older than latest commit version.
	reclaimed := mgr.Vacuum(0)
	if reclaimed < 19 {
		t.Fatalf("expected at least 19 dead versions reclaimed, got %d", reclaimed)
	}

	// Latest version must still be intact.
	tx := mgr.Begin()
	r, ok := mgr.GetVisibleRow("metrics", 1, tx.Snapshot)
	if !ok || r.Row[1].Int != 20 {
		t.Fatalf("latest version lost after vacuum: %+v", r)
	}
	_, _ = mgr.Commit(tx)

	// Race-detector stress test: 4 concurrent readers + 4 concurrent writers.
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				wt := mgr.Begin()
				rid := mgr.NextRowID("metrics")
				_ = mgr.Insert(wt, "metrics", rid, types.Row{types.IntValue(int64(rid)), types.IntValue(int64(worker))}, storage.RID{})
				_, _ = mgr.Commit(wt)
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				rt := mgr.Begin()
				_ = mgr.ScanTable("metrics", rt.Snapshot)
				_, _ = mgr.Commit(rt)
			}
		}()
	}
	wg.Wait()
}

func TestMVCCVacuumPreservesActiveTxnAbortPointers(t *testing.T) {
	m := NewManager()
	m.EnsureTable("t")

	// Commit v1 (insert) and v2 (update) so v1 becomes eligible for vacuum once v2 is committed.
	t1 := m.Begin()
	rid := m.NextRowID("t")
	if err := m.Insert(t1, "t", rid, types.Row{types.IntValue(10)}, storage.RID{}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Commit(t1); err != nil {
		t.Fatal(err)
	}

	t2 := m.Begin()
	if _, err := m.Update(t2, "t", rid, types.Row{types.IntValue(20)}, storage.RID{}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Commit(t2); err != nil {
		t.Fatal(err)
	}

	// Start t3, update the row to 30, run Vacuum while t3 is active, then Abort t3.
	t3 := m.Begin()
	if _, err := m.Update(t3, "t", rid, types.Row{types.IntValue(30)}, storage.RID{}); err != nil {
		t.Fatal(err)
	}
	_ = m.Vacuum(0)
	if err := m.Abort(t3); err != nil {
		t.Fatal(err)
	}

	// Row must cleanly revert to 20 and remain visible to a fresh transaction.
	t4 := m.Begin()
	defer m.Commit(t4)
	vr, ok := m.GetVisibleRow("t", rid, t4.Snapshot)
	if !ok || vr.Row[0].Int != 20 {
		t.Fatalf("expected row to revert to 20 after Vacuum+Abort, got ok=%v row=%+v", ok, vr.Row)
	}
}
