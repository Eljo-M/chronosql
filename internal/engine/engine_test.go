package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Eljo-M/chronosql/internal/mvcc"
)

func TestEndToEndSQLJoinsAggregatesExplainAndTimeTravel(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{SyncOnCommit: false})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	mustExec := func(q string) *Result {
		t.Helper()
		res, err := db.Execute(q)
		if err != nil {
			t.Fatalf("SQL failed (%s): %v", q, err)
		}
		return res
	}

	mustExec(`CREATE TABLE districts (id INT PRIMARY KEY, name TEXT NOT NULL, borough TEXT);`)
	mustExec(`CREATE TABLE grants (id INT PRIMARY KEY, district_id INT NOT NULL, title TEXT, amount FLOAT);`)
	mustExec(`CREATE INDEX idx_grants_district ON grants (district_id);`)

	mustExec(`INSERT INTO districts VALUES (1, 'District 24', 'Queens'), (2, 'District 31', 'Staten Island');`)
	rInit := mustExec(`INSERT INTO grants VALUES (101, 1, 'Robotics Lab', 120000), (102, 1, 'Library Books', 80000), (103, 2, 'STEM Wing', 150000);`)
	vInitial := rInit.CommitVersion

	// Mid-year amendment: increase Robotics Lab by 30,000.
	rAmend := mustExec(`UPDATE grants SET amount = amount + 30000 WHERE id = 101;`)
	vAmended := rAmend.CommitVersion

	// Clawback: delete Library Books grant.
	mustExec(`DELETE FROM grants WHERE id = 102;`)

	// Current state aggregation with JOIN + GROUP BY + HAVING + ORDER BY.
	res := mustExec(`
		SELECT d.name, COUNT(*) AS grant_cnt, SUM(g.amount) AS total_funding
		FROM districts d
		JOIN grants g ON d.id = g.district_id
		GROUP BY d.name
		HAVING SUM(g.amount) >= 100000
		ORDER BY total_funding DESC;
	`)
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 districts, got %d", len(res.Rows))
	}
	// Both districts currently have 150000.
	if res.Rows[0][2].Float != 150000 || res.Rows[1][2].Float != 150000 {
		t.Fatalf("unexpected current totals: %+v", res.Rows)
	}

	// Time-travel AS OF VERSION vInitial: District 24 had 200,000 across 2 grants!
	hist := mustExec(`
		SELECT d.name, COUNT(*) AS grant_cnt, SUM(g.amount) AS total_funding
		FROM districts d
		JOIN grants g AS OF VERSION ` + resVersionStr(vInitial) + ` ON d.id = g.district_id
		GROUP BY d.name
		ORDER BY total_funding DESC;
	`)
	if len(hist.Rows) != 2 || hist.Rows[0][0].Str != "District 24" || hist.Rows[0][2].Float != 200000 {
		t.Fatalf("AS OF VERSION %d mismatch: %+v", vInitial, hist.Rows)
	}

	// Time-travel AS OF VERSION vAmended: District 24 had 230,000 before clawback!
	hist2 := mustExec(`SELECT SUM(amount) AS total FROM grants AS OF VERSION ` + resVersionStr(vAmended) + ` WHERE district_id = 1;`)
	if len(hist2.Rows) != 1 || hist2.Rows[0][0].Float != 230000 {
		t.Fatalf("AS OF VERSION %d mismatch: %+v", vAmended, hist2.Rows)
	}

	// EXPLAIN must show physical plan with estimated rows & cost.
	exp := mustExec(`EXPLAIN SELECT id, amount FROM grants WHERE id = 101;`)
	if len(exp.Rows) != 1 || !strings.Contains(exp.Rows[0][0].Str, "cost=") {
		t.Fatalf("EXPLAIN output missing cost: %+v", exp.Rows)
	}
}

func resVersionStr(v uint64) string {
	const digits = "0123456789"
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = digits[v%10]
		v /= 10
	}
	return string(buf[i:])
}

func TestSQLMVCCSnapshotIsolationAndConflict(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{SyncOnCommit: false})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, _ = db.Execute(`CREATE TABLE ledger (id INT PRIMARY KEY, balance INT);`)
	_, _ = db.Execute(`INSERT INTO ledger VALUES (1, 1000);`)

	s1 := db.NewSession()
	s2 := db.NewSession()

	if _, err := s1.Execute(`BEGIN;`); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Execute(`BEGIN;`); err != nil {
		t.Fatal(err)
	}

	// S1 reads 1000.
	r1, err := s1.Execute(`SELECT balance FROM ledger WHERE id = 1;`)
	if err != nil || r1.Rows[0][0].Int != 1000 {
		t.Fatalf("S1 initial read failed: %+v err=%v", r1, err)
	}

	// S2 updates to 1500 (uncommitted). S1 must NOT see dirty write.
	if _, err := s2.Execute(`UPDATE ledger SET balance = 1500 WHERE id = 1;`); err != nil {
		t.Fatal(err)
	}
	rDirty, err := s1.Execute(`SELECT balance FROM ledger WHERE id = 1;`)
	if err != nil || rDirty.Rows[0][0].Int != 1000 {
		t.Fatalf("dirty read in S1: got %+v", rDirty)
	}

	// S2 commits. S1 must still see 1000 (no non-repeatable read).
	if _, err := s2.Execute(`COMMIT;`); err != nil {
		t.Fatal(err)
	}
	rRep, err := s1.Execute(`SELECT balance FROM ledger WHERE id = 1;`)
	if err != nil || rRep.Rows[0][0].Int != 1000 {
		t.Fatalf("non-repeatable read in S1: got %+v", rRep)
	}

	// S1 tries to update row 1 -> must hit first-committer-wins write-write conflict!
	_, err = s1.Execute(`UPDATE ledger SET balance = 2000 WHERE id = 1;`)
	if !errors.Is(err, mvcc.ErrWriteConflict) {
		t.Fatalf("expected mvcc.ErrWriteConflict, got %v", err)
	}
}

func TestCrashRecoveryChaosWithTornWALBytes(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{SyncOnCommit: true})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := db.Execute(`CREATE TABLE budgets (id INT PRIMARY KEY, dept TEXT, amount INT);`); err != nil {
		t.Fatal(err)
	}
	r1, err := db.Execute(`INSERT INTO budgets VALUES (1, 'Schools', 500000), (2, 'Parks', 250000);`)
	if err != nil {
		t.Fatal(err)
	}
	v1 := r1.CommitVersion

	if _, err := db.Execute(`UPDATE budgets SET amount = 600000 WHERE id = 1;`); err != nil {
		t.Fatal(err)
	}

	// Start an uncommitted transaction that modifies row 2 and inserts row 3, then CRASH before COMMIT.
	sUncommitted := db.NewSession()
	if _, err := sUncommitted.Execute(`BEGIN;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sUncommitted.Execute(`UPDATE budgets SET amount = 999999 WHERE id = 2;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sUncommitted.Execute(`INSERT INTO budgets VALUES (3, 'GhostDept', 777777);`); err != nil {
		t.Fatal(err)
	}

	// Simulate abrupt power failure (no flush, no commit).
	_ = db.CloseWithoutFlush()

	// Append 23 bytes of torn garbage to the tail of chronosql.wal.
	walPath := filepath.Join(dir, "chronosql.wal")
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	torn := []byte{0x99, 0x00, 0x00, 0x00, 0xca, 0xfe, 0xba, 0xbe, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	if _, err := f.Write(torn); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// Reopen DB and verify full ARIES crash recovery.
	db2, err := Open(dir, Options{SyncOnCommit: true})
	if err != nil {
		t.Fatalf("reopen after crash failed: %v", err)
	}
	defer db2.Close()

	rep := db2.RecoveryReport()
	if rep.TruncatedBytes != int64(len(torn)) {
		t.Fatalf("expected %d truncated torn WAL bytes, got %d", len(torn), rep.TruncatedBytes)
	}
	if len(rep.UncommittedTxns) != 1 {
		t.Fatalf("expected 1 uncommitted txn rolled back, got %d", len(rep.UncommittedTxns))
	}

	// Committed rows (1=600000, 2=250000) must survive; uncommitted row 3 and dirty update on row 2 must be GONE.
	res, err := db2.Execute(`SELECT id, dept, amount FROM budgets ORDER BY id ASC;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 recovered rows, got %d: %+v", len(res.Rows), res.Rows)
	}
	if res.Rows[0][2].Int != 600000 || res.Rows[1][2].Int != 250000 {
		t.Fatalf("recovered row amounts wrong: %+v", res.Rows)
	}

	// Historical AS OF VERSION v1 must ALSO survive crash recovery!
	hist, err := db2.Execute(`SELECT amount FROM budgets AS OF VERSION ` + resVersionStr(v1) + ` WHERE id = 1;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist.Rows) != 1 || hist.Rows[0][0].Int != 500000 {
		t.Fatalf("time-travel AS OF VERSION %d after crash recovery failed: %+v", v1, hist.Rows)
	}
}

func TestAuditEdgeCasesAliasedWhereBoundsAggregatesAndNotNull(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{SyncOnCommit: false})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	mustExec := func(q string) *Result {
		t.Helper()
		res, err := db.Execute(q)
		if err != nil {
			t.Fatalf("SQL failed (%s): %v", q, err)
		}
		return res
	}

	mustExec(`CREATE TABLE items (id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL);`)
	mustExec(`INSERT INTO items VALUES (1, 'A', 10), (2, 'A', 20), (3, 'B', 30), (4, 'B', 40);`)

	// Unqualified WHERE column on aliased table must never be dropped across repeated runs.
	for i := 0; i < 20; i++ {
		res := mustExec(`SELECT i.id FROM items i WHERE grp = 'A' ORDER BY i.id ASC;`)
		if len(res.Rows) != 2 || res.Rows[0][0].Int != 1 || res.Rows[1][0].Int != 2 {
			t.Fatalf("aliased unqualified WHERE failed on iter %d: %+v", i, res.Rows)
		}
	}

	// Compound / contradictory index bounds and NULL equality.
	empty1 := mustExec(`SELECT id FROM items WHERE id > 3 AND id = 2;`)
	if len(empty1.Rows) != 0 {
		t.Fatalf("expected 0 rows for contradictory bounds, got %+v", empty1.Rows)
	}
	strict := mustExec(`SELECT id FROM items WHERE id > 2 AND id >= 2 ORDER BY id ASC;`)
	if len(strict.Rows) != 2 || strict.Rows[0][0].Int != 3 {
		t.Fatalf("expected strict >2 bound to hold, got %+v", strict.Rows)
	}
	nullEq := mustExec(`SELECT id FROM items WHERE id = NULL;`)
	if len(nullEq.Rows) != 0 {
		t.Fatalf("expected 0 rows for id = NULL, got %+v", nullEq.Rows)
	}

	// Aggregate argument validation (must error cleanly without panicking) and unary minus.
	for _, badSQL := range []string{
		`SELECT COUNT() FROM items;`,
		`SELECT SUM(*) FROM items;`,
		`SELECT AVG() FROM items;`,
		`SELECT *, COUNT(*) FROM items;`,
	} {
		if _, err := db.Execute(badSQL); err == nil {
			t.Fatalf("expected error for invalid aggregate query %q", badSQL)
		}
	}
	neg := mustExec(`SELECT -SUM(val) AS neg_total FROM items;`)
	if len(neg.Rows) != 1 || neg.Rows[0][0].Int != -100 {
		t.Fatalf("expected -100 from -SUM(val), got %+v", neg.Rows)
	}

	// UPDATE violating NOT NULL constraint must fail cleanly.
	if _, err := db.Execute(`UPDATE items SET grp = NULL WHERE id = 1;`); err == nil {
		t.Fatalf("expected NOT NULL constraint error on UPDATE")
	}
}
