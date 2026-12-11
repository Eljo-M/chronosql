package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALRecoveryAndTornTailTruncation(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "chronosql.wal")

	w, err := OpenWAL(walPath, false)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}

	// Txn 1: committed insert + update.
	if _, err := w.Append(1, RecBegin, nil); err != nil {
		t.Fatal(err)
	}
	p1 := EncodeMutationPayload(MutationPayload{TableName: "grants", RowID: 1, AfterImage: []byte("row1-v1")})
	if _, err := w.Append(1, RecInsert, p1); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(1, RecCommit, EncodeCommitPayload(10)); err != nil {
		t.Fatal(err)
	}

	// Checkpoint.
	if _, err := w.LogCheckpoint([]byte("ckpt-1")); err != nil {
		t.Fatal(err)
	}

	// Txn 2: uncommitted crash mid-flight (2 mutations, no COMMIT).
	if _, err := w.Append(2, RecBegin, nil); err != nil {
		t.Fatal(err)
	}
	p2 := EncodeMutationPayload(MutationPayload{TableName: "grants", RowID: 2, AfterImage: []byte("row2-uncommitted")})
	if _, err := w.Append(2, RecInsert, p2); err != nil {
		t.Fatal(err)
	}
	p3 := EncodeMutationPayload(MutationPayload{TableName: "grants", RowID: 1, BeforeImage: []byte("row1-v1"), AfterImage: []byte("row1-dirty")})
	if _, err := w.Append(2, RecUpdate, p3); err != nil {
		t.Fatal(err)
	}

	// Txn 3: explicitly aborted.
	if _, err := w.Append(3, RecBegin, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(3, RecAbort, nil); err != nil {
		t.Fatal(err)
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a power-loss crash leaving 19 torn/corrupted trailing bytes on disk.
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	tornBytes := []byte{0x44, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b}
	if _, err := f.Write(tornBytes); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// Reopen and run ARIES recovery.
	w2, err := OpenWAL(walPath, false)
	if err != nil {
		t.Fatalf("reopen wal: %v", err)
	}
	defer w2.Close()

	rep, err := w2.Recover()
	if err != nil {
		t.Fatalf("recover: %v", err)
	}

	if rep.TruncatedBytes != int64(len(tornBytes)) {
		t.Fatalf("expected %d truncated bytes, got %d", len(tornBytes), rep.TruncatedBytes)
	}
	if rep.ValidRecords != 9 {
		t.Fatalf("expected 9 valid records, got %d", rep.ValidRecords)
	}
	if rep.CommittedTxns[1] != 10 {
		t.Fatalf("expected txn 1 committed at version 10, got %+v", rep.CommittedTxns)
	}
	if !rep.UncommittedTxns[2] {
		t.Fatalf("expected txn 2 in uncommitted set, got %+v", rep.UncommittedTxns)
	}
	if !rep.AbortedTxns[3] {
		t.Fatalf("expected txn 3 in aborted set, got %+v", rep.AbortedTxns)
	}
	if len(rep.RedoRecords) != 1 || rep.RedoRecords[0].TxnID != 1 {
		t.Fatalf("expected 1 redo record for txn 1, got %d", len(rep.RedoRecords))
	}
	if len(rep.UndoRecords) != 2 {
		t.Fatalf("expected 2 undo records for txn 2, got %d", len(rep.UndoRecords))
	}
	// Undo records must be in reverse LSN order.
	if rep.UndoRecords[0].LSN <= rep.UndoRecords[1].LSN {
		t.Fatalf("expected reverse LSN undo order, got %d then %d", rep.UndoRecords[0].LSN, rep.UndoRecords[1].LSN)
	}

	// Verify we can cleanly append new records after torn-tail truncation.
	nextLSN, err := w2.Append(4, RecBegin, nil)
	if err != nil || nextLSN != rep.MaxLSN+1 {
		t.Fatalf("append after recovery failed: lsn=%d err=%v", nextLSN, err)
	}
}
