package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// RecordType identifies the operation logged in an ARIES-style WAL record.
type RecordType uint8

const (
	RecBegin RecordType = iota + 1
	RecInsert
	RecUpdate
	RecDelete
	RecCommit
	RecAbort
	RecCheckpoint
	RecCLR
)

func (rt RecordType) String() string {
	switch rt {
	case RecBegin:
		return "BEGIN"
	case RecInsert:
		return "INSERT"
	case RecUpdate:
		return "UPDATE"
	case RecDelete:
		return "DELETE"
	case RecCommit:
		return "COMMIT"
	case RecAbort:
		return "ABORT"
	case RecCheckpoint:
		return "CHECKPOINT"
	case RecCLR:
		return "CLR"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", rt)
	}
}

// Binary frame layout:
// [TotalLen:4][CRC32C:4][LSN:8][PrevLSN:8][TxnID:8][Type:1][Payload...]
// TotalLen = 4 (CRC) + 8 (LSN) + 8 (PrevLSN) + 8 (TxnID) + 1 (Type) + len(Payload) = 29 + len(Payload).
// CRC32C covers bytes from LSN through end of Payload.
const (
	recordBodyMinSize = 8 + 8 + 8 + 1             // LSN + PrevLSN + TxnID + Type = 25
	recordHeaderSize  = 4 + 4 + recordBodyMinSize // 33 bytes
)

// Record is a single WAL log entry.
type Record struct {
	LSN     uint64
	PrevLSN uint64
	TxnID   uint64
	Type    RecordType
	Payload []byte
}

// MutationPayload is the structured payload stored in INSERT/UPDATE/DELETE/CLR WAL records.
type MutationPayload struct {
	TableName     string
	RowID         uint64
	CommitVersion uint64
	BeforeImage   []byte
	AfterImage    []byte
}

// EncodeMutationPayload serializes a MutationPayload into binary bytes.
func EncodeMutationPayload(m MutationPayload) []byte {
	var buf bytes.Buffer
	var b2 [2]byte
	var b4 [4]byte
	var b8 [8]byte

	binary.LittleEndian.PutUint16(b2[:], uint16(len(m.TableName)))
	buf.Write(b2[:])
	buf.WriteString(m.TableName)

	binary.LittleEndian.PutUint64(b8[:], m.RowID)
	buf.Write(b8[:])

	binary.LittleEndian.PutUint64(b8[:], m.CommitVersion)
	buf.Write(b8[:])

	binary.LittleEndian.PutUint32(b4[:], uint32(len(m.BeforeImage)))
	buf.Write(b4[:])
	buf.Write(m.BeforeImage)

	binary.LittleEndian.PutUint32(b4[:], uint32(len(m.AfterImage)))
	buf.Write(b4[:])
	buf.Write(m.AfterImage)

	return buf.Bytes()
}

// DecodeMutationPayload deserializes a MutationPayload from binary bytes.
func DecodeMutationPayload(data []byte) (MutationPayload, error) {
	var m MutationPayload
	off := 0
	if off+2 > len(data) {
		return m, errors.New("truncated table name length")
	}
	tlen := int(binary.LittleEndian.Uint16(data[off : off+2]))
	off += 2
	if off+tlen+16 > len(data) {
		return m, errors.New("truncated mutation header")
	}
	m.TableName = string(data[off : off+tlen])
	off += tlen

	m.RowID = binary.LittleEndian.Uint64(data[off : off+8])
	off += 8
	m.CommitVersion = binary.LittleEndian.Uint64(data[off : off+8])
	off += 8

	if off+4 > len(data) {
		return m, errors.New("truncated before-image length")
	}
	blen := int(binary.LittleEndian.Uint32(data[off : off+4]))
	off += 4
	if off+blen > len(data) {
		return m, errors.New("truncated before-image payload")
	}
	if blen > 0 {
		m.BeforeImage = make([]byte, blen)
		copy(m.BeforeImage, data[off:off+blen])
		off += blen
	}

	if off+4 > len(data) {
		return m, errors.New("truncated after-image length")
	}
	alen := int(binary.LittleEndian.Uint32(data[off : off+4]))
	off += 4
	if off+alen > len(data) {
		return m, errors.New("truncated after-image payload")
	}
	if alen > 0 {
		m.AfterImage = make([]byte, alen)
		copy(m.AfterImage, data[off:off+alen])
	}
	return m, nil
}

// EncodeCommitPayload encodes a commit version into an 8-byte commit payload.
func EncodeCommitPayload(commitVersion uint64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], commitVersion)
	return b[:]
}

// DecodeCommitPayload decodes an 8-byte commit payload.
func DecodeCommitPayload(data []byte) uint64 {
	if len(data) < 8 {
		return 0
	}
	return binary.LittleEndian.Uint64(data[:8])
}

// RecoveryReport summarizes the ARIES-style 3-phase crash recovery pass.
type RecoveryReport struct {
	ValidRecords      int
	TruncatedBytes    int64
	LastCheckpointLSN uint64
	CommittedTxns     map[uint64]uint64 // TxnID -> CommitVersion
	AbortedTxns       map[uint64]bool
	UncommittedTxns   map[uint64]bool
	RedoRecords       []*Record
	UndoRecords       []*Record // ordered reverse-LSN for ARIES undo phase
	MaxLSN            uint64
	MaxTxnID          uint64
	MaxCommitVersion  uint64
}

// WALManager manages a CRC32C-protected append-only Write-Ahead Log file.
type WALManager struct {
	mu           sync.Mutex
	file         *os.File
	path         string
	nextLSN      uint64
	flushedLSN   uint64
	txnLastLSN   map[uint64]uint64
	syncOnCommit bool
}

// OpenWAL opens or creates a WAL file at path.
func OpenWAL(path string, syncOnCommit bool) (*WALManager, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("open wal %s: %w", path, err)
	}
	return &WALManager{
		file:         f,
		path:         path,
		nextLSN:      1,
		txnLastLSN:   make(map[uint64]uint64),
		syncOnCommit: syncOnCommit,
	}, nil
}

func encodeRecord(r *Record) []byte {
	bodyLen := recordBodyMinSize + len(r.Payload)
	totalLen := 4 + bodyLen
	buf := make([]byte, 4+totalLen)

	binary.LittleEndian.PutUint32(buf[0:4], uint32(totalLen))
	binary.LittleEndian.PutUint64(buf[8:16], r.LSN)
	binary.LittleEndian.PutUint64(buf[16:24], r.PrevLSN)
	binary.LittleEndian.PutUint64(buf[24:32], r.TxnID)
	buf[32] = byte(r.Type)
	copy(buf[33:], r.Payload)

	checksum := crc32.Checksum(buf[8:], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[4:8], checksum)
	return buf
}

// Append writes a new WAL record, automatically assigning LSN and chaining PrevLSN per transaction.
func (w *WALManager) Append(txnID uint64, recType RecordType, payload []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	lsn := w.nextLSN
	w.nextLSN++

	prev := w.txnLastLSN[txnID]
	rec := &Record{
		LSN:     lsn,
		PrevLSN: prev,
		TxnID:   txnID,
		Type:    recType,
		Payload: payload,
	}
	frame := encodeRecord(rec)

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return 0, err
	}
	if _, err := w.file.Write(frame); err != nil {
		return 0, fmt.Errorf("wal write lsn %d: %w", lsn, err)
	}

	if recType == RecCommit || recType == RecAbort {
		delete(w.txnLastLSN, txnID)
	} else if txnID != 0 {
		w.txnLastLSN[txnID] = lsn
	}

	if w.syncOnCommit && (recType == RecCommit || recType == RecCheckpoint) {
		if err := w.file.Sync(); err != nil {
			return 0, fmt.Errorf("wal sync lsn %d: %w", lsn, err)
		}
		w.flushedLSN = lsn
	}

	return lsn, nil
}

// Flush fsyncs the WAL file to durable storage.
func (w *WALManager) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.file.Sync(); err != nil {
		return err
	}
	if w.nextLSN > 0 {
		w.flushedLSN = w.nextLSN - 1
	}
	return nil
}

// LogCheckpoint appends a checkpoint record and flushes the WAL.
func (w *WALManager) LogCheckpoint(payload []byte) (uint64, error) {
	lsn, err := w.Append(0, RecCheckpoint, payload)
	if err != nil {
		return 0, err
	}
	if err := w.Flush(); err != nil {
		return 0, err
	}
	return lsn, nil
}

// CurrentLSN returns the most recently assigned LSN.
func (w *WALManager) CurrentLSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.nextLSN <= 1 {
		return 0
	}
	return w.nextLSN - 1
}

// Recover reads the WAL from offset 0, validates every CRC32C checksum, truncates any
// torn or corrupted tail left by a crash, and returns an ARIES-style RecoveryReport
// separating committed redo records from uncommitted undo records.
func (w *WALManager) Recover() (*RecoveryReport, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	info, err := w.file.Stat()
	if err != nil {
		return nil, err
	}
	fileSize := info.Size()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}

	report := &RecoveryReport{
		CommittedTxns:   make(map[uint64]uint64),
		AbortedTxns:     make(map[uint64]bool),
		UncommittedTxns: make(map[uint64]bool),
	}

	var allRecords []*Record
	var validOffset int64

	for validOffset < fileSize {
		var lenBuf [4]byte
		n, err := w.file.ReadAt(lenBuf[:], validOffset)
		if err != nil || n < 4 {
			// Torn length header at tail.
			break
		}
		totalLen := int64(binary.LittleEndian.Uint32(lenBuf[:]))
		if totalLen < int64(4+recordBodyMinSize) || validOffset+4+totalLen > fileSize {
			// Torn payload or bogus length at tail.
			break
		}

		frame := make([]byte, totalLen)
		n, err = w.file.ReadAt(frame, validOffset+4)
		if err != nil || int64(n) < totalLen {
			break
		}

		storedCRC := binary.LittleEndian.Uint32(frame[0:4])
		computedCRC := crc32.Checksum(frame[4:], castagnoliTable)
		if storedCRC != computedCRC {
			// Corrupted or half-flushed tail record; truncate here.
			break
		}

		rec := &Record{
			LSN:     binary.LittleEndian.Uint64(frame[4:12]),
			PrevLSN: binary.LittleEndian.Uint64(frame[12:20]),
			TxnID:   binary.LittleEndian.Uint64(frame[20:28]),
			Type:    RecordType(frame[28]),
		}
		if len(frame) > 29 {
			rec.Payload = make([]byte, len(frame)-29)
			copy(rec.Payload, frame[29:])
		}

		allRecords = append(allRecords, rec)
		validOffset += 4 + totalLen
	}

	if validOffset < fileSize {
		report.TruncatedBytes = fileSize - validOffset
		if err := w.file.Truncate(validOffset); err != nil {
			return nil, fmt.Errorf("truncate torn wal tail: %w", err)
		}
		_ = w.file.Sync()
	}

	report.ValidRecords = len(allRecords)

	// ARIES Phase 1: Analysis - classify transactions as committed, aborted, or active (uncommitted).
	active := make(map[uint64]bool)
	for _, r := range allRecords {
		if r.LSN > report.MaxLSN {
			report.MaxLSN = r.LSN
		}
		if r.TxnID > report.MaxTxnID {
			report.MaxTxnID = r.TxnID
		}
		switch r.Type {
		case RecBegin:
			active[r.TxnID] = true
		case RecCommit:
			delete(active, r.TxnID)
			cv := DecodeCommitPayload(r.Payload)
			report.CommittedTxns[r.TxnID] = cv
			if cv > report.MaxCommitVersion {
				report.MaxCommitVersion = cv
			}
		case RecAbort:
			delete(active, r.TxnID)
			report.AbortedTxns[r.TxnID] = true
		case RecCheckpoint:
			report.LastCheckpointLSN = r.LSN
		case RecInsert, RecUpdate, RecDelete:
			if r.TxnID != 0 {
				if _, committed := report.CommittedTxns[r.TxnID]; !committed && !report.AbortedTxns[r.TxnID] {
					active[r.TxnID] = true
				}
			}
		}
	}

	for txnID := range active {
		report.UncommittedTxns[txnID] = true
	}

	// ARIES Phase 2: Redo list - all mutation records from committed transactions in forward LSN order.
	for _, r := range allRecords {
		if r.Type == RecInsert || r.Type == RecUpdate || r.Type == RecDelete {
			if _, ok := report.CommittedTxns[r.TxnID]; ok {
				report.RedoRecords = append(report.RedoRecords, r)
			}
		}
	}

	// ARIES Phase 3: Undo list - all mutation records from uncommitted transactions in reverse LSN order.
	for i := len(allRecords) - 1; i >= 0; i-- {
		r := allRecords[i]
		if r.Type == RecInsert || r.Type == RecUpdate || r.Type == RecDelete {
			if report.UncommittedTxns[r.TxnID] {
				report.UndoRecords = append(report.UndoRecords, r)
			}
		}
	}

	w.nextLSN = report.MaxLSN + 1
	w.flushedLSN = report.MaxLSN
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return nil, err
	}

	return report, nil
}

// Close flushes and closes the WAL file.
func (w *WALManager) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	_ = w.file.Sync()
	err := w.file.Close()
	w.file = nil
	return err
}
