package mvcc

import (
	"errors"
	"fmt"
	"sync"

	"github.com/Eljo-M/chronosql/internal/storage"
	"github.com/Eljo-M/chronosql/internal/types"
)

var (
	ErrWriteConflict = errors.New("mvcc write-write conflict: serialization failure (first-committer-wins)")
	ErrTxnNotActive  = errors.New("transaction is not active")
	ErrRowNotFound   = errors.New("row not found in version chain")
)

// TxnState represents the lifecycle state of an MVCC transaction.
type TxnState uint8

const (
	TxnActive TxnState = iota
	TxnCommitted
	TxnAborted
)

// Snapshot defines the exact visibility horizon for a transaction or time-travel query.
type Snapshot struct {
	TxnID       uint64 // 0 for historical AS OF VERSION queries
	ReadVersion uint64
	ActiveTxns  map[uint64]bool
}

type undoOpKind uint8

const (
	undoInsert undoOpKind = iota
	undoUpdate
	undoDelete
)

type undoEntry struct {
	kind  undoOpKind
	table string
	rowID uint64
	node  *VersionNode // newly created node (for insert/update)
	prev  *VersionNode // previous head whose Xmax was set (for update/delete)
}

// Txn represents an active or completed MVCC transaction.
type Txn struct {
	ID            uint64
	State         TxnState
	Snapshot      Snapshot
	CommitVersion uint64
	WriteCount    int
	undoLog       []undoEntry
}

// VersionNode is a single immutable tuple version in a row's MVCC version chain.
type VersionNode struct {
	RowID uint64
	Xmin  uint64 // creating TxnID
	Xmax  uint64 // deleting/updating TxnID (0 if live)
	Row   types.Row
	RID   storage.RID
	Prev  *VersionNode
}

// TableVersions holds all row version chains for a single table.
type TableVersions struct {
	mu     sync.RWMutex
	chains map[uint64]*VersionNode
	order  []uint64 // deterministic insertion order of RowIDs for scans
}

func newTableVersions() *TableVersions {
	return &TableVersions{
		chains: make(map[uint64]*VersionNode),
	}
}

// Manager coordinates MVCC transactions, Snapshot Isolation visibility,
// first-committer-wins conflict detection, time-travel snapshots, and vacuuming.
type Manager struct {
	mu            sync.RWMutex
	nextTxnID     uint64
	commitVersion uint64
	activeTxns    map[uint64]*Txn
	txnState      map[uint64]TxnState
	txnCommitVer  map[uint64]uint64
	tables        map[string]*TableVersions
	nextRowID     map[string]uint64
}

// NewManager creates an initialized MVCC manager.
func NewManager() *Manager {
	return &Manager{
		nextTxnID:    1,
		activeTxns:   make(map[uint64]*Txn),
		txnState:     make(map[uint64]TxnState),
		txnCommitVer: make(map[uint64]uint64),
		tables:       make(map[string]*TableVersions),
		nextRowID:    make(map[string]uint64),
	}
}

// RestoreCounters sets the next TxnID and current commitVersion after crash recovery.
func (m *Manager) RestoreCounters(maxTxnID, maxCommitVersion uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if maxTxnID >= m.nextTxnID {
		m.nextTxnID = maxTxnID + 1
	}
	if maxCommitVersion > m.commitVersion {
		m.commitVersion = maxCommitVersion
	}
}

// RegisterCommittedTxn records a recovered committed transaction's commit version.
func (m *Manager) RegisterCommittedTxn(txnID, commitVer uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.txnState[txnID] = TxnCommitted
	m.txnCommitVer[txnID] = commitVer
	if txnID >= m.nextTxnID {
		m.nextTxnID = txnID + 1
	}
	if commitVer > m.commitVersion {
		m.commitVersion = commitVer
	}
}

// EnsureTable initializes version tracking for tableName if not already present.
func (m *Manager) EnsureTable(tableName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.tables[tableName]; !ok {
		m.tables[tableName] = newTableVersions()
	}
	if _, ok := m.nextRowID[tableName]; !ok {
		m.nextRowID[tableName] = 1
	}
}

func (m *Manager) getTable(tableName string) *TableVersions {
	m.mu.RLock()
	tv := m.tables[tableName]
	m.mu.RUnlock()
	if tv != nil {
		return tv
	}
	m.EnsureTable(tableName)
	m.mu.RLock()
	tv = m.tables[tableName]
	m.mu.RUnlock()
	return tv
}

// NextRowID allocates a monotonically increasing RowID for tableName.
func (m *Manager) NextRowID(tableName string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.nextRowID[tableName]; !ok {
		m.nextRowID[tableName] = 1
	}
	id := m.nextRowID[tableName]
	m.nextRowID[tableName]++
	return id
}

// AdvanceRowID ensures the RowID generator for tableName is strictly above rowID.
func (m *Manager) AdvanceRowID(tableName string, rowID uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rowID >= m.nextRowID[tableName] {
		m.nextRowID[tableName] = rowID + 1
	}
}

// CurrentVersion returns the latest committed global database version.
func (m *Manager) CurrentVersion() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.commitVersion
}

// Begin starts a new Snapshot Isolation transaction.
func (m *Manager) Begin() *Txn {
	m.mu.Lock()
	defer m.mu.Unlock()

	id := m.nextTxnID
	m.nextTxnID++

	activeSnap := make(map[uint64]bool, len(m.activeTxns))
	for aid := range m.activeTxns {
		activeSnap[aid] = true
	}

	tx := &Txn{
		ID:    id,
		State: TxnActive,
		Snapshot: Snapshot{
			TxnID:       id,
			ReadVersion: m.commitVersion,
			ActiveTxns:  activeSnap,
		},
	}
	m.activeTxns[id] = tx
	m.txnState[id] = TxnActive
	return tx
}

// SnapshotAt returns a read-only historical Snapshot for `AS OF VERSION N` time-travel queries.
func (m *Manager) SnapshotAt(version uint64) Snapshot {
	return Snapshot{
		TxnID:       0,
		ReadVersion: version,
	}
}

// Commit commits an active transaction, publishing all its writes atomically at a new commit version.
func (m *Manager) Commit(tx *Txn) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if tx == nil || tx.State != TxnActive {
		return 0, ErrTxnNotActive
	}

	var cv uint64
	if tx.WriteCount > 0 {
		m.commitVersion++
		cv = m.commitVersion
	} else {
		cv = m.commitVersion
	}

	tx.State = TxnCommitted
	tx.CommitVersion = cv
	tx.undoLog = nil
	m.txnState[tx.ID] = TxnCommitted
	m.txnCommitVer[tx.ID] = cv
	delete(m.activeTxns, tx.ID)
	return cv, nil
}

// Abort rolls back all uncommitted writes made by tx in reverse order and marks tx aborted.
func (m *Manager) Abort(tx *Txn) error {
	if tx == nil {
		return ErrTxnNotActive
	}

	m.mu.Lock()
	if tx.State != TxnActive {
		m.mu.Unlock()
		return ErrTxnNotActive
	}
	undo := tx.undoLog
	tx.undoLog = nil
	tx.State = TxnAborted
	m.txnState[tx.ID] = TxnAborted
	delete(m.activeTxns, tx.ID)
	m.mu.Unlock()

	// Unwind version chain modifications in reverse order.
	for i := len(undo) - 1; i >= 0; i-- {
		u := undo[i]
		tv := m.getTable(u.table)
		tv.mu.Lock()
		switch u.kind {
		case undoInsert:
			if tv.chains[u.rowID] == u.node {
				if u.node.Prev == nil {
					delete(tv.chains, u.rowID)
				} else {
					tv.chains[u.rowID] = u.node.Prev
				}
			}
		case undoUpdate:
			if tv.chains[u.rowID] == u.node {
				tv.chains[u.rowID] = u.prev
			}
			if u.prev != nil && u.prev.Xmax == tx.ID {
				u.prev.Xmax = 0
			}
		case undoDelete:
			if u.prev != nil && u.prev.Xmax == tx.ID {
				u.prev.Xmax = 0
			}
		}
		tv.mu.Unlock()
	}
	return nil
}

// isVisibleLocked checks whether version v is visible to snap. Caller must hold m.mu.RLock().
func (m *Manager) isVisibleLocked(v *VersionNode, snap Snapshot) bool {
	if v == nil {
		return false
	}
	if snap.TxnID == 0 {
		// Historical AS OF VERSION N query: only committed versions with commitVer <= N.
		if m.txnState[v.Xmin] != TxnCommitted {
			return false
		}
		if m.txnCommitVer[v.Xmin] > snap.ReadVersion {
			return false
		}
		if v.Xmax == 0 {
			return true
		}
		if m.txnState[v.Xmax] != TxnCommitted {
			return true
		}
		return m.txnCommitVer[v.Xmax] > snap.ReadVersion
	}

	// Live Snapshot Isolation visibility rules:
	// 1. Creator visibility (Xmin).
	xminVisible := false
	if v.Xmin == snap.TxnID {
		xminVisible = true
	} else if m.txnState[v.Xmin] == TxnCommitted &&
		m.txnCommitVer[v.Xmin] <= snap.ReadVersion &&
		!snap.ActiveTxns[v.Xmin] {
		xminVisible = true
	}
	if !xminVisible {
		return false
	}

	// 2. Deleter/Updater visibility (Xmax).
	if v.Xmax == 0 {
		return true
	}
	if v.Xmax == snap.TxnID {
		return false
	}
	if m.txnState[v.Xmax] != TxnCommitted {
		return true
	}
	if snap.ActiveTxns[v.Xmax] {
		return true
	}
	return m.txnCommitVer[v.Xmax] > snap.ReadVersion
}

// Insert inserts a new version node for rowID under transaction tx.
func (m *Manager) Insert(tx *Txn, tableName string, rowID uint64, row types.Row, rid storage.RID) error {
	if tx == nil || tx.State != TxnActive {
		return ErrTxnNotActive
	}
	tv := m.getTable(tableName)
	tv.mu.Lock()
	defer tv.mu.Unlock()

	node := &VersionNode{
		RowID: rowID,
		Xmin:  tx.ID,
		Xmax:  0,
		Row:   row.Clone(),
		RID:   rid,
		Prev:  tv.chains[rowID],
	}
	if _, exists := tv.chains[rowID]; !exists {
		tv.order = append(tv.order, rowID)
	}
	tv.chains[rowID] = node
	tx.WriteCount++
	tx.undoLog = append(tx.undoLog, undoEntry{
		kind:  undoInsert,
		table: tableName,
		rowID: rowID,
		node:  node,
	})
	return nil
}

// ReplayInsert applies a committed insert directly during crash recovery.
func (m *Manager) ReplayInsert(txnID uint64, tableName string, rowID uint64, row types.Row, rid storage.RID) {
	tv := m.getTable(tableName)
	tv.mu.Lock()
	defer tv.mu.Unlock()
	node := &VersionNode{
		RowID: rowID,
		Xmin:  txnID,
		Xmax:  0,
		Row:   row.Clone(),
		RID:   rid,
		Prev:  tv.chains[rowID],
	}
	if _, exists := tv.chains[rowID]; !exists {
		tv.order = append(tv.order, rowID)
	}
	tv.chains[rowID] = node
	m.AdvanceRowID(tableName, rowID)
}

// ReplayUpdate applies a committed update directly during crash recovery.
func (m *Manager) ReplayUpdate(txnID uint64, tableName string, rowID uint64, row types.Row, rid storage.RID) {
	tv := m.getTable(tableName)
	tv.mu.Lock()
	defer tv.mu.Unlock()
	prev := tv.chains[rowID]
	if prev != nil {
		prev.Xmax = txnID
	} else {
		tv.order = append(tv.order, rowID)
	}
	node := &VersionNode{
		RowID: rowID,
		Xmin:  txnID,
		Xmax:  0,
		Row:   row.Clone(),
		RID:   rid,
		Prev:  prev,
	}
	tv.chains[rowID] = node
	m.AdvanceRowID(tableName, rowID)
}

// ReplayDelete applies a committed delete directly during crash recovery.
func (m *Manager) ReplayDelete(txnID uint64, tableName string, rowID uint64) {
	tv := m.getTable(tableName)
	tv.mu.Lock()
	defer tv.mu.Unlock()
	if prev := tv.chains[rowID]; prev != nil {
		prev.Xmax = txnID
	}
}

// checkWriteConflictLocked enforces First-Committer-Wins Snapshot Isolation on head.
// Caller must hold m.mu.RLock() and tv.mu.Lock().
func (m *Manager) checkWriteConflictLocked(tx *Txn, head *VersionNode) error {
	if head == nil {
		return ErrRowNotFound
	}
	// If another transaction already locked/deleted/updated this head version:
	if head.Xmax != 0 && head.Xmax != tx.ID {
		st := m.txnState[head.Xmax]
		if st == TxnActive || st == TxnCommitted {
			return fmt.Errorf("%w: row %d modified by txn %d", ErrWriteConflict, head.RowID, head.Xmax)
		}
	}
	// If head itself was created by a concurrent transaction after tx's snapshot:
	if head.Xmin != tx.ID {
		st := m.txnState[head.Xmin]
		if st == TxnActive {
			return fmt.Errorf("%w: row %d created by concurrent active txn %d", ErrWriteConflict, head.RowID, head.Xmin)
		}
		if st == TxnCommitted {
			if m.txnCommitVer[head.Xmin] > tx.Snapshot.ReadVersion || tx.Snapshot.ActiveTxns[head.Xmin] {
				return fmt.Errorf("%w: row %d committed by txn %d after snapshot v%d",
					ErrWriteConflict, head.RowID, head.Xmin, tx.Snapshot.ReadVersion)
			}
		}
	}
	return nil
}

// Update creates a new version of rowID under tx, enforcing first-committer-wins conflict detection.
// Returns the previous visible Row (before-image for WAL logging).
func (m *Manager) Update(tx *Txn, tableName string, rowID uint64, newRow types.Row, newRID storage.RID) (types.Row, error) {
	if tx == nil || tx.State != TxnActive {
		return nil, ErrTxnNotActive
	}
	tv := m.getTable(tableName)
	tv.mu.Lock()
	defer tv.mu.Unlock()

	m.mu.RLock()
	head := tv.chains[rowID]
	if err := m.checkWriteConflictLocked(tx, head); err != nil {
		m.mu.RUnlock()
		return nil, err
	}
	if !m.isVisibleLocked(head, tx.Snapshot) {
		m.mu.RUnlock()
		return nil, ErrRowNotFound
	}
	m.mu.RUnlock()

	before := head.Row.Clone()
	head.Xmax = tx.ID
	node := &VersionNode{
		RowID: rowID,
		Xmin:  tx.ID,
		Xmax:  0,
		Row:   newRow.Clone(),
		RID:   newRID,
		Prev:  head,
	}
	tv.chains[rowID] = node
	tx.WriteCount++
	tx.undoLog = append(tx.undoLog, undoEntry{
		kind:  undoUpdate,
		table: tableName,
		rowID: rowID,
		node:  node,
		prev:  head,
	})
	return before, nil
}

// Delete marks rowID deleted under tx, enforcing first-committer-wins conflict detection.
// Returns the deleted Row (before-image for WAL logging).
func (m *Manager) Delete(tx *Txn, tableName string, rowID uint64) (types.Row, error) {
	if tx == nil || tx.State != TxnActive {
		return nil, ErrTxnNotActive
	}
	tv := m.getTable(tableName)
	tv.mu.Lock()
	defer tv.mu.Unlock()

	m.mu.RLock()
	head := tv.chains[rowID]
	if err := m.checkWriteConflictLocked(tx, head); err != nil {
		m.mu.RUnlock()
		return nil, err
	}
	if !m.isVisibleLocked(head, tx.Snapshot) {
		m.mu.RUnlock()
		return nil, ErrRowNotFound
	}
	m.mu.RUnlock()

	before := head.Row.Clone()
	head.Xmax = tx.ID
	tx.WriteCount++
	tx.undoLog = append(tx.undoLog, undoEntry{
		kind:  undoDelete,
		table: tableName,
		rowID: rowID,
		prev:  head,
	})
	return before, nil
}

// VisibleRow pairs a RowID with its visible tuple data.
type VisibleRow struct {
	RowID uint64
	Row   types.Row
	RID   storage.RID
}

// GetVisibleRow returns the version of rowID visible to snap, or false if none is visible.
func (m *Manager) GetVisibleRow(tableName string, rowID uint64, snap Snapshot) (VisibleRow, bool) {
	tv := m.getTable(tableName)
	tv.mu.RLock()
	defer tv.mu.RUnlock()

	head := tv.chains[rowID]
	m.mu.RLock()
	defer m.mu.RUnlock()
	for cur := head; cur != nil; cur = cur.Prev {
		if m.isVisibleLocked(cur, snap) {
			return VisibleRow{RowID: cur.RowID, Row: cur.Row.Clone(), RID: cur.RID}, true
		}
	}
	return VisibleRow{}, false
}

// ScanTable returns all rows in tableName visible to snap.
// Readers never block writers and writers never block readers.
func (m *Manager) ScanTable(tableName string, snap Snapshot) []VisibleRow {
	tv := m.getTable(tableName)
	tv.mu.RLock()
	defer tv.mu.RUnlock()

	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]VisibleRow, 0, len(tv.order))
	for _, rid := range tv.order {
		head, ok := tv.chains[rid]
		if !ok || head == nil {
			continue
		}
		for cur := head; cur != nil; cur = cur.Prev {
			if m.isVisibleLocked(cur, snap) {
				out = append(out, VisibleRow{RowID: cur.RowID, Row: cur.Row.Clone(), RID: cur.RID})
				break
			}
		}
	}
	return out
}

// Vacuum reclaims obsolete MVCC versions strictly older than both all active snapshots
// and minRetainVersion (pass 0 to reclaim everything older than the oldest active snapshot).
func (m *Manager) Vacuum(minRetainVersion uint64) int {
	m.mu.RLock()
	horizon := m.commitVersion
	for _, tx := range m.activeTxns {
		if tx.Snapshot.ReadVersion < horizon {
			horizon = tx.Snapshot.ReadVersion
		}
	}
	if minRetainVersion > 0 && minRetainVersion < horizon {
		horizon = minRetainVersion
	}
	tableNames := make([]string, 0, len(m.tables))
	for name := range m.tables {
		tableNames = append(tableNames, name)
	}
	m.mu.RUnlock()

	reclaimed := 0
	for _, name := range tableNames {
		tv := m.getTable(name)
		tv.mu.Lock()
		m.mu.RLock()
		deletedAny := false
		for rowID, head := range tv.chains {
			var newHead *VersionNode
			var tail *VersionNode
			for cur := head; cur != nil; {
				next := cur.Prev
				dead := false
				if m.txnState[cur.Xmin] == TxnAborted {
					dead = true
				} else if cur.Xmax != 0 && m.txnState[cur.Xmax] == TxnCommitted && m.txnCommitVer[cur.Xmax] < horizon {
					dead = true
				}
				if dead {
					reclaimed++
					cur = next
					continue
				}
				// Preserve live VersionNode pointer identity so active undo logs remain valid.
				cur.Prev = nil
				if newHead == nil {
					newHead = cur
					tail = cur
				} else {
					tail.Prev = cur
					tail = cur
				}
				cur = next
			}
			if newHead == nil {
				delete(tv.chains, rowID)
				deletedAny = true
			} else {
				tv.chains[rowID] = newHead
			}
		}
		if deletedAny {
			compacted := tv.order[:0]
			for _, rid := range tv.order {
				if _, ok := tv.chains[rid]; ok {
					compacted = append(compacted, rid)
				}
			}
			tv.order = compacted
		}
		m.mu.RUnlock()
		tv.mu.Unlock()
	}
	return reclaimed
}
