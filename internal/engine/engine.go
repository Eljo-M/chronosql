package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/Eljo-M/chronosql/internal/mvcc"
	"github.com/Eljo-M/chronosql/internal/optimizer"
	"github.com/Eljo-M/chronosql/internal/sql"
	"github.com/Eljo-M/chronosql/internal/storage"
	"github.com/Eljo-M/chronosql/internal/types"
	"github.com/Eljo-M/chronosql/internal/wal"
)

// Options configures a ChronoSQL database instance.
type Options struct {
	BufferPoolSize int  // number of 4 KB frames (default 2048 = 8 MB)
	LRUK           int  // LRU-K parameter (default 2)
	SyncOnCommit   bool // fsync WAL on every COMMIT (default true)
}

func defaultOptions(o Options) Options {
	if o.BufferPoolSize <= 0 {
		o.BufferPoolSize = 2048
	}
	if o.LRUK <= 0 {
		o.LRUK = 2
	}
	return o
}

// Result represents the output of executing a SQL statement.
type Result struct {
	Columns       []string
	Rows          [][]types.Value
	RowsAffected  int
	CommitVersion uint64
	Message       string
}

// DBStats summarizes runtime engine metrics.
type DBStats struct {
	CurrentVersion uint64
	Tables         int
	DiskPages      uint32
	DiskReads      uint64
	DiskWrites     uint64
	BufferPool     storage.BufferPoolStats
	CurrentLSN     uint64
}

// DB is the top-level ChronoSQL transactional database engine.
type DB struct {
	mu       sync.RWMutex
	dir      string
	opts     Options
	disk     *storage.DiskManager
	bpm      *storage.BufferPoolManager
	wal      *wal.WALManager
	mvcc     *mvcc.Manager
	tables   map[string]*liveTable
	optCfg   optimizer.Config
	recovery *wal.RecoveryReport
	defSess  *Session
}

// Session represents a client connection with optional explicit transaction state.
type Session struct {
	mu sync.Mutex
	db *DB
	tx *mvcc.Txn
}

// Open opens or initializes a ChronoSQL database in dir, running ARIES-style WAL recovery.
func Open(dir string, opts Options) (*DB, error) {
	opts = defaultOptions(opts)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}

	dm, err := storage.OpenDiskManager(filepath.Join(dir, "chronosql.db"))
	if err != nil {
		return nil, err
	}
	bpm := storage.NewBufferPoolManager(dm, opts.BufferPoolSize, opts.LRUK)
	wm, err := wal.OpenWAL(filepath.Join(dir, "chronosql.wal"), opts.SyncOnCommit)
	if err != nil {
		_ = dm.Close()
		return nil, err
	}

	db := &DB{
		dir:    dir,
		opts:   opts,
		disk:   dm,
		bpm:    bpm,
		wal:    wm,
		mvcc:   mvcc.NewManager(),
		tables: make(map[string]*liveTable),
	}

	// Load catalog schemas and B+Tree roots.
	cat, err := loadCatalog(dir)
	if err != nil {
		_ = wm.Close()
		_ = dm.Close()
		return nil, fmt.Errorf("load catalog: %w", err)
	}
	for _, tm := range cat.Tables {
		lt := newLiveTable(tm)
		for _, im := range tm.Indexes {
			tree, err := storage.OpenBPlusTree(bpm, im.RootPageID)
			if err != nil {
				// Re-initialize index tree if root was not flushed before crash; WAL redo will populate it.
				tree, err = storage.NewBPlusTree(bpm)
				if err != nil {
					_ = wm.Close()
					_ = dm.Close()
					return nil, err
				}
				im.RootPageID = tree.RootPageID()
			}
			li := &liveIndex{meta: im, tree: tree}
			lt.indexes[strings.ToLower(im.Name)] = li
			lt.indexesByCol[strings.ToLower(im.ColumnName)] = li
		}
		key := strings.ToLower(tm.Name)
		db.tables[key] = lt
		db.mvcc.EnsureTable(key)
	}

	// Run ARIES-style crash recovery (Analysis -> Redo committed -> Undo uncommitted + torn-tail truncation).
	rep, err := wm.Recover()
	if err != nil {
		_ = wm.Close()
		_ = dm.Close()
		return nil, fmt.Errorf("wal recovery: %w", err)
	}
	db.recovery = rep

	if err := db.applyRecovery(rep); err != nil {
		_ = wm.Close()
		_ = dm.Close()
		return nil, fmt.Errorf("apply recovery: %w", err)
	}

	db.defSess = db.NewSession()
	return db, nil
}

func (db *DB) applyRecovery(rep *wal.RecoveryReport) error {
	// Register all committed transaction versions so Snapshot Isolation and AS OF VERSION N work identically.
	for txnID, cv := range rep.CommittedTxns {
		db.mvcc.RegisterCommittedTxn(txnID, cv)
	}
	db.mvcc.RestoreCounters(rep.MaxTxnID, rep.MaxCommitVersion)

	// Phase 2: Redo committed mutations in forward LSN order.
	for _, rec := range rep.RedoRecords {
		mp, err := wal.DecodeMutationPayload(rec.Payload)
		if err != nil {
			continue
		}
		tname := strings.ToLower(mp.TableName)
		lt, ok := db.tables[tname]
		if !ok {
			continue
		}
		switch rec.Type {
		case wal.RecInsert:
			row, err := types.DecodeRow(mp.AfterImage)
			if err != nil {
				continue
			}
			db.mvcc.ReplayInsert(rec.TxnID, tname, mp.RowID, row, storage.RID{})
			lt.updateStatsOnInsert(row)
			db.indexRowLocked(lt, mp.RowID, row, storage.RID{})
		case wal.RecUpdate:
			row, err := types.DecodeRow(mp.AfterImage)
			if err != nil {
				continue
			}
			db.mvcc.ReplayUpdate(rec.TxnID, tname, mp.RowID, row, storage.RID{})
			db.indexRowLocked(lt, mp.RowID, row, storage.RID{})
		case wal.RecDelete:
			db.mvcc.ReplayDelete(rec.TxnID, tname, mp.RowID)
		}
	}

	// Phase 3: Undo uncommitted transactions by writing CLRs and ABORT records so crash state is clean.
	for _, rec := range rep.UndoRecords {
		_, _ = db.wal.Append(rec.TxnID, wal.RecCLR, rec.Payload)
	}
	for txnID := range rep.UncommittedTxns {
		_, _ = db.wal.Append(txnID, wal.RecAbort, nil)
	}
	if len(rep.UncommittedTxns) > 0 {
		_ = db.wal.Flush()
	}

	return nil
}

// NewSession creates an independent client session capable of running concurrent transactions.
func (db *DB) NewSession() *Session {
	return &Session{db: db}
}

// Execute runs a SQL statement on the database's default session.
func (db *DB) Execute(sqlStr string) (*Result, error) {
	return db.defSess.Execute(sqlStr)
}

// SetOptimizerConfig sets optional physical planner overrides (e.g. ForceSeqScan, ForceNestedLoopJoin).
func (db *DB) SetOptimizerConfig(cfg optimizer.Config) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.optCfg = cfg
}

// RecoveryReport returns the ARIES recovery summary from the most recent Open.
func (db *DB) RecoveryReport() *wal.RecoveryReport {
	return db.recovery
}

// CurrentVersion returns the latest committed MVCC version number.
func (db *DB) CurrentVersion() uint64 {
	return db.mvcc.CurrentVersion()
}

// TableNames returns sorted names of all tables in the catalog.
func (db *DB) TableNames() []string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]string, 0, len(db.tables))
	for name := range db.tables {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Checkpoint flushes all dirty 4 KB pages, persists catalog metadata, and logs a WAL checkpoint.
func (db *DB) Checkpoint() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.bpm.FlushAll(); err != nil {
		return err
	}
	if err := saveCatalog(db.dir, db.tables); err != nil {
		return err
	}
	_, err := db.wal.LogCheckpoint([]byte("checkpoint"))
	return err
}

// Vacuum reclaims dead MVCC versions older than minRetainVersion and all active snapshots.
func (db *DB) Vacuum(minRetainVersion uint64) int {
	return db.mvcc.Vacuum(minRetainVersion)
}

// Stats returns a snapshot of disk, buffer pool, WAL, and MVCC metrics.
func (db *DB) Stats() DBStats {
	db.mu.RLock()
	tblCount := len(db.tables)
	db.mu.RUnlock()
	reads, writes := db.disk.IOStats()
	return DBStats{
		CurrentVersion: db.mvcc.CurrentVersion(),
		Tables:         tblCount,
		DiskPages:      db.disk.NumPages(),
		DiskReads:      reads,
		DiskWrites:     writes,
		BufferPool:     db.bpm.Stats(),
		CurrentLSN:     db.wal.CurrentLSN(),
	}
}

// Close checkpoints and closes the database cleanly.
func (db *DB) Close() error {
	_ = db.Checkpoint()
	err1 := db.wal.Close()
	err2 := db.disk.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

// CloseWithoutFlush simulates an abrupt crash by closing raw file handles without checkpointing.
// Intended for crash-recovery chaos testing.
func (db *DB) CloseWithoutFlush() error {
	_ = db.wal.Close()
	return db.disk.Close()
}

// Execute parses and runs a single SQL statement within this session.
func (s *Session) Execute(sqlStr string) (*Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	stmt, err := sql.Parse(sqlStr)
	if err != nil {
		return nil, err
	}

	switch st := stmt.(type) {
	case *sql.BeginStmt:
		if s.tx != nil {
			return nil, errors.New("transaction already active in this session")
		}
		s.tx = s.db.mvcc.Begin()
		_, _ = s.db.wal.Append(s.tx.ID, wal.RecBegin, nil)
		return &Result{Message: fmt.Sprintf("BEGIN (txn %d, snapshot v%d)", s.tx.ID, s.tx.Snapshot.ReadVersion)}, nil

	case *sql.CommitStmt:
		if s.tx == nil {
			return nil, errors.New("no active transaction to commit")
		}
		tx := s.tx
		s.tx = nil
		cv, err := s.db.mvcc.Commit(tx)
		if err != nil {
			return nil, err
		}
		if _, err := s.db.wal.Append(tx.ID, wal.RecCommit, wal.EncodeCommitPayload(cv)); err != nil {
			return nil, err
		}
		return &Result{CommitVersion: cv, Message: fmt.Sprintf("COMMIT (version %d)", cv)}, nil

	case *sql.RollbackStmt:
		if s.tx == nil {
			return nil, errors.New("no active transaction to rollback")
		}
		tx := s.tx
		s.tx = nil
		_ = s.db.mvcc.Abort(tx)
		_, _ = s.db.wal.Append(tx.ID, wal.RecAbort, nil)
		return &Result{Message: fmt.Sprintf("ROLLBACK (txn %d)", tx.ID)}, nil

	case *sql.CreateTableStmt:
		return s.db.execCreateTable(st)

	case *sql.CreateIndexStmt:
		return s.db.execCreateIndex(st)

	case *sql.ExplainStmt:
		sel, ok := st.Inner.(*sql.SelectStmt)
		if !ok {
			return nil, errors.New("EXPLAIN currently supports SELECT statements")
		}
		catStats := s.db.buildCatalogStats()
		s.db.mu.RLock()
		cfg := s.db.optCfg
		s.db.mu.RUnlock()
		plan, err := optimizer.Optimize(sel, catStats, cfg)
		if err != nil {
			return nil, err
		}
		return &Result{
			Columns: []string{"QUERY PLAN"},
			Rows:    [][]types.Value{{types.TextValue(optimizer.Explain(plan))}},
		}, nil

	case *sql.SelectStmt:
		var snap mvcc.Snapshot
		if st.AsOfVersion != nil {
			snap = s.db.mvcc.SnapshotAt(*st.AsOfVersion)
		} else if s.tx != nil {
			snap = s.tx.Snapshot
		} else {
			tx := s.db.mvcc.Begin()
			snap = tx.Snapshot
			defer func() { _, _ = s.db.mvcc.Commit(tx) }()
		}
		return s.db.execSelect(st, snap)

	case *sql.InsertStmt:
		return s.runWrite(func(tx *mvcc.Txn) (*Result, error) {
			return s.db.execInsert(tx, st)
		})

	case *sql.UpdateStmt:
		return s.runWrite(func(tx *mvcc.Txn) (*Result, error) {
			return s.db.execUpdate(tx, st)
		})

	case *sql.DeleteStmt:
		return s.runWrite(func(tx *mvcc.Txn) (*Result, error) {
			return s.db.execDelete(tx, st)
		})

	default:
		return nil, fmt.Errorf("unsupported statement %T", stmt)
	}
}

func (s *Session) runWrite(fn func(tx *mvcc.Txn) (*Result, error)) (*Result, error) {
	if s.tx != nil {
		res, err := fn(s.tx)
		if err != nil && errors.Is(err, mvcc.ErrWriteConflict) {
			// On Snapshot Isolation write-write conflict, abort the conflicting transaction cleanly.
			tx := s.tx
			s.tx = nil
			_ = s.db.mvcc.Abort(tx)
			_, _ = s.db.wal.Append(tx.ID, wal.RecAbort, nil)
		}
		return res, err
	}

	// Auto-commit wrapper transaction.
	tx := s.db.mvcc.Begin()
	_, _ = s.db.wal.Append(tx.ID, wal.RecBegin, nil)
	res, err := fn(tx)
	if err != nil {
		_ = s.db.mvcc.Abort(tx)
		_, _ = s.db.wal.Append(tx.ID, wal.RecAbort, nil)
		return nil, err
	}
	cv, err := s.db.mvcc.Commit(tx)
	if err != nil {
		return nil, err
	}
	if _, err := s.db.wal.Append(tx.ID, wal.RecCommit, wal.EncodeCommitPayload(cv)); err != nil {
		return nil, err
	}
	res.CommitVersion = cv
	return res, nil
}

func (db *DB) buildCatalogStats() optimizer.CatalogStats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	cs := make(optimizer.CatalogStats, len(db.tables))
	for name, lt := range db.tables {
		distinct := make(map[string]int, len(lt.schema.Columns))
		minVals := make(map[string]types.Value, len(lt.minVals))
		maxVals := make(map[string]types.Value, len(lt.maxVals))
		for _, c := range lt.schema.Columns {
			cl := strings.ToLower(c.Name)
			distinct[cl] = lt.distinctCount(cl)
		}
		for k, v := range lt.minVals {
			minVals[k] = v
		}
		for k, v := range lt.maxVals {
			maxVals[k] = v
		}
		idxs := make([]optimizer.IndexStats, 0, len(lt.indexes))
		for _, li := range lt.indexes {
			idxs = append(idxs, optimizer.IndexStats{
				Name:       li.meta.Name,
				Column:     li.meta.ColumnName,
				TreeHeight: li.tree.Height(),
				Unique:     li.meta.Unique,
			})
		}
		pages := len(lt.meta.HeapPages)
		if pages < 1 {
			pages = 1
		}
		cs[name] = &optimizer.TableStats{
			Name:           name,
			Schema:         lt.schema,
			RowCount:       lt.rowCount,
			PageCount:      pages,
			DistinctCounts: distinct,
			MinVals:        minVals,
			MaxVals:        maxVals,
			Indexes:        idxs,
		}
	}
	return cs
}

func (db *DB) execCreateTable(st *sql.CreateTableStmt) (*Result, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	key := strings.ToLower(st.TableName)
	if _, exists := db.tables[key]; exists {
		return nil, fmt.Errorf("table %q already exists", st.TableName)
	}

	// Allocate initial 4 KB slotted heap page.
	heapPage, err := db.bpm.NewPage()
	if err != nil {
		return nil, err
	}
	storage.InitSlottedPage(heapPage, heapPage.ID, storage.PageTypeHeap)
	heapPageID := heapPage.ID
	_ = db.bpm.UnpinPage(heapPageID, true)

	meta := &TableMeta{
		Name:      key,
		Columns:   st.Columns,
		HeapPages: []storage.PageID{heapPageID},
	}
	lt := newLiveTable(meta)

	// Automatically create a B+Tree primary key index if a PRIMARY KEY column is defined.
	if pkIdx := lt.schema.PrimaryKeyIndex(); pkIdx >= 0 {
		pkCol := lt.schema.Columns[pkIdx]
		tree, err := storage.NewBPlusTree(db.bpm)
		if err != nil {
			return nil, err
		}
		im := IndexMeta{
			Name:       fmt.Sprintf("pk_%s_%s", key, strings.ToLower(pkCol.Name)),
			TableName:  key,
			ColumnName: strings.ToLower(pkCol.Name),
			RootPageID: tree.RootPageID(),
			Unique:     true,
		}
		li := &liveIndex{meta: im, tree: tree}
		lt.indexes[strings.ToLower(im.Name)] = li
		lt.indexesByCol[strings.ToLower(im.ColumnName)] = li
	}

	db.tables[key] = lt
	db.mvcc.EnsureTable(key)

	if err := saveCatalog(db.dir, db.tables); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("CREATED TABLE %s", key)}, nil
}

func (db *DB) execCreateIndex(st *sql.CreateIndexStmt) (*Result, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	tname := strings.ToLower(st.TableName)
	lt, ok := db.tables[tname]
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", st.TableName)
	}
	colIdx := lt.schema.ColumnIndex(st.ColumnName)
	if colIdx < 0 {
		return nil, fmt.Errorf("column %q does not exist on table %q", st.ColumnName, st.TableName)
	}
	idxName := strings.ToLower(st.IndexName)
	if _, exists := lt.indexes[idxName]; exists {
		return nil, fmt.Errorf("index %q already exists", st.IndexName)
	}

	tree, err := storage.NewBPlusTree(db.bpm)
	if err != nil {
		return nil, err
	}

	// Backfill existing committed rows into the new B+Tree.
	snap := db.mvcc.SnapshotAt(db.mvcc.CurrentVersion())
	rows := db.mvcc.ScanTable(tname, snap)
	for _, vr := range rows {
		if colIdx < len(vr.Row) && !vr.Row[colIdx].IsNull() {
			k := types.EncodeOrderPreservingKey(vr.Row[colIdx])
			if err := tree.Insert(k, storage.IndexValue{RowID: vr.RowID, RID: vr.RID}); err != nil {
				return nil, err
			}
		}
	}

	im := IndexMeta{
		Name:       idxName,
		TableName:  tname,
		ColumnName: strings.ToLower(st.ColumnName),
		RootPageID: tree.RootPageID(),
		Unique:     lt.schema.Columns[colIdx].PrimaryKey,
	}
	li := &liveIndex{meta: im, tree: tree}
	lt.indexes[idxName] = li
	lt.indexesByCol[strings.ToLower(st.ColumnName)] = li

	if err := saveCatalog(db.dir, db.tables); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("CREATED INDEX %s ON %s(%s)", idxName, tname, st.ColumnName)}, nil
}

func (db *DB) appendTupleToHeapLocked(lt *liveTable, tupleBytes []byte) (storage.RID, error) {
	if len(lt.meta.HeapPages) == 0 {
		p, err := db.bpm.NewPage()
		if err != nil {
			return storage.RID{}, err
		}
		storage.InitSlottedPage(p, p.ID, storage.PageTypeHeap)
		lt.meta.HeapPages = append(lt.meta.HeapPages, p.ID)
		_ = db.bpm.UnpinPage(p.ID, true)
	}

	lastID := lt.meta.HeapPages[len(lt.meta.HeapPages)-1]
	p, err := db.bpm.FetchPage(lastID)
	if err != nil {
		return storage.RID{}, err
	}
	sid, err := p.InsertTuple(tupleBytes)
	if err == nil {
		_ = db.bpm.UnpinPage(lastID, true)
		return storage.RID{PageID: lastID, SlotID: sid}, nil
	}
	_ = db.bpm.UnpinPage(lastID, false)

	// Allocate a new 4 KB heap page and link NextPageID.
	newPage, err := db.bpm.NewPage()
	if err != nil {
		return storage.RID{}, err
	}
	storage.InitSlottedPage(newPage, newPage.ID, storage.PageTypeHeap)
	newID := newPage.ID
	sid, err = newPage.InsertTuple(tupleBytes)
	if err != nil {
		_ = db.bpm.UnpinPage(newID, false)
		return storage.RID{}, err
	}
	_ = db.bpm.UnpinPage(newID, true)
	lt.meta.HeapPages = append(lt.meta.HeapPages, newID)
	return storage.RID{PageID: newID, SlotID: sid}, nil
}

func (db *DB) indexRowLocked(lt *liveTable, rowID uint64, row types.Row, rid storage.RID) {
	for _, li := range lt.indexes {
		colIdx := lt.schema.ColumnIndex(li.meta.ColumnName)
		if colIdx >= 0 && colIdx < len(row) && !row[colIdx].IsNull() {
			k := types.EncodeOrderPreservingKey(row[colIdx])
			_ = li.tree.Insert(k, storage.IndexValue{RowID: rowID, RID: rid})
		}
	}
}

func (db *DB) execInsert(tx *mvcc.Txn, st *sql.InsertStmt) (*Result, error) {
	tname := strings.ToLower(st.TableName)
	db.mu.RLock()
	lt, ok := db.tables[tname]
	db.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", st.TableName)
	}

	emptySet := &execSet{}
	inserted := 0

	for _, exprRow := range st.Rows {
		row := make(types.Row, len(lt.schema.Columns))
		for i := range row {
			row[i] = types.NullValue()
		}

		if len(st.Columns) == 0 {
			if len(exprRow) != len(lt.schema.Columns) {
				return nil, fmt.Errorf("INSERT column count mismatch: expected %d, got %d", len(lt.schema.Columns), len(exprRow))
			}
			for i, ex := range exprRow {
				v, err := evalExpr(ex, emptySet, execRow{})
				if err != nil {
					return nil, err
				}
				casted, err := v.Cast(lt.schema.Columns[i].Type)
				if err != nil {
					return nil, err
				}
				row[i] = casted
			}
		} else {
			if len(exprRow) != len(st.Columns) {
				return nil, fmt.Errorf("INSERT value count mismatch: expected %d, got %d", len(st.Columns), len(exprRow))
			}
			for i, cname := range st.Columns {
				cidx := lt.schema.ColumnIndex(cname)
				if cidx < 0 {
					return nil, fmt.Errorf("unknown column %q in table %q", cname, tname)
				}
				v, err := evalExpr(exprRow[i], emptySet, execRow{})
				if err != nil {
					return nil, err
				}
				casted, err := v.Cast(lt.schema.Columns[cidx].Type)
				if err != nil {
					return nil, err
				}
				row[cidx] = casted
			}
		}

		// Enforce NOT NULL constraints.
		for i, col := range lt.schema.Columns {
			if col.NotNull && row[i].IsNull() {
				return nil, fmt.Errorf("NOT NULL constraint violated on column %q", col.Name)
			}
		}

		tupleBytes := types.EncodeRow(row)
		rowID := db.mvcc.NextRowID(tname)

		db.mu.Lock()
		rid, err := db.appendTupleToHeapLocked(lt, tupleBytes)
		if err != nil {
			db.mu.Unlock()
			return nil, err
		}
		if err := db.mvcc.Insert(tx, tname, rowID, row, rid); err != nil {
			db.mu.Unlock()
			return nil, err
		}
		db.indexRowLocked(lt, rowID, row, rid)
		lt.updateStatsOnInsert(row)
		db.mu.Unlock()

		payload := wal.EncodeMutationPayload(wal.MutationPayload{
			TableName:  tname,
			RowID:      rowID,
			AfterImage: tupleBytes,
		})
		if _, err := db.wal.Append(tx.ID, wal.RecInsert, payload); err != nil {
			return nil, err
		}
		inserted++
	}

	return &Result{RowsAffected: inserted, Message: fmt.Sprintf("INSERT %d", inserted)}, nil
}

func (db *DB) execSelect(st *sql.SelectStmt, snap mvcc.Snapshot) (*Result, error) {
	catStats := db.buildCatalogStats()
	db.mu.RLock()
	cfg := db.optCfg
	db.mu.RUnlock()

	plan, err := optimizer.Optimize(st, catStats, cfg)
	if err != nil {
		return nil, err
	}
	es, err := db.executePlan(plan, snap)
	if err != nil {
		return nil, err
	}

	cols := make([]string, len(es.cols))
	for i, c := range es.cols {
		cols[i] = c.label
	}
	rows := make([][]types.Value, len(es.rows))
	for i, r := range es.rows {
		rows[i] = r.vals
	}
	return &Result{Columns: cols, Rows: rows}, nil
}

func (db *DB) execUpdate(tx *mvcc.Txn, st *sql.UpdateStmt) (*Result, error) {
	tname := strings.ToLower(st.TableName)
	db.mu.RLock()
	lt, ok := db.tables[tname]
	db.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", st.TableName)
	}

	cols := make([]colBinding, len(lt.schema.Columns))
	for i, c := range lt.schema.Columns {
		cols[i] = colBinding{table: tname, column: strings.ToLower(c.Name), label: c.Name}
	}
	es := &execSet{cols: cols}

	visible := db.mvcc.ScanTable(tname, tx.Snapshot)
	updated := 0

	for _, vr := range visible {
		er := execRow{vals: vr.Row}
		if st.Where != nil {
			match, err := evalBool(st.Where, es, er)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}

		newRow := vr.Row.Clone()
		for _, sc := range st.Set {
			cidx := lt.schema.ColumnIndex(sc.Column)
			if cidx < 0 {
				return nil, fmt.Errorf("unknown column %q in table %q", sc.Column, tname)
			}
			val, err := evalExpr(sc.Value, es, er)
			if err != nil {
				return nil, err
			}
			casted, err := val.Cast(lt.schema.Columns[cidx].Type)
			if err != nil {
				return nil, err
			}
			newRow[cidx] = casted
		}

		// Enforce NOT NULL constraints.
		for i, col := range lt.schema.Columns {
			if col.NotNull && newRow[i].IsNull() {
				return nil, fmt.Errorf("NOT NULL constraint violated on column %q", col.Name)
			}
		}

		afterBytes := types.EncodeRow(newRow)
		db.mu.Lock()
		newRID, err := db.appendTupleToHeapLocked(lt, afterBytes)
		if err != nil {
			db.mu.Unlock()
			return nil, err
		}
		beforeRow, err := db.mvcc.Update(tx, tname, vr.RowID, newRow, newRID)
		if err != nil {
			db.mu.Unlock()
			return nil, err
		}
		db.indexRowLocked(lt, vr.RowID, newRow, newRID)
		db.mu.Unlock()

		payload := wal.EncodeMutationPayload(wal.MutationPayload{
			TableName:   tname,
			RowID:       vr.RowID,
			BeforeImage: types.EncodeRow(beforeRow),
			AfterImage:  afterBytes,
		})
		if _, err := db.wal.Append(tx.ID, wal.RecUpdate, payload); err != nil {
			return nil, err
		}
		updated++
	}

	return &Result{RowsAffected: updated, Message: fmt.Sprintf("UPDATE %d", updated)}, nil
}

func (db *DB) execDelete(tx *mvcc.Txn, st *sql.DeleteStmt) (*Result, error) {
	tname := strings.ToLower(st.TableName)
	db.mu.RLock()
	lt, ok := db.tables[tname]
	db.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", st.TableName)
	}

	cols := make([]colBinding, len(lt.schema.Columns))
	for i, c := range lt.schema.Columns {
		cols[i] = colBinding{table: tname, column: strings.ToLower(c.Name), label: c.Name}
	}
	es := &execSet{cols: cols}

	visible := db.mvcc.ScanTable(tname, tx.Snapshot)
	deleted := 0

	for _, vr := range visible {
		er := execRow{vals: vr.Row}
		if st.Where != nil {
			match, err := evalBool(st.Where, es, er)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}

		beforeRow, err := db.mvcc.Delete(tx, tname, vr.RowID)
		if err != nil {
			return nil, err
		}
		payload := wal.EncodeMutationPayload(wal.MutationPayload{
			TableName:   tname,
			RowID:       vr.RowID,
			BeforeImage: types.EncodeRow(beforeRow),
		})
		if _, err := db.wal.Append(tx.ID, wal.RecDelete, payload); err != nil {
			return nil, err
		}
		deleted++
	}

	return &Result{RowsAffected: deleted, Message: fmt.Sprintf("DELETE %d", deleted)}, nil
}
