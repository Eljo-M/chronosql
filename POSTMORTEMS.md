# ChronoSQL Engineering Postmortems

This document records three concrete bugs encountered and resolved while building and testing ChronoSQL's SQL parser, B+Tree/MVCC index layer, and ARIES WAL crash recovery path.

## Postmortem 1: Pointer-Aliased Lexer State Corruption During `table.*` Speculative Lookahead

- **Subsystem**: `internal/sql/parser.go`
- **Severity**: High (broke all `SELECT` queries containing qualified column references such as `SELECT d.name, COUNT(*) ...`)
- **Detection**: Caught immediately by `TestParseStatements/select_join_group_having_order_limit_as_of`, `TestOptimizerChoosesHashJoinAndPredicatePushdown`, and `TestEndToEndSQLJoinsAggregatesExplainAndTimeTravel`.

### Root Cause
To disambiguate `SELECT t.*` from `SELECT t.col`, `parseSelect()` performed a 2-token speculative lookahead when `cur == TokIdent && peek == TokDot`. The initial implementation snapshotted the parser struct by value (`saved := *p`), called `p.advance()` twice to inspect the token after `.`, and on non-star tokens restored `*p = saved`.

Because `Parser.lexer` is a pointer (`*Lexer`), copying `*p` only saved the pointer address, not the underlying `Lexer` cursor (`pos`, `line`, `col`). When the lookahead failed and `*p = saved` restored `cur` and `peek`, `p.lexer.pos` remained two tokens ahead in the input buffer. The very next `advance()` skipped the comma and landed directly on `(` or `.`, producing misleading syntax errors (`expected token 7, got "("`).

### Fix & Prevention
Saved and restored the dereferenced lexer value alongside the parser snapshot (`savedLexer := *p.lexer`, restoring `*p.lexer = savedLexer` before `*p = saved`). Covered by multi-column qualified `SELECT` tests across `parser_test.go`, `optimizer_test.go`, and `engine_test.go`.

---

## Postmortem 2: Duplicate Secondary Index Keys Across B+Tree Splits and Historical `AS OF VERSION` Visibility

- **Subsystem**: `internal/storage/btree.go` and `internal/engine/executor.go`
- **Severity**: High (silent missed rows on non-unique secondary indexes and stale reads on time-travel queries)
- **Detection**: Identified during secondary index range-scan design and `AS OF VERSION N` audit query verification.

### Root Cause
Two subtle interactions occur when combining a disk-backed B+Tree with MVCC Snapshot Isolation:

1. **Duplicate separator routing**: On a non-unique secondary index (such as `grants.district_id`), many leaf entries share the exact same key bytes. When a leaf splits in the middle of a run of identical keys, the promoted separator key equals keys still present in the left sibling. Using a strict `<` comparison during search routes lookups to the right sibling and skips all matching entries in the left sibling.
2. **In-place index deletion breaks time-travel**: If an `UPDATE` removes the old secondary key from the B+Tree immediately, a subsequent `SELECT ... AS OF VERSION N` using `IndexScan` cannot locate the historical version that matched the old key at version `N`.

### Fix & Prevention
1. Separated internal-node routing into `findChildForSearch` (descending left on `bytes.Compare(key, sep) <= 0` so searches always land on the leftmost leaf containing `key`) and `findChildForInsert` (routing right on `< 0` while inserting promoted separators immediately after the split child's slot).
2. Composite leaf ordering `(Key, RowID)` guarantees every leaf entry is uniquely addressable. During `UPDATE`, new key mappings are appended to the B+Tree while retaining prior `RowID` mappings; `execIndexScan` deduplicates `RowID`s, resolves exact MVCC visibility via `GetVisibleRow(table, rowID, snap)`, and re-verifies index bounds against the visible version's column value. Verified by `TestBPlusTreeStressAndPersistence` (12,000 shuffled keys + `Validate()`) and `TestEndToEndSQLJoinsAggregatesExplainAndTimeTravel`.

---

## Postmortem 3: Torn-Tail Boundary Truncation and Uncommitted Rollback Continuity in ARIES WAL

- **Subsystem**: `internal/wal/wal.go` and `internal/engine/engine.go`
- **Severity**: Critical (durability and post-crash append safety)
- **Detection**: Exercised directly by `TestWALRecoveryAndTornTailTruncation` and `TestCrashRecoveryChaosWithTornWALBytes`.

### Root Cause
During an abrupt power failure, an OS page write to the WAL can leave either:
- Fewer than 4 bytes of a record's length prefix,
- A valid length prefix whose payload extends past EOF, or
- A complete byte count whose payload was only partially flushed, causing a CRC32C mismatch.

If recovery stops reading at the bad record without truncating the file back to `validOffset`, subsequent `Append()` calls seek to EOF and write new valid records *after* the corrupted bytes. On the next restart, recovery would halt at the old corrupted gap and silently lose every transaction committed after the first recovery. Furthermore, if uncommitted transactions from before the crash are merely ignored in memory without emitting CLRs and `RecAbort` records, repeated crashes before a checkpoint would continually re-classify them as active.

### Fix & Prevention
`WALManager.Recover()` tracks the exact byte offset `validOffset` of the last CRC32C-verified record, calls `file.Truncate(validOffset)` followed by `file.Sync()` whenever `validOffset < fileSize`, and reports `TruncatedBytes`. In `engine.applyRecovery()`, ARIES Phase 3 writes `RecCLR` and `RecAbort` records for every uncommitted transaction and flushes the WAL before accepting new traffic. Verified by chaos tests that close the DB without flushing, append garbage bytes to `chronosql.wal`, reopen, verify torn-byte truncation and uncommitted rollback, and confirm subsequent appends succeed cleanly.
