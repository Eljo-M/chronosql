# ChronoSQL

[![CI](https://github.com/Eljo-M/chronosql/actions/workflows/ci.yml/badge.svg)](https://github.com/Eljo-M/chronosql/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.19%20stdlib%20only-00ADD8)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**ChronoSQL** is a from-scratch, disk-backed MVCC transactional SQL database engine written purely in Go 1.19 with zero external dependencies. It implements a hand-written SQL lexer and recursive-descent parser, a rule-based and cost-based query optimizer, 4 KB slotted-page storage with an LRU-K buffer pool and persistent B+Tree indexes, Snapshot Isolation with first-committer-wins conflict detection, ARIES-style CRC32C Write-Ahead Logging with crash recovery, and native `AS OF VERSION N` time-travel queries.

## Architecture Overview

ChronoSQL is organized as a clean, layered relational engine in `internal/`:

```text
SQL Query (REPL / HTTP Console / Go API)
   |
   v
[internal/sql]         Hand-written Lexer & Recursive-Descent Parser (AST, AS OF VERSION N, EXPLAIN)
   |
   v
[internal/optimizer]   Rule Passes (Constant Folding, Predicate Pushdown, Projection Pruning)
                       + Statistics-Driven Cost-Based Physical Planner (SeqScan vs IndexScan, NLJ vs HashJoin)
   |
   v
[internal/engine]      Volcano-Style Physical Executor (Scans, Joins, Hash Aggregates, Sort, Limit)
   |
   +---> [internal/mvcc]     Multi-Version Row Chains (xmin/xmax), Snapshot Isolation,
   |                         First-Committer-Wins Conflict Detection, Time-Travel & Vacuum
   |
   +---> [internal/storage]  4 KB Slotted Pages -> LRU-K (K=2) Buffer Pool -> Disk-Backed B+Tree Indexes
   |
   +---> [internal/wal]      CRC32C-Checksummed ARIES WAL (Analysis, Redo, Undo, CLRs, Torn-Tail Truncation)
```

### Key Subsystems

1. **SQL Front-End (`internal/sql`)**:
   - Hand-written lexer and recursive-descent parser with operator precedence climbing (`OR` < `AND` < `NOT` < comparisons / `IS [NOT] NULL` < `+,-` < `*,/` < unary).
   - Supports `CREATE TABLE`, `CREATE INDEX`, `INSERT` (single and multi-row), `SELECT` (`WHERE`, `INNER`/`LEFT JOIN`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, aggregates `COUNT/SUM/AVG/MIN/MAX`, and `AS OF VERSION N`), `UPDATE`, `DELETE`, `BEGIN`, `COMMIT`, `ROLLBACK`, and `EXPLAIN`.
2. **Cost-Based Query Optimizer (`internal/optimizer`)**:
   - **Rule-based passes**: Constant folding (`100 + 250 -> 350`, boolean identity reduction), predicate pushdown (splitting `AND` conjuncts and pushing single-table filters beneath inner joins), and projection pruning.
   - **Statistics-driven physical planner**: Uses table row counts, page counts, column min/max bounds, distinct value estimates (NDV), and B+Tree heights to compare `SeqScan` vs. `IndexScan` and `NestedLoopJoin` vs. `HashJoin`, exposed through `EXPLAIN`.
3. **4 KB Slotted Pages, LRU-K Buffer Pool & B+Tree (`internal/storage`)**:
   - Fixed 4,096-byte slotted pages with slot-directory indirection, tombstone reuse, and in-page compaction preserving stable `SlotID`s.
   - `BufferPoolManager` implements LRU-K (`K=2`) replacement to protect hot index pages from sequential scan pollution, with strict pin-count tracking and dirty-page flushing.
   - Disk-backed order-N `BPlusTree` persisted on 4 KB pages supporting variable-length order-preserving keys, point lookups, ordered range scans, leaf/internal/root splits, deletes, and a full structural `Validate()` checker.
4. **MVCC Snapshot Isolation & ARIES-Style WAL (`internal/mvcc`, `internal/wal`)**:
   - Multi-version tuple chains (`xmin`/`xmax`) guarantee readers never block writers and writers never block readers, eliminating dirty reads and non-repeatable reads.
   - First-committer-wins write-write conflict detection prevents lost updates under concurrent writes.
   - `AS OF VERSION N` queries construct read-only historical snapshots at any past commit version without locking live traffic.
   - `WALManager` frames every record (`BEGIN`, `INSERT`, `UPDATE`, `DELETE`, `COMMIT`, `ABORT`, `CHECKPOINT`, `CLR`) with a Castagnoli CRC32C checksum. On restart, `Recover()` truncates torn tail bytes, runs ARIES Analysis/Redo/Undo, emits CLRs for uncommitted transactions, and restores both live and historical MVCC state.

## Measured Benchmarks

All benchmarks were executed on `Intel Xeon Platinum 8481C` (2 vCPU, Linux x86_64, Go 1.19.8, zero external dependencies). See [BENCHMARKS.md](BENCHMARKS.md) for full methodology and analysis.

### 1. B+Tree Index Scan vs. Full Table Scan (100,000 Rows)

| Query Pattern | Full SeqScan Avg | B+Tree IndexScan Avg | Speedup | Buffer Pool Hit Rate |
|---|---:|---:|---:|---:|
| Point Lookup (`id = K`) | 125.608 ms | 82 us | 1,531.8x | 100.0% |
| Range Scan (0.1% / 100 rows) | 132.414 ms | 374 us | 354.3x | 100.0% |

### 2. Hash Join vs. Nested-Loop Join Ablation

| Join Cardinality | Nested-Loop Join | Hash Join | Speedup |
|---|---:|---:|---:|
| 1,000 x 1,000 equi-join | 535.197 ms | 2.967 ms | 180.4x |
| 2,500 x 2,500 equi-join | 4.755 s | 8.892 ms | 534.7x |
| 5,000 x 5,000 equi-join | 21.151 s | 10.748 ms | 1,968.0x |

### 3. Concurrent MVCC Snapshot Isolation (80% Reads / 20% Updates)

| Workers | Total Ops | Throughput (TPS) | p50 Latency | p95 Latency | p99 Latency | Write Conflicts |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 400 | 16,325 | 10 us | 114 us | 2.049 ms | 0 |
| 2 | 800 | 16,473 | 9 us | 155 us | 2.676 ms | 1 |
| 4 | 1,600 | 17,261 | 9 us | 472 us | 4.246 ms | 0 |
| 8 | 3,200 | 17,205 | 9 us | 2.416 ms | 8.002 ms | 2 |

### 4. ARIES-Style WAL Crash Recovery (CRC32C Verify + Torn-Tail Truncation)

| WAL Records | WAL Size | Torn Bytes Truncated | Committed Redo | Uncommitted Undo | Recovery Time | Throughput |
|---:|---:|---:|---:|---:|---:|---:|
| 9,990 | 0.72 MB | 31 B | 5,970 | 30 | 19.679 ms | 507,635 rec/s |
| 24,990 | 1.80 MB | 31 B | 14,970 | 30 | 56.104 ms | 445,425 rec/s |
| 49,990 | 3.59 MB | 31 B | 29,970 | 30 | 128.700 ms | 388,422 rec/s |

## Civic Public-Budget Audit Showcase

ChronoSQL ships with an interactive FY2027 public-school and community-grant budget audit dataset (`internal/demo`) that records initial adoption, mid-year amendments, partial and full clawbacks, and final reconciliation across MVCC versions.

```bash
go run ./cmd/chronosql --demo
```

Sample output:

```text
Recorded MVCC Milestones: Adopted=v2 | Amendment1=v3 | Clawback=v4 | Final=v5

[2] Time-Travel Audit Diff: Adopted (AS OF VERSION 2) vs. Final (AS OF VERSION 5)
Borough          |  Adopted ($) |    Final ($) | Net Delta ($)
--------------------------------------------------------------
Bronx            |       900000 |      1175000 |      +275000
Brooklyn         |       585000 |       585000 |           +0
Manhattan        |       700000 |       420000 |      -280000
Queens           |      1310000 |      1305000 |        -5000
Staten Island    |       705000 |       900000 |      +195000
--------------------------------------------------------------
TOTAL            |      4200000 |      4385000 |      +185000

[3] Clawback Traceability (Grant #102):
  AS OF VERSION 2: Lower East Side Youth Literacy ($280000, status=ADOPTED)
  AS OF VERSION 4: 0 rows (clawed back and removed from active ledger)
```

## Quick Start

```bash
# Run full test suite with Go race detector
make race

# Run the Civic Public-Budget Audit showcase
make demo

# Launch interactive SQL REPL
go run ./cmd/chronosql --db ./data --seed-civic

# Launch the zero-dependency HTTP SQL & Time-Travel Console
go run ./cmd/chronosql --db ./data --seed-civic --http :8080

# Run the reproducible benchmark suite
make bench
```

## Engineering Postmortems

See [POSTMORTEMS.md](POSTMORTEMS.md) for three technical postmortems documenting real bugs uncovered and resolved during SQL parser lookahead, B+Tree/MVCC secondary index routing, and WAL torn-tail crash recovery testing.

## License

MIT License (c) 2026 [Eljo Mustafaj](https://github.com/Eljo-M/chronosql).
