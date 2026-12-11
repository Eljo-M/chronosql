# ChronoSQL Benchmarks

All measurements below were produced by running `go run ./cmd/bench` directly against ChronoSQL with zero mocked storage or synthetic timings.

## Test Environment

- **CPU**: Intel Xeon Platinum 8481C (2 vCPUs, x86_64)
- **OS**: Linux (amd64)
- **Go Toolchain**: Go 1.19.8 (stdlib only, zero external dependencies)
- **Page Size**: 4,096 bytes (slotted heap pages and B+Tree nodes)
- **Buffer Pool**: LRU-K (`K=2`)
- **WAL Checksum**: IEEE Castagnoli CRC32C (`hash/crc32`)

## Reproduction

```bash
go run ./cmd/bench
```

---

## 1. B+Tree Index Scan vs. Full Table Scan (100,000 Rows)

A 100,000-row `ledger` table (`id INT PRIMARY KEY`, `district_id INT`, `amount FLOAT`, `tag TEXT`) is loaded in 500-row batches inside a single transaction (load time: 11.368 s, buffer pool size: 4,096 frames / 16 MB). The optimizer's `ForceSeqScan` override is toggled between runs on identical queries to isolate physical access-path cost.

| Query Pattern | Full SeqScan Avg | B+Tree IndexScan Avg | Speedup | Buffer Pool Hit Rate |
|---|---:|---:|---:|---:|
| Point Lookup (`id = K`, 50 queries) | 125.608 ms | 82 us | 1,531.8x | 100.0% |
| Selective Range Scan (0.1% / 100 rows, 30 queries) | 132.414 ms | 374 us | 354.3x | 100.0% |

**Analysis**:
- Full `SeqScan` evaluates all 100,000 MVCC version chains on every query (~125 ms).
- `IndexScan` descends a 3-level 4 KB B+Tree directly to the target leaf page and fetches only matching `RowID`s from the MVCC map, cutting point-lookup latency by over three orders of magnitude (1,531.8x).
- Under LRU-2, hot internal and root B+Tree pages remain pinned in memory at 100.0% hit rate once warm.

## 2. Hash Join vs. Nested-Loop Join Ablation

Two tables (`left_t` and `right_t`) of equal cardinality `N` are joined on an equi-join key (`SELECT l.id, r.label FROM left_t l JOIN right_t r ON l.k = r.k`). The optimizer's `ForceNestedLoopJoin` flag is toggled to compare `O(N^2)` nested-loop execution against `O(N)` hash-join execution.

| Join Cardinality | Nested-Loop Join | Hash Join | Speedup |
|---|---:|---:|---:|
| 1,000 x 1,000 equi-join | 535.197 ms | 2.967 ms | 180.4x |
| 2,500 x 2,500 equi-join | 4.755 s | 8.892 ms | 534.7x |
| 5,000 x 5,000 equi-join | 21.151 s | 10.748 ms | 1,968.0x |

**Analysis**:
- Nested-loop join runtime grows quadratically with `N` (2.5x rows -> ~8.9x slower; 5x rows -> ~39.5x slower).
- Hash join runtime grows linearly with `N` (building an in-memory hash table on the right side and probing once per left row), achieving a 1,968.0x speedup at 5,000 x 5,000 rows.

## 3. Concurrent MVCC Snapshot Isolation Throughput & Latency

Workers run independent `engine.Session` instances against a 500-row `accounts` table with an 80% point-read / 20% point-update workload (400 operations per worker). Snapshot Isolation allows readers to run without blocking writers, while concurrent updates to the same account trigger first-committer-wins conflict detection.

| Workers | Total Ops | Throughput (TPS) | p50 Latency | p95 Latency | p99 Latency | Write Conflicts |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 400 | 16,325 | 10 us | 114 us | 2.049 ms | 0 |
| 2 | 800 | 16,473 | 9 us | 155 us | 2.676 ms | 1 |
| 4 | 1,600 | 17,261 | 9 us | 472 us | 4.246 ms | 0 |
| 8 | 3,200 | 17,205 | 9 us | 2.416 ms | 8.002 ms | 2 |

**Analysis**:
- Median (p50) latency stays flat at 9 to 10 microseconds across all concurrency levels because point reads execute via the B+Tree index and read-only MVCC visibility checks without acquiring writer locks.
- Throughput plateaus around 17,200 TPS at 4 to 8 workers on this 2-vCPU VM due to physical core saturation and serialized WAL append + `execUpdate` mutex contention on the 20% write path, which also explains the p99 tail rise from 2.05 ms to 8.00 ms.

## 4. ARIES-Style WAL Crash Recovery Time

A WAL file is populated with committed transactions (each logging `BEGIN`, 3 `INSERT`s, and `COMMIT`), followed by 10 uncommitted in-flight transactions (30 uncommitted `INSERT`s without `COMMIT`) and 31 bytes of corrupted/torn tail data simulating a sudden power failure. `WALManager.Recover()` verifies every CRC32C checksum, truncates the torn tail, and builds the ARIES Redo and reverse-LSN Undo lists.

| WAL Records | WAL Size | Torn Bytes Truncated | Committed Redo | Uncommitted Undo | Recovery Time | Throughput |
|---:|---:|---:|---:|---:|---:|---:|
| 9,990 | 0.72 MB | 31 B | 5,970 | 30 | 19.679 ms | 507,635 rec/s |
| 24,990 | 1.80 MB | 31 B | 14,970 | 30 | 56.104 ms | 445,425 rec/s |
| 49,990 | 3.59 MB | 31 B | 29,970 | 30 | 128.700 ms | 388,422 rec/s |

**Analysis**:
- Recovery scales linearly with WAL size (~388k to 508k records/sec), verifying Castagnoli CRC32C checksums on every record, cleanly truncating the 31-byte torn tail, and isolating all 30 uncommitted mutations for reverse-LSN rollback in ~129 ms for 50,000 records.
