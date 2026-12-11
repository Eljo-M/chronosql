package main

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Eljo-M/chronosql/internal/engine"
	"github.com/Eljo-M/chronosql/internal/optimizer"
	"github.com/Eljo-M/chronosql/internal/types"
	"github.com/Eljo-M/chronosql/internal/wal"
)

func main() {
	fmt.Println("ChronoSQL Benchmark Suite (Go 1.19 stdlib only)")
	fmt.Println("================================================")
	fmt.Println()

	benchIndexVsSeqScan()
	fmt.Println()
	benchHashJoinVsNLJ()
	fmt.Println()
	benchMVCCConcurrency()
	fmt.Println()
	benchWALCrashRecovery()
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// Benchmark 1: B+Tree Index Scan vs. Full Table Scan on 100,000 rows.
func benchIndexVsSeqScan() {
	const totalRows = 100000
	dir, err := os.MkdirTemp("", "chronosql-bench-scan-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	db, err := engine.Open(dir, engine.Options{BufferPoolSize: 4096, LRUK: 2, SyncOnCommit: false})
	if err != nil {
		panic(err)
	}
	defer db.Close()

	if _, err := db.Execute(`CREATE TABLE ledger (id INT PRIMARY KEY, district_id INT, amount FLOAT, tag TEXT);`); err != nil {
		panic(err)
	}

	// Bulk-insert 100,000 rows in batches of 500 inside a single transaction.
	loadStart := time.Now()
	_, _ = db.Execute(`BEGIN;`)
	const batchSize = 500
	var sb strings.Builder
	for base := 1; base <= totalRows; base += batchSize {
		sb.Reset()
		sb.WriteString("INSERT INTO ledger VALUES ")
		end := base + batchSize - 1
		if end > totalRows {
			end = totalRows
		}
		for id := base; id <= end; id++ {
			if id > base {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, %.2f, 'grant_%d')", id, (id%500)+1, float64((id*37)%100000)+1000.0, id%20)
		}
		sb.WriteByte(';')
		if _, err := db.Execute(sb.String()); err != nil {
			panic(err)
		}
	}
	_, _ = db.Execute(`COMMIT;`)
	loadDur := time.Since(loadStart)

	fmt.Printf("### 1. B+Tree Index Scan vs. Full Table Scan (%d Rows, Load=%v)\n", totalRows, loadDur.Round(time.Millisecond))
	fmt.Println("| Query Pattern | Full SeqScan Avg | B+Tree IndexScan Avg | Speedup | Buffer Pool Hit Rate |")
	fmt.Println("|---|---:|---:|---:|---:|")

	// Point Lookup (50 iterations).
	const pointIters = 50
	pointIDs := make([]int, pointIters)
	rng := rand.New(rand.NewSource(7))
	for i := range pointIDs {
		pointIDs[i] = rng.Intn(totalRows) + 1
	}

	db.SetOptimizerConfig(optimizer.Config{ForceSeqScan: true})
	t0 := time.Now()
	for _, id := range pointIDs {
		res, err := db.Execute(fmt.Sprintf("SELECT id, amount FROM ledger WHERE id = %d;", id))
		if err != nil || len(res.Rows) != 1 {
			panic(fmt.Sprintf("seq point lookup failed: err=%v rows=%d", err, len(res.Rows)))
		}
	}
	seqPointAvg := time.Since(t0) / pointIters

	db.SetOptimizerConfig(optimizer.Config{ForceSeqScan: false})
	t0 = time.Now()
	for _, id := range pointIDs {
		res, err := db.Execute(fmt.Sprintf("SELECT id, amount FROM ledger WHERE id = %d;", id))
		if err != nil || len(res.Rows) != 1 {
			panic(fmt.Sprintf("idx point lookup failed: err=%v rows=%d", err, len(res.Rows)))
		}
	}
	idxPointAvg := time.Since(t0) / pointIters
	bpHit := db.Stats().BufferPool.HitRate() * 100
	fmt.Printf("| Point Lookup (`id = K`) | %v | %v | %.1fx | %.1f%% |\n",
		seqPointAvg.Round(time.Microsecond), idxPointAvg.Round(time.Microsecond),
		float64(seqPointAvg)/float64(idxPointAvg), bpHit)

	// Selective Range Scan (100 rows = 0.1% selectivity, 30 iterations).
	const rangeIters = 30
	db.SetOptimizerConfig(optimizer.Config{ForceSeqScan: true})
	t0 = time.Now()
	for i := 0; i < rangeIters; i++ {
		lo := 1000 + i*2000
		res, err := db.Execute(fmt.Sprintf("SELECT id, amount FROM ledger WHERE id >= %d AND id <= %d;", lo, lo+99))
		if err != nil || len(res.Rows) != 100 {
			panic(fmt.Sprintf("seq range scan failed: err=%v rows=%d", err, len(res.Rows)))
		}
	}
	seqRangeAvg := time.Since(t0) / rangeIters

	db.SetOptimizerConfig(optimizer.Config{ForceSeqScan: false})
	t0 = time.Now()
	for i := 0; i < rangeIters; i++ {
		lo := 1000 + i*2000
		res, err := db.Execute(fmt.Sprintf("SELECT id, amount FROM ledger WHERE id >= %d AND id <= %d;", lo, lo+99))
		if err != nil || len(res.Rows) != 100 {
			panic(fmt.Sprintf("idx range scan failed: err=%v rows=%d", err, len(res.Rows)))
		}
	}
	idxRangeAvg := time.Since(t0) / rangeIters
	bpHit2 := db.Stats().BufferPool.HitRate() * 100
	fmt.Printf("| Range Scan (0.1%% / 100 rows) | %v | %v | %.1fx | %.1f%% |\n",
		seqRangeAvg.Round(time.Microsecond), idxRangeAvg.Round(time.Microsecond),
		float64(seqRangeAvg)/float64(idxRangeAvg), bpHit2)
}

// Benchmark 2: Hash Join vs. Nested-Loop Join Ablation.
func benchHashJoinVsNLJ() {
	fmt.Println("### 2. Hash Join vs. Nested-Loop Join Ablation")
	fmt.Println("| Join Cardinality | Nested-Loop Join | Hash Join | Speedup |")
	fmt.Println("|---|---:|---:|---:|")

	for _, n := range []int{1000, 2500, 5000} {
		dir, err := os.MkdirTemp("", "chronosql-bench-join-*")
		if err != nil {
			panic(err)
		}
		db, err := engine.Open(dir, engine.Options{BufferPoolSize: 1024, SyncOnCommit: false})
		if err != nil {
			panic(err)
		}

		_, _ = db.Execute(`CREATE TABLE left_t (id INT PRIMARY KEY, k INT, val INT);`)
		_, _ = db.Execute(`CREATE TABLE right_t (id INT PRIMARY KEY, k INT, label TEXT);`)

		insertBatch := func(table string, count int, textCol bool) {
			_, _ = db.Execute(`BEGIN;`)
			var sb strings.Builder
			for base := 1; base <= count; base += 250 {
				sb.Reset()
				fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", table)
				end := base + 249
				if end > count {
					end = count
				}
				for i := base; i <= end; i++ {
					if i > base {
						sb.WriteByte(',')
					}
					if textCol {
						fmt.Fprintf(&sb, "(%d, %d, 'r_%d')", i, i, i)
					} else {
						fmt.Fprintf(&sb, "(%d, %d, %d)", i, i, i*10)
					}
				}
				sb.WriteByte(';')
				if _, err := db.Execute(sb.String()); err != nil {
					panic(err)
				}
			}
			_, _ = db.Execute(`COMMIT;`)
		}
		insertBatch("left_t", n, false)
		insertBatch("right_t", n, true)

		q := `SELECT l.id, r.label FROM left_t l JOIN right_t r ON l.k = r.k;`

		db.SetOptimizerConfig(optimizer.Config{ForceNestedLoopJoin: true})
		t0 := time.Now()
		resNLJ, err := db.Execute(q)
		nljDur := time.Since(t0)
		if err != nil || len(resNLJ.Rows) != n {
			panic(fmt.Sprintf("NLJ failed: err=%v rows=%d", err, len(resNLJ.Rows)))
		}

		db.SetOptimizerConfig(optimizer.Config{ForceNestedLoopJoin: false})
		const hashRuns = 5
		t0 = time.Now()
		for i := 0; i < hashRuns; i++ {
			resH, err := db.Execute(q)
			if err != nil || len(resH.Rows) != n {
				panic(fmt.Sprintf("HashJoin failed: err=%v rows=%d", err, len(resH.Rows)))
			}
		}
		hashDur := time.Since(t0) / hashRuns

		fmt.Printf("| %d x %d equi-join | %v | %v | %.1fx |\n",
			n, n, nljDur.Round(time.Microsecond), hashDur.Round(time.Microsecond),
			float64(nljDur)/float64(hashDur))

		_ = db.Close()
		_ = os.RemoveAll(dir)
	}
}

// Benchmark 3: Concurrent MVCC Snapshot Isolation Reader/Writer TPS & Latency.
func benchMVCCConcurrency() {
	dir, err := os.MkdirTemp("", "chronosql-bench-mvcc-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	db, err := engine.Open(dir, engine.Options{BufferPoolSize: 2048, SyncOnCommit: false})
	if err != nil {
		panic(err)
	}
	defer db.Close()

	_, _ = db.Execute(`CREATE TABLE accounts (id INT PRIMARY KEY, balance INT);`)
	_, _ = db.Execute(`BEGIN;`)
	var sb strings.Builder
	sb.WriteString("INSERT INTO accounts VALUES ")
	for i := 1; i <= 500; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, 10000)", i)
	}
	sb.WriteByte(';')
	_, _ = db.Execute(sb.String())
	_, _ = db.Execute(`COMMIT;`)

	fmt.Println("### 3. Concurrent MVCC Snapshot Isolation (80% Point Reads / 20% Updates)")
	fmt.Println("| Workers | Total Ops | Throughput (TPS) | p50 Latency | p95 Latency | p99 Latency | Write Conflicts |")
	fmt.Println("|---:|---:|---:|---:|---:|---:|---:|")

	for _, workers := range []int{1, 2, 4, 8} {
		const opsPerWorker = 400
		var wg sync.WaitGroup
		var conflicts int64
		latCh := make(chan []time.Duration, workers)

		startAll := time.Now()
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				sess := db.NewSession()
				rng := rand.New(rand.NewSource(int64(100 + wid)))
				lats := make([]time.Duration, 0, opsPerWorker)
				for i := 0; i < opsPerWorker; i++ {
					id := rng.Intn(500) + 1
					opStart := time.Now()
					if i%5 == 0 {
						// 20% writes (each worker targets disjoint or overlapping accounts)
						if _, err := sess.Execute(fmt.Sprintf("UPDATE accounts SET balance = balance + 1 WHERE id = %d;", id)); err != nil {
							atomic.AddInt64(&conflicts, 1)
						}
					} else {
						// 80% MVCC Snapshot point reads via B+Tree index
						if _, err := sess.Execute(fmt.Sprintf("SELECT id, balance FROM accounts WHERE id = %d;", id)); err != nil {
							panic(err)
						}
					}
					lats = append(lats, time.Since(opStart))
				}
				latCh <- lats
			}(w)
		}
		wg.Wait()
		totalDur := time.Since(startAll)
		close(latCh)

		var allLats []time.Duration
		for l := range latCh {
			allLats = append(allLats, l...)
		}
		sort.Slice(allLats, func(i, j int) bool { return allLats[i] < allLats[j] })
		totalOps := len(allLats)
		tps := float64(totalOps) / totalDur.Seconds()

		fmt.Printf("| %d | %d | %.0f | %v | %v | %v | %d |\n",
			workers, totalOps, tps,
			percentile(allLats, 0.50).Round(time.Microsecond),
			percentile(allLats, 0.95).Round(time.Microsecond),
			percentile(allLats, 0.99).Round(time.Microsecond),
			conflicts)
	}
}

// Benchmark 4: ARIES-Style WAL Crash Recovery Time with Torn-Tail Truncation.
func benchWALCrashRecovery() {
	fmt.Println("### 4. ARIES-Style WAL Crash Recovery (CRC32C Verify + Torn-Tail Truncation + Redo/Undo)")
	fmt.Println("| WAL Records | WAL Size | Torn Bytes Truncated | Committed Redo | Uncommitted Undo | Recovery Time | Throughput |")
	fmt.Println("|---:|---:|---:|---:|---:|---:|---:|")

	for _, n := range []int{10000, 25000, 50000} {
		dir, err := os.MkdirTemp("", "chronosql-bench-wal-*")
		if err != nil {
			panic(err)
		}
		walPath := filepath.Join(dir, "bench.wal")
		w, err := wal.OpenWAL(walPath, false)
		if err != nil {
			panic(err)
		}

		// Write committed txns (each has 1 BEGIN + 3 INSERTS + 1 COMMIT = 5 records).
		rowBytes := types.EncodeRow(types.Row{types.IntValue(1), types.TextValue("Civic Grant"), types.FloatValue(125000.0)})
		numTxns := n / 5
		for tx := 1; tx <= numTxns-10; tx++ {
			_, _ = w.Append(uint64(tx), wal.RecBegin, nil)
			for j := 0; j < 3; j++ {
				mp := wal.EncodeMutationPayload(wal.MutationPayload{
					TableName:  "grants",
					RowID:      uint64(tx*10 + j),
					AfterImage: rowBytes,
				})
				_, _ = w.Append(uint64(tx), wal.RecInsert, mp)
			}
			_, _ = w.Append(uint64(tx), wal.RecCommit, wal.EncodeCommitPayload(uint64(tx)))
		}
		// Write 10 uncommitted in-flight transactions (no COMMIT) to exercise ARIES Undo.
		for tx := numTxns - 9; tx <= numTxns; tx++ {
			_, _ = w.Append(uint64(tx), wal.RecBegin, nil)
			for j := 0; j < 3; j++ {
				mp := wal.EncodeMutationPayload(wal.MutationPayload{
					TableName:  "grants",
					RowID:      uint64(tx*10 + j),
					AfterImage: rowBytes,
				})
				_, _ = w.Append(uint64(tx), wal.RecInsert, mp)
			}
		}
		_ = w.Close()

		// Append 31 torn crash bytes to tail.
		f, _ := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0644)
		torn := make([]byte, 31)
		for i := range torn {
			torn[i] = byte(0xA0 + i)
		}
		_, _ = f.Write(torn)
		info, _ := f.Stat()
		walSizeMB := float64(info.Size()) / (1024 * 1024)
		_ = f.Close()

		w2, err := wal.OpenWAL(walPath, false)
		if err != nil {
			panic(err)
		}
		t0 := time.Now()
		rep, err := w2.Recover()
		recDur := time.Since(t0)
		if err != nil {
			panic(err)
		}
		_ = w2.Close()
		_ = os.RemoveAll(dir)

		recPerSec := float64(rep.ValidRecords) / recDur.Seconds()
		fmt.Printf("| %d | %.2f MB | %d B | %d | %d | %v | %.0f rec/s |\n",
			rep.ValidRecords, walSizeMB, rep.TruncatedBytes,
			len(rep.RedoRecords), len(rep.UndoRecords),
			recDur.Round(time.Microsecond), recPerSec)
	}
}
