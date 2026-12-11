package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Eljo-M/chronosql/internal/demo"
	"github.com/Eljo-M/chronosql/internal/engine"
)

func main() {
	dbDir := flag.String("db", "./chronosql_data", "Database directory for 4 KB page store and WAL")
	poolSize := flag.Int("pool", 2048, "Buffer pool size in 4 KB frames")
	syncCommit := flag.Bool("sync", true, "fsync WAL on every COMMIT")
	runDemo := flag.Bool("demo", false, "Run the Civic Public-Budget Audit showcase and exit")
	httpAddr := flag.String("http", "", "Start the HTTP SQL & Time-Travel Console on address (e.g. :8080)")
	seedCivic := flag.Bool("seed-civic", false, "Pre-seed the FY2027 civic budget dataset on startup")
	flag.Parse()

	if *runDemo {
		tmpDir, err := os.MkdirTemp("", "chronosql-demo-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "error creating temp dir: %v\n", err)
			os.Exit(1)
		}
		defer os.RemoveAll(tmpDir)

		db, err := engine.Open(tmpDir, engine.Options{BufferPoolSize: *poolSize, SyncOnCommit: false})
		if err != nil {
			fmt.Fprintf(os.Stderr, "open db: %v\n", err)
			os.Exit(1)
		}
		defer db.Close()

		if err := demo.RunCivicAuditShowcase(db, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "demo failed: %v\n", err)
			os.Exit(1)
		}
		return
	}

	db, err := engine.Open(*dbDir, engine.Options{
		BufferPoolSize: *poolSize,
		LRUK:           2,
		SyncOnCommit:   *syncCommit,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to open database: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	if *seedCivic && len(db.TableNames()) == 0 {
		if _, err := demo.SeedCivicBudget(db); err != nil {
			fmt.Fprintf(os.Stderr, "seed civic dataset: %v\n", err)
			os.Exit(1)
		}
	}

	if *httpAddr != "" {
		if err := startHTTPConsole(db, *httpAddr); err != nil {
			fmt.Fprintf(os.Stderr, "http console error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	runREPL(db)
}

func runREPL(db *engine.DB) {
	fmt.Println("ChronoSQL v1.0 - MVCC Transactional SQL Engine with Time-Travel & ARIES WAL")
	fmt.Println("Commands: .tables | .stats | .checkpoint | .vacuum | .demo | .quit")
	fmt.Println("End SQL statements with ';'.")

	scanner := bufio.NewScanner(os.Stdin)
	var buf strings.Builder

	for {
		if buf.Len() == 0 {
			fmt.Printf("chronosql(v%d)> ", db.CurrentVersion())
		} else {
			fmt.Print("           -> ")
		}
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		if buf.Len() == 0 && strings.HasPrefix(line, ".") {
			if handleMetaCommand(db, line) {
				break
			}
			continue
		}

		buf.WriteString(line)
		buf.WriteByte(' ')

		if !strings.HasSuffix(line, ";") {
			continue
		}
		query := strings.TrimSpace(buf.String())
		buf.Reset()

		start := time.Now()
		res, err := db.Execute(query)
		elapsed := time.Since(start)
		if err != nil {
			fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
			continue
		}
		if len(res.Columns) > 0 {
			fmt.Print(demo.FormatTable(res))
		} else if res.Message != "" {
			fmt.Println(res.Message)
		}
		fmt.Printf("Time: %v\n", elapsed.Round(time.Microsecond))
	}
}

func handleMetaCommand(db *engine.DB, cmd string) bool {
	switch strings.ToLower(cmd) {
	case ".quit", ".exit":
		fmt.Println("Checkpointing and shutting down ChronoSQL...")
		return true
	case ".tables":
		tables := db.TableNames()
		if len(tables) == 0 {
			fmt.Println("(no tables)")
		} else {
			for _, t := range tables {
				fmt.Println(" -", t)
			}
		}
	case ".stats":
		st := db.Stats()
		fmt.Printf("Version: v%d | Tables: %d | Disk Pages: %d (Reads=%d, Writes=%d)\n",
			st.CurrentVersion, st.Tables, st.DiskPages, st.DiskReads, st.DiskWrites)
		fmt.Printf("BufferPool (LRU-%d, %d frames): Hits=%d Misses=%d HitRate=%.1f%% Evictions=%d Pinned=%d\n",
			st.BufferPool.K, st.BufferPool.PoolSize, st.BufferPool.Hits, st.BufferPool.Misses,
			st.BufferPool.HitRate()*100, st.BufferPool.Evictions, st.BufferPool.PinnedNow)
		fmt.Printf("WAL Current LSN: %d\n", st.CurrentLSN)
	case ".checkpoint":
		if err := db.Checkpoint(); err != nil {
			fmt.Fprintf(os.Stderr, "checkpoint error: %v\n", err)
		} else {
			fmt.Println("Checkpoint completed.")
		}
	case ".vacuum":
		n := db.Vacuum(0)
		fmt.Printf("Vacuum reclaimed %d dead MVCC versions.\n", n)
	case ".demo":
		if err := demo.RunCivicAuditShowcase(db, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "demo error: %v\n", err)
		}
	default:
		fmt.Printf("Unknown command: %s\n", cmd)
	}
	return false
}

type queryRequest struct {
	SQL string `json:"sql"`
}

type queryResponse struct {
	Columns       []string   `json:"columns,omitempty"`
	Rows          [][]string `json:"rows,omitempty"`
	RowsAffected  int        `json:"rows_affected,omitempty"`
	CommitVersion uint64     `json:"commit_version,omitempty"`
	Message       string     `json:"message,omitempty"`
	ElapsedMs     float64    `json:"elapsed_ms"`
	Error         string     `json:"error,omitempty"`
}

func startHTTPConsole(db *engine.DB, addr string) error {
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(consoleHTML))
	})

	mux.HandleFunc("/api/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(db.Stats())
	})

	mux.HandleFunc("/api/query", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			_ = json.NewEncoder(w).Encode(queryResponse{Error: "use POST"})
			return
		}
		var req queryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(queryResponse{Error: err.Error()})
			return
		}
		start := time.Now()
		res, err := db.Execute(req.SQL)
		elapsed := float64(time.Since(start).Microseconds()) / 1000.0
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(queryResponse{Error: err.Error(), ElapsedMs: elapsed})
			return
		}
		out := queryResponse{
			Columns:       res.Columns,
			RowsAffected:  res.RowsAffected,
			CommitVersion: res.CommitVersion,
			Message:       res.Message,
			ElapsedMs:     elapsed,
		}
		for _, row := range res.Rows {
			sr := make([]string, len(row))
			for i, v := range row {
				sr[i] = v.String()
			}
			out.Rows = append(out.Rows, sr)
		}
		_ = json.NewEncoder(w).Encode(out)
	})

	fmt.Printf("ChronoSQL HTTP Console listening on http://localhost%s\n", addr)
	return http.ListenAndServe(addr, mux)
}

const consoleHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>ChronoSQL Console</title>
<style>
  body { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; background: #0f172a; color: #e2e8f0; margin: 0; padding: 24px; }
  h1 { color: #38bdf8; margin-top: 0; font-size: 22px; }
  textarea { width: 100%; height: 120px; background: #1e293b; color: #f8fafc; border: 1px solid #334155; border-radius: 6px; padding: 12px; font-family: inherit; font-size: 14px; }
  button { background: #0284c7; color: #fff; border: none; padding: 10px 18px; border-radius: 6px; cursor: pointer; font-weight: bold; margin-top: 10px; }
  button:hover { background: #0369a1; }
  table { border-collapse: collapse; width: 100%; margin-top: 16px; background: #1e293b; }
  th, td { border: 1px solid #334155; padding: 8px 12px; text-align: left; }
  th { background: #0f172a; color: #38bdf8; }
  pre { background: #1e293b; padding: 12px; border-radius: 6px; overflow-x: auto; }
  .meta { color: #94a3b8; font-size: 13px; margin-bottom: 12px; }
</style>
</head>
<body>
  <h1>ChronoSQL MVCC &amp; Time-Travel Console</h1>
  <div id="stats" class="meta">Loading engine stats...</div>
  <textarea id="sql">EXPLAIN SELECT d.borough, SUM(g.amount) AS total FROM districts d JOIN grants g ON d.id = g.district_id GROUP BY d.borough ORDER BY total DESC;</textarea><br>
  <button onclick="runQuery()">Run SQL</button>
  <div id="out"></div>
  <script>
    async function loadStats() {
      const r = await fetch('/api/stats');
      const s = await r.json();
      document.getElementById('stats').textContent =
        'Version: v' + s.CurrentVersion + ' | Tables: ' + s.Tables + ' | 4KB Pages: ' + s.DiskPages + ' | WAL LSN: ' + s.CurrentLSN;
    }
    async function runQuery() {
      const sql = document.getElementById('sql').value;
      const r = await fetch('/api/query', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({sql})});
      const d = await r.json();
      const out = document.getElementById('out');
      if (d.error) { out.innerHTML = '<pre style="color:#f87171">ERROR: ' + d.error + '</pre>'; return; }
      let html = '<p class="meta">Completed in ' + d.elapsed_ms.toFixed(2) + ' ms' + (d.message ? ' | ' + d.message : '') + '</p>';
      if (d.columns && d.columns.length) {
        if (d.columns.length === 1 && d.columns[0] === 'QUERY PLAN') {
          html += '<pre>' + d.rows[0][0] + '</pre>';
        } else {
          html += '<table><thead><tr>' + d.columns.map(c => '<th>' + c + '</th>').join('') + '</tr></thead><tbody>';
          html += (d.rows || []).map(row => '<tr>' + row.map(v => '<td>' + v + '</td>').join('') + '</tr>').join('');
          html += '</tbody></table>';
        }
      }
      out.innerHTML = html;
      loadStats();
    }
    loadStats();
  </script>
</body>
</html>`
