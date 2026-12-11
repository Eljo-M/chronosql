package demo

import (
	"fmt"
	"io"
	"strings"

	"github.com/Eljo-M/chronosql/internal/engine"
	"github.com/Eljo-M/chronosql/internal/types"
)

// AuditMilestones records the MVCC commit versions of each civic budget phase
// so auditors can time-travel via `AS OF VERSION N`.
type AuditMilestones struct {
	VAdopted    uint64 // Initial FY2027 adopted budget
	VAmendment1 uint64 // Mid-year STEM & Title I supplement
	VClawback   uint64 // Q3 capital reallocation and unused-fund clawback
	VFinal      uint64 // Final reconciled FY2027 ledger
}

// SeedCivicBudget populates db with a realistic public-school and community-grant
// budget dataset across multiple MVCC versions representing allocations, amendments,
// and clawbacks.
func SeedCivicBudget(db *engine.DB) (AuditMilestones, error) {
	var m AuditMilestones

	ddl := []string{
		`CREATE TABLE districts (
			id INT PRIMARY KEY,
			code TEXT NOT NULL,
			borough TEXT NOT NULL,
			students INT NOT NULL
		);`,
		`CREATE TABLE grants (
			id INT PRIMARY KEY,
			district_id INT NOT NULL,
			program TEXT NOT NULL,
			category TEXT NOT NULL,
			amount FLOAT NOT NULL,
			status TEXT NOT NULL
		);`,
		`CREATE INDEX idx_grants_district ON grants (district_id);`,
		`CREATE INDEX idx_grants_category ON grants (category);`,
	}
	for _, q := range ddl {
		if _, err := db.Execute(q); err != nil {
			return m, fmt.Errorf("seed ddl: %w", err)
		}
	}

	if _, err := db.Execute(`INSERT INTO districts VALUES
		(1, 'D02', 'Manhattan', 61200),
		(2, 'D10', 'Bronx', 49800),
		(3, 'D20', 'Brooklyn', 46500),
		(4, 'D24', 'Queens', 55900),
		(5, 'D31', 'Staten Island', 58400);`); err != nil {
		return m, err
	}

	// Phase 1: Initial FY2027 Adopted Budget (atomic transaction).
	if _, err := db.Execute(`BEGIN;`); err != nil {
		return m, err
	}
	if _, err := db.Execute(`INSERT INTO grants VALUES
		(101, 1, 'PS 116 Robotics & Maker Lab', 'STEM', 420000, 'ADOPTED'),
		(102, 1, 'Lower East Side Youth Literacy', 'LITERACY', 280000, 'ADOPTED'),
		(103, 2, 'Bronx Science Pipeline', 'STEM', 510000, 'ADOPTED'),
		(104, 2, 'After-School Nutrition & Tutoring', 'COMMUNITY', 390000, 'ADOPTED'),
		(105, 3, 'Bay Ridge Bilingual Library', 'LITERACY', 310000, 'ADOPTED'),
		(106, 3, 'Brooklyn Robotics League', 'STEM', 275000, 'ADOPTED'),
		(107, 4, 'Corona Dual-Language Expansion', 'LITERACY', 460000, 'ADOPTED'),
		(108, 4, 'Queens Public School HVAC Upgrade', 'CAPITAL', 850000, 'ADOPTED'),
		(109, 5, 'Staten Island CS4All Labs', 'STEM', 440000, 'ADOPTED'),
		(110, 5, 'North Shore Community Arts Center', 'COMMUNITY', 265000, 'ADOPTED');`); err != nil {
		return m, err
	}
	res, err := db.Execute(`COMMIT;`)
	if err != nil {
		return m, err
	}
	m.VAdopted = res.CommitVersion

	// Phase 2: Mid-Year Amendment 1 (STEM expansion + emergency literacy grant).
	if _, err := db.Execute(`BEGIN;`); err != nil {
		return m, err
	}
	if _, err := db.Execute(`UPDATE grants SET amount = amount + 125000, status = 'AMENDED' WHERE id = 103;`); err != nil {
		return m, err
	}
	if _, err := db.Execute(`UPDATE grants SET amount = amount + 85000, status = 'AMENDED' WHERE id = 109;`); err != nil {
		return m, err
	}
	if _, err := db.Execute(`INSERT INTO grants VALUES (111, 4, 'Elmhurst Reading Coaches', 'LITERACY', 195000, 'AMENDED');`); err != nil {
		return m, err
	}
	res, err = db.Execute(`COMMIT;`)
	if err != nil {
		return m, err
	}
	m.VAmendment1 = res.CommitVersion

	// Phase 3: Q3 Clawback & Capital Reallocation.
	if _, err := db.Execute(`BEGIN;`); err != nil {
		return m, err
	}
	// Partial clawback on delayed HVAC project.
	if _, err := db.Execute(`UPDATE grants SET amount = amount - 200000, status = 'CLAWBACK_PARTIAL' WHERE id = 108;`); err != nil {
		return m, err
	}
	// Full clawback on unspent literacy pilot.
	if _, err := db.Execute(`DELETE FROM grants WHERE id = 102;`); err != nil {
		return m, err
	}
	res, err = db.Execute(`COMMIT;`)
	if err != nil {
		return m, err
	}
	m.VClawback = res.CommitVersion

	// Phase 4: Final Reconciled Distribution (reinvest clawed-back funds into Bronx & Staten Island).
	if _, err := db.Execute(`BEGIN;`); err != nil {
		return m, err
	}
	if _, err := db.Execute(`UPDATE grants SET amount = amount + 150000, status = 'RECONCILED' WHERE id = 104;`); err != nil {
		return m, err
	}
	if _, err := db.Execute(`UPDATE grants SET amount = amount + 110000, status = 'RECONCILED' WHERE id = 110;`); err != nil {
		return m, err
	}
	res, err = db.Execute(`COMMIT;`)
	if err != nil {
		return m, err
	}
	m.VFinal = res.CommitVersion

	return m, nil
}

// RunCivicAuditShowcase executes the full interactive audit report, printing
// EXPLAIN plans and AS OF VERSION time-travel diffs to w.
func RunCivicAuditShowcase(db *engine.DB, w io.Writer) error {
	m, err := SeedCivicBudget(db)
	if err != nil {
		return err
	}

	fmt.Fprintln(w, "========================================================================")
	fmt.Fprintln(w, "ChronoSQL Civic Public-Budget Audit Showcase (FY2027 School & Grant Ledger)")
	fmt.Fprintln(w, "========================================================================")
	fmt.Fprintf(w, "Recorded MVCC Milestones: Adopted=v%d | Amendment1=v%d | Clawback=v%d | Final=v%d\n\n",
		m.VAdopted, m.VAmendment1, m.VClawback, m.VFinal)

	// 1. Show Cost-Based Optimizer EXPLAIN plan.
	explainSQL := `EXPLAIN SELECT d.borough, COUNT(*) AS grants_count, SUM(g.amount) AS total_usd
		FROM districts d
		JOIN grants g ON d.id = g.district_id
		WHERE g.category = 'STEM'
		GROUP BY d.borough
		ORDER BY total_usd DESC;`
	expRes, err := db.Execute(explainSQL)
	if err != nil {
		return err
	}
	fmt.Fprintln(w, "[1] Cost-Based Optimizer Plan (EXPLAIN):")
	fmt.Fprintln(w, expRes.Rows[0][0].Str)
	fmt.Fprintln(w)

	// 2. Compare borough totals at Adopted (vAdopted) vs Final (vFinal) using AS OF VERSION.
	qAdopted := fmt.Sprintf(`
		SELECT d.borough, COUNT(*) AS grants, SUM(g.amount) AS total_usd
		FROM districts d
		JOIN grants g AS OF VERSION %d ON d.id = g.district_id
		GROUP BY d.borough
		ORDER BY d.borough ASC;`, m.VAdopted)
	resAdopted, err := db.Execute(qAdopted)
	if err != nil {
		return err
	}

	qFinal := fmt.Sprintf(`
		SELECT d.borough, COUNT(*) AS grants, SUM(g.amount) AS total_usd
		FROM districts d
		JOIN grants g AS OF VERSION %d ON d.id = g.district_id
		GROUP BY d.borough
		ORDER BY d.borough ASC;`, m.VFinal)
	resFinal, err := db.Execute(qFinal)
	if err != nil {
		return err
	}

	fmt.Fprintf(w, "[2] Time-Travel Audit Diff: Adopted (AS OF VERSION %d) vs. Final (AS OF VERSION %d)\n", m.VAdopted, m.VFinal)
	fmt.Fprintf(w, "%-16s | %12s | %12s | %12s\n", "Borough", "Adopted ($)", "Final ($)", "Net Delta ($)")
	fmt.Fprintln(w, strings.Repeat("-", 62))

	adoptedMap := make(map[string]float64)
	for _, r := range resAdopted.Rows {
		f, _ := r[2].AsFloat64()
		adoptedMap[r[0].Str] = f
	}
	var sumAdopted, sumFinal float64
	for _, r := range resFinal.Rows {
		borough := r[0].Str
		fin, _ := r[2].AsFloat64()
		ado := adoptedMap[borough]
		delta := fin - ado
		sumAdopted += ado
		sumFinal += fin
		fmt.Fprintf(w, "%-16s | %12.0f | %12.0f | %+12.0f\n", borough, ado, fin, delta)
	}
	fmt.Fprintln(w, strings.Repeat("-", 62))
	fmt.Fprintf(w, "%-16s | %12.0f | %12.0f | %+12.0f\n\n", "TOTAL", sumAdopted, sumFinal, sumFinal-sumAdopted)

	// 3. Prove deleted grant (ID 102) is still auditable at vAdopted while gone at vClawback.
	qOldGrant := fmt.Sprintf(`SELECT id, program, amount, status FROM grants AS OF VERSION %d WHERE id = 102;`, m.VAdopted)
	resOld, err := db.Execute(qOldGrant)
	if err != nil {
		return err
	}
	qNewGrant := fmt.Sprintf(`SELECT id, program, amount, status FROM grants AS OF VERSION %d WHERE id = 102;`, m.VClawback)
	resNew, err := db.Execute(qNewGrant)
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "[3] Clawback Traceability (Grant #102):\n")
	if len(resOld.Rows) == 1 {
		fmt.Fprintf(w, "  AS OF VERSION %d: %s ($%.0f, status=%s)\n",
			m.VAdopted, resOld.Rows[0][1].Str, resOld.Rows[0][2].Float, resOld.Rows[0][3].Str)
	}
	fmt.Fprintf(w, "  AS OF VERSION %d: %d rows (clawed back and removed from active ledger)\n", m.VClawback, len(resNew.Rows))
	return nil
}

// FormatTable renders a query Result into an aligned ASCII table.
func FormatTable(res *engine.Result) string {
	if res == nil {
		return ""
	}
	if len(res.Columns) == 0 {
		return res.Message
	}
	widths := make([]int, len(res.Columns))
	for i, c := range res.Columns {
		widths[i] = len(c)
	}
	strRows := make([][]string, len(res.Rows))
	for ri, row := range res.Rows {
		sr := make([]string, len(row))
		for ci, v := range row {
			s := formatVal(v)
			sr[ci] = s
			if ci < len(widths) && len(s) > widths[ci] {
				widths[ci] = len(s)
			}
		}
		strRows[ri] = sr
	}

	var sb strings.Builder
	writeRow := func(cells []string) {
		for i, cell := range cells {
			if i > 0 {
				sb.WriteString(" | ")
			}
			sb.WriteString(cell)
			if pad := widths[i] - len(cell); pad > 0 {
				sb.WriteString(strings.Repeat(" ", pad))
			}
		}
		sb.WriteByte('\n')
	}

	writeRow(res.Columns)
	for i, w := range widths {
		if i > 0 {
			sb.WriteString("-+-")
		}
		sb.WriteString(strings.Repeat("-", w))
	}
	sb.WriteByte('\n')
	for _, sr := range strRows {
		writeRow(sr)
	}
	fmt.Fprintf(&sb, "(%d rows)\n", len(strRows))
	return sb.String()
}

func formatVal(v types.Value) string {
	if v.Type == types.TypeFloat {
		if v.Float == float64(int64(v.Float)) {
			return fmt.Sprintf("%.0f", v.Float)
		}
		return fmt.Sprintf("%.2f", v.Float)
	}
	return v.String()
}
