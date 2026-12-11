package optimizer

import (
	"strings"
	"testing"

	"github.com/Eljo-M/chronosql/internal/sql"
	"github.com/Eljo-M/chronosql/internal/types"
)

func sampleCatalog() CatalogStats {
	return CatalogStats{
		"districts": {
			Name:      "districts",
			RowCount:  500,
			PageCount: 12,
			Schema: types.Schema{Columns: []types.ColumnDef{
				{Name: "id", Type: types.TypeInt, PrimaryKey: true},
				{Name: "name", Type: types.TypeText},
				{Name: "borough", Type: types.TypeText},
			}},
			DistinctCounts: map[string]int{"id": 500, "borough": 5},
			MinVals:        map[string]types.Value{"id": types.IntValue(1)},
			MaxVals:        map[string]types.Value{"id": types.IntValue(500)},
			Indexes: []IndexStats{
				{Name: "pk_districts_id", Column: "id", TreeHeight: 2, Unique: true},
			},
		},
		"grants": {
			Name:      "grants",
			RowCount:  100000,
			PageCount: 2500,
			Schema: types.Schema{Columns: []types.ColumnDef{
				{Name: "id", Type: types.TypeInt, PrimaryKey: true},
				{Name: "district_id", Type: types.TypeInt},
				{Name: "amount", Type: types.TypeFloat},
				{Name: "status", Type: types.TypeText},
			}},
			DistinctCounts: map[string]int{"id": 100000, "district_id": 500, "status": 4},
			MinVals:        map[string]types.Value{"id": types.IntValue(1), "amount": types.FloatValue(1000)},
			MaxVals:        map[string]types.Value{"id": types.IntValue(100000), "amount": types.FloatValue(5000000)},
			Indexes: []IndexStats{
				{Name: "pk_grants_id", Column: "id", TreeHeight: 3, Unique: true},
				{Name: "idx_grants_district", Column: "district_id", TreeHeight: 3, Unique: false},
			},
		},
	}
}

func TestOptimizerChoosesIndexScanAndConstantFolding(t *testing.T) {
	stmt, err := sql.Parse(`SELECT id, amount FROM grants WHERE id = 100 + 250;`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(stmt.(*sql.SelectStmt), sampleCatalog(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	explain := Explain(plan)
	if !strings.Contains(explain, "IndexScan using pk_grants_id") {
		t.Fatalf("expected IndexScan in plan, got:\n%s", explain)
	}
	if !strings.Contains(explain, "id = 350") {
		t.Fatalf("expected constant-folded predicate id = 350, got:\n%s", explain)
	}
}

func TestOptimizerChoosesSeqScanOnUnselectiveRange(t *testing.T) {
	stmt, err := sql.Parse(`SELECT id, amount FROM grants WHERE id >= 1000;`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(stmt.(*sql.SelectStmt), sampleCatalog(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	explain := Explain(plan)
	if !strings.Contains(explain, "SeqScan on grants") {
		t.Fatalf("expected SeqScan for 99%% range scan, got:\n%s", explain)
	}
}

func TestOptimizerChoosesHashJoinAndPredicatePushdown(t *testing.T) {
	stmt, err := sql.Parse(`
		SELECT d.name, g.amount
		FROM districts d
		JOIN grants g ON d.id = g.district_id
		WHERE g.district_id = 42 AND d.borough = 'Queens';
	`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(stmt.(*sql.SelectStmt), sampleCatalog(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	explain := Explain(plan)
	if !strings.Contains(explain, "HashJoin") {
		t.Fatalf("expected HashJoin, got:\n%s", explain)
	}
	if !strings.Contains(explain, "IndexScan using idx_grants_district") {
		t.Fatalf("expected pushed-down IndexScan on grants.district_id, got:\n%s", explain)
	}

	// Verify ForceNestedLoopJoin override works for ablation benchmarks.
	nljPlan, err := Optimize(stmt.(*sql.SelectStmt), sampleCatalog(), Config{ForceNestedLoopJoin: true})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(Explain(nljPlan), "NestedLoopJoin") {
		t.Fatalf("expected NestedLoopJoin under ForceNestedLoopJoin, got:\n%s", Explain(nljPlan))
	}
}
