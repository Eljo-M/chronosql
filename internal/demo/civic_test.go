package demo

import (
	"bytes"
	"strings"
	"testing"

	"github.com/Eljo-M/chronosql/internal/engine"
)

func TestCivicAuditShowcase(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, engine.Options{SyncOnCommit: false})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var buf bytes.Buffer
	if err := RunCivicAuditShowcase(db, &buf); err != nil {
		t.Fatalf("RunCivicAuditShowcase failed: %v", err)
	}
	out := buf.String()
	for _, mustContain := range []string{
		"ChronoSQL Civic Public-Budget Audit Showcase",
		"Cost-Based Optimizer Plan (EXPLAIN)",
		"Time-Travel Audit Diff",
		"Staten Island",
		"Clawback Traceability (Grant #102)",
		"0 rows (clawed back",
	} {
		if !strings.Contains(out, mustContain) {
			t.Fatalf("demo output missing %q:\n%s", mustContain, out)
		}
	}
}
