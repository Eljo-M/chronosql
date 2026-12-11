package sql

import (
	"testing"
)

func TestParseStatements(t *testing.T) {
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "create_table",
			sql:  `CREATE TABLE grants (id INT PRIMARY KEY, district_id INT NOT NULL, title TEXT, amount FLOAT, active BOOL);`,
		},
		{
			name: "create_index",
			sql:  `CREATE INDEX idx_grants_district ON grants (district_id);`,
		},
		{
			name: "insert_multi",
			sql:  `INSERT INTO grants (id, district_id, title, amount, active) VALUES (1, 10, 'STEM Lab', 250000.50, TRUE), (2, 10, 'Library', 120000, FALSE);`,
		},
		{
			name: "select_join_group_having_order_limit_as_of",
			sql: `SELECT d.name, COUNT(*) AS cnt, SUM(g.amount) AS total
				  FROM districts d AS OF VERSION 4
				  JOIN grants g ON d.id = g.district_id
				  WHERE g.amount >= 50000 AND g.active = TRUE
				  GROUP BY d.name
				  HAVING SUM(g.amount) > 100000
				  ORDER BY total DESC
				  LIMIT 5;`,
		},
		{
			name: "update",
			sql:  `UPDATE grants SET amount = amount - 15000, active = FALSE WHERE id = 2;`,
		},
		{
			name: "delete",
			sql:  `DELETE FROM grants WHERE amount <= 0;`,
		},
		{
			name: "txn_control",
			sql:  `BEGIN TRANSACTION;`,
		},
		{
			name: "commit",
			sql:  `COMMIT;`,
		},
		{
			name: "rollback",
			sql:  `ROLLBACK;`,
		},
		{
			name: "explain_as_of",
			sql:  `EXPLAIN SELECT id, amount FROM grants AS OF VERSION 2 WHERE district_id = 10;`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%s) failed: %v", tc.name, err)
			}
			if stmt == nil {
				t.Fatalf("Parse(%s) returned nil stmt", tc.name)
			}
		})
	}
}

func TestParseAsOfVersionAndPrecedence(t *testing.T) {
	stmt, err := Parse(`SELECT a + b * 2 FROM items AS OF VERSION 7 WHERE x = 1 OR y = 2 AND z = 3;`)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		t.Fatalf("expected SelectStmt, got %T", stmt)
	}
	if sel.AsOfVersion == nil || *sel.AsOfVersion != 7 {
		t.Fatalf("expected AsOfVersion=7, got %v", sel.AsOfVersion)
	}
	// Verify operator precedence: x = 1 OR (y = 2 AND z = 3)
	orExpr, ok := sel.Where.(*BinaryExpr)
	if !ok || orExpr.Op != "OR" {
		t.Fatalf("expected top-level OR, got %v", sel.Where)
	}
	andExpr, ok := orExpr.Right.(*BinaryExpr)
	if !ok || andExpr.Op != "AND" {
		t.Fatalf("expected right child AND, got %v", orExpr.Right)
	}
	// Verify arithmetic precedence: a + (b * 2)
	addExpr, ok := sel.Columns[0].Expr.(*BinaryExpr)
	if !ok || addExpr.Op != "+" {
		t.Fatalf("expected top-level +, got %v", sel.Columns[0].Expr)
	}
	mulExpr, ok := addExpr.Right.(*BinaryExpr)
	if !ok || mulExpr.Op != "*" {
		t.Fatalf("expected right child *, got %v", addExpr.Right)
	}
}

func TestParseInvalidSQL(t *testing.T) {
	bad := []string{
		"SELECT FROM;",
		"INSERT INTO t VALUES (1, 2",
		"UPDATE t SET a = 'unterminated",
		"SELECT * FROM t AS OF VERSION abc;",
	}
	for _, q := range bad {
		if _, err := Parse(q); err == nil {
			t.Fatalf("expected syntax error for %q, got nil", q)
		}
	}
}
