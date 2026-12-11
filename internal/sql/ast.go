package sql

import (
	"fmt"
	"strings"

	"github.com/Eljo-M/chronosql/internal/types"
)

// Statement is the root interface for all parsed SQL statements.
type Statement interface {
	stmtNode()
}

// Expr is the root interface for all SQL expressions.
type Expr interface {
	exprNode()
	String() string
}

// CreateTableStmt represents `CREATE TABLE name (col type [PRIMARY KEY] [NOT NULL], ...)`.
type CreateTableStmt struct {
	TableName string
	Columns   []types.ColumnDef
}

func (*CreateTableStmt) stmtNode() {}

// CreateIndexStmt represents `CREATE INDEX idx ON table (col)`.
type CreateIndexStmt struct {
	IndexName  string
	TableName  string
	ColumnName string
}

func (*CreateIndexStmt) stmtNode() {}

// InsertStmt represents `INSERT INTO table [(cols)] VALUES (...), (...)`.
type InsertStmt struct {
	TableName string
	Columns   []string
	Rows      [][]Expr
}

func (*InsertStmt) stmtNode() {}

// TableRef represents a table reference with optional alias and optional AS OF VERSION N.
type TableRef struct {
	Name        string
	Alias       string
	AsOfVersion *uint64
}

// JoinType identifies the join kind.
type JoinType uint8

const (
	JoinInner JoinType = iota
	JoinLeft
)

// JoinClause represents `[INNER|LEFT] JOIN table [alias] ON condition`.
type JoinClause struct {
	Type  JoinType
	Table TableRef
	On    Expr
}

// SelectItem represents a projected expression with optional alias or `*`.
type SelectItem struct {
	Star      bool
	TableStar string // e.g., t.*
	Expr      Expr
	Alias     string
}

// OrderByItem represents an ORDER BY expression and sort direction.
type OrderByItem struct {
	Expr Expr
	Desc bool
}

// SelectStmt represents a full SELECT query with optional JOIN, WHERE, GROUP BY, HAVING,
// ORDER BY, LIMIT, and AS OF VERSION N time-travel.
type SelectStmt struct {
	Columns     []SelectItem
	From        TableRef
	Joins       []JoinClause
	Where       Expr
	GroupBy     []Expr
	Having      Expr
	OrderBy     []OrderByItem
	Limit       *int
	AsOfVersion *uint64
}

func (*SelectStmt) stmtNode() {}

// SetClause represents a single `col = expr` assignment in UPDATE.
type SetClause struct {
	Column string
	Value  Expr
}

// UpdateStmt represents `UPDATE table SET col = expr, ... [WHERE expr]`.
type UpdateStmt struct {
	TableName string
	Set       []SetClause
	Where     Expr
}

func (*UpdateStmt) stmtNode() {}

// DeleteStmt represents `DELETE FROM table [WHERE expr]`.
type DeleteStmt struct {
	TableName string
	Where     Expr
}

func (*DeleteStmt) stmtNode() {}

// BeginStmt represents `BEGIN [TRANSACTION]`.
type BeginStmt struct{}

func (*BeginStmt) stmtNode() {}

// CommitStmt represents `COMMIT`.
type CommitStmt struct{}

func (*CommitStmt) stmtNode() {}

// RollbackStmt represents `ROLLBACK`.
type RollbackStmt struct{}

func (*RollbackStmt) stmtNode() {}

// ExplainStmt represents `EXPLAIN <Statement>`.
type ExplainStmt struct {
	Inner Statement
}

func (*ExplainStmt) stmtNode() {}

// --- Expressions ---

// LiteralExpr represents a constant scalar SQL literal.
type LiteralExpr struct {
	Val types.Value
}

func (*LiteralExpr) exprNode() {}
func (e *LiteralExpr) String() string {
	if e.Val.Type == types.TypeText {
		return fmt.Sprintf("'%s'", e.Val.Str)
	}
	return e.Val.String()
}

// ColumnRef represents an optionally table-qualified column identifier.
type ColumnRef struct {
	Table  string
	Column string
}

func (*ColumnRef) exprNode() {}
func (e *ColumnRef) String() string {
	if e.Table != "" {
		return e.Table + "." + e.Column
	}
	return e.Column
}

// BinaryExpr represents `Left Op Right`.
type BinaryExpr struct {
	Left  Expr
	Op    string // "=", "!=", "<", "<=", ">", ">=", "+", "-", "*", "/", "AND", "OR"
	Right Expr
}

func (*BinaryExpr) exprNode() {}
func (e *BinaryExpr) String() string {
	return fmt.Sprintf("(%s %s %s)", e.Left.String(), e.Op, e.Right.String())
}

// UnaryExpr represents `Op Expr` (e.g. `NOT x`, `-x`).
type UnaryExpr struct {
	Op   string
	Expr Expr
}

func (*UnaryExpr) exprNode() {}
func (e *UnaryExpr) String() string {
	return fmt.Sprintf("(%s %s)", e.Op, e.Expr.String())
}

// IsNullExpr represents `Expr IS [NOT] NULL`.
type IsNullExpr struct {
	Expr Expr
	Not  bool
}

func (*IsNullExpr) exprNode() {}
func (e *IsNullExpr) String() string {
	if e.Not {
		return fmt.Sprintf("(%s IS NOT NULL)", e.Expr.String())
	}
	return fmt.Sprintf("(%s IS NULL)", e.Expr.String())
}

// FuncCallExpr represents an aggregate or scalar function call such as COUNT(*), SUM(amount).
type FuncCallExpr struct {
	Name string // uppercase: COUNT, SUM, AVG, MIN, MAX
	Args []Expr
	Star bool // true for COUNT(*)
}

func (*FuncCallExpr) exprNode() {}
func (e *FuncCallExpr) String() string {
	if e.Star {
		return fmt.Sprintf("%s(*)", e.Name)
	}
	parts := make([]string, len(e.Args))
	for i, a := range e.Args {
		parts[i] = a.String()
	}
	return fmt.Sprintf("%s(%s)", e.Name, strings.Join(parts, ", "))
}
