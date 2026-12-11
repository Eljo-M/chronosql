package optimizer

import (
	"fmt"
	"strings"

	"github.com/Eljo-M/chronosql/internal/sql"
	"github.com/Eljo-M/chronosql/internal/types"
)

// IndexStats stores physical metadata for a B+Tree index used by the cost model.
type IndexStats struct {
	Name       string
	Column     string
	TreeHeight int
	Unique     bool
}

// TableStats stores table-level and column-level statistics for cost-based optimization.
type TableStats struct {
	Name           string
	Schema         types.Schema
	RowCount       int
	PageCount      int
	DistinctCounts map[string]int
	MinVals        map[string]types.Value
	MaxVals        map[string]types.Value
	Indexes        []IndexStats
}

// CatalogStats provides table metadata and statistics to the optimizer.
type CatalogStats map[string]*TableStats

// Config controls optional optimizer overrides (used for benchmark ablations).
type Config struct {
	ForceSeqScan        bool
	ForceNestedLoopJoin bool
}

// PhysicalPlan is a node in the executable physical query plan tree.
type PhysicalPlan interface {
	EstimatedRows() float64
	EstimatedCost() float64
	Children() []PhysicalPlan
	Describe() string
}

// Explain formats a PhysicalPlan tree with indentation, estimated rows, and estimated cost.
func Explain(plan PhysicalPlan) string {
	var sb strings.Builder
	var walk func(n PhysicalPlan, depth int)
	walk = func(n PhysicalPlan, depth int) {
		indent := strings.Repeat("  ", depth)
		prefix := ""
		if depth > 0 {
			prefix = "-> "
		}
		fmt.Fprintf(&sb, "%s%s%s (cost=%.2f rows=%.0f)\n",
			indent, prefix, n.Describe(), n.EstimatedCost(), n.EstimatedRows())
		for _, ch := range n.Children() {
			walk(ch, depth+1)
		}
	}
	walk(plan, 0)
	return strings.TrimRight(sb.String(), "\n")
}

// PhysicalSeqScan performs a full table scan over visible MVCC rows.
type PhysicalSeqScan struct {
	Table         string
	Alias         string
	AsOfVersion   *uint64
	Filter        sql.Expr
	PrunedColumns []string
	EstRows       float64
	EstCost       float64
}

func (p *PhysicalSeqScan) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalSeqScan) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalSeqScan) Children() []PhysicalPlan { return nil }
func (p *PhysicalSeqScan) Describe() string {
	s := fmt.Sprintf("SeqScan on %s", p.Table)
	if p.Alias != "" && p.Alias != p.Table {
		s += " " + p.Alias
	}
	if p.AsOfVersion != nil {
		s += fmt.Sprintf(" [AS OF VERSION %d]", *p.AsOfVersion)
	}
	if len(p.PrunedColumns) > 0 {
		s += fmt.Sprintf(" [cols: %s]", strings.Join(p.PrunedColumns, ", "))
	}
	if p.Filter != nil {
		s += fmt.Sprintf(" [filter: %s]", p.Filter.String())
	}
	return s
}

// PhysicalIndexScan uses a disk-backed B+Tree index for point or range lookups.
type PhysicalIndexScan struct {
	Table          string
	Alias          string
	IndexName      string
	IndexColumn    string
	AsOfVersion    *uint64
	MinVal         *types.Value
	IncludeMin     bool
	MaxVal         *types.Value
	IncludeMax     bool
	ResidualFilter sql.Expr
	PrunedColumns  []string
	EstRows        float64
	EstCost        float64
}

func (p *PhysicalIndexScan) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalIndexScan) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalIndexScan) Children() []PhysicalPlan { return nil }
func (p *PhysicalIndexScan) Describe() string {
	var bound string
	if p.MinVal != nil && p.MaxVal != nil && p.IncludeMin && p.IncludeMax && types.Compare(*p.MinVal, *p.MaxVal) == 0 {
		bound = fmt.Sprintf("%s = %s", p.IndexColumn, p.MinVal.String())
	} else {
		lo := "-inf"
		hi := "+inf"
		lbr := "("
		rbr := ")"
		if p.MinVal != nil {
			lo = p.MinVal.String()
			if p.IncludeMin {
				lbr = "["
			}
		}
		if p.MaxVal != nil {
			hi = p.MaxVal.String()
			if p.IncludeMax {
				rbr = "]"
			}
		}
		bound = fmt.Sprintf("%s in %s%s, %s%s", p.IndexColumn, lbr, lo, hi, rbr)
	}
	s := fmt.Sprintf("IndexScan using %s on %s (%s)", p.IndexName, p.Table, bound)
	if p.AsOfVersion != nil {
		s += fmt.Sprintf(" [AS OF VERSION %d]", *p.AsOfVersion)
	}
	if p.ResidualFilter != nil {
		s += fmt.Sprintf(" [residual: %s]", p.ResidualFilter.String())
	}
	return s
}

// PhysicalFilter applies a post-join or post-scan predicate.
type PhysicalFilter struct {
	Child   PhysicalPlan
	Pred    sql.Expr
	EstRows float64
	EstCost float64
}

func (p *PhysicalFilter) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalFilter) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalFilter) Children() []PhysicalPlan { return []PhysicalPlan{p.Child} }
func (p *PhysicalFilter) Describe() string {
	return fmt.Sprintf("Filter (%s)", p.Pred.String())
}

// PhysicalNestedLoopJoin evaluates an arbitrary join predicate via nested loops.
type PhysicalNestedLoopJoin struct {
	Left     PhysicalPlan
	Right    PhysicalPlan
	JoinType sql.JoinType
	On       sql.Expr
	EstRows  float64
	EstCost  float64
}

func (p *PhysicalNestedLoopJoin) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalNestedLoopJoin) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalNestedLoopJoin) Children() []PhysicalPlan { return []PhysicalPlan{p.Left, p.Right} }
func (p *PhysicalNestedLoopJoin) Describe() string {
	jt := "Inner"
	if p.JoinType == sql.JoinLeft {
		jt = "Left"
	}
	return fmt.Sprintf("NestedLoopJoin [%s] (on: %s)", jt, p.On.String())
}

// PhysicalHashJoin builds an in-memory hash table on the smaller equi-join side and probes with the other.
type PhysicalHashJoin struct {
	Left      PhysicalPlan
	Right     PhysicalPlan
	JoinType  sql.JoinType
	LeftKey   *sql.ColumnRef
	RightKey  *sql.ColumnRef
	ExtraCond sql.Expr
	EstRows   float64
	EstCost   float64
}

func (p *PhysicalHashJoin) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalHashJoin) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalHashJoin) Children() []PhysicalPlan { return []PhysicalPlan{p.Left, p.Right} }
func (p *PhysicalHashJoin) Describe() string {
	jt := "Inner"
	if p.JoinType == sql.JoinLeft {
		jt = "Left"
	}
	return fmt.Sprintf("HashJoin [%s] (%s = %s)", jt, p.LeftKey.String(), p.RightKey.String())
}

// PhysicalAggregate evaluates GROUP BY + aggregate functions + HAVING.
type PhysicalAggregate struct {
	Child   PhysicalPlan
	GroupBy []sql.Expr
	Select  []sql.SelectItem
	Having  sql.Expr
	EstRows float64
	EstCost float64
}

func (p *PhysicalAggregate) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalAggregate) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalAggregate) Children() []PhysicalPlan { return []PhysicalPlan{p.Child} }
func (p *PhysicalAggregate) Describe() string {
	if len(p.GroupBy) == 0 {
		return "HashAggregate [scalar]"
	}
	keys := make([]string, len(p.GroupBy))
	for i, g := range p.GroupBy {
		keys[i] = g.String()
	}
	s := fmt.Sprintf("HashAggregate [group by: %s]", strings.Join(keys, ", "))
	if p.Having != nil {
		s += fmt.Sprintf(" [having: %s]", p.Having.String())
	}
	return s
}

// PhysicalProject evaluates final SELECT projections.
type PhysicalProject struct {
	Child   PhysicalPlan
	Items   []sql.SelectItem
	EstRows float64
	EstCost float64
}

func (p *PhysicalProject) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalProject) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalProject) Children() []PhysicalPlan { return []PhysicalPlan{p.Child} }
func (p *PhysicalProject) Describe() string {
	parts := make([]string, len(p.Items))
	for i, it := range p.Items {
		if it.Star {
			parts[i] = "*"
		} else if it.TableStar != "" {
			parts[i] = it.TableStar + ".*"
		} else if it.Alias != "" {
			parts[i] = it.Expr.String() + " AS " + it.Alias
		} else {
			parts[i] = it.Expr.String()
		}
	}
	return fmt.Sprintf("Project [%s]", strings.Join(parts, ", "))
}

// PhysicalSort sorts rows according to ORDER BY items.
type PhysicalSort struct {
	Child   PhysicalPlan
	OrderBy []sql.OrderByItem
	EstRows float64
	EstCost float64
}

func (p *PhysicalSort) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalSort) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalSort) Children() []PhysicalPlan { return []PhysicalPlan{p.Child} }
func (p *PhysicalSort) Describe() string {
	parts := make([]string, len(p.OrderBy))
	for i, o := range p.OrderBy {
		dir := "ASC"
		if o.Desc {
			dir = "DESC"
		}
		parts[i] = o.Expr.String() + " " + dir
	}
	return fmt.Sprintf("Sort [%s]", strings.Join(parts, ", "))
}

// PhysicalLimit caps the number of output rows.
type PhysicalLimit struct {
	Child   PhysicalPlan
	Limit   int
	EstRows float64
	EstCost float64
}

func (p *PhysicalLimit) EstimatedRows() float64   { return p.EstRows }
func (p *PhysicalLimit) EstimatedCost() float64   { return p.EstCost }
func (p *PhysicalLimit) Children() []PhysicalPlan { return []PhysicalPlan{p.Child} }
func (p *PhysicalLimit) Describe() string {
	return fmt.Sprintf("Limit (%d)", p.Limit)
}
