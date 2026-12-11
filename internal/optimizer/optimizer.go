package optimizer

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/Eljo-M/chronosql/internal/sql"
	"github.com/Eljo-M/chronosql/internal/types"
)

const (
	seqPageCost    = 1.0
	randomPageCost = 3.5
	cpuTupleCost   = 0.01
	cpuIndexCost   = 0.005
	hashBuildCost  = 0.02
	hashProbeCost  = 0.015
	nljTupleCost   = 0.015
)

// Optimize transforms a parsed SelectStmt through rule-based passes (constant folding,
// predicate pushdown, projection pruning) and cost-based physical planning.
func Optimize(stmt *sql.SelectStmt, catalog CatalogStats, cfg Config) (PhysicalPlan, error) {
	// Collect canonical scan aliases and validate tables exist in catalog.
	aliasToTable := make(map[string]string)   // canonicalAlias(lower) -> tableName(lower)
	refToCanonical := make(map[string]string) // alias or tableName(lower) -> canonicalAlias(lower)
	var canonicalOrder []string
	registerRef := func(ref sql.TableRef) error {
		tname := strings.ToLower(ref.Name)
		if _, ok := catalog[tname]; !ok {
			return fmt.Errorf("table %q does not exist", ref.Name)
		}
		alias := tname
		if ref.Alias != "" {
			alias = strings.ToLower(ref.Alias)
		}
		aliasToTable[alias] = tname
		refToCanonical[alias] = alias
		if _, exists := refToCanonical[tname]; !exists {
			refToCanonical[tname] = alias
		}
		canonicalOrder = append(canonicalOrder, alias)
		return nil
	}

	if err := registerRef(stmt.From); err != nil {
		return nil, err
	}
	for _, j := range stmt.Joins {
		if err := registerRef(j.Table); err != nil {
			return nil, err
		}
	}

	// Rule 1: Constant Folding on WHERE, JOIN ON, HAVING, and SELECT expressions.
	whereExpr := FoldConstants(stmt.Where)
	havingExpr := FoldConstants(stmt.Having)

	// Rule 2: Predicate Pushdown - split WHERE into AND conjuncts and push single-table predicates down.
	conjuncts := splitConjuncts(whereExpr)
	pushedByAlias := make(map[string][]sql.Expr)
	var residualWhere []sql.Expr

	for _, c := range conjuncts {
		tables := referencedTables(c, canonicalOrder, aliasToTable, refToCanonical, catalog)
		if len(tables) == 1 {
			for alias := range tables {
				pushedByAlias[alias] = append(pushedByAlias[alias], c)
			}
		} else {
			residualWhere = append(residualWhere, c)
		}
	}

	// Rule 3: Projection Pruning - determine which columns are needed per table.
	prunedByTable := computePrunedColumns(stmt, catalog)

	// Build base scan for FROM table using cost-based access path selection.
	fromAlias := strings.ToLower(stmt.From.Name)
	if stmt.From.Alias != "" {
		fromAlias = strings.ToLower(stmt.From.Alias)
	}
	asOf := stmt.AsOfVersion
	if stmt.From.AsOfVersion != nil {
		asOf = stmt.From.AsOfVersion
	}

	fromPred := combineConjuncts(pushedByAlias[fromAlias])
	delete(pushedByAlias, fromAlias)
	leftPlan := planScan(stmt.From, fromAlias, asOf, fromPred, prunedByTable[strings.ToLower(stmt.From.Name)], catalog, cfg)

	// Track tables currently present on the left side of joins.
	leftAliases := map[string]bool{
		fromAlias:                       true,
		strings.ToLower(stmt.From.Name): true,
	}

	// Plan each JOIN using cost-based join selection (Hash Join vs. Nested-Loop Join).
	for _, j := range stmt.Joins {
		jAlias := strings.ToLower(j.Table.Name)
		if j.Table.Alias != "" {
			jAlias = strings.ToLower(j.Table.Alias)
		}
		jAsOf := stmt.AsOfVersion
		if j.Table.AsOfVersion != nil {
			jAsOf = j.Table.AsOfVersion
		}
		// Only push WHERE predicates below INNER JOIN (for LEFT JOIN, filtering right side changes outer semantics).
		var rightPred sql.Expr
		if j.Type == sql.JoinInner {
			rightPred = combineConjuncts(pushedByAlias[jAlias])
		} else if len(pushedByAlias[jAlias]) > 0 {
			residualWhere = append(residualWhere, pushedByAlias[jAlias]...)
		}
		delete(pushedByAlias, jAlias)

		rightPlan := planScan(j.Table, jAlias, jAsOf, rightPred, prunedByTable[strings.ToLower(j.Table.Name)], catalog, cfg)
		onExpr := FoldConstants(j.On)
		leftPlan = planJoin(leftPlan, rightPlan, j.Type, onExpr, leftAliases, jAlias, strings.ToLower(j.Table.Name), catalog, cfg)
		leftAliases[jAlias] = true
		leftAliases[strings.ToLower(j.Table.Name)] = true
	}

	curPlan := leftPlan

	// Safety net: any unconsumed pushed predicates must still be evaluated as residual filters.
	for _, remExprs := range pushedByAlias {
		residualWhere = append(residualWhere, remExprs...)
	}

	// Residual WHERE filter (cross-table predicates or LEFT JOIN right-side predicates).
	if len(residualWhere) > 0 {
		rem := combineConjuncts(residualWhere)
		estRows := math.Max(1, curPlan.EstimatedRows()*0.33)
		curPlan = &PhysicalFilter{
			Child:   curPlan,
			Pred:    rem,
			EstRows: estRows,
			EstCost: curPlan.EstimatedCost() + curPlan.EstimatedRows()*cpuTupleCost,
		}
	}

	// Aggregation / GROUP BY / HAVING vs. simple Projection.
	if hasAggregation(stmt) {
		estGroups := curPlan.EstimatedRows()
		if len(stmt.GroupBy) == 0 {
			estGroups = 1
		} else {
			estGroups = math.Max(1, math.Min(curPlan.EstimatedRows(), curPlan.EstimatedRows()*0.2))
		}
		if havingExpr != nil {
			estGroups = math.Max(1, estGroups*0.5)
		}
		curPlan = &PhysicalAggregate{
			Child:   curPlan,
			GroupBy: stmt.GroupBy,
			Select:  stmt.Columns,
			Having:  havingExpr,
			EstRows: estGroups,
			EstCost: curPlan.EstimatedCost() + curPlan.EstimatedRows()*hashBuildCost,
		}
	} else {
		curPlan = &PhysicalProject{
			Child:   curPlan,
			Items:   stmt.Columns,
			EstRows: curPlan.EstimatedRows(),
			EstCost: curPlan.EstimatedCost() + curPlan.EstimatedRows()*0.002,
		}
	}

	// ORDER BY Sort.
	if len(stmt.OrderBy) > 0 {
		n := math.Max(1, curPlan.EstimatedRows())
		sortCost := n * math.Log2(n+1) * 0.01
		curPlan = &PhysicalSort{
			Child:   curPlan,
			OrderBy: stmt.OrderBy,
			EstRows: curPlan.EstimatedRows(),
			EstCost: curPlan.EstimatedCost() + sortCost,
		}
	}

	// LIMIT.
	if stmt.Limit != nil {
		est := math.Min(curPlan.EstimatedRows(), float64(*stmt.Limit))
		curPlan = &PhysicalLimit{
			Child:   curPlan,
			Limit:   *stmt.Limit,
			EstRows: est,
			EstCost: curPlan.EstimatedCost() + 0.01,
		}
	}

	return curPlan, nil
}

// FoldConstants evaluates constant sub-expressions at compile time.
func FoldConstants(expr sql.Expr) sql.Expr {
	if expr == nil {
		return nil
	}
	switch e := expr.(type) {
	case *sql.BinaryExpr:
		left := FoldConstants(e.Left)
		right := FoldConstants(e.Right)
		ll, lok := left.(*sql.LiteralExpr)
		rl, rok := right.(*sql.LiteralExpr)
		if lok && rok {
			if folded, ok := evalConstBinary(ll.Val, e.Op, rl.Val); ok {
				return &sql.LiteralExpr{Val: folded}
			}
		}
		// Boolean identity simplifications: TRUE AND x -> x, FALSE OR x -> x
		if e.Op == "AND" {
			if lok && ll.Val.Type == types.TypeBool {
				if ll.Val.Bool {
					return right
				}
				return &sql.LiteralExpr{Val: types.BoolValue(false)}
			}
			if rok && rl.Val.Type == types.TypeBool {
				if rl.Val.Bool {
					return left
				}
				return &sql.LiteralExpr{Val: types.BoolValue(false)}
			}
		}
		if e.Op == "OR" {
			if lok && ll.Val.Type == types.TypeBool {
				if !ll.Val.Bool {
					return right
				}
				return &sql.LiteralExpr{Val: types.BoolValue(true)}
			}
			if rok && rl.Val.Type == types.TypeBool {
				if !rl.Val.Bool {
					return left
				}
				return &sql.LiteralExpr{Val: types.BoolValue(true)}
			}
		}
		return &sql.BinaryExpr{Left: left, Op: e.Op, Right: right}
	case *sql.UnaryExpr:
		inner := FoldConstants(e.Expr)
		if lit, ok := inner.(*sql.LiteralExpr); ok {
			if e.Op == "NOT" && lit.Val.Type == types.TypeBool {
				return &sql.LiteralExpr{Val: types.BoolValue(!lit.Val.Bool)}
			}
			if e.Op == "-" && lit.Val.Type == types.TypeInt {
				return &sql.LiteralExpr{Val: types.IntValue(-lit.Val.Int)}
			}
			if e.Op == "-" && lit.Val.Type == types.TypeFloat {
				return &sql.LiteralExpr{Val: types.FloatValue(-lit.Val.Float)}
			}
		}
		return &sql.UnaryExpr{Op: e.Op, Expr: inner}
	default:
		return expr
	}
}

func evalConstBinary(a types.Value, op string, b types.Value) (types.Value, bool) {
	if a.IsNull() || b.IsNull() {
		return types.NullValue(), false
	}
	switch op {
	case "+", "-", "*", "/":
		if a.Type == types.TypeInt && b.Type == types.TypeInt {
			switch op {
			case "+":
				return types.IntValue(a.Int + b.Int), true
			case "-":
				return types.IntValue(a.Int - b.Int), true
			case "*":
				return types.IntValue(a.Int * b.Int), true
			case "/":
				if b.Int == 0 {
					return types.NullValue(), false
				}
				return types.IntValue(a.Int / b.Int), true
			}
		}
		af, aok := a.AsFloat64()
		bf, bok := b.AsFloat64()
		if aok && bok {
			switch op {
			case "+":
				return types.FloatValue(af + bf), true
			case "-":
				return types.FloatValue(af - bf), true
			case "*":
				return types.FloatValue(af * bf), true
			case "/":
				if bf == 0 {
					return types.NullValue(), false
				}
				return types.FloatValue(af / bf), true
			}
		}
	case "=", "!=", "<", "<=", ">", ">=":
		cmp := types.Compare(a, b)
		switch op {
		case "=":
			return types.BoolValue(cmp == 0), true
		case "!=":
			return types.BoolValue(cmp != 0), true
		case "<":
			return types.BoolValue(cmp < 0), true
		case "<=":
			return types.BoolValue(cmp <= 0), true
		case ">":
			return types.BoolValue(cmp > 0), true
		case ">=":
			return types.BoolValue(cmp >= 0), true
		}
	case "AND":
		if a.Type == types.TypeBool && b.Type == types.TypeBool {
			return types.BoolValue(a.Bool && b.Bool), true
		}
	case "OR":
		if a.Type == types.TypeBool && b.Type == types.TypeBool {
			return types.BoolValue(a.Bool || b.Bool), true
		}
	}
	return types.NullValue(), false
}

func splitConjuncts(e sql.Expr) []sql.Expr {
	if e == nil {
		return nil
	}
	if be, ok := e.(*sql.BinaryExpr); ok && be.Op == "AND" {
		return append(splitConjuncts(be.Left), splitConjuncts(be.Right)...)
	}
	return []sql.Expr{e}
}

func combineConjuncts(exprs []sql.Expr) sql.Expr {
	if len(exprs) == 0 {
		return nil
	}
	cur := exprs[0]
	for i := 1; i < len(exprs); i++ {
		cur = &sql.BinaryExpr{Left: cur, Op: "AND", Right: exprs[i]}
	}
	return cur
}

func referencedTables(expr sql.Expr, canonicalOrder []string, aliasToTable, refToCanonical map[string]string, catalog CatalogStats) map[string]bool {
	out := make(map[string]bool)
	var walk func(e sql.Expr)
	walk = func(e sql.Expr) {
		if e == nil {
			return
		}
		switch n := e.(type) {
		case *sql.ColumnRef:
			if n.Table != "" {
				lt := strings.ToLower(n.Table)
				if canon, ok := refToCanonical[lt]; ok {
					out[canon] = true
				} else {
					out[lt] = true
				}
			} else {
				// Deterministically find all registered tables owning this column.
				for _, alias := range canonicalOrder {
					tname := aliasToTable[alias]
					if ts, ok := catalog[tname]; ok && ts.Schema.ColumnIndex(n.Column) >= 0 {
						out[alias] = true
					}
				}
			}
		case *sql.BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *sql.UnaryExpr:
			walk(n.Expr)
		case *sql.IsNullExpr:
			walk(n.Expr)
		case *sql.FuncCallExpr:
			for _, a := range n.Args {
				walk(a)
			}
		}
	}
	walk(expr)
	return out
}

func computePrunedColumns(stmt *sql.SelectStmt, catalog CatalogStats) map[string][]string {
	// If SELECT * is used, no columns are pruned.
	for _, item := range stmt.Columns {
		if item.Star || item.TableStar != "" {
			return map[string][]string{}
		}
	}

	aliasToTable := map[string]string{
		strings.ToLower(stmt.From.Name): strings.ToLower(stmt.From.Name),
	}
	if stmt.From.Alias != "" {
		aliasToTable[strings.ToLower(stmt.From.Alias)] = strings.ToLower(stmt.From.Name)
	}
	for _, j := range stmt.Joins {
		tn := strings.ToLower(j.Table.Name)
		aliasToTable[tn] = tn
		if j.Table.Alias != "" {
			aliasToTable[strings.ToLower(j.Table.Alias)] = tn
		}
	}

	needed := make(map[string]map[string]bool)
	addCol := func(c *sql.ColumnRef) {
		if c.Table != "" {
			if tn, ok := aliasToTable[strings.ToLower(c.Table)]; ok {
				if needed[tn] == nil {
					needed[tn] = make(map[string]bool)
				}
				needed[tn][strings.ToLower(c.Column)] = true
			}
			return
		}
		for _, tn := range aliasToTable {
			if ts, ok := catalog[tn]; ok && ts.Schema.ColumnIndex(c.Column) >= 0 {
				if needed[tn] == nil {
					needed[tn] = make(map[string]bool)
				}
				needed[tn][strings.ToLower(c.Column)] = true
			}
		}
	}

	var walk func(e sql.Expr)
	walk = func(e sql.Expr) {
		if e == nil {
			return
		}
		switch n := e.(type) {
		case *sql.ColumnRef:
			addCol(n)
		case *sql.BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *sql.UnaryExpr:
			walk(n.Expr)
		case *sql.IsNullExpr:
			walk(n.Expr)
		case *sql.FuncCallExpr:
			for _, a := range n.Args {
				walk(a)
			}
		}
	}

	for _, it := range stmt.Columns {
		walk(it.Expr)
	}
	for _, j := range stmt.Joins {
		walk(j.On)
	}
	walk(stmt.Where)
	for _, g := range stmt.GroupBy {
		walk(g)
	}
	walk(stmt.Having)
	for _, o := range stmt.OrderBy {
		walk(o.Expr)
	}

	res := make(map[string][]string, len(needed))
	for tn, cols := range needed {
		list := make([]string, 0, len(cols))
		for c := range cols {
			list = append(list, c)
		}
		sort.Strings(list)
		res[tn] = list
	}
	return res
}

func estimateSelectivity(pred sql.Expr, ts *TableStats) float64 {
	if pred == nil {
		return 1.0
	}
	switch e := pred.(type) {
	case *sql.BinaryExpr:
		switch e.Op {
		case "AND":
			return math.Max(0.0001, estimateSelectivity(e.Left, ts)*estimateSelectivity(e.Right, ts))
		case "OR":
			s1 := estimateSelectivity(e.Left, ts)
			s2 := estimateSelectivity(e.Right, ts)
			return math.Min(1.0, s1+s2-s1*s2)
		case "=":
			if col, _, ok := extractColLiteral(e); ok {
				if ndv, ok := ts.DistinctCounts[strings.ToLower(col)]; ok && ndv > 0 {
					return 1.0 / float64(ndv)
				}
				return 0.05
			}
			return 0.1
		case "<", "<=", ">", ">=":
			if col, lit, ok := extractColLiteral(e); ok {
				return estimateRangeSelectivity(col, e.Op, lit, ts)
			}
			return 0.25
		case "!=":
			return 0.9
		}
	}
	return 0.33
}

func estimateRangeSelectivity(col, op string, lit types.Value, ts *TableStats) float64 {
	lower := strings.ToLower(col)
	minV, okMin := ts.MinVals[lower]
	maxV, okMax := ts.MaxVals[lower]
	if okMin && okMax {
		minF, a := minV.AsFloat64()
		maxF, b := maxV.AsFloat64()
		litF, c := lit.AsFloat64()
		if a && b && c && maxF > minF {
			frac := (litF - minF) / (maxF - minF)
			if frac < 0.001 {
				frac = 0.001
			}
			if frac > 0.999 {
				frac = 0.999
			}
			if op == "<" || op == "<=" {
				return frac
			}
			return 1.0 - frac
		}
	}
	return 0.25
}

func extractColLiteral(be *sql.BinaryExpr) (col string, val types.Value, ok bool) {
	if c, cok := be.Left.(*sql.ColumnRef); cok {
		if l, lok := be.Right.(*sql.LiteralExpr); lok {
			return c.Column, l.Val, true
		}
	}
	if l, lok := be.Left.(*sql.LiteralExpr); lok {
		if c, cok := be.Right.(*sql.ColumnRef); cok {
			return c.Column, l.Val, true
		}
	}
	return "", types.NullValue(), false
}

func flipOp(op string) string {
	switch op {
	case "<":
		return ">"
	case "<=":
		return ">="
	case ">":
		return "<"
	case ">=":
		return "<="
	default:
		return op
	}
}

func planScan(ref sql.TableRef, alias string, asOf *uint64, pred sql.Expr, pruned []string, catalog CatalogStats, cfg Config) PhysicalPlan {
	tname := strings.ToLower(ref.Name)
	ts := catalog[tname]
	rowCount := float64(ts.RowCount)
	if rowCount < 1 {
		rowCount = 1
	}
	pageCount := float64(ts.PageCount)
	if pageCount < 1 {
		pageCount = math.Ceil(rowCount / 50.0)
	}

	sel := estimateSelectivity(pred, ts)
	estRows := math.Max(1, rowCount*sel)
	seqCost := pageCount*seqPageCost + rowCount*cpuTupleCost

	bestSeq := &PhysicalSeqScan{
		Table:         tname,
		Alias:         alias,
		AsOfVersion:   asOf,
		Filter:        pred,
		PrunedColumns: pruned,
		EstRows:       estRows,
		EstCost:       seqCost,
	}

	if cfg.ForceSeqScan || pred == nil || len(ts.Indexes) == 0 {
		return bestSeq
	}

	conjuncts := splitConjuncts(pred)
	var bestIdx *PhysicalIndexScan

	for _, idx := range ts.Indexes {
		idxColLower := strings.ToLower(idx.Column)
		var minVal, maxVal *types.Value
		incMin, incMax := false, false
		var matched []bool = make([]bool, len(conjuncts))
		used := false

		for i, c := range conjuncts {
			be, ok := c.(*sql.BinaryExpr)
			if !ok {
				continue
			}
			var colName string
			var lit types.Value
			op := be.Op
			if cr, cok := be.Left.(*sql.ColumnRef); cok {
				if le, lok := be.Right.(*sql.LiteralExpr); lok {
					colName = cr.Column
					lit = le.Val
				}
			} else if le, lok := be.Left.(*sql.LiteralExpr); lok {
				if cr, cok := be.Right.(*sql.ColumnRef); cok {
					colName = cr.Column
					lit = le.Val
					op = flipOp(op)
				}
			}
			if strings.ToLower(colName) != idxColLower || lit.IsNull() {
				continue
			}

			switch op {
			case "=":
				v1, v2 := lit, lit
				if minVal == nil || types.Compare(v1, *minVal) > 0 {
					minVal = &v1
					incMin = true
				}
				if maxVal == nil || types.Compare(v2, *maxVal) < 0 {
					maxVal = &v2
					incMax = true
				}
				matched[i] = true
				used = true
			case ">":
				v := lit
				if minVal == nil || types.Compare(v, *minVal) > 0 || (types.Compare(v, *minVal) == 0 && incMin) {
					minVal = &v
					incMin = false
				}
				matched[i] = true
				used = true
			case ">=":
				v := lit
				if minVal == nil || types.Compare(v, *minVal) > 0 {
					minVal = &v
					incMin = true
				}
				matched[i] = true
				used = true
			case "<":
				v := lit
				if maxVal == nil || types.Compare(v, *maxVal) < 0 || (types.Compare(v, *maxVal) == 0 && incMax) {
					maxVal = &v
					incMax = false
				}
				matched[i] = true
				used = true
			case "<=":
				v := lit
				if maxVal == nil || types.Compare(v, *maxVal) < 0 {
					maxVal = &v
					incMax = true
				}
				matched[i] = true
				used = true
			}
		}

		if !used {
			continue
		}

		// Estimate index selectivity from bounds.
		idxSel := 1.0
		if minVal != nil && maxVal != nil && incMin && incMax && types.Compare(*minVal, *maxVal) == 0 {
			if idx.Unique {
				idxSel = 1.0 / rowCount
			} else if ndv, ok := ts.DistinctCounts[idxColLower]; ok && ndv > 0 {
				idxSel = 1.0 / float64(ndv)
			} else {
				idxSel = 0.01
			}
		} else {
			if minVal != nil && maxVal != nil {
				loSel := estimateRangeSelectivity(idx.Column, ">=", *minVal, ts)
				hiSel := estimateRangeSelectivity(idx.Column, "<=", *maxVal, ts)
				idxSel = math.Max(0.001, loSel+hiSel-1.0)
			} else if minVal != nil {
				idxSel = estimateRangeSelectivity(idx.Column, ">=", *minVal, ts)
			} else if maxVal != nil {
				idxSel = estimateRangeSelectivity(idx.Column, "<=", *maxVal, ts)
			}
		}

		idxRows := math.Max(1, rowCount*idxSel)
		height := idx.TreeHeight
		if height < 1 {
			height = 2
		}
		// Cost = B+Tree descent + index leaf scan + heap tuple fetches.
		idxCost := float64(height)*randomPageCost + idxRows*(cpuIndexCost+0.15*randomPageCost)

		var residual []sql.Expr
		for i, c := range conjuncts {
			if !matched[i] {
				residual = append(residual, c)
			}
		}

		cand := &PhysicalIndexScan{
			Table:          tname,
			Alias:          alias,
			IndexName:      idx.Name,
			IndexColumn:    idx.Column,
			AsOfVersion:    asOf,
			MinVal:         minVal,
			IncludeMin:     incMin,
			MaxVal:         maxVal,
			IncludeMax:     incMax,
			ResidualFilter: combineConjuncts(residual),
			PrunedColumns:  pruned,
			EstRows:        math.Min(idxRows, estRows),
			EstCost:        idxCost,
		}

		if bestIdx == nil || cand.EstCost < bestIdx.EstCost {
			bestIdx = cand
		}
	}

	if bestIdx != nil && bestIdx.EstCost < bestSeq.EstCost {
		return bestIdx
	}
	return bestSeq
}

func planJoin(
	left, right PhysicalPlan,
	jt sql.JoinType,
	onExpr sql.Expr,
	leftAliases map[string]bool,
	rightAlias, rightTable string,
	catalog CatalogStats,
	cfg Config,
) PhysicalPlan {
	lRows := math.Max(1, left.EstimatedRows())
	rRows := math.Max(1, right.EstimatedRows())

	// Estimate join output cardinality.
	outRows := math.Max(1, math.Min(lRows*rRows*0.1, math.Max(lRows, rRows)))
	nljCost := left.EstimatedCost() + right.EstimatedCost() + lRows*rRows*nljTupleCost

	// Check if ON clause has an equi-join key pair (leftCol = rightCol).
	lKey, rKey, extra := extractEquiJoinKeys(onExpr, leftAliases, rightAlias, rightTable, catalog)
	if lKey != nil && rKey != nil && !cfg.ForceNestedLoopJoin {
		hashCost := left.EstimatedCost() + right.EstimatedCost() + rRows*hashBuildCost + lRows*hashProbeCost + 2.0
		if hashCost < nljCost {
			return &PhysicalHashJoin{
				Left:      left,
				Right:     right,
				JoinType:  jt,
				LeftKey:   lKey,
				RightKey:  rKey,
				ExtraCond: extra,
				EstRows:   outRows,
				EstCost:   hashCost,
			}
		}
	}

	return &PhysicalNestedLoopJoin{
		Left:     left,
		Right:    right,
		JoinType: jt,
		On:       onExpr,
		EstRows:  outRows,
		EstCost:  nljCost,
	}
}

func extractEquiJoinKeys(
	onExpr sql.Expr,
	leftAliases map[string]bool,
	rightAlias, rightTable string,
	catalog CatalogStats,
) (leftKey, rightKey *sql.ColumnRef, extra sql.Expr) {
	conjuncts := splitConjuncts(onExpr)
	var remaining []sql.Expr

	belongsToRight := func(c *sql.ColumnRef) bool {
		if c.Table != "" {
			lt := strings.ToLower(c.Table)
			return lt == rightAlias || lt == rightTable
		}
		if ts, ok := catalog[rightTable]; ok && ts.Schema.ColumnIndex(c.Column) >= 0 {
			return true
		}
		return false
	}
	belongsToLeft := func(c *sql.ColumnRef) bool {
		if c.Table != "" {
			return leftAliases[strings.ToLower(c.Table)]
		}
		for a := range leftAliases {
			if ts, ok := catalog[a]; ok && ts.Schema.ColumnIndex(c.Column) >= 0 {
				return true
			}
		}
		return false
	}

	for _, c := range conjuncts {
		if leftKey == nil {
			if be, ok := c.(*sql.BinaryExpr); ok && be.Op == "=" {
				lc, lok := be.Left.(*sql.ColumnRef)
				rc, rok := be.Right.(*sql.ColumnRef)
				if lok && rok {
					if belongsToLeft(lc) && belongsToRight(rc) {
						leftKey, rightKey = lc, rc
						continue
					}
					if belongsToRight(lc) && belongsToLeft(rc) {
						leftKey, rightKey = rc, lc
						continue
					}
				}
			}
		}
		remaining = append(remaining, c)
	}
	return leftKey, rightKey, combineConjuncts(remaining)
}

func hasAggregation(stmt *sql.SelectStmt) bool {
	if len(stmt.GroupBy) > 0 || stmt.Having != nil {
		return true
	}
	for _, it := range stmt.Columns {
		if containsFuncCall(it.Expr) {
			return true
		}
	}
	return false
}

func containsFuncCall(e sql.Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *sql.FuncCallExpr:
		return true
	case *sql.BinaryExpr:
		return containsFuncCall(n.Left) || containsFuncCall(n.Right)
	case *sql.UnaryExpr:
		return containsFuncCall(n.Expr)
	}
	return false
}
