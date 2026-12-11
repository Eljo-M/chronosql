package engine

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/Eljo-M/chronosql/internal/mvcc"
	"github.com/Eljo-M/chronosql/internal/optimizer"
	"github.com/Eljo-M/chronosql/internal/sql"
	"github.com/Eljo-M/chronosql/internal/types"
)

// execRow carries column metadata alongside runtime values during plan execution.
type execRow struct {
	vals []types.Value
}

type colBinding struct {
	table  string // table name or alias (lowercase)
	column string // column name (lowercase)
	label  string // display header
}

type execSet struct {
	cols []colBinding
	rows []execRow
}

func (es *execSet) resolveColumn(ref *sql.ColumnRef) int {
	colLower := strings.ToLower(ref.Column)
	if ref.Table != "" {
		tblLower := strings.ToLower(ref.Table)
		for i, c := range es.cols {
			if c.table == tblLower && c.column == colLower {
				return i
			}
		}
	}
	for i, c := range es.cols {
		if c.column == colLower || strings.ToLower(c.label) == colLower {
			return i
		}
	}
	return -1
}

func (db *DB) executePlan(plan optimizer.PhysicalPlan, snap mvcc.Snapshot) (*execSet, error) {
	switch p := plan.(type) {
	case *optimizer.PhysicalSeqScan:
		return db.execSeqScan(p, snap)
	case *optimizer.PhysicalIndexScan:
		return db.execIndexScan(p, snap)
	case *optimizer.PhysicalFilter:
		child, err := db.executePlan(p.Child, snap)
		if err != nil {
			return nil, err
		}
		var out []execRow
		for _, r := range child.rows {
			ok, err := evalBool(p.Pred, child, r)
			if err != nil {
				return nil, err
			}
			if ok {
				out = append(out, r)
			}
		}
		return &execSet{cols: child.cols, rows: out}, nil
	case *optimizer.PhysicalNestedLoopJoin:
		return db.execNestedLoopJoin(p, snap)
	case *optimizer.PhysicalHashJoin:
		return db.execHashJoin(p, snap)
	case *optimizer.PhysicalAggregate:
		return db.execAggregate(p, snap)
	case *optimizer.PhysicalProject:
		return db.execProject(p, snap)
	case *optimizer.PhysicalSort:
		return db.execSort(p, snap)
	case *optimizer.PhysicalLimit:
		child, err := db.executePlan(p.Child, snap)
		if err != nil {
			return nil, err
		}
		if len(child.rows) > p.Limit {
			child.rows = child.rows[:p.Limit]
		}
		return child, nil
	default:
		return nil, fmt.Errorf("unsupported physical plan node %T", plan)
	}
}

func (db *DB) execSeqScan(p *optimizer.PhysicalSeqScan, snap mvcc.Snapshot) (*execSet, error) {
	db.mu.RLock()
	lt, ok := db.tables[p.Table]
	db.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q not found", p.Table)
	}

	effectiveSnap := snap
	if p.AsOfVersion != nil {
		effectiveSnap = db.mvcc.SnapshotAt(*p.AsOfVersion)
	}

	alias := p.Alias
	if alias == "" {
		alias = p.Table
	}
	cols := make([]colBinding, len(lt.schema.Columns))
	for i, c := range lt.schema.Columns {
		cols[i] = colBinding{table: alias, column: strings.ToLower(c.Name), label: c.Name}
	}

	visible := db.mvcc.ScanTable(p.Table, effectiveSnap)
	es := &execSet{cols: cols, rows: make([]execRow, 0, len(visible))}
	for _, vr := range visible {
		er := execRow{vals: vr.Row}
		if p.Filter != nil {
			match, err := evalBool(p.Filter, es, er)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}
		es.rows = append(es.rows, er)
	}
	return es, nil
}

func (db *DB) execIndexScan(p *optimizer.PhysicalIndexScan, snap mvcc.Snapshot) (*execSet, error) {
	db.mu.RLock()
	lt, ok := db.tables[p.Table]
	var li *liveIndex
	if ok {
		li = lt.indexes[strings.ToLower(p.IndexName)]
	}
	db.mu.RUnlock()
	if !ok || li == nil {
		return nil, fmt.Errorf("index %q on table %q not found", p.IndexName, p.Table)
	}

	effectiveSnap := snap
	if p.AsOfVersion != nil {
		effectiveSnap = db.mvcc.SnapshotAt(*p.AsOfVersion)
	}

	colIdx := lt.schema.ColumnIndex(p.IndexColumn)
	colType := lt.schema.Columns[colIdx].Type

	var minKey, maxKey []byte
	if p.MinVal != nil {
		casted, err := p.MinVal.Cast(colType)
		if err != nil {
			return nil, err
		}
		minKey = types.EncodeOrderPreservingKey(casted)
	}
	if p.MaxVal != nil {
		casted, err := p.MaxVal.Cast(colType)
		if err != nil {
			return nil, err
		}
		maxKey = types.EncodeOrderPreservingKey(casted)
	}

	entries, err := li.tree.RangeScan(minKey, p.IncludeMin, maxKey, p.IncludeMax)
	if err != nil {
		return nil, err
	}

	alias := p.Alias
	if alias == "" {
		alias = p.Table
	}
	cols := make([]colBinding, len(lt.schema.Columns))
	for i, c := range lt.schema.Columns {
		cols[i] = colBinding{table: alias, column: strings.ToLower(c.Name), label: c.Name}
	}

	es := &execSet{cols: cols, rows: make([]execRow, 0, len(entries))}
	seenRowID := make(map[uint64]bool, len(entries))

	for _, e := range entries {
		if seenRowID[e.RowID] {
			continue
		}
		seenRowID[e.RowID] = true
		vr, vis := db.mvcc.GetVisibleRow(p.Table, e.RowID, effectiveSnap)
		if !vis {
			continue
		}
		// Re-verify index key bounds on the visible version (handles historical/updated secondary keys).
		val := vr.Row[colIdx]
		if p.MinVal != nil {
			cmp := types.Compare(val, *p.MinVal)
			if (p.IncludeMin && cmp < 0) || (!p.IncludeMin && cmp <= 0) {
				continue
			}
		}
		if p.MaxVal != nil {
			cmp := types.Compare(val, *p.MaxVal)
			if (p.IncludeMax && cmp > 0) || (!p.IncludeMax && cmp >= 0) {
				continue
			}
		}
		er := execRow{vals: vr.Row}
		if p.ResidualFilter != nil {
			match, err := evalBool(p.ResidualFilter, es, er)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}
		es.rows = append(es.rows, er)
	}
	return es, nil
}

func (db *DB) execNestedLoopJoin(p *optimizer.PhysicalNestedLoopJoin, snap mvcc.Snapshot) (*execSet, error) {
	left, err := db.executePlan(p.Left, snap)
	if err != nil {
		return nil, err
	}
	right, err := db.executePlan(p.Right, snap)
	if err != nil {
		return nil, err
	}

	mergedCols := make([]colBinding, 0, len(left.cols)+len(right.cols))
	mergedCols = append(mergedCols, left.cols...)
	mergedCols = append(mergedCols, right.cols...)
	out := &execSet{cols: mergedCols}

	nullRight := make([]types.Value, len(right.cols))
	for i := range nullRight {
		nullRight[i] = types.NullValue()
	}

	for _, lr := range left.rows {
		matched := false
		for _, rr := range right.rows {
			comb := make([]types.Value, len(lr.vals)+len(rr.vals))
			copy(comb, lr.vals)
			copy(comb[len(lr.vals):], rr.vals)
			er := execRow{vals: comb}
			ok, err := evalBool(p.On, out, er)
			if err != nil {
				return nil, err
			}
			if ok {
				out.rows = append(out.rows, er)
				matched = true
			}
		}
		if !matched && p.JoinType == sql.JoinLeft {
			comb := make([]types.Value, len(lr.vals)+len(nullRight))
			copy(comb, lr.vals)
			copy(comb[len(lr.vals):], nullRight)
			out.rows = append(out.rows, execRow{vals: comb})
		}
	}
	return out, nil
}

func (db *DB) execHashJoin(p *optimizer.PhysicalHashJoin, snap mvcc.Snapshot) (*execSet, error) {
	left, err := db.executePlan(p.Left, snap)
	if err != nil {
		return nil, err
	}
	right, err := db.executePlan(p.Right, snap)
	if err != nil {
		return nil, err
	}

	lIdx := left.resolveColumn(p.LeftKey)
	rIdx := right.resolveColumn(p.RightKey)
	if lIdx < 0 || rIdx < 0 {
		return nil, fmt.Errorf("hash join key resolution failed: left=%s right=%s", p.LeftKey, p.RightKey)
	}

	// Build phase: hash right side on right join key.
	ht := make(map[string][]execRow, len(right.rows))
	for _, rr := range right.rows {
		if rr.vals[rIdx].IsNull() {
			continue
		}
		hk := types.HashKey([]types.Value{rr.vals[rIdx]})
		ht[hk] = append(ht[hk], rr)
	}

	mergedCols := make([]colBinding, 0, len(left.cols)+len(right.cols))
	mergedCols = append(mergedCols, left.cols...)
	mergedCols = append(mergedCols, right.cols...)
	out := &execSet{cols: mergedCols, rows: make([]execRow, 0, len(left.rows))}

	nullRight := make([]types.Value, len(right.cols))
	for i := range nullRight {
		nullRight[i] = types.NullValue()
	}

	// Probe phase: probe hash table with left side.
	for _, lr := range left.rows {
		matched := false
		if !lr.vals[lIdx].IsNull() {
			hk := types.HashKey([]types.Value{lr.vals[lIdx]})
			if bucket, ok := ht[hk]; ok {
				for _, rr := range bucket {
					comb := make([]types.Value, len(lr.vals)+len(rr.vals))
					copy(comb, lr.vals)
					copy(comb[len(lr.vals):], rr.vals)
					er := execRow{vals: comb}
					if p.ExtraCond != nil {
						okCond, err := evalBool(p.ExtraCond, out, er)
						if err != nil {
							return nil, err
						}
						if !okCond {
							continue
						}
					}
					out.rows = append(out.rows, er)
					matched = true
				}
			}
		}
		if !matched && p.JoinType == sql.JoinLeft {
			comb := make([]types.Value, len(lr.vals)+len(nullRight))
			copy(comb, lr.vals)
			copy(comb[len(lr.vals):], nullRight)
			out.rows = append(out.rows, execRow{vals: comb})
		}
	}
	return out, nil
}

func (db *DB) execProject(p *optimizer.PhysicalProject, snap mvcc.Snapshot) (*execSet, error) {
	child, err := db.executePlan(p.Child, snap)
	if err != nil {
		return nil, err
	}

	var outCols []colBinding
	type projSpec struct {
		directIdx int
		expr      sql.Expr
	}
	var specs []projSpec

	for _, it := range p.Items {
		if it.Star {
			for i, c := range child.cols {
				outCols = append(outCols, c)
				specs = append(specs, projSpec{directIdx: i})
			}
			continue
		}
		if it.TableStar != "" {
			tl := strings.ToLower(it.TableStar)
			for i, c := range child.cols {
				if c.table == tl {
					outCols = append(outCols, c)
					specs = append(specs, projSpec{directIdx: i})
				}
			}
			continue
		}
		label := it.Alias
		colName := ""
		if label == "" {
			if cr, ok := it.Expr.(*sql.ColumnRef); ok {
				label = cr.Column
				colName = strings.ToLower(cr.Column)
			} else {
				label = it.Expr.String()
				colName = strings.ToLower(label)
			}
		} else {
			colName = strings.ToLower(label)
		}
		outCols = append(outCols, colBinding{column: colName, label: label})
		specs = append(specs, projSpec{directIdx: -1, expr: it.Expr})
	}

	rows := make([]execRow, len(child.rows))
	for ri, r := range child.rows {
		vals := make([]types.Value, len(specs))
		for si, sp := range specs {
			if sp.directIdx >= 0 {
				vals[si] = r.vals[sp.directIdx]
			} else {
				v, err := evalExpr(sp.expr, child, r)
				if err != nil {
					return nil, err
				}
				vals[si] = v
			}
		}
		rows[ri] = execRow{vals: vals}
	}
	return &execSet{cols: outCols, rows: rows}, nil
}

func (db *DB) execAggregate(p *optimizer.PhysicalAggregate, snap mvcc.Snapshot) (*execSet, error) {
	child, err := db.executePlan(p.Child, snap)
	if err != nil {
		return nil, err
	}

	type groupBucket struct {
		keyVals []types.Value
		rows    []execRow
	}
	var groupOrder []string
	groups := make(map[string]*groupBucket)

	if len(p.GroupBy) == 0 {
		groupOrder = []string{"__all__"}
		groups["__all__"] = &groupBucket{rows: child.rows}
	} else {
		for _, r := range child.rows {
			kvals := make([]types.Value, len(p.GroupBy))
			for i, ge := range p.GroupBy {
				v, err := evalExpr(ge, child, r)
				if err != nil {
					return nil, err
				}
				kvals[i] = v
			}
			hk := types.HashKey(kvals)
			b, ok := groups[hk]
			if !ok {
				b = &groupBucket{keyVals: kvals}
				groups[hk] = b
				groupOrder = append(groupOrder, hk)
			}
			b.rows = append(b.rows, r)
		}
	}

	outCols := make([]colBinding, len(p.Select))
	for i, it := range p.Select {
		if it.Star || it.TableStar != "" || it.Expr == nil {
			return nil, fmt.Errorf("wildcard projection is not supported in aggregate queries")
		}
		label := it.Alias
		if label == "" {
			if cr, ok := it.Expr.(*sql.ColumnRef); ok {
				label = cr.Column
			} else {
				label = it.Expr.String()
			}
		}
		outCols[i] = colBinding{column: strings.ToLower(label), label: label}
	}

	out := &execSet{cols: outCols}
	for _, gk := range groupOrder {
		b := groups[gk]
		if p.Having != nil {
			ok, err := evalAggBool(p.Having, child, b.rows)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		vals := make([]types.Value, len(p.Select))
		for i, it := range p.Select {
			v, err := evalAggExpr(it.Expr, child, b.rows)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		out.rows = append(out.rows, execRow{vals: vals})
	}
	return out, nil
}

func (db *DB) execSort(p *optimizer.PhysicalSort, snap mvcc.Snapshot) (*execSet, error) {
	child, err := db.executePlan(p.Child, snap)
	if err != nil {
		return nil, err
	}

	var sortErr error
	sort.SliceStable(child.rows, func(i, j int) bool {
		if sortErr != nil {
			return false
		}
		for _, ob := range p.OrderBy {
			vi, err := evalExpr(ob.Expr, child, child.rows[i])
			if err != nil {
				sortErr = err
				return false
			}
			vj, err := evalExpr(ob.Expr, child, child.rows[j])
			if err != nil {
				sortErr = err
				return false
			}
			cmp := types.Compare(vi, vj)
			if cmp != 0 {
				if ob.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return false
	})
	if sortErr != nil {
		return nil, sortErr
	}
	return child, nil
}

// --- Expression Evaluation ---

func evalBool(expr sql.Expr, es *execSet, r execRow) (bool, error) {
	v, err := evalExpr(expr, es, r)
	if err != nil {
		return false, err
	}
	if v.IsNull() {
		return false, nil
	}
	if v.Type == types.TypeBool {
		return v.Bool, nil
	}
	if v.Type == types.TypeInt {
		return v.Int != 0, nil
	}
	return false, fmt.Errorf("expected boolean expression, got %s", v.Type)
}

func evalExpr(expr sql.Expr, es *execSet, r execRow) (types.Value, error) {
	switch e := expr.(type) {
	case *sql.LiteralExpr:
		return e.Val, nil
	case *sql.ColumnRef:
		idx := es.resolveColumn(e)
		if idx < 0 {
			return types.NullValue(), fmt.Errorf("unknown column %s", e.String())
		}
		return r.vals[idx], nil
	case *sql.IsNullExpr:
		v, err := evalExpr(e.Expr, es, r)
		if err != nil {
			return types.NullValue(), err
		}
		isNull := v.IsNull()
		if e.Not {
			return types.BoolValue(!isNull), nil
		}
		return types.BoolValue(isNull), nil
	case *sql.UnaryExpr:
		v, err := evalExpr(e.Expr, es, r)
		if err != nil {
			return types.NullValue(), err
		}
		if v.IsNull() {
			return types.NullValue(), nil
		}
		switch e.Op {
		case "NOT":
			if v.Type != types.TypeBool {
				return types.NullValue(), fmt.Errorf("NOT requires BOOL, got %s", v.Type)
			}
			return types.BoolValue(!v.Bool), nil
		case "-":
			if v.Type == types.TypeInt {
				return types.IntValue(-v.Int), nil
			}
			if v.Type == types.TypeFloat {
				return types.FloatValue(-v.Float), nil
			}
		}
		return types.NullValue(), fmt.Errorf("unsupported unary op %s on %s", e.Op, v.Type)
	case *sql.BinaryExpr:
		if e.Op == "AND" {
			lv, err := evalExpr(e.Left, es, r)
			if err != nil {
				return types.NullValue(), err
			}
			if lv.Type == types.TypeBool && !lv.Bool {
				return types.BoolValue(false), nil
			}
			rv, err := evalExpr(e.Right, es, r)
			if err != nil {
				return types.NullValue(), err
			}
			if rv.Type == types.TypeBool && !rv.Bool {
				return types.BoolValue(false), nil
			}
			if lv.IsNull() || rv.IsNull() {
				return types.NullValue(), nil
			}
			return types.BoolValue(lv.Bool && rv.Bool), nil
		}
		if e.Op == "OR" {
			lv, err := evalExpr(e.Left, es, r)
			if err != nil {
				return types.NullValue(), err
			}
			if lv.Type == types.TypeBool && lv.Bool {
				return types.BoolValue(true), nil
			}
			rv, err := evalExpr(e.Right, es, r)
			if err != nil {
				return types.NullValue(), err
			}
			if rv.Type == types.TypeBool && rv.Bool {
				return types.BoolValue(true), nil
			}
			if lv.IsNull() || rv.IsNull() {
				return types.NullValue(), nil
			}
			return types.BoolValue(lv.Bool || rv.Bool), nil
		}

		lv, err := evalExpr(e.Left, es, r)
		if err != nil {
			return types.NullValue(), err
		}
		rv, err := evalExpr(e.Right, es, r)
		if err != nil {
			return types.NullValue(), err
		}
		return evalBinaryValues(lv, e.Op, rv)
	default:
		return types.NullValue(), fmt.Errorf("unsupported expression %T", expr)
	}
}

func evalBinaryValues(lv types.Value, op string, rv types.Value) (types.Value, error) {
	if lv.IsNull() || rv.IsNull() {
		return types.NullValue(), nil
	}
	switch op {
	case "=", "!=", "<", "<=", ">", ">=":
		cmp := types.Compare(lv, rv)
		switch op {
		case "=":
			return types.BoolValue(cmp == 0), nil
		case "!=":
			return types.BoolValue(cmp != 0), nil
		case "<":
			return types.BoolValue(cmp < 0), nil
		case "<=":
			return types.BoolValue(cmp <= 0), nil
		case ">":
			return types.BoolValue(cmp > 0), nil
		case ">=":
			return types.BoolValue(cmp >= 0), nil
		}
	case "+", "-", "*", "/":
		if lv.Type == types.TypeInt && rv.Type == types.TypeInt {
			switch op {
			case "+":
				return types.IntValue(lv.Int + rv.Int), nil
			case "-":
				return types.IntValue(lv.Int - rv.Int), nil
			case "*":
				return types.IntValue(lv.Int * rv.Int), nil
			case "/":
				if rv.Int == 0 {
					return types.NullValue(), fmt.Errorf("division by zero")
				}
				return types.IntValue(lv.Int / rv.Int), nil
			}
		}
		lf, lok := lv.AsFloat64()
		rf, rok := rv.AsFloat64()
		if lok && rok {
			switch op {
			case "+":
				return types.FloatValue(lf + rf), nil
			case "-":
				return types.FloatValue(lf - rf), nil
			case "*":
				return types.FloatValue(lf * rf), nil
			case "/":
				if rf == 0 {
					return types.NullValue(), fmt.Errorf("division by zero")
				}
				return types.FloatValue(lf / rf), nil
			}
		}
	}
	return types.NullValue(), fmt.Errorf("unsupported binary op %s on %s and %s", op, lv.Type, rv.Type)
}

func evalAggBool(expr sql.Expr, child *execSet, rows []execRow) (bool, error) {
	v, err := evalAggExpr(expr, child, rows)
	if err != nil {
		return false, err
	}
	if v.IsNull() {
		return false, nil
	}
	return v.Type == types.TypeBool && v.Bool, nil
}

func evalAggExpr(expr sql.Expr, child *execSet, rows []execRow) (types.Value, error) {
	switch e := expr.(type) {
	case *sql.FuncCallExpr:
		return evalAggregateFunc(e, child, rows)
	case *sql.BinaryExpr:
		lv, err := evalAggExpr(e.Left, child, rows)
		if err != nil {
			return types.NullValue(), err
		}
		rv, err := evalAggExpr(e.Right, child, rows)
		if err != nil {
			return types.NullValue(), err
		}
		if e.Op == "AND" {
			return types.BoolValue(lv.Bool && rv.Bool), nil
		}
		if e.Op == "OR" {
			return types.BoolValue(lv.Bool || rv.Bool), nil
		}
		return evalBinaryValues(lv, e.Op, rv)
	case *sql.UnaryExpr:
		v, err := evalAggExpr(e.Expr, child, rows)
		if err != nil {
			return types.NullValue(), err
		}
		if v.IsNull() {
			return types.NullValue(), nil
		}
		switch e.Op {
		case "NOT":
			if v.Type != types.TypeBool {
				return types.NullValue(), fmt.Errorf("NOT requires BOOL, got %s", v.Type)
			}
			return types.BoolValue(!v.Bool), nil
		case "-":
			if v.Type == types.TypeInt {
				return types.IntValue(-v.Int), nil
			}
			if v.Type == types.TypeFloat {
				return types.FloatValue(-v.Float), nil
			}
		}
		return types.NullValue(), fmt.Errorf("unsupported unary op %s on %s", e.Op, v.Type)
	default:
		if len(rows) == 0 {
			return types.NullValue(), nil
		}
		return evalExpr(expr, child, rows[0])
	}
}

func evalAggregateFunc(fn *sql.FuncCallExpr, child *execSet, rows []execRow) (types.Value, error) {
	if fn.Name != "COUNT" {
		if fn.Star || len(fn.Args) != 1 {
			return types.NullValue(), fmt.Errorf("%s expects exactly 1 argument", fn.Name)
		}
	} else if !fn.Star && len(fn.Args) != 1 {
		return types.NullValue(), fmt.Errorf("COUNT expects * or 1 argument")
	}
	switch fn.Name {
	case "COUNT":
		if fn.Star {
			return types.IntValue(int64(len(rows))), nil
		}
		var cnt int64
		for _, r := range rows {
			v, err := evalExpr(fn.Args[0], child, r)
			if err != nil {
				return types.NullValue(), err
			}
			if !v.IsNull() {
				cnt++
			}
		}
		return types.IntValue(cnt), nil
	case "SUM":
		var sum float64
		allInt := true
		var intSum int64
		count := 0
		for _, r := range rows {
			v, err := evalExpr(fn.Args[0], child, r)
			if err != nil {
				return types.NullValue(), err
			}
			if v.IsNull() {
				continue
			}
			count++
			if v.Type == types.TypeInt {
				intSum += v.Int
				sum += float64(v.Int)
			} else if f, ok := v.AsFloat64(); ok {
				allInt = false
				sum += f
			}
		}
		if count == 0 {
			return types.NullValue(), nil
		}
		if allInt {
			return types.IntValue(intSum), nil
		}
		return types.FloatValue(math.Round(sum*10000) / 10000), nil
	case "AVG":
		var sum float64
		count := 0
		for _, r := range rows {
			v, err := evalExpr(fn.Args[0], child, r)
			if err != nil {
				return types.NullValue(), err
			}
			if v.IsNull() {
				continue
			}
			if f, ok := v.AsFloat64(); ok {
				sum += f
				count++
			}
		}
		if count == 0 {
			return types.NullValue(), nil
		}
		return types.FloatValue(sum / float64(count)), nil
	case "MIN":
		var best types.Value
		found := false
		for _, r := range rows {
			v, err := evalExpr(fn.Args[0], child, r)
			if err != nil {
				return types.NullValue(), err
			}
			if v.IsNull() {
				continue
			}
			if !found || types.Compare(v, best) < 0 {
				best = v
				found = true
			}
		}
		if !found {
			return types.NullValue(), nil
		}
		return best, nil
	case "MAX":
		var best types.Value
		found := false
		for _, r := range rows {
			v, err := evalExpr(fn.Args[0], child, r)
			if err != nil {
				return types.NullValue(), err
			}
			if v.IsNull() {
				continue
			}
			if !found || types.Compare(v, best) > 0 {
				best = v
				found = true
			}
		}
		if !found {
			return types.NullValue(), nil
		}
		return best, nil
	default:
		return types.NullValue(), fmt.Errorf("unknown aggregate function %s", fn.Name)
	}
}
