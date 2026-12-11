package sql

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Eljo-M/chronosql/internal/types"
)

// Parser is a hand-written recursive-descent SQL parser.
type Parser struct {
	lexer *Lexer
	cur   Token
	peek  Token
}

// Parse parses a single SQL statement string into a Statement AST.
func Parse(input string) (Statement, error) {
	p := &Parser{lexer: NewLexer(input)}
	p.advance()
	p.advance()

	stmt, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	if p.cur.Type == TokSemicolon {
		p.advance()
	}
	if p.cur.Type != TokEOF {
		return nil, p.errorf("unexpected trailing token %q", p.cur.Literal)
	}
	return stmt, nil
}

func (p *Parser) advance() {
	p.cur = p.peek
	p.peek = p.lexer.NextToken()
}

func (p *Parser) expect(tt TokenType) (Token, error) {
	if p.cur.Type != tt {
		return Token{}, p.errorf("expected token %v, got %q", tt, p.cur.Literal)
	}
	tok := p.cur
	p.advance()
	return tok, nil
}

func (p *Parser) errorf(format string, args ...interface{}) error {
	return fmt.Errorf("sql syntax error at line %d, col %d: %s",
		p.cur.Line, p.cur.Col, fmt.Sprintf(format, args...))
}

func (p *Parser) parseStatement() (Statement, error) {
	switch p.cur.Type {
	case TokSelect:
		return p.parseSelect()
	case TokInsert:
		return p.parseInsert()
	case TokUpdate:
		return p.parseUpdate()
	case TokDelete:
		return p.parseDelete()
	case TokCreate:
		return p.parseCreate()
	case TokBegin:
		p.advance()
		if p.cur.Type == TokTransaction {
			p.advance()
		}
		return &BeginStmt{}, nil
	case TokCommit:
		p.advance()
		return &CommitStmt{}, nil
	case TokRollback:
		p.advance()
		return &RollbackStmt{}, nil
	case TokExplain:
		p.advance()
		inner, err := p.parseStatement()
		if err != nil {
			return nil, err
		}
		return &ExplainStmt{Inner: inner}, nil
	default:
		return nil, p.errorf("unexpected token %q at start of statement", p.cur.Literal)
	}
}

func (p *Parser) parseCreate() (Statement, error) {
	p.advance() // consume CREATE
	switch p.cur.Type {
	case TokTable:
		return p.parseCreateTable()
	case TokIndex:
		return p.parseCreateIndex()
	default:
		return nil, p.errorf("expected TABLE or INDEX after CREATE, got %q", p.cur.Literal)
	}
}

func (p *Parser) parseCreateTable() (*CreateTableStmt, error) {
	p.advance() // consume TABLE
	nameTok, err := p.expect(TokIdent)
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	var cols []types.ColumnDef
	for {
		colNameTok, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		typeTok, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		dt, err := types.ParseDataType(typeTok.Literal)
		if err != nil {
			return nil, p.errorf("%v", err)
		}
		// Optional length specifier e.g. VARCHAR(255)
		if p.cur.Type == TokLParen {
			p.advance()
			if _, err := p.expect(TokInt); err != nil {
				return nil, err
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
		}
		col := types.ColumnDef{
			Name: colNameTok.Literal,
			Type: dt,
		}
		// Column constraints: PRIMARY KEY, NOT NULL
		for {
			if p.cur.Type == TokPrimary {
				p.advance()
				if _, err := p.expect(TokKey); err != nil {
					return nil, err
				}
				col.PrimaryKey = true
				col.NotNull = true
			} else if p.cur.Type == TokNot {
				p.advance()
				if _, err := p.expect(TokNull); err != nil {
					return nil, err
				}
				col.NotNull = true
			} else {
				break
			}
		}
		cols = append(cols, col)
		if p.cur.Type == TokComma {
			p.advance()
			continue
		}
		break
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return &CreateTableStmt{
		TableName: nameTok.Literal,
		Columns:   cols,
	}, nil
}

func (p *Parser) parseCreateIndex() (*CreateIndexStmt, error) {
	p.advance() // consume INDEX
	idxTok, err := p.expect(TokIdent)
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokOn); err != nil {
		return nil, err
	}
	tblTok, err := p.expect(TokIdent)
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	colTok, err := p.expect(TokIdent)
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return &CreateIndexStmt{
		IndexName:  idxTok.Literal,
		TableName:  tblTok.Literal,
		ColumnName: colTok.Literal,
	}, nil
}

func (p *Parser) parseInsert() (*InsertStmt, error) {
	p.advance() // consume INSERT
	if _, err := p.expect(TokInto); err != nil {
		return nil, err
	}
	tblTok, err := p.expect(TokIdent)
	if err != nil {
		return nil, err
	}

	var cols []string
	if p.cur.Type == TokLParen {
		p.advance()
		for {
			cTok, err := p.expect(TokIdent)
			if err != nil {
				return nil, err
			}
			cols = append(cols, cTok.Literal)
			if p.cur.Type == TokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
	}

	if _, err := p.expect(TokValues); err != nil {
		return nil, err
	}

	var rows [][]Expr
	for {
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		var vals []Expr
		for {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			vals = append(vals, expr)
			if p.cur.Type == TokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		rows = append(rows, vals)
		if p.cur.Type == TokComma {
			p.advance()
			continue
		}
		break
	}

	return &InsertStmt{
		TableName: tblTok.Literal,
		Columns:   cols,
		Rows:      rows,
	}, nil
}

func (p *Parser) parseUpdate() (*UpdateStmt, error) {
	p.advance() // consume UPDATE
	tblTok, err := p.expect(TokIdent)
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokSet); err != nil {
		return nil, err
	}
	var sets []SetClause
	for {
		colTok, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokEq); err != nil {
			return nil, err
		}
		val, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		sets = append(sets, SetClause{Column: colTok.Literal, Value: val})
		if p.cur.Type == TokComma {
			p.advance()
			continue
		}
		break
	}

	var where Expr
	if p.cur.Type == TokWhere {
		p.advance()
		where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	return &UpdateStmt{
		TableName: tblTok.Literal,
		Set:       sets,
		Where:     where,
	}, nil
}

func (p *Parser) parseDelete() (*DeleteStmt, error) {
	p.advance() // consume DELETE
	if _, err := p.expect(TokFrom); err != nil {
		return nil, err
	}
	tblTok, err := p.expect(TokIdent)
	if err != nil {
		return nil, err
	}
	var where Expr
	if p.cur.Type == TokWhere {
		p.advance()
		var err error
		where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	return &DeleteStmt{
		TableName: tblTok.Literal,
		Where:     where,
	}, nil
}

func (p *Parser) parseAsOfVersion() (*uint64, error) {
	if p.cur.Type == TokAs && p.peek.Type == TokOf {
		p.advance() // consume AS
		p.advance() // consume OF
		if _, err := p.expect(TokVersion); err != nil {
			return nil, err
		}
		vTok, err := p.expect(TokInt)
		if err != nil {
			return nil, err
		}
		v, err := strconv.ParseUint(vTok.Literal, 10, 64)
		if err != nil {
			return nil, p.errorf("invalid version number %q", vTok.Literal)
		}
		return &v, nil
	}
	return nil, nil
}

func (p *Parser) parseTableRef() (TableRef, error) {
	nameTok, err := p.expect(TokIdent)
	if err != nil {
		return TableRef{}, err
	}
	ref := TableRef{Name: nameTok.Literal}

	// Support `FROM table AS OF VERSION N [alias]` OR `FROM table [AS] alias [AS OF VERSION N]`.
	if p.cur.Type == TokAs && p.peek.Type == TokOf {
		ver, err := p.parseAsOfVersion()
		if err != nil {
			return TableRef{}, err
		}
		ref.AsOfVersion = ver
	}

	if p.cur.Type == TokAs && p.peek.Type == TokIdent {
		p.advance() // consume AS
		ref.Alias = p.cur.Literal
		p.advance()
	} else if p.cur.Type == TokIdent {
		ref.Alias = p.cur.Literal
		p.advance()
	}

	if ref.AsOfVersion == nil && p.cur.Type == TokAs && p.peek.Type == TokOf {
		ver, err := p.parseAsOfVersion()
		if err != nil {
			return TableRef{}, err
		}
		ref.AsOfVersion = ver
	}

	return ref, nil
}

func (p *Parser) parseSelect() (*SelectStmt, error) {
	p.advance() // consume SELECT
	stmt := &SelectStmt{}

	// Projection list.
	for {
		if p.cur.Type == TokStar {
			p.advance()
			stmt.Columns = append(stmt.Columns, SelectItem{Star: true})
		} else if p.cur.Type == TokIdent && p.peek.Type == TokDot {
			// Could be t.* or t.col expression.
			tbl := p.cur.Literal
			saved := *p
			savedLexer := *p.lexer
			p.advance() // ident
			p.advance() // dot
			if p.cur.Type == TokStar {
				p.advance()
				stmt.Columns = append(stmt.Columns, SelectItem{TableStar: tbl})
			} else {
				*p.lexer = savedLexer
				*p = saved
				item, err := p.parseSelectItem()
				if err != nil {
					return nil, err
				}
				stmt.Columns = append(stmt.Columns, item)
			}
		} else {
			item, err := p.parseSelectItem()
			if err != nil {
				return nil, err
			}
			stmt.Columns = append(stmt.Columns, item)
		}

		if p.cur.Type == TokComma {
			p.advance()
			continue
		}
		break
	}

	// FROM clause.
	if _, err := p.expect(TokFrom); err != nil {
		return nil, err
	}
	fromRef, err := p.parseTableRef()
	if err != nil {
		return nil, err
	}
	stmt.From = fromRef
	if fromRef.AsOfVersion != nil {
		stmt.AsOfVersion = fromRef.AsOfVersion
	}

	// Optional JOIN clauses.
	for p.cur.Type == TokJoin || p.cur.Type == TokInner || p.cur.Type == TokLeft {
		jt := JoinInner
		if p.cur.Type == TokInner {
			p.advance()
		} else if p.cur.Type == TokLeft {
			jt = JoinLeft
			p.advance()
		}
		if _, err := p.expect(TokJoin); err != nil {
			return nil, err
		}
		jTable, err := p.parseTableRef()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokOn); err != nil {
			return nil, err
		}
		onExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Joins = append(stmt.Joins, JoinClause{
			Type:  jt,
			Table: jTable,
			On:    onExpr,
		})
	}

	// Also allow trailing query-level `AS OF VERSION N` before WHERE.
	if stmt.AsOfVersion == nil && p.cur.Type == TokAs && p.peek.Type == TokOf {
		ver, err := p.parseAsOfVersion()
		if err != nil {
			return nil, err
		}
		stmt.AsOfVersion = ver
	}

	// WHERE clause.
	if p.cur.Type == TokWhere {
		p.advance()
		stmt.Where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}

	// GROUP BY clause.
	if p.cur.Type == TokGroup {
		p.advance()
		if _, err := p.expect(TokBy); err != nil {
			return nil, err
		}
		for {
			ge, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			stmt.GroupBy = append(stmt.GroupBy, ge)
			if p.cur.Type == TokComma {
				p.advance()
				continue
			}
			break
		}
	}

	// HAVING clause.
	if p.cur.Type == TokHaving {
		p.advance()
		stmt.Having, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}

	// ORDER BY clause.
	if p.cur.Type == TokOrder {
		p.advance()
		if _, err := p.expect(TokBy); err != nil {
			return nil, err
		}
		for {
			oe, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			desc := false
			if p.cur.Type == TokAsc {
				p.advance()
			} else if p.cur.Type == TokDesc {
				desc = true
				p.advance()
			}
			stmt.OrderBy = append(stmt.OrderBy, OrderByItem{Expr: oe, Desc: desc})
			if p.cur.Type == TokComma {
				p.advance()
				continue
			}
			break
		}
	}

	// LIMIT clause.
	if p.cur.Type == TokLimit {
		p.advance()
		lTok, err := p.expect(TokInt)
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(lTok.Literal)
		if err != nil || n < 0 {
			return nil, p.errorf("invalid LIMIT value %q", lTok.Literal)
		}
		stmt.Limit = &n
	}

	return stmt, nil
}

func (p *Parser) parseSelectItem() (SelectItem, error) {
	expr, err := p.parseExpr()
	if err != nil {
		return SelectItem{}, err
	}
	alias := ""
	if p.cur.Type == TokAs && p.peek.Type != TokOf {
		p.advance()
		aTok, err := p.expect(TokIdent)
		if err != nil {
			return SelectItem{}, err
		}
		alias = aTok.Literal
	} else if p.cur.Type == TokIdent {
		alias = p.cur.Literal
		p.advance()
	}
	return SelectItem{Expr: expr, Alias: alias}, nil
}

// --- Expression Precedence Climbing ---
// OR < AND < NOT < Comparison / IS NULL < Additive (+,-) < Multiplicative (*,/) < Unary < Primary

func (p *Parser) parseExpr() (Expr, error) {
	return p.parseOr()
}

func (p *Parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.cur.Type == TokOr {
		p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: "OR", Right: right}
	}
	return left, nil
}

func (p *Parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.cur.Type == TokAnd {
		p.advance()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: "AND", Right: right}
	}
	return left, nil
}

func (p *Parser) parseNot() (Expr, error) {
	if p.cur.Type == TokNot {
		p.advance()
		expr, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "NOT", Expr: expr}, nil
	}
	return p.parseComparison()
}

func (p *Parser) parseComparison() (Expr, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}

	if p.cur.Type == TokIs {
		p.advance()
		not := false
		if p.cur.Type == TokNot {
			not = true
			p.advance()
		}
		if _, err := p.expect(TokNull); err != nil {
			return nil, err
		}
		return &IsNullExpr{Expr: left, Not: not}, nil
	}

	var op string
	switch p.cur.Type {
	case TokEq:
		op = "="
	case TokNeq:
		op = "!="
	case TokLt:
		op = "<"
	case TokLte:
		op = "<="
	case TokGt:
		op = ">"
	case TokGte:
		op = ">="
	}
	if op != "" {
		p.advance()
		right, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Left: left, Op: op, Right: right}, nil
	}
	return left, nil
}

func (p *Parser) parseAdditive() (Expr, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return nil, err
	}
	for p.cur.Type == TokPlus || p.cur.Type == TokMinus {
		op := p.cur.Literal
		p.advance()
		right, err := p.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: op, Right: right}
	}
	return left, nil
}

func (p *Parser) parseMultiplicative() (Expr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.cur.Type == TokStar || p.cur.Type == TokSlash {
		op := p.cur.Literal
		p.advance()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: op, Right: right}
	}
	return left, nil
}

func (p *Parser) parseUnary() (Expr, error) {
	if p.cur.Type == TokMinus {
		p.advance()
		e, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		if lit, ok := e.(*LiteralExpr); ok {
			if lit.Val.Type == types.TypeInt {
				return &LiteralExpr{Val: types.IntValue(-lit.Val.Int)}, nil
			}
			if lit.Val.Type == types.TypeFloat {
				return &LiteralExpr{Val: types.FloatValue(-lit.Val.Float)}, nil
			}
		}
		return &UnaryExpr{Op: "-", Expr: e}, nil
	}
	return p.parsePrimary()
}

func (p *Parser) parsePrimary() (Expr, error) {
	switch p.cur.Type {
	case TokInt:
		v, err := strconv.ParseInt(p.cur.Literal, 10, 64)
		if err != nil {
			return nil, p.errorf("invalid int literal %q", p.cur.Literal)
		}
		p.advance()
		return &LiteralExpr{Val: types.IntValue(v)}, nil
	case TokFloat:
		v, err := strconv.ParseFloat(p.cur.Literal, 64)
		if err != nil {
			return nil, p.errorf("invalid float literal %q", p.cur.Literal)
		}
		p.advance()
		return &LiteralExpr{Val: types.FloatValue(v)}, nil
	case TokString:
		s := p.cur.Literal
		p.advance()
		return &LiteralExpr{Val: types.TextValue(s)}, nil
	case TokTrue:
		p.advance()
		return &LiteralExpr{Val: types.BoolValue(true)}, nil
	case TokFalse:
		p.advance()
		return &LiteralExpr{Val: types.BoolValue(false)}, nil
	case TokNull:
		p.advance()
		return &LiteralExpr{Val: types.NullValue()}, nil
	case TokLParen:
		p.advance()
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return e, nil
	case TokIdent:
		name := p.cur.Literal
		p.advance()
		// Function call: COUNT(*), SUM(amount), etc.
		if p.cur.Type == TokLParen {
			p.advance()
			fn := &FuncCallExpr{Name: strings.ToUpper(name)}
			if p.cur.Type == TokStar {
				fn.Star = true
				p.advance()
			} else if p.cur.Type != TokRParen {
				for {
					arg, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					fn.Args = append(fn.Args, arg)
					if p.cur.Type == TokComma {
						p.advance()
						continue
					}
					break
				}
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			return fn, nil
		}
		// Qualified column reference: table.col
		if p.cur.Type == TokDot {
			p.advance()
			colTok, err := p.expect(TokIdent)
			if err != nil {
				return nil, err
			}
			return &ColumnRef{Table: name, Column: colTok.Literal}, nil
		}
		return &ColumnRef{Column: name}, nil
	default:
		return nil, p.errorf("unexpected token %q in expression", p.cur.Literal)
	}
}
