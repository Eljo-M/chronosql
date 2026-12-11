package sql

import (
	"fmt"
	"strings"
	"unicode"
)

// TokenType represents a lexical token kind in ChronoSQL.
type TokenType int

const (
	TokEOF TokenType = iota
	TokIllegal
	TokIdent
	TokInt
	TokFloat
	TokString

	// Keywords
	TokSelect
	TokFrom
	TokWhere
	TokAnd
	TokOr
	TokNot
	TokAs
	TokOf
	TokVersion
	TokJoin
	TokInner
	TokLeft
	TokOn
	TokGroup
	TokBy
	TokHaving
	TokOrder
	TokAsc
	TokDesc
	TokLimit
	TokInsert
	TokInto
	TokValues
	TokUpdate
	TokSet
	TokDelete
	TokCreate
	TokTable
	TokIndex
	TokPrimary
	TokKey
	TokNull
	TokTrue
	TokFalse
	TokBegin
	TokTransaction
	TokCommit
	TokRollback
	TokExplain
	TokIs

	// Operators & Punctuation
	TokLParen    // (
	TokRParen    // )
	TokComma     // ,
	TokSemicolon // ;
	TokDot       // .
	TokStar      // *
	TokPlus      // +
	TokMinus     // -
	TokSlash     // /
	TokEq        // =
	TokNeq       // != or <>
	TokLt        // <
	TokLte       // <=
	TokGt        // >
	TokGte       // >=
)

var keywords = map[string]TokenType{
	"SELECT":      TokSelect,
	"FROM":        TokFrom,
	"WHERE":       TokWhere,
	"AND":         TokAnd,
	"OR":          TokOr,
	"NOT":         TokNot,
	"AS":          TokAs,
	"OF":          TokOf,
	"VERSION":     TokVersion,
	"JOIN":        TokJoin,
	"INNER":       TokInner,
	"LEFT":        TokLeft,
	"ON":          TokOn,
	"GROUP":       TokGroup,
	"BY":          TokBy,
	"HAVING":      TokHaving,
	"ORDER":       TokOrder,
	"ASC":         TokAsc,
	"DESC":        TokDesc,
	"LIMIT":       TokLimit,
	"INSERT":      TokInsert,
	"INTO":        TokInto,
	"VALUES":      TokValues,
	"UPDATE":      TokUpdate,
	"SET":         TokSet,
	"DELETE":      TokDelete,
	"CREATE":      TokCreate,
	"TABLE":       TokTable,
	"INDEX":       TokIndex,
	"PRIMARY":     TokPrimary,
	"KEY":         TokKey,
	"NULL":        TokNull,
	"TRUE":        TokTrue,
	"FALSE":       TokFalse,
	"BEGIN":       TokBegin,
	"TRANSACTION": TokTransaction,
	"COMMIT":      TokCommit,
	"ROLLBACK":    TokRollback,
	"EXPLAIN":     TokExplain,
	"IS":          TokIs,
}

// Token is a single lexed SQL token with source position.
type Token struct {
	Type    TokenType
	Literal string
	Line    int
	Col     int
}

// Lexer tokenizes raw SQL input into a stream of Tokens.
type Lexer struct {
	input string
	pos   int
	line  int
	col   int
}

// NewLexer creates a Lexer for input.
func NewLexer(input string) *Lexer {
	return &Lexer{
		input: input,
		line:  1,
		col:   1,
	}
}

func (l *Lexer) peek() byte {
	if l.pos >= len(l.input) {
		return 0
	}
	return l.input[l.pos]
}

func (l *Lexer) peekNext() byte {
	if l.pos+1 >= len(l.input) {
		return 0
	}
	return l.input[l.pos+1]
}

func (l *Lexer) advance() byte {
	if l.pos >= len(l.input) {
		return 0
	}
	ch := l.input[l.pos]
	l.pos++
	if ch == '\n' {
		l.line++
		l.col = 1
	} else {
		l.col++
	}
	return ch
}

func (l *Lexer) skipWhitespaceAndComments() {
	for l.pos < len(l.input) {
		ch := l.peek()
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			l.advance()
			continue
		}
		// Line comment: -- ...
		if ch == '-' && l.peekNext() == '-' {
			for l.pos < len(l.input) && l.peek() != '\n' {
				l.advance()
			}
			continue
		}
		// Block comment: /* ... */
		if ch == '/' && l.peekNext() == '*' {
			l.advance()
			l.advance()
			for l.pos < len(l.input) {
				if l.peek() == '*' && l.peekNext() == '/' {
					l.advance()
					l.advance()
					break
				}
				l.advance()
			}
			continue
		}
		break
	}
}

// NextToken returns the next token from the SQL input.
func (l *Lexer) NextToken() Token {
	l.skipWhitespaceAndComments()
	line, col := l.line, l.col

	if l.pos >= len(l.input) {
		return Token{Type: TokEOF, Line: line, Col: col}
	}

	ch := l.peek()

	// Single-quoted string literal with '' escape support.
	if ch == '\'' {
		l.advance()
		var sb strings.Builder
		for l.pos < len(l.input) {
			c := l.advance()
			if c == '\'' {
				if l.peek() == '\'' {
					l.advance()
					sb.WriteByte('\'')
					continue
				}
				return Token{Type: TokString, Literal: sb.String(), Line: line, Col: col}
			}
			sb.WriteByte(c)
		}
		return Token{Type: TokIllegal, Literal: "unterminated string literal", Line: line, Col: col}
	}

	// Double-quoted identifier.
	if ch == '"' {
		l.advance()
		var sb strings.Builder
		for l.pos < len(l.input) {
			c := l.advance()
			if c == '"' {
				return Token{Type: TokIdent, Literal: sb.String(), Line: line, Col: col}
			}
			sb.WriteByte(c)
		}
		return Token{Type: TokIllegal, Literal: "unterminated identifier", Line: line, Col: col}
	}

	// Numbers (int or float).
	if ch >= '0' && ch <= '9' {
		start := l.pos
		isFloat := false
		for l.pos < len(l.input) && l.peek() >= '0' && l.peek() <= '9' {
			l.advance()
		}
		if l.peek() == '.' && l.peekNext() >= '0' && l.peekNext() <= '9' {
			isFloat = true
			l.advance()
			for l.pos < len(l.input) && l.peek() >= '0' && l.peek() <= '9' {
				l.advance()
			}
		}
		lit := l.input[start:l.pos]
		if isFloat {
			return Token{Type: TokFloat, Literal: lit, Line: line, Col: col}
		}
		return Token{Type: TokInt, Literal: lit, Line: line, Col: col}
	}

	// Identifiers and keywords.
	if unicode.IsLetter(rune(ch)) || ch == '_' {
		start := l.pos
		for l.pos < len(l.input) {
			c := l.peek()
			if unicode.IsLetter(rune(c)) || (c >= '0' && c <= '9') || c == '_' {
				l.advance()
			} else {
				break
			}
		}
		lit := l.input[start:l.pos]
		upper := strings.ToUpper(lit)
		if tt, ok := keywords[upper]; ok {
			return Token{Type: tt, Literal: upper, Line: line, Col: col}
		}
		return Token{Type: TokIdent, Literal: lit, Line: line, Col: col}
	}

	// Two-character and single-character operators.
	l.advance()
	switch ch {
	case '(':
		return Token{Type: TokLParen, Literal: "(", Line: line, Col: col}
	case ')':
		return Token{Type: TokRParen, Literal: ")", Line: line, Col: col}
	case ',':
		return Token{Type: TokComma, Literal: ",", Line: line, Col: col}
	case ';':
		return Token{Type: TokSemicolon, Literal: ";", Line: line, Col: col}
	case '.':
		return Token{Type: TokDot, Literal: ".", Line: line, Col: col}
	case '*':
		return Token{Type: TokStar, Literal: "*", Line: line, Col: col}
	case '+':
		return Token{Type: TokPlus, Literal: "+", Line: line, Col: col}
	case '-':
		return Token{Type: TokMinus, Literal: "-", Line: line, Col: col}
	case '/':
		return Token{Type: TokSlash, Literal: "/", Line: line, Col: col}
	case '=':
		return Token{Type: TokEq, Literal: "=", Line: line, Col: col}
	case '!':
		if l.peek() == '=' {
			l.advance()
			return Token{Type: TokNeq, Literal: "!=", Line: line, Col: col}
		}
		return Token{Type: TokIllegal, Literal: "!", Line: line, Col: col}
	case '<':
		if l.peek() == '=' {
			l.advance()
			return Token{Type: TokLte, Literal: "<=", Line: line, Col: col}
		}
		if l.peek() == '>' {
			l.advance()
			return Token{Type: TokNeq, Literal: "<>", Line: line, Col: col}
		}
		return Token{Type: TokLt, Literal: "<", Line: line, Col: col}
	case '>':
		if l.peek() == '=' {
			l.advance()
			return Token{Type: TokGte, Literal: ">=", Line: line, Col: col}
		}
		return Token{Type: TokGt, Literal: ">", Line: line, Col: col}
	default:
		return Token{Type: TokIllegal, Literal: fmt.Sprintf("%c", ch), Line: line, Col: col}
	}
}
