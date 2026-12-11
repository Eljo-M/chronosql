package types

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// DataType represents a SQL column type.
type DataType uint8

const (
	TypeNull DataType = iota
	TypeInt
	TypeFloat
	TypeText
	TypeBool
)

func (dt DataType) String() string {
	switch dt {
	case TypeInt:
		return "INT"
	case TypeFloat:
		return "FLOAT"
	case TypeText:
		return "TEXT"
	case TypeBool:
		return "BOOL"
	default:
		return "NULL"
	}
}

// ParseDataType converts a SQL type name into a DataType.
func ParseDataType(s string) (DataType, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT":
		return TypeInt, nil
	case "FLOAT", "DOUBLE", "REAL", "NUMERIC", "DECIMAL":
		return TypeFloat, nil
	case "TEXT", "VARCHAR", "CHAR", "STRING":
		return TypeText, nil
	case "BOOL", "BOOLEAN":
		return TypeBool, nil
	default:
		return TypeNull, fmt.Errorf("unsupported data type: %s", s)
	}
}

// Value is a strongly-typed SQL runtime value.
type Value struct {
	Type  DataType
	Int   int64
	Float float64
	Str   string
	Bool  bool
}

func NullValue() Value           { return Value{Type: TypeNull} }
func IntValue(v int64) Value     { return Value{Type: TypeInt, Int: v} }
func FloatValue(v float64) Value { return Value{Type: TypeFloat, Float: v} }
func TextValue(v string) Value   { return Value{Type: TypeText, Str: v} }
func BoolValue(v bool) Value     { return Value{Type: TypeBool, Bool: v} }

func (v Value) IsNull() bool { return v.Type == TypeNull }

func (v Value) String() string {
	switch v.Type {
	case TypeNull:
		return "NULL"
	case TypeInt:
		return strconv.FormatInt(v.Int, 10)
	case TypeFloat:
		return strconv.FormatFloat(v.Float, 'f', -1, 64)
	case TypeText:
		return v.Str
	case TypeBool:
		if v.Bool {
			return "true"
		}
		return "false"
	default:
		return "NULL"
	}
}

// AsFloat64 coerces numeric values to float64.
func (v Value) AsFloat64() (float64, bool) {
	switch v.Type {
	case TypeInt:
		return float64(v.Int), true
	case TypeFloat:
		return v.Float, true
	default:
		return 0, false
	}
}

// Cast converts v to target DataType if compatible.
func (v Value) Cast(target DataType) (Value, error) {
	if v.Type == TypeNull || v.Type == target {
		return v, nil
	}
	switch target {
	case TypeInt:
		switch v.Type {
		case TypeFloat:
			return IntValue(int64(v.Float)), nil
		case TypeBool:
			if v.Bool {
				return IntValue(1), nil
			}
			return IntValue(0), nil
		case TypeText:
			n, err := strconv.ParseInt(v.Str, 10, 64)
			if err != nil {
				return NullValue(), fmt.Errorf("cannot cast %q to INT", v.Str)
			}
			return IntValue(n), nil
		}
	case TypeFloat:
		switch v.Type {
		case TypeInt:
			return FloatValue(float64(v.Int)), nil
		case TypeText:
			f, err := strconv.ParseFloat(v.Str, 64)
			if err != nil {
				return NullValue(), fmt.Errorf("cannot cast %q to FLOAT", v.Str)
			}
			return FloatValue(f), nil
		}
	case TypeText:
		return TextValue(v.String()), nil
	case TypeBool:
		switch v.Type {
		case TypeInt:
			return BoolValue(v.Int != 0), nil
		case TypeText:
			b, err := strconv.ParseBool(v.Str)
			if err != nil {
				return NullValue(), fmt.Errorf("cannot cast %q to BOOL", v.Str)
			}
			return BoolValue(b), nil
		}
	}
	return NullValue(), fmt.Errorf("cannot cast %s to %s", v.Type, target)
}

// Compare compares two values, returning -1, 0, or 1.
// NULL sorts before all non-NULL values; two NULLs compare equal for sorting/grouping.
func Compare(a, b Value) int {
	if a.Type == TypeNull && b.Type == TypeNull {
		return 0
	}
	if a.Type == TypeNull {
		return -1
	}
	if b.Type == TypeNull {
		return 1
	}
	if a.Type == b.Type {
		switch a.Type {
		case TypeInt:
			if a.Int < b.Int {
				return -1
			}
			if a.Int > b.Int {
				return 1
			}
			return 0
		case TypeFloat:
			if a.Float < b.Float {
				return -1
			}
			if a.Float > b.Float {
				return 1
			}
			return 0
		case TypeText:
			return strings.Compare(a.Str, b.Str)
		case TypeBool:
			if a.Bool == b.Bool {
				return 0
			}
			if !a.Bool && b.Bool {
				return -1
			}
			return 1
		}
	}
	// Cross-type numeric comparison (INT vs FLOAT).
	af, aok := a.AsFloat64()
	bf, bok := b.AsFloat64()
	if aok && bok {
		if af < bf {
			return -1
		}
		if af > bf {
			return 1
		}
		return 0
	}
	return strings.Compare(a.String(), b.String())
}

// HashKey produces a deterministic string key for hash joins and GROUP BY aggregation.
func HashKey(vals []Value) string {
	if len(vals) == 1 {
		v := vals[0]
		switch v.Type {
		case TypeNull:
			return "\x00"
		case TypeInt:
			return "i:" + strconv.FormatInt(v.Int, 10)
		case TypeFloat:
			return "f:" + strconv.FormatUint(math.Float64bits(v.Float), 16)
		case TypeText:
			return "s:" + v.Str
		case TypeBool:
			if v.Bool {
				return "b:1"
			}
			return "b:0"
		}
	}
	var sb strings.Builder
	for i, v := range vals {
		if i > 0 {
			sb.WriteByte(0x1f)
		}
		sb.WriteByte(byte(v.Type) + '0')
		sb.WriteByte(':')
		sb.WriteString(v.String())
	}
	return sb.String()
}

// ColumnDef describes a column in a table schema.
type ColumnDef struct {
	Name       string
	Type       DataType
	PrimaryKey bool
	NotNull    bool
}

// Schema describes an ordered list of table columns.
type Schema struct {
	Columns []ColumnDef
}

// ColumnIndex returns the 0-based index of colName (case-insensitive) or -1.
func (s *Schema) ColumnIndex(colName string) int {
	lower := strings.ToLower(colName)
	for i, c := range s.Columns {
		if strings.ToLower(c.Name) == lower {
			return i
		}
	}
	return -1
}

// PrimaryKeyIndex returns the 0-based index of the primary key column or -1.
func (s *Schema) PrimaryKeyIndex() int {
	for i, c := range s.Columns {
		if c.PrimaryKey {
			return i
		}
	}
	return -1
}

// Row is a slice of Values matching a Schema.
type Row []Value

// Clone returns a deep copy of the row.
func (r Row) Clone() Row {
	if r == nil {
		return nil
	}
	out := make(Row, len(r))
	copy(out, r)
	return out
}

// EncodeRow serializes a Row into a compact binary format.
func EncodeRow(r Row) []byte {
	var buf bytes.Buffer
	var hdr [2]byte
	binary.LittleEndian.PutUint16(hdr[:], uint16(len(r)))
	buf.Write(hdr[:])
	for _, v := range r {
		buf.WriteByte(byte(v.Type))
		switch v.Type {
		case TypeNull:
		case TypeInt:
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], uint64(v.Int))
			buf.Write(b[:])
		case TypeFloat:
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], math.Float64bits(v.Float))
			buf.Write(b[:])
		case TypeText:
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], uint32(len(v.Str)))
			buf.Write(b[:])
			buf.WriteString(v.Str)
		case TypeBool:
			if v.Bool {
				buf.WriteByte(1)
			} else {
				buf.WriteByte(0)
			}
		}
	}
	return buf.Bytes()
}

// DecodeRow deserializes a Row produced by EncodeRow.
func DecodeRow(data []byte) (Row, error) {
	if len(data) < 2 {
		return nil, errors.New("truncated row header")
	}
	count := int(binary.LittleEndian.Uint16(data[:2]))
	off := 2
	row := make(Row, count)
	for i := 0; i < count; i++ {
		if off >= len(data) {
			return nil, errors.New("truncated row column type")
		}
		dt := DataType(data[off])
		off++
		switch dt {
		case TypeNull:
			row[i] = NullValue()
		case TypeInt:
			if off+8 > len(data) {
				return nil, errors.New("truncated int value")
			}
			row[i] = IntValue(int64(binary.LittleEndian.Uint64(data[off : off+8])))
			off += 8
		case TypeFloat:
			if off+8 > len(data) {
				return nil, errors.New("truncated float value")
			}
			row[i] = FloatValue(math.Float64frombits(binary.LittleEndian.Uint64(data[off : off+8])))
			off += 8
		case TypeText:
			if off+4 > len(data) {
				return nil, errors.New("truncated text length")
			}
			n := int(binary.LittleEndian.Uint32(data[off : off+4]))
			off += 4
			if off+n > len(data) {
				return nil, errors.New("truncated text payload")
			}
			row[i] = TextValue(string(data[off : off+n]))
			off += n
		case TypeBool:
			if off+1 > len(data) {
				return nil, errors.New("truncated bool value")
			}
			row[i] = BoolValue(data[off] != 0)
			off++
		default:
			return nil, fmt.Errorf("unknown value type tag %d", dt)
		}
	}
	return row, nil
}

// EncodeOrderPreservingKey encodes a Value into a byte slice whose lexicographical
// bytes.Compare order matches types.Compare order. Used by B+Tree keys.
func EncodeOrderPreservingKey(v Value) []byte {
	switch v.Type {
	case TypeNull:
		return []byte{0x00}
	case TypeBool:
		if v.Bool {
			return []byte{0x01, 0x01}
		}
		return []byte{0x01, 0x00}
	case TypeInt:
		// Flip sign bit so signed int64 sorts in unsigned big-endian order.
		var out [9]byte
		out[0] = 0x02
		binary.BigEndian.PutUint64(out[1:], uint64(v.Int)^(1<<63))
		return out[:]
	case TypeFloat:
		var out [9]byte
		out[0] = 0x03
		bits := math.Float64bits(v.Float)
		if bits&(1<<63) != 0 {
			bits = ^bits
		} else {
			bits ^= (1 << 63)
		}
		binary.BigEndian.PutUint64(out[1:], bits)
		return out[:]
	case TypeText:
		out := make([]byte, 1+len(v.Str))
		out[0] = 0x04
		copy(out[1:], v.Str)
		return out
	default:
		return []byte{0x00}
	}
}
