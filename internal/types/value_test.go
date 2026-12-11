package types

import (
	"bytes"
	"testing"
)

func TestRowBinaryCodecRoundTrip(t *testing.T) {
	row := Row{
		IntValue(-9876543210),
		FloatValue(3.1415926535),
		TextValue("NYC District 31 STEM Grant"),
		BoolValue(true),
		NullValue(),
	}
	raw := EncodeRow(row)
	decoded, err := DecodeRow(raw)
	if err != nil {
		t.Fatalf("DecodeRow failed: %v", err)
	}
	if len(decoded) != len(row) {
		t.Fatalf("length mismatch: got %d, want %d", len(decoded), len(row))
	}
	for i := range row {
		if Compare(row[i], decoded[i]) != 0 {
			t.Fatalf("col %d mismatch: got %v, want %v", i, decoded[i], row[i])
		}
	}
}

func TestOrderPreservingKeyEncoding(t *testing.T) {
	intSamples := []int64{-1000000, -42, -1, 0, 1, 42, 1000000}
	for i := 1; i < len(intSamples); i++ {
		k1 := EncodeOrderPreservingKey(IntValue(intSamples[i-1]))
		k2 := EncodeOrderPreservingKey(IntValue(intSamples[i]))
		if bytes.Compare(k1, k2) >= 0 {
			t.Fatalf("int key order violated: %d >= %d", intSamples[i-1], intSamples[i])
		}
	}

	floatSamples := []float64{-1e9, -100.5, -0.001, 0.0, 0.001, 100.5, 1e9}
	for i := 1; i < len(floatSamples); i++ {
		k1 := EncodeOrderPreservingKey(FloatValue(floatSamples[i-1]))
		k2 := EncodeOrderPreservingKey(FloatValue(floatSamples[i]))
		if bytes.Compare(k1, k2) >= 0 {
			t.Fatalf("float key order violated: %f >= %f", floatSamples[i-1], floatSamples[i])
		}
	}

	strSamples := []string{"", "Bronx", "Brooklyn", "Manhattan", "Queens", "Staten Island"}
	for i := 1; i < len(strSamples); i++ {
		k1 := EncodeOrderPreservingKey(TextValue(strSamples[i-1]))
		k2 := EncodeOrderPreservingKey(TextValue(strSamples[i]))
		if bytes.Compare(k1, k2) >= 0 {
			t.Fatalf("text key order violated: %q >= %q", strSamples[i-1], strSamples[i])
		}
	}
}

func TestValueCastAndCompare(t *testing.T) {
	v, err := IntValue(42).Cast(TypeFloat)
	if err != nil || v.Float != 42.0 {
		t.Fatalf("int->float cast failed: %v %v", v, err)
	}
	if Compare(IntValue(42), FloatValue(42.0)) != 0 {
		t.Fatalf("cross-type int/float equality failed")
	}
	if Compare(NullValue(), IntValue(-100)) >= 0 {
		t.Fatalf("NULL should sort before non-NULL")
	}
}
