package convex_test

import (
	"math"
	"testing"
	"time"

	"github.com/celados/convex-go"
)

type namedInt64 int64
type myStruct struct {
	A int
}

func TestArgsStrictNumericSafety(t *testing.T) {
	// Valid primitives & bounded ints
	val, err := convex.ToValue(convex.Args{
		"nil":    nil,
		"bool":   true,
		"str":    "ok",
		"bytes":  []byte{1, 2, 3},
		"int":    42,
		"u8":     uint8(8),
		"u16":    uint16(16),
		"u32":    uint32(32),
		"f32":    float32(1.5),
		"f64":    3.14,
		"i64":    convex.Int64(math.MaxInt64),
		"nested": []int{1, 2, 3},
	})
	if err != nil {
		t.Fatalf("ToValue valid args failed: %v", err)
	}
	obj, ok := val.ObjectVal()
	if !ok {
		t.Fatal("expected object")
	}
	if f, ok := obj["int"].Float64Val(); !ok || f != 42 {
		t.Fatalf("int must encode as Float64, got %v", obj["int"])
	}
	if i, ok := obj["i64"].Int64Val(); !ok || i != math.MaxInt64 {
		t.Fatalf("convex.Int64 must encode as KindInt64, got %v", obj["i64"])
	}

	// Rejected ambiguous/unsafe types
	badCases := []struct {
		name string
		val  any
	}{
		{"bare_int64", int64(1)},
		{"named_int64", namedInt64(1)},
		{"duration_int64", time.Second},
		{"bare_uint64", uint64(1)},
		{"bare_uint", uint(1)},
		{"unsafe_int_gt_2p53", int(1) << 53},
		{"unsafe_int_lt_neg_2p53", -(int(1) << 53)},
		{"struct", myStruct{A: 1}},
		{"reserved_dollar_key", convex.Args{"$bad": 1}},
		{"invalid_utf8", string([]byte{0xff})},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := convex.ToValue(tc.val); err == nil {
				t.Fatalf("expected ToValue(%s) to fail", tc.name)
			}
		})
	}
}

func TestDecodeValue(t *testing.T) {
	v := convex.Object(map[string]convex.Value{
		"name":  convex.MustString("alice"),
		"count": convex.Int64(9007199254740993),
		"score": convex.Float64(99.5),
		"tags":  convex.Array(convex.MustString("go"), convex.MustString("convex")),
		"raw":   convex.Bytes([]byte{0xaa, 0xbb}),
		"opt":   convex.Null(),
	})

	type dest struct {
		Name  string   `json:"name"`
		Count int64    `json:"count"`
		Score float64  `json:"score"`
		Tags  []string `json:"tags"`
		Raw   []byte   `json:"raw"`
		Opt   *string  `json:"opt"`
	}
	var out dest
	if err := convex.DecodeValue(v, &out); err != nil {
		t.Fatalf("DecodeValue: %v", err)
	}
	if out.Name != "alice" || out.Count != 9007199254740993 || out.Score != 99.5 ||
		len(out.Tags) != 2 || len(out.Raw) != 2 || out.Opt != nil {
		t.Fatalf("unexpected decoded struct: %#v", out)
	}

	// Non-finite float cannot decode into integer
	var n int
	if err := convex.DecodeValue(convex.Float64(math.NaN()), &n); err == nil {
		t.Fatal("expected error decoding NaN into int")
	}

	// Self-referential slice / Args map must fail with nesting depth error instead of stack overflow.
	cycSlice := make([]any, 1)
	cycSlice[0] = cycSlice
	if _, err := convex.ToValue(cycSlice); err == nil {
		t.Fatal("expected error encoding cyclic slice")
	}
	cycMap := convex.Args{}
	cycMap["self"] = cycMap
	if _, err := convex.ToValue(cycMap); err == nil {
		t.Fatal("expected error encoding cyclic Args map")
	}
}
