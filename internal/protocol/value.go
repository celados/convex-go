package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"
)

// MaxFieldNameLength is the maximum allowed byte length of a Convex object field name.
const MaxFieldNameLength = 1024

// ValueKind discriminates the 8 supported Convex value variants.
type ValueKind uint8

const (
	KindNull ValueKind = iota
	KindBoolean
	KindFloat64
	KindInt64
	KindString
	KindBytes
	KindArray
	KindObject
)

func (k ValueKind) String() string {
	switch k {
	case KindNull:
		return "null"
	case KindBoolean:
		return "boolean"
	case KindFloat64:
		return "float64"
	case KindInt64:
		return "int64"
	case KindString:
		return "string"
	case KindBytes:
		return "bytes"
	case KindArray:
		return "array"
	case KindObject:
		return "object"
	default:
		return fmt.Sprintf("unknown(%d)", k)
	}
}

// Value is an immutable, lossless representation of a Convex value.
type Value struct {
	kind ValueKind
	b    bool
	f    float64
	i    int64
	s    string
	raw  []byte
	arr  []Value
	obj  map[string]Value
}

// Null returns a Convex null value.
func Null() Value {
	return Value{kind: KindNull}
}

// Bool returns a Convex boolean value.
func Bool(b bool) Value {
	return Value{kind: KindBoolean, b: b}
}

// Float64 returns a Convex float64 value, preserving -0.0, NaN bit patterns, and ±Inf.
func Float64(f float64) Value {
	return Value{kind: KindFloat64, f: f}
}

// Int64 returns a Convex 64-bit signed integer value.
func Int64(n int64) Value {
	return Value{kind: KindInt64, i: n}
}

// NewString constructs a Convex string value after validating UTF-8 encoding.
func NewString(s string) (Value, error) {
	if !utf8.ValidString(s) {
		return Value{}, errors.New("convex: string value is not valid UTF-8")
	}
	return Value{kind: KindString, s: s}, nil
}

// Bytes returns a Convex binary byte slice value (defensively cloned).
func Bytes(b []byte) Value {
	if b == nil {
		return Value{kind: KindBytes, raw: []byte{}}
	}
	return Value{kind: KindBytes, raw: slices.Clone(b)}
}

// Array returns a Convex array value (defensively cloned).
func Array(items ...Value) Value {
	if len(items) == 0 {
		return Value{kind: KindArray, arr: []Value{}}
	}
	return Value{kind: KindArray, arr: slices.Clone(items)}
}

// Object returns a Convex object value (defensively cloned).
func Object(fields map[string]Value) Value {
	if len(fields) == 0 {
		return Value{kind: KindObject, obj: map[string]Value{}}
	}
	return Value{kind: KindObject, obj: maps.Clone(fields)}
}

// Kind returns the discriminant of v.
func (v Value) Kind() ValueKind { return v.kind }

// BoolVal returns the boolean payload if Kind == KindBoolean.
func (v Value) BoolVal() (bool, bool) {
	if v.kind != KindBoolean {
		return false, false
	}
	return v.b, true
}

// Float64Val returns the float64 payload if Kind == KindFloat64.
func (v Value) Float64Val() (float64, bool) {
	if v.kind != KindFloat64 {
		return 0, false
	}
	return v.f, true
}

// Int64Val returns the int64 payload if Kind == KindInt64.
func (v Value) Int64Val() (int64, bool) {
	if v.kind != KindInt64 {
		return 0, false
	}
	return v.i, true
}

// StringVal returns the string payload if Kind == KindString.
func (v Value) StringVal() (string, bool) {
	if v.kind != KindString {
		return "", false
	}
	return v.s, true
}

// BytesVal returns a cloned byte slice if Kind == KindBytes.
func (v Value) BytesVal() ([]byte, bool) {
	if v.kind != KindBytes {
		return nil, false
	}
	if v.raw == nil {
		return []byte{}, true
	}
	return slices.Clone(v.raw), true
}

// ArrayVal returns a cloned slice of elements if Kind == KindArray.
func (v Value) ArrayVal() ([]Value, bool) {
	if v.kind != KindArray {
		return nil, false
	}
	if v.arr == nil {
		return []Value{}, true
	}
	return slices.Clone(v.arr), true
}

// ObjectVal returns a cloned map of fields if Kind == KindObject.
func (v Value) ObjectVal() (map[string]Value, bool) {
	if v.kind != KindObject {
		return nil, false
	}
	if v.obj == nil {
		return map[string]Value{}, true
	}
	return maps.Clone(v.obj), true
}

// Equal compares two Values using IEEE 754 total bit equality for floats
// (-0.0 != +0.0, identical NaN bit patterns equal, Int64 != Float64).
func (v Value) Equal(other Value) bool {
	if v.kind != other.kind {
		return false
	}
	switch v.kind {
	case KindNull:
		return true
	case KindBoolean:
		return v.b == other.b
	case KindInt64:
		return v.i == other.i
	case KindFloat64:
		return math.Float64bits(v.f) == math.Float64bits(other.f)
	case KindString:
		return v.s == other.s
	case KindBytes:
		return bytes.Equal(v.raw, other.raw)
	case KindArray:
		if len(v.arr) != len(other.arr) {
			return false
		}
		for idx := range v.arr {
			if !v.arr[idx].Equal(other.arr[idx]) {
				return false
			}
		}
		return true
	case KindObject:
		if len(v.obj) != len(other.obj) {
			return false
		}
		for k, val := range v.obj {
			otherVal, ok := other.obj[k]
			if !ok || !val.Equal(otherVal) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// CheckValidFieldName validates a Convex object field name per sync_types/identifier.rs:
// cannot start with '$', length <= 1024 bytes, printable non-control ASCII only.
func CheckValidFieldName(s string) error {
	if len(s) > MaxFieldNameLength {
		return fmt.Errorf("convex: field name too long (%d > %d)", len(s), MaxFieldNameLength)
	}
	if len(s) > 0 && s[0] == '$' {
		return fmt.Errorf("convex: field name %q cannot start with '$'", s)
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 || b >= 0x7f {
			return fmt.Errorf("convex: field name %q contains invalid byte 0x%02x", s, b)
		}
	}
	return nil
}

// ValidateOutbound checks recursively that v obeys all outbound Convex constraints.
func (v Value) ValidateOutbound() error {
	switch v.kind {
	case KindNull, KindBoolean, KindFloat64, KindInt64, KindBytes:
		return nil
	case KindString:
		if !utf8.ValidString(v.s) {
			return errors.New("convex: string value is not valid UTF-8")
		}
		return nil
	case KindArray:
		for i, elem := range v.arr {
			if err := elem.ValidateOutbound(); err != nil {
				return fmt.Errorf("index %d: %w", i, err)
			}
		}
		return nil
	case KindObject:
		for k, val := range v.obj {
			if err := CheckValidFieldName(k); err != nil {
				return err
			}
			if err := val.ValidateOutbound(); err != nil {
				return fmt.Errorf("field %q: %w", k, err)
			}
		}
		return nil
	default:
		return fmt.Errorf("convex: unknown value kind %d", v.kind)
	}
}

// EncodeValueJSON serializes v to deterministic Convex wire JSON with sorted keys and HTML unescaped.
func EncodeValueJSON(v Value) ([]byte, error) {
	var buf bytes.Buffer
	if err := appendValueJSON(&buf, v, true); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func appendValueJSON(buf *bytes.Buffer, v Value, validateKeys bool) error {
	switch v.kind {
	case KindNull:
		buf.WriteString("null")
		return nil
	case KindBoolean:
		if v.b {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case KindString:
		if !utf8.ValidString(v.s) {
			return errors.New("convex: string value is not valid UTF-8")
		}
		return appendJSONString(buf, v.s)
	case KindInt64:
		var raw [8]byte
		binary.LittleEndian.PutUint64(raw[:], uint64(v.i))
		buf.WriteString(`{"$integer":`)
		if err := appendJSONString(buf, base64.StdEncoding.EncodeToString(raw[:])); err != nil {
			return err
		}
		buf.WriteByte('}')
		return nil
	case KindBytes:
		buf.WriteString(`{"$bytes":`)
		if err := appendJSONString(buf, base64.StdEncoding.EncodeToString(v.raw)); err != nil {
			return err
		}
		buf.WriteByte('}')
		return nil
	case KindFloat64:
		if isSpecialFloat64(v.f) {
			var raw [8]byte
			binary.LittleEndian.PutUint64(raw[:], math.Float64bits(v.f))
			buf.WriteString(`{"$float":`)
			if err := appendJSONString(buf, base64.StdEncoding.EncodeToString(raw[:])); err != nil {
				return err
			}
			buf.WriteByte('}')
			return nil
		}
		buf.WriteString(strconv.FormatFloat(v.f, 'g', -1, 64))
		return nil
	case KindArray:
		buf.WriteByte('[')
		for idx, elem := range v.arr {
			if idx > 0 {
				buf.WriteByte(',')
			}
			if err := appendValueJSON(buf, elem, validateKeys); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	case KindObject:
		keys := make([]string, 0, len(v.obj))
		for k := range v.obj {
			if validateKeys {
				if err := CheckValidFieldName(k); err != nil {
					return err
				}
			}
			keys = append(keys, k)
		}
		slices.Sort(keys)
		buf.WriteByte('{')
		for idx, k := range keys {
			if idx > 0 {
				buf.WriteByte(',')
			}
			if err := appendJSONString(buf, k); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := appendValueJSON(buf, v.obj[k], validateKeys); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil
	default:
		return fmt.Errorf("convex: unknown value kind %d", v.kind)
	}
}

func isSpecialFloat64(f float64) bool {
	return math.IsNaN(f) || math.IsInf(f, 0) || (f == 0 && math.Signbit(f))
}

func appendJSONString(buf *bytes.Buffer, s string) error {
	var tmp bytes.Buffer
	enc := json.NewEncoder(&tmp)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return err
	}
	b := tmp.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	buf.Write(b)
	return nil
}

// DecodeValueJSON parses Convex wire JSON bytes into a lossless Value.
func DecodeValueJSON(data []byte) (Value, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return Value{}, fmt.Errorf("convex: invalid JSON value: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return Value{}, errors.New("convex: unexpected trailing tokens in JSON value")
	}
	return decodeAnyToValue(raw)
}

func decodeAnyToValue(raw any) (Value, error) {
	switch x := raw.(type) {
	case nil:
		return Null(), nil
	case bool:
		return Bool(x), nil
	case string:
		if !utf8.ValidString(x) {
			return Value{}, errors.New("convex: decoded string is not valid UTF-8")
		}
		return Value{kind: KindString, s: x}, nil
	case json.Number:
		f, err := strconv.ParseFloat(x.String(), 64)
		if err != nil {
			return Value{}, fmt.Errorf("convex: invalid float64 JSON number %q: %w", x.String(), err)
		}
		return Float64(f), nil
	case []any:
		out := make([]Value, len(x))
		for i, elem := range x {
			v, err := decodeAnyToValue(elem)
			if err != nil {
				return Value{}, err
			}
			out[i] = v
		}
		return Value{kind: KindArray, arr: out}, nil
	case map[string]any:
		if len(x) == 1 {
			for k, rawVal := range x {
				switch k {
				case "$bytes":
					s, ok := rawVal.(string)
					if !ok {
						return Value{}, errors.New("convex: $bytes payload must be a string")
					}
					b, err := base64.StdEncoding.DecodeString(s)
					if err != nil {
						return Value{}, fmt.Errorf("convex: invalid $bytes base64: %w", err)
					}
					return Bytes(b), nil
				case "$integer":
					s, ok := rawVal.(string)
					if !ok {
						return Value{}, errors.New("convex: $integer payload must be a string")
					}
					b, err := base64.StdEncoding.DecodeString(s)
					if err != nil {
						return Value{}, fmt.Errorf("convex: invalid $integer base64: %w", err)
					}
					if len(b) != 8 {
						return Value{}, fmt.Errorf("convex: $integer must be 8 bytes, got %d", len(b))
					}
					return Int64(int64(binary.LittleEndian.Uint64(b))), nil
				case "$float":
					s, ok := rawVal.(string)
					if !ok {
						return Value{}, errors.New("convex: $float payload must be a string")
					}
					b, err := base64.StdEncoding.DecodeString(s)
					if err != nil {
						return Value{}, fmt.Errorf("convex: invalid $float base64: %w", err)
					}
					if len(b) != 8 {
						return Value{}, fmt.Errorf("convex: $float must be 8 bytes, got %d", len(b))
					}
					f := math.Float64frombits(binary.LittleEndian.Uint64(b))
					if !math.IsNaN(f) && !math.IsInf(f, 0) && f != 0 {
						return Value{}, fmt.Errorf("convex: Float64 %v should be encoded as a JSON number", f)
					}
					return Float64(f), nil
				case "$set":
					return Value{}, errors.New("convex: $set is no longer supported as a Convex type")
				case "$map":
					return Value{}, errors.New("convex: $map is no longer supported as a Convex type")
				}
			}
		}
		out := make(map[string]Value, len(x))
		for k, rawVal := range x {
			if !utf8.ValidString(k) {
				return Value{}, errors.New("convex: object key is not valid UTF-8")
			}
			v, err := decodeAnyToValue(rawVal)
			if err != nil {
				return Value{}, err
			}
			out[k] = v
		}
		return Value{kind: KindObject, obj: out}, nil
	default:
		return Value{}, fmt.Errorf("convex: unsupported JSON value type %T", raw)
	}
}
