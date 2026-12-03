package convex

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/celados/convex-go/internal/protocol"
)

const maxSafeJSInt = (1 << 53) - 1

// ValueKind identifies the variant of a Convex Value.
type ValueKind = protocol.ValueKind

const (
	KindNull    ValueKind = protocol.KindNull
	KindBoolean ValueKind = protocol.KindBoolean
	KindFloat64 ValueKind = protocol.KindFloat64
	KindInt64   ValueKind = protocol.KindInt64
	KindString  ValueKind = protocol.KindString
	KindBytes   ValueKind = protocol.KindBytes
	KindArray   ValueKind = protocol.KindArray
	KindObject  ValueKind = protocol.KindObject
)

// Value is an immutable, lossless representation of a Convex database/function value.
type Value struct {
	raw protocol.Value
}

// Null returns a Convex null Value.
func Null() Value { return Value{raw: protocol.Null()} }

// Bool returns a Convex boolean Value.
func Bool(b bool) Value { return Value{raw: protocol.Bool(b)} }

// Float64 returns a Convex float64 Value, preserving -0.0, NaN bit patterns, and ±Inf.
func Float64(f float64) Value { return Value{raw: protocol.Float64(f)} }

// Int64 returns a Convex 64-bit signed integer Value ($integer).
func Int64(n int64) Value { return Value{raw: protocol.Int64(n)} }

// String constructs a Convex string Value after validating UTF-8.
func String(s string) (Value, error) {
	pv, err := protocol.NewString(s)
	if err != nil {
		return Value{}, err
	}
	return Value{raw: pv}, nil
}

// MustString constructs a Convex string Value and panics if s is invalid UTF-8.
func MustString(s string) Value {
	v, err := String(s)
	if err != nil {
		panic(err)
	}
	return v
}

// Bytes returns a Convex binary bytes Value (cloned).
func Bytes(b []byte) Value { return Value{raw: protocol.Bytes(b)} }

// Array returns a Convex array Value (cloned).
func Array(items ...Value) Value {
	rawItems := make([]protocol.Value, len(items))
	for i, it := range items {
		rawItems[i] = it.raw
	}
	return Value{raw: protocol.Array(rawItems...)}
}

// Object returns a Convex object Value (cloned).
func Object(fields map[string]Value) Value {
	if len(fields) == 0 {
		return Value{raw: protocol.Object(nil)}
	}
	rawFields := make(map[string]protocol.Value, len(fields))
	for k, val := range fields {
		rawFields[k] = val.raw
	}
	return Value{raw: protocol.Object(rawFields)}
}

// Kind returns the variant discriminant of v.
func (v Value) Kind() ValueKind { return v.raw.Kind() }

// IsNull reports whether v is Convex null.
func (v Value) IsNull() bool { return v.raw.Kind() == KindNull }

// BoolVal returns the boolean payload if Kind == KindBoolean.
func (v Value) BoolVal() (bool, bool) { return v.raw.BoolVal() }

// Float64Val returns the float64 payload if Kind == KindFloat64.
func (v Value) Float64Val() (float64, bool) { return v.raw.Float64Val() }

// Int64Val returns the int64 payload if Kind == KindInt64.
func (v Value) Int64Val() (int64, bool) { return v.raw.Int64Val() }

// StringVal returns the string payload if Kind == KindString.
func (v Value) StringVal() (string, bool) { return v.raw.StringVal() }

// BytesVal returns a cloned byte slice if Kind == KindBytes.
func (v Value) BytesVal() ([]byte, bool) { return v.raw.BytesVal() }

// ArrayVal returns cloned elements if Kind == KindArray.
func (v Value) ArrayVal() ([]Value, bool) {
	rawArr, ok := v.raw.ArrayVal()
	if !ok {
		return nil, false
	}
	out := make([]Value, len(rawArr))
	for i, elem := range rawArr {
		out[i] = Value{raw: elem}
	}
	return out, true
}

// ObjectVal returns a cloned field map if Kind == KindObject.
func (v Value) ObjectVal() (map[string]Value, bool) {
	rawObj, ok := v.raw.ObjectVal()
	if !ok {
		return nil, false
	}
	out := make(map[string]Value, len(rawObj))
	for k, elem := range rawObj {
		out[k] = Value{raw: elem}
	}
	return out, true
}

// Equal compares two Values using IEEE 754 total bit equality for floats.
func (v Value) Equal(other Value) bool {
	return v.raw.Equal(other.raw)
}

// Unmarshal decodes v into dst (which must be a non-nil pointer).
func (v Value) Unmarshal(dst any) error {
	return DecodeValue(v, dst)
}

// Args supplies named arguments to Convex queries, mutations, and actions.
type Args map[string]any

// ArgsFromValues wraps an already-typed Value map as Args.
func ArgsFromValues(m map[string]Value) Args {
	out := make(Args, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

const maxArgDepth = 64

func argsToProtocolObject(args Args) (protocol.Value, error) {
	return argsToProtocolObjectDepth(args, 0)
}

func argsToProtocolObjectDepth(args Args, depth int) (protocol.Value, error) {
	if depth > maxArgDepth {
		return protocol.Value{}, fmt.Errorf("convex: maximum argument nesting depth (%d) exceeded (possible cycle)", maxArgDepth)
	}
	if len(args) == 0 {
		return protocol.Object(nil), nil
	}
	fields := make(map[string]protocol.Value, len(args))
	for k, raw := range args {
		if err := protocol.CheckValidFieldName(k); err != nil {
			return protocol.Value{}, err
		}
		pv, err := toProtocolValueDepth(raw, depth+1)
		if err != nil {
			return protocol.Value{}, fmt.Errorf("convex: arg %q: %w", k, err)
		}
		fields[k] = pv
	}
	return protocol.Object(fields), nil
}

// ToValue converts a supported Go argument value into a Convex Value following strict numeric safety rules:
// int/int8/int16/int32/uint8/uint16/uint32 -> Float64 (rejecting |int| >= 2^53),
// while bare/named int64, uint64, uint, and structs are explicitly rejected.
func ToValue(x any) (Value, error) {
	pv, err := toProtocolValueDepth(x, 0)
	if err != nil {
		return Value{}, err
	}
	return Value{raw: pv}, nil
}

func toProtocolValueDepth(x any, depth int) (protocol.Value, error) {
	if depth > maxArgDepth {
		return protocol.Value{}, fmt.Errorf("convex: maximum argument nesting depth (%d) exceeded (possible cycle)", maxArgDepth)
	}
	if x == nil {
		return protocol.Null(), nil
	}
	switch v := x.(type) {
	case Value:
		if err := v.raw.ValidateOutbound(); err != nil {
			return protocol.Value{}, err
		}
		return v.raw, nil
	case *Value:
		if v == nil {
			return protocol.Null(), nil
		}
		if err := v.raw.ValidateOutbound(); err != nil {
			return protocol.Value{}, err
		}
		return v.raw, nil
	case []byte:
		return protocol.Bytes(v), nil
	case Args:
		return argsToProtocolObjectDepth(v, depth)
	}

	rv := reflect.ValueOf(x)
	switch rv.Kind() {
	case reflect.Bool:
		return protocol.Bool(rv.Bool()), nil
	case reflect.String:
		return protocol.NewString(rv.String())
	case reflect.Float32, reflect.Float64:
		return protocol.Float64(rv.Float()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32:
		n := rv.Int()
		if n > maxSafeJSInt || n < -maxSafeJSInt {
			return protocol.Value{}, fmt.Errorf("convex: integer %d exceeds IEEE-754 exact integer range; pass convex.Int64(%d) or float64", n, n)
		}
		return protocol.Float64(float64(n)), nil
	case reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return protocol.Float64(float64(rv.Uint())), nil
	case reflect.Int64, reflect.Uint64, reflect.Uint:
		return protocol.Value{}, fmt.Errorf("convex: type %s (%s) is ambiguous between Float64 and Int64; pass convex.Int64(...) or float64(...)", rv.Type(), rv.Kind())
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			// Handles named byte slice types like type MyBytes []byte cleanly as Bytes.
			if rv.IsNil() {
				return protocol.Bytes(nil), nil
			}
			b := make([]byte, rv.Len())
			reflect.Copy(reflect.ValueOf(b), rv)
			return protocol.Bytes(b), nil
		}
		return encodeReflectSequence(rv, depth)
	case reflect.Array:
		return encodeReflectSequence(rv, depth)
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return protocol.Value{}, fmt.Errorf("convex: map key type %s must be string", rv.Type().Key())
		}
		if rv.IsNil() {
			return protocol.Object(nil), nil
		}
		fields := make(map[string]protocol.Value, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			k := iter.Key().String()
			if err := protocol.CheckValidFieldName(k); err != nil {
				return protocol.Value{}, err
			}
			val, err := toProtocolValueDepth(iter.Value().Interface(), depth+1)
			if err != nil {
				return protocol.Value{}, fmt.Errorf("field %q: %w", k, err)
			}
			fields[k] = val
		}
		return protocol.Object(fields), nil
	case reflect.Struct:
		return protocol.Value{}, fmt.Errorf("convex: struct %s is unsupported in Args; pass convex.Args or convex.Object", rv.Type())
	default:
		return protocol.Value{}, fmt.Errorf("convex: unsupported Args value type %s", rv.Type())
	}
}

func encodeReflectSequence(rv reflect.Value, depth int) (protocol.Value, error) {
	n := rv.Len()
	elems := make([]protocol.Value, n)
	for i := 0; i < n; i++ {
		elem, err := toProtocolValueDepth(rv.Index(i).Interface(), depth+1)
		if err != nil {
			return protocol.Value{}, fmt.Errorf("index %d: %w", i, err)
		}
		elems[i] = elem
	}
	return protocol.Array(elems...), nil
}

// DecodeValue decodes a Convex Value into a Go pointer target.
func DecodeValue(v Value, dst any) error {
	if dst == nil {
		return errors.New("convex: DecodeValue destination cannot be nil")
	}
	rv := reflect.ValueOf(dst)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return errors.New("convex: DecodeValue destination must be a non-nil pointer")
	}
	return decodeProtocolInto(v.raw, rv.Elem())
}

var (
	valueReflectType = reflect.TypeOf(Value{})
	bytesReflectType = reflect.TypeOf([]byte(nil))
)

func decodeProtocolInto(v protocol.Value, dst reflect.Value) error {
	if dst.Type() == valueReflectType {
		dst.Set(reflect.ValueOf(Value{raw: v}))
		return nil
	}

	if dst.Kind() == reflect.Pointer {
		if v.Kind() == KindNull {
			dst.Set(reflect.Zero(dst.Type()))
			return nil
		}
		if dst.IsNil() {
			dst.Set(reflect.New(dst.Type().Elem()))
		}
		return decodeProtocolInto(v, dst.Elem())
	}

	if dst.Kind() == reflect.Interface {
		if dst.NumMethod() != 0 {
			return fmt.Errorf("convex: cannot decode into non-empty interface %s", dst.Type())
		}
		val := protocolToNativeAny(v)
		if val == nil {
			dst.Set(reflect.Zero(dst.Type()))
		} else {
			dst.Set(reflect.ValueOf(val))
		}
		return nil
	}

	switch dst.Kind() {
	case reflect.Bool:
		b, ok := v.BoolVal()
		if !ok {
			return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
		}
		dst.SetBool(b)
		return nil

	case reflect.String:
		s, ok := v.StringVal()
		if !ok {
			return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
		}
		if !utf8.ValidString(s) {
			return errors.New("convex: invalid UTF-8 string")
		}
		dst.SetString(s)
		return nil

	case reflect.Float32, reflect.Float64:
		f, ok := v.Float64Val()
		if !ok {
			return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
		}
		dst.SetFloat(f)
		return nil

	case reflect.Int64:
		if i, ok := v.Int64Val(); ok {
			dst.SetInt(i)
			return nil
		}
		if f, ok := v.Float64Val(); ok {
			i, err := float64ToSafeInt64(f)
			if err != nil {
				return err
			}
			dst.SetInt(i)
			return nil
		}
		return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())

	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32:
		var i int64
		switch v.Kind() {
		case KindInt64:
			i, _ = v.Int64Val()
		case KindFloat64:
			f, _ := v.Float64Val()
			var err error
			i, err = float64ToSafeInt64(f)
			if err != nil {
				return err
			}
		default:
			return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
		}
		if dst.OverflowInt(i) {
			return fmt.Errorf("convex: integer %d overflows %s", i, dst.Type())
		}
		dst.SetInt(i)
		return nil

	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		var u uint64
		switch v.Kind() {
		case KindInt64:
			i, _ := v.Int64Val()
			if i < 0 {
				return fmt.Errorf("convex: negative integer %d overflows %s", i, dst.Type())
			}
			u = uint64(i)
		case KindFloat64:
			f, _ := v.Float64Val()
			if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || math.Trunc(f) != f || f >= math.Exp2(64) {
				return fmt.Errorf("convex: float %v cannot decode into unsigned %s", f, dst.Type())
			}
			u = uint64(f)
		default:
			return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
		}
		if dst.OverflowUint(u) {
			return fmt.Errorf("convex: uint %d overflows %s", u, dst.Type())
		}
		dst.SetUint(u)
		return nil

	case reflect.Slice:
		if dst.Type() == bytesReflectType || dst.Type().Elem().Kind() == reflect.Uint8 {
			if v.Kind() == KindNull {
				dst.Set(reflect.Zero(dst.Type()))
				return nil
			}
			b, ok := v.BytesVal()
			if !ok {
				return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
			}
			out := reflect.MakeSlice(dst.Type(), len(b), len(b))
			reflect.Copy(out, reflect.ValueOf(b))
			dst.Set(out)
			return nil
		}
		if v.Kind() == KindNull {
			dst.Set(reflect.Zero(dst.Type()))
			return nil
		}
		elems, ok := v.ArrayVal()
		if !ok {
			return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
		}
		slice := reflect.MakeSlice(dst.Type(), len(elems), len(elems))
		for i, elem := range elems {
			if err := decodeProtocolInto(elem, slice.Index(i)); err != nil {
				return fmt.Errorf("index %d: %w", i, err)
			}
		}
		dst.Set(slice)
		return nil

	case reflect.Map:
		if dst.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("convex: map destination key %s must be string", dst.Type().Key())
		}
		if v.Kind() == KindNull {
			dst.Set(reflect.Zero(dst.Type()))
			return nil
		}
		fields, ok := v.ObjectVal()
		if !ok {
			return fmt.Errorf("convex: cannot decode %s into %s", v.Kind(), dst.Type())
		}
		m := reflect.MakeMapWithSize(dst.Type(), len(fields))
		elemType := dst.Type().Elem()
		for k, val := range fields {
			elem := reflect.New(elemType).Elem()
			if err := decodeProtocolInto(val, elem); err != nil {
				return fmt.Errorf("field %q: %w", k, err)
			}
			kv := reflect.ValueOf(k).Convert(dst.Type().Key())
			m.SetMapIndex(kv, elem)
		}
		dst.Set(m)
		return nil

	case reflect.Struct:
		fields, ok := v.ObjectVal()
		if !ok {
			return fmt.Errorf("convex: cannot decode %s into struct %s", v.Kind(), dst.Type())
		}
		return decodeStructFields(fields, dst)

	default:
		return fmt.Errorf("convex: unsupported destination type %s", dst.Type())
	}
}

func float64ToSafeInt64(f float64) (int64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("convex: non-finite float64 %v cannot decode into integer", f)
	}
	if math.Trunc(f) != f {
		return 0, fmt.Errorf("convex: fractional float64 %v cannot decode into integer", f)
	}
	if f < math.MinInt64 || f >= 9223372036854775808.0 {
		return 0, fmt.Errorf("convex: float64 %v overflows int64", f)
	}
	return int64(f), nil
}

func decodeStructFields(fields map[string]protocol.Value, dst reflect.Value) error {
	typ := dst.Type()
	exact := make(map[string]int, typ.NumField())
	fold := make(map[string]int, typ.NumField())
	for i := 0; i < typ.NumField(); i++ {
		sf := typ.Field(i)
		if !sf.IsExported() {
			continue
		}
		tag := sf.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name := sf.Name
		if tagName, _, _ := strings.Cut(tag, ","); tagName != "" {
			name = tagName
		}
		if _, exists := exact[name]; !exists {
			exact[name] = i
		}
		low := strings.ToLower(name)
		if _, exists := fold[low]; !exists {
			fold[low] = i
		}
	}

	for k, val := range fields {
		idx, ok := exact[k]
		if !ok {
			idx, ok = fold[strings.ToLower(k)]
			if !ok {
				continue
			}
		}
		if err := decodeProtocolInto(val, dst.Field(idx)); err != nil {
			return fmt.Errorf("field %q: %w", k, err)
		}
	}
	return nil
}

func protocolToNativeAny(v protocol.Value) any {
	switch v.Kind() {
	case KindNull:
		return nil
	case KindBoolean:
		b, _ := v.BoolVal()
		return b
	case KindFloat64:
		f, _ := v.Float64Val()
		return f
	case KindInt64:
		i, _ := v.Int64Val()
		return i
	case KindString:
		s, _ := v.StringVal()
		return s
	case KindBytes:
		b, _ := v.BytesVal()
		return b
	case KindArray:
		arr, _ := v.ArrayVal()
		out := make([]any, len(arr))
		for i, elem := range arr {
			out[i] = protocolToNativeAny(elem)
		}
		return out
	case KindObject:
		obj, _ := v.ObjectVal()
		out := make(map[string]any, len(obj))
		for k, elem := range obj {
			out[k] = protocolToNativeAny(elem)
		}
		return out
	default:
		return nil
	}
}
