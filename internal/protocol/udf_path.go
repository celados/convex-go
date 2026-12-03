package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
)

// MaxIdentifierLen is the maximum length of a Convex identifier or module path segment.
const MaxIdentifierLen = 64

// UdfPath holds a validated, canonicalized Convex function path ("module.js:fn").
type UdfPath struct {
	canonical string
	module    string
	function  string
}

// ParseUdfPath validates and canonicalizes a user-specified UDF path (stricter POSIX-only rules).
func ParseUdfPath(raw string) (UdfPath, error) {
	if raw == "" {
		return UdfPath{}, errors.New("convex: UDF path cannot be empty")
	}

	var moduleStr, funcStr string
	if idx := strings.LastIndexByte(raw, ':'); idx >= 0 {
		moduleStr = raw[:idx]
		funcStr = raw[idx+1:]
		if err := CheckValidIdentifier(funcStr); err != nil {
			return UdfPath{}, fmt.Errorf("convex: invalid function name in %q: %w", raw, err)
		}
	} else {
		moduleStr = raw
		funcStr = "default"
	}

	canonMod, err := validateAndCanonicalizeModulePath(moduleStr)
	if err != nil {
		return UdfPath{}, fmt.Errorf("convex: invalid module path in %q: %w", raw, err)
	}

	return UdfPath{
		canonical: canonMod + ":" + funcStr,
		module:    canonMod,
		function:  funcStr,
	}, nil
}

// Canonical returns the canonical "module.js:function" form.
func (p UdfPath) Canonical() string { return p.canonical }

// String returns the canonical string form.
func (p UdfPath) String() string { return p.canonical }

// Module returns the canonical module path (with .js extension).
func (p UdfPath) Module() string { return p.module }

// Function returns the resolved function name ("default" if omitted by caller).
func (p UdfPath) Function() string { return p.function }

// CheckValidIdentifier checks Convex identifier rules (sync_types/identifier.rs):
// 1..=64 bytes, start [A-Za-z_], body [A-Za-z0-9_], at least one alphanumeric byte.
func CheckValidIdentifier(s string) error {
	if len(s) == 0 {
		return errors.New("identifier cannot be empty")
	}
	if len(s) > MaxIdentifierLen {
		return fmt.Errorf("identifier is too long (%d > maximum %d)", len(s), MaxIdentifierLen)
	}
	first := s[0]
	if !isASCIIAlpha(first) && first != '_' {
		return fmt.Errorf("invalid first character %q in %q", first, s)
	}
	hasAlphaNum := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isASCIIAlphaNum(c) {
			hasAlphaNum = true
		} else if c != '_' {
			return fmt.Errorf("identifier %q has invalid character %q", s, c)
		}
	}
	if !hasAlphaNum {
		return fmt.Errorf("identifier %q cannot consist exclusively of underscores", s)
	}
	return nil
}

func validateAndCanonicalizeModulePath(moduleStr string) (string, error) {
	if moduleStr == "" {
		return "", errors.New("module path cannot be empty")
	}
	if strings.HasPrefix(moduleStr, "/") {
		return "", errors.New("module paths must be relative")
	}
	if strings.HasSuffix(moduleStr, "/") {
		return "", errors.New("module path cannot end with '/'")
	}
	if strings.ContainsRune(moduleStr, '\\') {
		return "", errors.New("module path cannot contain '\\'")
	}

	segs := strings.Split(moduleStr, "/")
	for _, seg := range segs {
		if seg == "" {
			return "", errors.New("module path cannot contain empty segments ('//')")
		}
		if seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid path component %q", seg)
		}
	}

	last := segs[len(segs)-1]
	// Match Rust Path::extension() semantics on the final POSIX component:
	// last '.' must be at index > 0 to count as an extension.
	if dot := strings.LastIndexByte(last, '.'); dot > 0 {
		ext := last[dot+1:]
		if ext != "js" {
			return "", fmt.Errorf("module path has extension %q that isn't 'js'", ext)
		}
	} else {
		segs[len(segs)-1] = last + ".js"
	}

	for _, seg := range segs {
		if err := checkValidPathComponent(seg); err != nil {
			return "", err
		}
	}

	return strings.Join(segs, "/"), nil
}

func checkValidPathComponent(s string) error {
	if len(s) == 0 {
		return errors.New("path component cannot be empty")
	}
	if len(s) > MaxIdentifierLen {
		return fmt.Errorf("path component too long (%d > maximum %d)", len(s), MaxIdentifierLen)
	}
	hasAlphaNum := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isASCIIAlphaNum(c) {
			hasAlphaNum = true
		} else if c != '_' && c != '.' {
			return fmt.Errorf("path component %q can only contain alphanumeric, '_', or '.'", s)
		}
	}
	if !hasAlphaNum {
		return fmt.Errorf("path component %q must contain at least one alphanumeric character", s)
	}
	return nil
}

func isASCIIAlpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isASCIIAlphaNum(c byte) bool {
	return isASCIIAlpha(c) || (c >= '0' && c <= '9')
}

// BuildQueryToken computes the deterministic canonical key for deduplicating subscriptions.
func BuildQueryToken(udfPath UdfPath, args Value) (string, error) {
	if args.Kind() != KindObject {
		return "", fmt.Errorf("convex: query args must be an object, got %s", args.Kind())
	}
	if err := args.ValidateOutbound(); err != nil {
		return "", err
	}
	var buf bytes.Buffer
	buf.WriteString(`{"args":[`)
	if err := appendValueJSON(&buf, args, false); err != nil {
		return "", err
	}
	buf.WriteString(`],"udfPath":`)
	if err := appendJSONString(&buf, udfPath.Canonical()); err != nil {
		return "", err
	}
	buf.WriteByte('}')
	return buf.String(), nil
}
