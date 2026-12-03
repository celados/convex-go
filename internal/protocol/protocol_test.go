package protocol_test

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/celados/convex-go/internal/protocol"
)

func mustStr(t *testing.T, s string) protocol.Value {
	t.Helper()
	v, err := protocol.NewString(s)
	if err != nil {
		t.Fatalf("NewString(%q): %v", s, err)
	}
	return v
}

func TestValueGoldenRoundtrip(t *testing.T) {
	negZero := math.Copysign(0, -1)
	nanBits := uint64(0x7ff8000000001234)
	customNaN := math.Float64frombits(nanBits)

	cases := []struct {
		name     string
		val      protocol.Value
		wantJSON string
	}{
		{"null", protocol.Null(), "null"},
		{"true", protocol.Bool(true), "true"},
		{"false", protocol.Bool(false), "false"},
		{"html_unescaped", mustStr(t, `<script>&"ok"</script>`), `"<script>&\"ok\"</script>"`},
		{"bytes_empty", protocol.Bytes(nil), `{"$bytes":""}`},
		{"bytes_bin", protocol.Bytes([]byte{0x00, 0x01, 0xfe, 0xff}), `{"$bytes":"AAH+/w=="}`},
		{"int64_zero", protocol.Int64(0), `{"$integer":"AAAAAAAAAAA="}`},
		{"int64_max", protocol.Int64(math.MaxInt64), `{"$integer":"/////////38="}`},
		{"int64_min", protocol.Int64(math.MinInt64), `{"$integer":"AAAAAAAAAIA="}`},
		{"float_pos_zero", protocol.Float64(0.0), "0"},
		{"float_neg_zero", protocol.Float64(negZero), `{"$float":"AAAAAAAAAIA="}`},
		{"float_pos_inf", protocol.Float64(math.Inf(1)), `{"$float":"AAAAAAAA8H8="}`},
		{"float_neg_inf", protocol.Float64(math.Inf(-1)), `{"$float":"AAAAAAAA8P8="}`},
		{"float_nan_bits", protocol.Float64(customNaN), func() string {
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], nanBits)
			return `{"$float":"` + base64.StdEncoding.EncodeToString(b[:]) + `"}`
		}()},
		{"array_empty", protocol.Array(), "[]"},
		{"object_sorted", protocol.Object(map[string]protocol.Value{
			"z": protocol.Int64(1),
			"a": protocol.Float64(1.5),
			"m": protocol.Array(protocol.Bool(true), protocol.Null()),
		}), `{"a":1.5,"m":[true,null],"z":{"$integer":"AQAAAAAAAAA="}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := protocol.EncodeValueJSON(tc.val)
			if err != nil {
				t.Fatalf("EncodeValueJSON: %v", err)
			}
			if string(got) != tc.wantJSON {
				t.Fatalf("encoded = %s, want %s", got, tc.wantJSON)
			}
			decoded, err := protocol.DecodeValueJSON(got)
			if err != nil {
				t.Fatalf("DecodeValueJSON: %v", err)
			}
			if !decoded.Equal(tc.val) {
				t.Fatalf("decoded %#v != original %#v", decoded, tc.val)
			}
		})
	}
}

func TestValueDecodeEdgeCases(t *testing.T) {
	// +0.0 inside $float is accepted (matches convex-rs FpCategory::Zero).
	var posZero [8]byte
	posZeroJSON := `{"$float":"` + base64.StdEncoding.EncodeToString(posZero[:]) + `"}`
	v, err := protocol.DecodeValueJSON([]byte(posZeroJSON))
	if err != nil {
		t.Fatalf("DecodeValueJSON(+0.0 in $float): %v", err)
	}
	f, ok := v.Float64Val()
	if !ok || math.Float64bits(f) != 0 {
		t.Fatalf("expected +0.0 bits, got %v (%x)", f, math.Float64bits(f))
	}

	// Finite normal/subnormal inside $float MUST be rejected.
	for _, num := range []float64{1.0, -42.5, math.SmallestNonzeroFloat64} {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(num))
		payload := `{"$float":"` + base64.StdEncoding.EncodeToString(b[:]) + `"}`
		if _, err := protocol.DecodeValueJSON([]byte(payload)); err == nil {
			t.Fatalf("expected error decoding regular float %v inside $float", num)
		}
	}

	// Legacy $set / $map rejected; unknown single-key object allowed.
	for _, legacy := range []string{`{"$set":[1,2]}`, `{"$map":[["a",1]]}`} {
		if _, err := protocol.DecodeValueJSON([]byte(legacy)); err == nil {
			t.Fatalf("expected error for legacy payload %s", legacy)
		}
	}
	unknownObj, err := protocol.DecodeValueJSON([]byte(`{"$unknown":42}`))
	if err != nil {
		t.Fatalf("expected unknown $-key to decode as Object: %v", err)
	}
	if unknownObj.Kind() != protocol.KindObject {
		t.Fatalf("got kind %v, want object", unknownObj.Kind())
	}

	// Trailing tokens, wrong byte lengths, duplicate keys last-wins.
	badInputs := []string{
		`null extra`,
		`{"$integer":"AAAA"}`,
		`{"$float":"AAAA"}`,
		`{"$bytes":123}`,
		`1e99999`,
	}
	for _, in := range badInputs {
		if _, err := protocol.DecodeValueJSON([]byte(in)); err == nil {
			t.Fatalf("expected decode error for %s", in)
		}
	}

	dupObj, err := protocol.DecodeValueJSON([]byte(`{"a":1,"a":2}`))
	if err != nil {
		t.Fatalf("duplicate key decode: %v", err)
	}
	m, _ := dupObj.ObjectVal()
	if f, _ := m["a"].Float64Val(); f != 2 {
		t.Fatalf("expected last-wins 2, got %v", f)
	}
}

func TestValueEqualAndValidation(t *testing.T) {
	negZero := math.Copysign(0, -1)
	if protocol.Float64(0).Equal(protocol.Float64(negZero)) {
		t.Fatal("-0.0 and +0.0 must not be Equal")
	}
	if protocol.Int64(1).Equal(protocol.Float64(1.0)) {
		t.Fatal("Int64(1) and Float64(1.0) must not be Equal")
	}
	nan1 := protocol.Float64(math.Float64frombits(0x7ff8000000000001))
	nan2 := protocol.Float64(math.Float64frombits(0x7ff8000000000001))
	nan3 := protocol.Float64(math.Float64frombits(0x7ff8000000000002))
	if !nan1.Equal(nan2) || nan1.Equal(nan3) {
		t.Fatal("NaN equality must follow exact Float64bits")
	}

	if _, err := protocol.NewString(string([]byte{0xff, 0xfe})); err == nil {
		t.Fatal("expected invalid UTF-8 string to fail")
	}

	// Field name checks
	badKeys := []string{"$foo", "bad\nkey", "café", strings.Repeat("a", 1025)}
	for _, k := range badKeys {
		obj := protocol.Object(map[string]protocol.Value{k: protocol.Null()})
		if _, err := protocol.EncodeValueJSON(obj); err == nil {
			t.Fatalf("expected invalid field key %q to fail outbound encoding", k)
		}
	}
}

func TestTimestampAndUdfPath(t *testing.T) {
	ts, err := protocol.NewTimestamp(math.MaxInt64)
	if err != nil {
		t.Fatalf("NewTimestamp(MaxInt64): %v", err)
	}
	b64, err := ts.EncodeBase64()
	if err != nil {
		t.Fatalf("EncodeBase64: %v", err)
	}
	decoded, err := protocol.DecodeTimestampBase64(b64)
	if err != nil || decoded != ts {
		t.Fatalf("roundtrip mismatch: %v, %v", decoded, err)
	}
	if _, err := protocol.NewTimestamp(math.MaxInt64 + 1); err == nil {
		t.Fatal("expected overflow timestamp error")
	}
	var over [8]byte
	binary.LittleEndian.PutUint64(over[:], math.MaxInt64+1)
	if _, err := protocol.DecodeTimestampBase64(base64.StdEncoding.EncodeToString(over[:])); err == nil {
		t.Fatal("expected overflow base64 decode error")
	}
	if _, err := protocol.DecodeTimestampBase64("AAAA"); err == nil {
		t.Fatal("expected length != 8 decode error")
	}

	validPaths := map[string]string{
		"messages:list":     "messages.js:list",
		"messages":          "messages.js:default",
		"dir/sub.js:fn":     "dir/sub.js:fn",
		"dir/sub:default":   "dir/sub.js:default",
		"_system/foo:bar_1": "_system/foo.js:bar_1",
	}
	for raw, want := range validPaths {
		p, err := protocol.ParseUdfPath(raw)
		if err != nil {
			t.Fatalf("ParseUdfPath(%q): %v", raw, err)
		}
		if p.Canonical() != want {
			t.Fatalf("ParseUdfPath(%q) = %q, want %q", raw, p.Canonical(), want)
		}
	}

	invalidPaths := []string{
		"",
		"/abs:fn",
		"dir/:fn",
		"a//b:fn",
		"a/./b:fn",
		"a/../b:fn",
		`a\b:fn`,
		"foo.ts:fn",
		"foo:_",
		"foo:1abc",
		"foo:" + strings.Repeat("a", 65),
		".:fn",
	}
	for _, raw := range invalidPaths {
		if _, err := protocol.ParseUdfPath(raw); err == nil {
			t.Fatalf("expected ParseUdfPath(%q) to fail", raw)
		}
	}

	// QueryToken distinguishes Int64 vs Float64 and ignores Go map key order
	p1, _ := protocol.ParseUdfPath("a:b")
	p2, _ := protocol.ParseUdfPath("a.js:b")
	tok1, err := protocol.BuildQueryToken(p1, protocol.Object(map[string]protocol.Value{
		"b": protocol.Bool(true),
		"a": protocol.Int64(1),
	}))
	if err != nil {
		t.Fatal(err)
	}
	tok2, err := protocol.BuildQueryToken(p2, protocol.Object(map[string]protocol.Value{
		"a": protocol.Int64(1),
		"b": protocol.Bool(true),
	}))
	if err != nil {
		t.Fatal(err)
	}
	if tok1 != tok2 {
		t.Fatalf("QueryToken mismatch: %s vs %s", tok1, tok2)
	}
	tokFloat, _ := protocol.BuildQueryToken(p1, protocol.Object(map[string]protocol.Value{
		"a": protocol.Float64(1.0),
		"b": protocol.Bool(true),
	}))
	if tok1 == tokFloat {
		t.Fatal("QueryToken must distinguish Int64(1) vs Float64(1.0)")
	}
}

func TestClientAndServerMessagesGolden(t *testing.T) {
	// Admin Authenticate MUST serialize "acting_as" (NOT "actingAs") with flattened custom claims.
	email := "u@example.com"
	emptyStr := ""
	id, err := protocol.NewUserIdentity(protocol.UserIdentityInput{
		Issuer:   "https://auth.example",
		Subject:  "sub-1",
		Email:    &email,
		Nickname: &emptyStr,
		CustomClaims: map[string]any{
			"isAdmin": true,
			"roles":   []string{"ops"},
		},
	})
	if err != nil {
		t.Fatalf("NewUserIdentity: %v", err)
	}
	tok, err := protocol.AdminToken("deploy-secret-123", id)
	if err != nil {
		t.Fatal(err)
	}
	authBytes, err := protocol.EncodeClientMessage(protocol.AuthenticateMessage{
		BaseVersion: 2,
		Token:       tok,
	})
	if err != nil {
		t.Fatal(err)
	}
	var authMap map[string]any
	if err := json.Unmarshal(authBytes, &authMap); err != nil {
		t.Fatal(err)
	}
	if _, hasBad := authMap["actingAs"]; hasBad {
		t.Fatalf("Authenticate serialized forbidden camelCase key actingAs: %s", authBytes)
	}
	acting, ok := authMap["acting_as"].(map[string]any)
	if !ok {
		t.Fatalf("expected acting_as object in %s", authBytes)
	}
	if acting["tokenIdentifier"] != "https://auth.example|sub-1" ||
		acting["nickname"] != "" ||
		acting["isAdmin"] != true {
		t.Fatalf("unexpected acting_as payload: %v", acting)
	}
	if _, exists := acting["givenName"]; exists {
		t.Fatalf("nil optional field givenName should be omitted: %s", authBytes)
	}

	// Reserved key collision check
	if _, err := protocol.NewUserIdentity(protocol.UserIdentityInput{
		TokenIdentifier: "iss|sub",
		CustomClaims:    map[string]any{"email": "override@example.com"},
	}); err == nil {
		t.Fatal("expected reserved custom claim collision error")
	}

	// Round-trip DecodeClientMessage + impersonating alias
	decodedAuth, err := protocol.DecodeClientMessage(authBytes)
	if err != nil {
		t.Fatalf("DecodeClientMessage(Authenticate): %v", err)
	}
	if !decodedAuth.(protocol.AuthenticateMessage).Token.Equal(tok) {
		t.Fatal("decoded Admin Authenticate token mismatch")
	}
	impersonatingAlias := `{"type":"Authenticate","baseVersion":0,"tokenType":"Admin","value":"k","impersonating":{"tokenIdentifier":"a|b"}}`
	if _, err := protocol.DecodeClientMessage([]byte(impersonatingAlias)); err != nil {
		t.Fatalf("DecodeClientMessage impersonating alias: %v", err)
	}

	// Transition with int64 serverTs, base64 StateVersion.ts, and 3-state errorData (absent vs null vs data)
	transitionJSON := `{
		"type":"Transition",
		"startVersion":{"querySet":0,"identity":0,"ts":"AAAAAAAAAAA="},
		"endVersion":{"querySet":1,"identity":1,"ts":"AQAAAAAAAAA="},
		"modifications":[
			{"type":"QueryUpdated","queryId":0,"value":{"$integer":"KgAAAAAAAAA="},"logLines":["hi"],"journal":null},
			{"type":"QueryFailed","queryId":1,"errorMessage":"plain","logLines":[]},
			{"type":"QueryFailed","queryId":2,"errorMessage":"nullData","logLines":[],"errorData":null},
			{"type":"QueryFailed","queryId":3,"errorMessage":"appErr","logLines":[],"errorData":{"code":400}},
			{"type":"QueryRemoved","queryId":4}
		],
		"clientClockSkew":-5,
		"serverTs":1700000000000000000
	}`
	msg, err := protocol.DecodeServerMessage([]byte(transitionJSON))
	if err != nil {
		t.Fatalf("DecodeServerMessage(Transition): %v", err)
	}
	tr := msg.(protocol.TransitionMessage)
	if tr.ServerTS == nil || *tr.ServerTS != 1700000000000000000 {
		t.Fatalf("unexpected serverTs: %v", tr.ServerTS)
	}
	if tr.EndVersion.TS != 1 {
		t.Fatalf("unexpected endVersion ts: %v", tr.EndVersion.TS)
	}
	if tr.Modifications[1].ErrorData.Present {
		t.Fatal("absent errorData must have Present=false")
	}
	if !tr.Modifications[2].ErrorData.Present || tr.Modifications[2].ErrorData.Value.Kind() != protocol.KindNull {
		t.Fatal("null errorData must have Present=true and KindNull")
	}
	if !tr.Modifications[3].ErrorData.Present || tr.Modifications[3].ErrorData.Value.Kind() != protocol.KindObject {
		t.Fatal("structured errorData must have Present=true and KindObject")
	}

	// MutationResponse errorData + ts
	mutJSON := `{"type":"MutationResponse","requestId":7,"success":false,"result":"boom","ts":"AgAAAAAAAAA=","logLines":["l1"],"errorData":null}`
	mutMsg, err := protocol.DecodeServerMessage([]byte(mutJSON))
	if err != nil {
		t.Fatalf("DecodeServerMessage(MutationResponse): %v", err)
	}
	mr := mutMsg.(protocol.MutationResponseMessage)
	if mr.Success || mr.TS == nil || *mr.TS != 2 || !mr.ErrorData.Present || mr.ErrorData.Value.Kind() != protocol.KindNull {
		t.Fatalf("unexpected MutationResponse: %#v", mr)
	}

	// TransitionChunk, ActionResponse, AuthError, FatalError, Ping
	for _, raw := range []string{
		`{"type":"TransitionChunk","chunk":"abc","partNumber":0,"totalParts":2,"transitionId":"tid"}`,
		`{"type":"ActionResponse","requestId":1,"success":true,"result":"ok","logLines":[]}`,
		`{"type":"AuthError","error":"expired","baseVersion":1,"authUpdateAttempted":true}`,
		`{"type":"FatalError","error":"bad"}`,
		`{"type":"Ping"}`,
	} {
		if _, err := protocol.DecodeServerMessage([]byte(raw)); err != nil {
			t.Fatalf("DecodeServerMessage(%s): %v", raw, err)
		}
	}
}
