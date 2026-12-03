package protocol_test

import (
	"testing"

	"github.com/celados/convex-go/internal/protocol"
)

func FuzzDecodeValue(f *testing.F) {
	seeds := []string{
		`null`,
		`true`,
		`1.5`,
		`-0`,
		`"hello"`,
		`{"$integer":"AAAAAAAAAAA="}`,
		`{"$bytes":"AAEC"}`,
		`{"$float":"AAAAAAAAAIA="}`,
		`{"$float":"AAAAAAAA8H8="}`,
		`{"$set":[1]}`,
		`{"$map":[]}`,
		`[1,"a",null,{"k":true}]`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		v, err := protocol.DecodeValueJSON(data)
		if err != nil {
			return
		}
		if v.ValidateOutbound() != nil {
			// Inbound objects may contain $-prefixed keys; only round-trip when valid outbound.
			return
		}
		enc, err := protocol.EncodeValueJSON(v)
		if err != nil {
			t.Fatalf("EncodeValueJSON failed on validated decoded value %#v: %v", v, err)
		}
		v2, err := protocol.DecodeValueJSON(enc)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if !v.Equal(v2) {
			t.Fatalf("roundtrip mismatch: %#v vs %#v", v, v2)
		}
	})
}

func FuzzDecodeServerMessage(f *testing.F) {
	seeds := []string{
		`{"type":"Ping"}`,
		`{"type":"FatalError","error":"boom"}`,
		`{"type":"AuthError","error":"expired","baseVersion":0}`,
		`{"type":"TransitionChunk","chunk":"x","partNumber":0,"totalParts":1,"transitionId":"t"}`,
		`{"type":"MutationResponse","requestId":0,"success":true,"result":null,"ts":"AAAAAAAAAAA=","logLines":[]}`,
		`{"type":"ActionResponse","requestId":0,"success":false,"result":"err","logLines":[],"errorData":1}`,
		`{"type":"Transition","startVersion":{"querySet":0,"identity":0,"ts":"AAAAAAAAAAA="},"endVersion":{"querySet":1,"identity":0,"ts":"AQAAAAAAAAA="},"modifications":[]}`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = protocol.DecodeServerMessage(data)
	})
}

func FuzzParseUdfPath(f *testing.F) {
	seeds := []string{
		"messages:list",
		"messages",
		"dir/sub.js:fn",
		"../bad:fn",
		"a//b",
		"foo:_",
		"",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		p, err := protocol.ParseUdfPath(raw)
		if err != nil {
			return
		}
		p2, err := protocol.ParseUdfPath(p.Canonical())
		if err != nil {
			t.Fatalf("canonical %q failed to re-parse: %v", p.Canonical(), err)
		}
		if p.Canonical() != p2.Canonical() {
			t.Fatalf("canonical idempotence broken: %q vs %q", p.Canonical(), p2.Canonical())
		}
	})
}
