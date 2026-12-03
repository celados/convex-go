package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
)

// AuthTokenKind identifies the variant of an AuthToken.
type AuthTokenKind uint8

const (
	AuthKindNone AuthTokenKind = iota
	AuthKindUser
	AuthKindAdmin
)

// UserIdentityInput supplies fields to construct a validated UserIdentity for admin acting_as.
type UserIdentityInput struct {
	TokenIdentifier     string
	Issuer              string
	Subject             string
	Name                *string
	GivenName           *string
	FamilyName          *string
	Nickname            *string
	PreferredUsername   *string
	ProfileURL          *string
	PictureURL          *string
	WebsiteURL          *string
	Email               *string
	EmailVerified       *bool
	Gender              *string
	Birthday            *string
	Timezone            *string
	Language            *string
	PhoneNumber         *string
	PhoneNumberVerified *bool
	Address             *string
	UpdatedAt           *string
	CustomClaims        map[string]any
}

var reservedIdentityKeys = map[string]struct{}{
	"tokenIdentifier":     {},
	"issuer":              {},
	"subject":             {},
	"name":                {},
	"givenName":           {},
	"familyName":          {},
	"nickname":            {},
	"preferredUsername":   {},
	"profileUrl":          {},
	"pictureUrl":          {},
	"websiteUrl":          {},
	"email":               {},
	"emailVerified":       {},
	"gender":              {},
	"birthday":            {},
	"timezone":            {},
	"language":            {},
	"phoneNumber":         {},
	"phoneNumberVerified": {},
	"address":             {},
	"updatedAt":           {},
}

// UserIdentity represents validated user identity attributes for Admin acting_as impersonation.
type UserIdentity struct {
	tokenIdentifier string
	wireJSON        json.RawMessage
}

// NewUserIdentity validates attributes, normalizes tokenIdentifier ("issuer|subject" when absent),
// checks custom claim key collisions against the 21 reserved camelCase wire fields, and snapshots wire JSON.
func NewUserIdentity(in UserIdentityInput) (*UserIdentity, error) {
	tokenID := in.TokenIdentifier
	var issuerPtr, subjectPtr *string
	if in.Issuer != "" {
		v := in.Issuer
		issuerPtr = &v
	}
	if in.Subject != "" {
		v := in.Subject
		subjectPtr = &v
	}
	if tokenID == "" {
		if in.Issuer == "" || in.Subject == "" {
			return nil, errors.New("convex: UserIdentity requires non-empty TokenIdentifier or both Issuer and Subject")
		}
		tokenID = in.Issuer + "|" + in.Subject
	}

	fields := make(map[string]json.RawMessage, 24)
	putJSON := func(k string, v any) error {
		b, err := marshalNoEscape(v)
		if err != nil {
			return fmt.Errorf("convex: invalid identity field %q: %w", k, err)
		}
		fields[k] = b
		return nil
	}

	if err := putJSON("tokenIdentifier", tokenID); err != nil {
		return nil, err
	}
	optStr := func(k string, p *string) error {
		if p == nil {
			return nil
		}
		return putJSON(k, *p)
	}
	optBool := func(k string, p *bool) error {
		if p == nil {
			return nil
		}
		return putJSON(k, *p)
	}

	checks := []error{
		optStr("issuer", issuerPtr),
		optStr("subject", subjectPtr),
		optStr("name", in.Name),
		optStr("givenName", in.GivenName),
		optStr("familyName", in.FamilyName),
		optStr("nickname", in.Nickname),
		optStr("preferredUsername", in.PreferredUsername),
		optStr("profileUrl", in.ProfileURL),
		optStr("pictureUrl", in.PictureURL),
		optStr("websiteUrl", in.WebsiteURL),
		optStr("email", in.Email),
		optBool("emailVerified", in.EmailVerified),
		optStr("gender", in.Gender),
		optStr("birthday", in.Birthday),
		optStr("timezone", in.Timezone),
		optStr("language", in.Language),
		optStr("phoneNumber", in.PhoneNumber),
		optBool("phoneNumberVerified", in.PhoneNumberVerified),
		optStr("address", in.Address),
		optStr("updatedAt", in.UpdatedAt),
	}
	for _, err := range checks {
		if err != nil {
			return nil, err
		}
	}

	for k, v := range in.CustomClaims {
		if k == "" {
			return nil, errors.New("convex: custom claim key cannot be empty")
		}
		if _, reserved := reservedIdentityKeys[k]; reserved {
			return nil, fmt.Errorf("convex: custom claim key %q collides with reserved identity field", k)
		}
		if err := putJSON(k, v); err != nil {
			return nil, fmt.Errorf("convex: invalid custom claim %q: %w", k, err)
		}
	}

	wire, err := marshalRawObjectSorted(fields)
	if err != nil {
		return nil, err
	}
	return &UserIdentity{
		tokenIdentifier: tokenID,
		wireJSON:        wire,
	}, nil
}

// TokenIdentifier returns the normalized token identifier.
func (u *UserIdentity) TokenIdentifier() string {
	if u == nil {
		return ""
	}
	return u.tokenIdentifier
}

// Clone returns an independent copy of UserIdentity.
func (u *UserIdentity) Clone() *UserIdentity {
	if u == nil {
		return nil
	}
	return &UserIdentity{
		tokenIdentifier: u.tokenIdentifier,
		wireJSON:        slices.Clone(u.wireJSON),
	}
}

// Equal reports whether two UserIdentity values produce identical wire JSON.
func (u *UserIdentity) Equal(other *UserIdentity) bool {
	if u == nil || other == nil {
		return u == other
	}
	return bytes.Equal(u.wireJSON, other.wireJSON)
}

// MarshalWireJSON returns a cloned wire JSON object for acting_as.
func (u *UserIdentity) MarshalWireJSON() json.RawMessage {
	if u == nil {
		return nil
	}
	return slices.Clone(u.wireJSON)
}

// String implements fmt.Stringer cleanly without secrets.
func (u *UserIdentity) String() string {
	if u == nil {
		return "<nil>"
	}
	return fmt.Sprintf("UserIdentity(%s)", u.tokenIdentifier)
}

// AuthToken is an opaque, credential-redacting authentication credential.
type AuthToken struct {
	kind       AuthTokenKind
	credential string
	actingAs   *UserIdentity
}

// NoToken returns an anonymous authentication token.
func NoToken() AuthToken {
	return AuthToken{kind: AuthKindNone}
}

// UserToken constructs a user JWT authentication token.
func UserToken(jwt string) (AuthToken, error) {
	if jwt == "" {
		return AuthToken{}, errors.New("convex: user token cannot be empty")
	}
	return AuthToken{kind: AuthKindUser, credential: jwt}, nil
}

// AdminToken constructs a deployment admin authentication token with optional user impersonation.
func AdminToken(deployKey string, actingAs *UserIdentity) (AuthToken, error) {
	if deployKey == "" {
		return AuthToken{}, errors.New("convex: admin deploy key cannot be empty")
	}
	if actingAs != nil && len(actingAs.wireJSON) == 0 {
		return AuthToken{}, errors.New("convex: invalid UserIdentity (must be constructed via NewUserIdentity)")
	}
	return AuthToken{
		kind:       AuthKindAdmin,
		credential: deployKey,
		actingAs:   actingAs.Clone(),
	}, nil
}

// Kind returns the token kind.
func (t AuthToken) Kind() AuthTokenKind { return t.kind }

// IsValid reports whether t obeys constructor invariants.
func (t AuthToken) IsValid() bool {
	switch t.kind {
	case AuthKindNone:
		return t.credential == "" && t.actingAs == nil
	case AuthKindUser:
		return t.credential != "" && t.actingAs == nil
	case AuthKindAdmin:
		return t.credential != "" && (t.actingAs == nil || len(t.actingAs.wireJSON) > 0)
	default:
		return false
	}
}

// Equal compares two AuthTokens completely.
func (t AuthToken) Equal(other AuthToken) bool {
	return t.kind == other.kind &&
		t.credential == other.credential &&
		t.actingAs.Equal(other.actingAs)
}

// Clone returns a deep copy of t.
func (t AuthToken) Clone() AuthToken {
	return AuthToken{
		kind:       t.kind,
		credential: t.credential,
		actingAs:   t.actingAs.Clone(),
	}
}

// Credential returns the raw secret string strictly for wire serialization.
func (t AuthToken) Credential() string { return t.credential }

// ActingAs returns a cloned impersonated identity if set.
func (t AuthToken) ActingAs() *UserIdentity { return t.actingAs.Clone() }

// String redacts credentials for fmt formatting.
func (t AuthToken) String() string {
	switch t.kind {
	case AuthKindNone:
		return "AuthToken(None)"
	case AuthKindUser:
		return "AuthToken(User, <redacted>)"
	case AuthKindAdmin:
		if t.actingAs != nil {
			return fmt.Sprintf("AuthToken(Admin, <redacted>, actingAs=%s)", t.actingAs.tokenIdentifier)
		}
		return "AuthToken(Admin, <redacted>)"
	default:
		return "AuthToken(<invalid>)"
	}
}

// GoString redacts credentials for %#v formatting.
func (t AuthToken) GoString() string { return t.String() }

// LogValue implements slog.LogValuer with credentials redacted.
func (t AuthToken) LogValue() slog.Value {
	switch t.kind {
	case AuthKindNone:
		return slog.StringValue("None")
	case AuthKindUser:
		return slog.GroupValue(
			slog.String("kind", "User"),
			slog.String("credential", "<redacted>"),
		)
	case AuthKindAdmin:
		attrs := []slog.Attr{
			slog.String("kind", "Admin"),
			slog.String("credential", "<redacted>"),
		}
		if t.actingAs != nil {
			attrs = append(attrs, slog.String("actingAs", t.actingAs.tokenIdentifier))
		}
		return slog.GroupValue(attrs...)
	default:
		return slog.StringValue("Invalid")
	}
}

func marshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	return b, nil
}

func marshalRawObjectSorted(fields map[string]json.RawMessage) (json.RawMessage, error) {
	keys := slices.Collect(maps.Keys(fields))
	slices.Sort(keys)
	var buf bytes.Buffer
	buf.WriteByte('{')
	for idx, k := range keys {
		if idx > 0 {
			buf.WriteByte(',')
		}
		if err := appendJSONString(&buf, k); err != nil {
			return nil, err
		}
		buf.WriteByte(':')
		buf.Write(bytes.TrimSpace(fields[k]))
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// DecodeUserIdentityWire decodes an incoming acting_as / impersonating JSON object (used in tests/FakeServer).
func DecodeUserIdentityWire(raw []byte) (*UserIdentity, error) {
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(raw, &rawMap); err != nil {
		return nil, fmt.Errorf("convex: invalid identity JSON: %w", err)
	}
	var tokenID, issuer, subject string
	if b, ok := rawMap["tokenIdentifier"]; ok {
		if err := json.Unmarshal(b, &tokenID); err != nil {
			return nil, err
		}
	}
	if b, ok := rawMap["issuer"]; ok {
		if err := json.Unmarshal(b, &issuer); err != nil {
			return nil, err
		}
	}
	if b, ok := rawMap["subject"]; ok {
		if err := json.Unmarshal(b, &subject); err != nil {
			return nil, err
		}
	}
	if tokenID == "" {
		if issuer == "" || subject == "" {
			return nil, errors.New("convex: identity wire JSON requires tokenIdentifier or issuer+subject")
		}
		tokenID = issuer + "|" + subject
	}
	// Preserve exact wire shape (ensuring tokenIdentifier exists).
	copied := maps.Clone(rawMap)
	if _, ok := copied["tokenIdentifier"]; !ok {
		b, err := marshalNoEscape(tokenID)
		if err != nil {
			return nil, err
		}
		copied["tokenIdentifier"] = b
	}
	canonical, err := marshalRawObjectSorted(copied)
	if err != nil {
		return nil, err
	}
	return &UserIdentity{
		tokenIdentifier: tokenID,
		wireJSON:        canonical,
	}, nil
}
