package convex

import (
	"log/slog"

	"github.com/celados/convex-go/internal/protocol"
)

// AuthTokenKind discriminates the variant of an AuthToken.
type AuthTokenKind = protocol.AuthTokenKind

const (
	AuthKindNone  AuthTokenKind = protocol.AuthKindNone
	AuthKindUser  AuthTokenKind = protocol.AuthKindUser
	AuthKindAdmin AuthTokenKind = protocol.AuthKindAdmin
)

// UserIdentityInput supplies user identity attributes for Admin acting_as impersonation.
type UserIdentityInput = protocol.UserIdentityInput

// UserIdentity represents validated user identity attributes.
type UserIdentity struct {
	raw *protocol.UserIdentity
}

// NewUserIdentity validates identity attributes and normalizes tokenIdentifier.
func NewUserIdentity(in UserIdentityInput) (*UserIdentity, error) {
	id, err := protocol.NewUserIdentity(in)
	if err != nil {
		return nil, err
	}
	return &UserIdentity{raw: id}, nil
}

// TokenIdentifier returns the normalized token identifier.
func (u *UserIdentity) TokenIdentifier() string {
	if u == nil || u.raw == nil {
		return ""
	}
	return u.raw.TokenIdentifier()
}

// String implements fmt.Stringer without exposing secrets.
func (u *UserIdentity) String() string {
	if u == nil || u.raw == nil {
		return "<nil>"
	}
	return u.raw.String()
}

// AuthToken is an opaque, credential-redacting authentication credential.
type AuthToken struct {
	raw protocol.AuthToken
}

// NoToken returns an anonymous AuthToken.
func NoToken() AuthToken {
	return AuthToken{raw: protocol.NoToken()}
}

// UserToken constructs a user JWT AuthToken.
func UserToken(jwt string) (AuthToken, error) {
	t, err := protocol.UserToken(jwt)
	if err != nil {
		return AuthToken{}, err
	}
	return AuthToken{raw: t}, nil
}

// AdminToken constructs an admin deploy-key AuthToken with optional actingAs impersonation.
func AdminToken(deployKey string, actingAs *UserIdentity) (AuthToken, error) {
	var rawID *protocol.UserIdentity
	if actingAs != nil {
		if actingAs.raw == nil {
			return AuthToken{}, ErrInvalidConfig
		}
		rawID = actingAs.raw
	}
	t, err := protocol.AdminToken(deployKey, rawID)
	if err != nil {
		return AuthToken{}, err
	}
	return AuthToken{raw: t}, nil
}

// Kind returns the token variant.
func (t AuthToken) Kind() AuthTokenKind { return t.raw.Kind() }

// IsValid reports whether t was validly constructed.
func (t AuthToken) IsValid() bool { return t.raw.IsValid() }

// Equal compares two AuthTokens completely.
func (t AuthToken) Equal(other AuthToken) bool { return t.raw.Equal(other.raw) }

// String redacts credentials for fmt formatting.
func (t AuthToken) String() string { return t.raw.String() }

// GoString redacts credentials for %#v formatting.
func (t AuthToken) GoString() string { return t.raw.GoString() }

// LogValue implements slog.LogValuer with credentials redacted.
func (t AuthToken) LogValue() slog.Value { return t.raw.LogValue() }
