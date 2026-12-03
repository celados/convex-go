package convex_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/celados/convex-go"
)

func TestAuthTokenAndIdentityRedactionCanary(t *testing.T) {
	const jwtSecret = "SECRET_JWT_CANARY_999"
	const adminSecret = "SECRET_DEPLOY_KEY_888"

	userTok, err := convex.UserToken(jwtSecret)
	if err != nil {
		t.Fatal(err)
	}
	id, err := convex.NewUserIdentity(convex.UserIdentityInput{
		Issuer:  "https://iss.test",
		Subject: "u1",
		CustomClaims: map[string]any{
			"role": "editor",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	adminTok, err := convex.AdminToken(adminSecret, id)
	if err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	logger.Info("tokens", "user", userTok, "admin", adminTok)

	outputs := []string{
		userTok.String(),
		fmt.Sprintf("%#v", userTok),
		adminTok.String(),
		fmt.Sprintf("%#v", adminTok),
		logBuf.String(),
	}
	for _, out := range outputs {
		if strings.Contains(out, jwtSecret) || strings.Contains(out, adminSecret) {
			t.Fatalf("credential leaked into formatted output: %s", out)
		}
	}
	if !strings.Contains(adminTok.String(), "https://iss.test|u1") {
		t.Fatalf("expected actingAs metadata visible in redacted output: %s", adminTok.String())
	}

	if _, err := convex.UserToken(""); err == nil {
		t.Fatal("expected empty UserToken error")
	}
	if _, err := convex.AdminToken("", nil); err == nil {
		t.Fatal("expected empty AdminToken error")
	}
	if _, err := convex.NewUserIdentity(convex.UserIdentityInput{Issuer: "only-issuer"}); err == nil {
		t.Fatal("expected incomplete identity error")
	}
}
