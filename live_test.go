//go:build live

package convex

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestLiveDeploymentSmoke(t *testing.T) {
	url := os.Getenv("CONVEX_TEST_URL")
	if url == "" {
		t.Skip("CONVEX_TEST_URL not set; skipping live deployment smoke test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var opts []Option
	if deployKey := os.Getenv("CONVEX_TEST_DEPLOY_KEY"); deployKey != "" {
		liveName := "Live Smoke"
		id, err := NewUserIdentity(UserIdentityInput{
			Issuer:  "https://convex-go-live-test.local",
			Subject: "live-smoke-user",
			Name:    &liveName,
			CustomClaims: map[string]any{
				"role": "tester",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		tok, err := AdminToken(deployKey, id)
		if err != nil {
			t.Fatal(err)
		}
		opts = append(opts, WithAuth(tok))
	}

	c, err := NewClient(url, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	cw, err := c.WatchConnectionState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cw.Close() }()

	for {
		ev, err := cw.Next(ctx)
		if err != nil {
			t.Fatalf("failed connecting to live deployment %s: %v", url, err)
		}
		if ev.State == StateConnected {
			break
		}
	}

	if queryName := os.Getenv("CONVEX_TEST_QUERY"); queryName != "" {
		sub, err := c.Subscribe(ctx, queryName, nil)
		if err != nil {
			t.Fatalf("Subscribe(%q) failed: %v", queryName, err)
		}
		defer func() { _ = sub.Close() }()
		if _, err := sub.Next(ctx); err != nil {
			t.Fatalf("sub.Next(%q) failed: %v", queryName, err)
		}
	}
}
