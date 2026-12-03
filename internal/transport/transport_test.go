package transport_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/celados/convex-go/internal/protocol"
	"github.com/celados/convex-go/internal/transport"
)

func TestDeploymentToWSURL(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{"https://happy-otter-123.convex.cloud", "wss://happy-otter-123.convex.cloud/api/sync", false},
		{"http://127.0.0.1:3210/", "ws://127.0.0.1:3210/api/sync", false},
		{"wss://proxy.example.com/convex?token=abc#frag", "wss://proxy.example.com/api/sync?token=abc", false},
		{"https://example.com/api/sync", "wss://example.com/api/sync", false},
		{"ftp://example.com", "", true},
		{"", "", true},
		{"https://", "", true},
	}

	for _, tc := range cases {
		got, err := transport.DeploymentToWSURL(tc.in)
		if tc.wantErr {
			if !errors.Is(err, transport.ErrInvalidDeploymentURL) {
				t.Fatalf("DeploymentToWSURL(%q) err=%v, want ErrInvalidDeploymentURL", tc.in, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("DeploymentToWSURL(%q) unexpected err: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("DeploymentToWSURL(%q)=%q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestNewUUIDv4(t *testing.T) {
	t.Parallel()

	uuidRe := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := make(map[string]struct{}, 64)
	for i := 0; i < 64; i++ {
		u := transport.NewUUIDv4()
		if !uuidRe.MatchString(u) {
			t.Fatalf("invalid UUIDv4 %q", u)
		}
		if _, dup := seen[u]; dup {
			t.Fatalf("duplicate UUIDv4 %q", u)
		}
		seen[u] = struct{}{}
	}
}

func TestWebSocketDialerHandshakeHeadersAndLargeFrame(t *testing.T) {
	t.Parallel()

	gotHeaderCh := make(chan string, 1)
	gotConnectCh := make(chan protocol.ConnectMessage, 1)
	doneCh := make(chan error, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaderCh <- r.Header.Get("Convex-Client")
		w.Header().Set("x-convex-deprecation-state", "deprecated")
		w.Header().Set("x-convex-deprecation-message", "upgrade soon")

		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			doneCh <- err
			return
		}
		defer func() { _ = c.CloseNow() }()

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		_, raw, err := c.Read(ctx)
		if err != nil {
			doneCh <- err
			return
		}
		msg, err := protocol.DecodeClientMessage(raw)
		if err != nil {
			doneCh <- err
			return
		}
		cm, ok := msg.(protocol.ConnectMessage)
		if !ok {
			doneCh <- errors.New("expected ConnectMessage first")
			return
		}
		gotConnectCh <- cm

		bigStr := string(bytes.Repeat([]byte("a"), 1500*1024))
		bigVal, err := protocol.NewString(bigStr)
		if err != nil {
			doneCh <- err
			return
		}
		trBytes, err := protocol.EncodeServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, TS: protocol.Timestamp(10)},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: bigVal},
			},
		})
		if err != nil {
			doneCh <- err
			return
		}
		doneCh <- c.Write(ctx, websocket.MessageText, trBytes)
	}))
	defer srv.Close()

	wsURL, err := transport.DeploymentToWSURL(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ts := protocol.Timestamp(42)
	conn, depWarning, err := (transport.WebSocketDialer{}).Dial(ctx, transport.DialConfig{
		WSURL:           wsURL,
		ClientID:        "go-test-1.0",
		MaxMessageBytes: 64 << 20,
		SessionID:       "sess-1",
		ConnectionCount: 2,
		LastCloseReason: "Reset",
		MaxObservedTS:   &ts,
	})
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	if depWarning != "deprecated: upgrade soon" {
		t.Fatalf("depWarning=%q, want deprecated: upgrade soon", depWarning)
	}

	if hdr := <-gotHeaderCh; hdr != "go-test-1.0" {
		t.Fatalf("Convex-Client header=%q, want go-test-1.0", hdr)
	}
	cm := <-gotConnectCh
	if cm.SessionID != "sess-1" || cm.ConnectionCount != 2 || cm.ClientTS == nil || *cm.ClientTS != 0 {
		t.Fatalf("unexpected ConnectMessage: %+v", cm)
	}
	if err := <-doneCh; err != nil {
		t.Fatalf("server handler failed: %v", err)
	}

	msg, err := conn.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("ReadMessage (>1.5 MiB) failed: %v", err)
	}
	tr, ok := msg.(protocol.TransitionMessage)
	if !ok || len(tr.Modifications) != 1 {
		t.Fatalf("unexpected server message: %T", msg)
	}
}

func TestDeprecationMessage(t *testing.T) {
	t.Parallel()

	h := http.Header{}
	if got := transport.DeprecationMessage(h); got != "" {
		t.Fatalf("expected empty, got %q", got)
	}
	h.Set("X-Convex-Deprecation-State", "warning")
	h.Set("X-Convex-Deprecation-Message", "client old")
	if got := transport.DeprecationMessage(h); got != "warning: client old" {
		t.Fatalf("got %q", got)
	}
}
