package transport

import (
	"context"
	"fmt"
	"net/http"

	"github.com/coder/websocket"

	"github.com/celados/convex-go/internal/protocol"
)

// WebSocketDialer dials Convex sync WebSocket endpoints using coder/websocket.
type WebSocketDialer struct {
	HTTPClient *http.Client
}

// Dial connects to cfg.WSURL, sets read limits, logs/returns deprecation headers, and sends Connect.
func (d WebSocketDialer) Dial(ctx context.Context, cfg DialConfig) (Conn, string, error) {
	clientID := cfg.ClientID
	if clientID == "" {
		clientID = DefaultClientID
	}
	maxBytes := cfg.MaxMessageBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxMessageBytes
	}

	headers := make(http.Header, 1)
	headers.Set("Convex-Client", clientID)

	opts := &websocket.DialOptions{
		HTTPClient: d.HTTPClient,
		HTTPHeader: headers,
	}

	wsConn, resp, err := websocket.Dial(ctx, cfg.WSURL, opts)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, "", fmt.Errorf("convex: websocket dial failed: %w", err)
	}

	var depWarning string
	if resp != nil {
		depWarning = DeprecationMessage(resp.Header)
	}

	wsConn.SetReadLimit(maxBytes)

	clientTS := int64(0)
	connectMsg := protocol.ConnectMessage{
		SessionID:            cfg.SessionID,
		ConnectionCount:      cfg.ConnectionCount,
		LastCloseReason:      cfg.LastCloseReason,
		MaxObservedTimestamp: cfg.MaxObservedTS,
		ClientTS:             &clientTS,
	}
	payload, err := protocol.EncodeClientMessage(connectMsg)
	if err != nil {
		_ = wsConn.CloseNow()
		return nil, "", fmt.Errorf("convex: encode Connect failed: %w", err)
	}
	if err := wsConn.Write(ctx, websocket.MessageText, payload); err != nil {
		_ = wsConn.CloseNow()
		return nil, "", fmt.Errorf("convex: send Connect failed: %w", err)
	}

	return &coderWSConn{c: wsConn}, depWarning, nil
}

type coderWSConn struct {
	c *websocket.Conn
}

func (w *coderWSConn) ReadMessage(ctx context.Context) (protocol.ServerMessage, error) {
	msgType, data, err := w.c.Read(ctx)
	if err != nil {
		return nil, err
	}
	if msgType != websocket.MessageText {
		return nil, fmt.Errorf("convex: unexpected websocket frame type %v", msgType)
	}
	return protocol.DecodeServerMessage(data)
}

func (w *coderWSConn) WriteMessage(ctx context.Context, msg protocol.ClientMessage) error {
	payload, err := protocol.EncodeClientMessage(msg)
	if err != nil {
		return err
	}
	return w.c.Write(ctx, websocket.MessageText, payload)
}

func (w *coderWSConn) CloseNow() error {
	return w.c.CloseNow()
}
