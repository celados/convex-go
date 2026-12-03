package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/celados/convex-go/internal/protocol"
)

const (
	// DefaultClientID identifies this SDK on the WebSocket HTTP upgrade request.
	DefaultClientID = "go-dev"
	// DefaultMaxMessageBytes bounds incoming WebSocket frames (64 MiB).
	DefaultMaxMessageBytes int64 = 64 << 20

	deprecationStateHeader = "x-convex-deprecation-state"
	deprecationMsgHeader   = "x-convex-deprecation-message"
)

// ErrInvalidDeploymentURL indicates a malformed or unsupported Convex deployment URL.
var ErrInvalidDeploymentURL = errors.New("convex: invalid deployment URL")

// DialConfig carries connection and initial Connect handshake parameters for a single dial attempt.
type DialConfig struct {
	WSURL           string
	ClientID        string
	MaxMessageBytes int64
	SessionID       string
	ConnectionCount uint32
	LastCloseReason string
	MaxObservedTS   *protocol.Timestamp
}

// Conn is an active WebSocket transport connection speaking Convex protocol messages.
type Conn interface {
	ReadMessage(ctx context.Context) (protocol.ServerMessage, error)
	WriteMessage(ctx context.Context, msg protocol.ClientMessage) error
	CloseNow() error
}

// Dialer establishes an upgraded WebSocket connection and completes the initial Connect frame.
// It may return a non-empty deprecation warning extracted from HTTP upgrade headers.
type Dialer interface {
	Dial(ctx context.Context, cfg DialConfig) (Conn, string, error)
}

// DeploymentToWSURL converts a Convex deployment URL (http/https/ws/wss) into its /api/sync WebSocket URL.
func DeploymentToWSURL(rawURL string) (string, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return "", fmt.Errorf("%w: empty URL", ErrInvalidDeploymentURL)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidDeploymentURL, err)
	}
	if u.Host == "" {
		return "", fmt.Errorf("%w: missing host", ErrInvalidDeploymentURL)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "ws":
		u.Scheme = "ws"
	case "https", "wss":
		u.Scheme = "wss"
	default:
		return "", fmt.Errorf("%w: unsupported scheme %q", ErrInvalidDeploymentURL, u.Scheme)
	}
	u.Path = "/api/sync"
	u.RawPath = ""
	u.Fragment = ""
	u.RawFragment = ""
	return u.String(), nil
}

type dialStageError struct {
	stage string
	err   error
}

func (e dialStageError) Error() string {
	return fmt.Sprintf("convex: %s: %v", e.stage, e.err)
}

func (e dialStageError) Unwrap() error { return e.err }

// ClassifyDialError returns a fixed, credential-free dial failure category string.
func ClassifyDialError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) {
		return "ContextCanceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "ContextDeadlineExceeded"
	}
	var stage dialStageError
	if errors.As(err, &stage) {
		return stage.stage
	}
	return "DialError"
}

// DeprecationMessage extracts optional Convex server deprecation warnings from HTTP upgrade headers.
func DeprecationMessage(headers http.Header) string {
	if headers == nil {
		return ""
	}
	state := strings.TrimSpace(headers.Get(deprecationStateHeader))
	msg := strings.TrimSpace(headers.Get(deprecationMsgHeader))
	if state == "" || msg == "" {
		return ""
	}
	return fmt.Sprintf("%s: %s", state, msg)
}

// NewUUIDv4 generates a random RFC 4122 v4 UUID string using crypto/rand.
func NewUUIDv4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("convex: crypto/rand failed: %v", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80

	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst[:])
}
