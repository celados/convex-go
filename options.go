package convex

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/celados/convex-go/internal/transport"
)

type clientConfig struct {
	clientID                string
	logger                  *slog.Logger
	maxMessageBytes         int64
	dialTimeout             time.Duration
	authFetchTimeout        time.Duration
	inactivityCheckInterval time.Duration
	inactivityTimeout       time.Duration
	backoffInitial          time.Duration
	backoffMax              time.Duration
	backoffResetWindow      time.Duration

	staticAuthSet bool
	staticAuth    AuthToken
	fetcherSet    bool
	authFetcher   AuthFetcher

	dialer          transport.Dialer
	randFloat       func() float64
	sessionIDGen    func() string
	authRetryBudget int
}

func defaultClientConfig() clientConfig {
	return clientConfig{
		clientID:                transport.DefaultClientID,
		logger:                  slog.New(slog.DiscardHandler),
		maxMessageBytes:         transport.DefaultMaxMessageBytes,
		dialTimeout:             15 * time.Second,
		authFetchTimeout:        15 * time.Second,
		inactivityCheckInterval: 5 * time.Second,
		inactivityTimeout:       30 * time.Second,
		backoffInitial:          100 * time.Millisecond,
		backoffMax:              15 * time.Second,
		backoffResetWindow:      time.Second,
		staticAuth:              NoToken(),
		dialer:                  transport.WebSocketDialer{},
		sessionIDGen:            transport.NewUUIDv4,
		authRetryBudget:         3,
	}
}

// Option configures NewClient.
type Option func(*clientConfig) error

// WithAuth configures a static initial AuthToken. Cannot be combined with WithAuthFetcher.
func WithAuth(token AuthToken) Option {
	return func(cfg *clientConfig) error {
		if !token.IsValid() {
			return fmt.Errorf("%w: invalid AuthToken", ErrInvalidConfig)
		}
		if cfg.fetcherSet {
			return fmt.Errorf("%w: WithAuth and WithAuthFetcher are mutually exclusive", ErrInvalidConfig)
		}
		cfg.staticAuthSet = true
		cfg.staticAuth = token
		return nil
	}
}

// WithAuthFetcher configures a dynamic AuthFetcher invoked during handshake and token refresh.
// Cannot be combined with WithAuth.
func WithAuthFetcher(fetcher AuthFetcher) Option {
	return func(cfg *clientConfig) error {
		if fetcher == nil {
			return fmt.Errorf("%w: AuthFetcher cannot be nil", ErrInvalidConfig)
		}
		if cfg.staticAuthSet {
			return fmt.Errorf("%w: WithAuth and WithAuthFetcher are mutually exclusive", ErrInvalidConfig)
		}
		cfg.fetcherSet = true
		cfg.authFetcher = fetcher
		return nil
	}
}

// WithClientID overrides the Convex-Client HTTP header sent during WebSocket upgrade.
func WithClientID(clientID string) Option {
	return func(cfg *clientConfig) error {
		if clientID == "" {
			return fmt.Errorf("%w: clientID cannot be empty", ErrInvalidConfig)
		}
		cfg.clientID = clientID
		return nil
	}
}

// WithLogger configures structured logging output (credentials are always redacted).
func WithLogger(logger *slog.Logger) Option {
	return func(cfg *clientConfig) error {
		if logger == nil {
			return fmt.Errorf("%w: logger cannot be nil", ErrInvalidConfig)
		}
		cfg.logger = logger
		return nil
	}
}

// WithMaxMessageBytes overrides the WebSocket read frame limit (default 64 MiB; -1 disables the limit).
func WithMaxMessageBytes(n int64) Option {
	return func(cfg *clientConfig) error {
		if n != -1 && n <= 0 {
			return fmt.Errorf("%w: maxMessageBytes must be positive or -1", ErrInvalidConfig)
		}
		cfg.maxMessageBytes = n
		return nil
	}
}

// WithDialTimeout overrides the WebSocket dial timeout (default 15s).
func WithDialTimeout(d time.Duration) Option {
	return func(cfg *clientConfig) error {
		if d <= 0 {
			return fmt.Errorf("%w: dialTimeout must be positive", ErrInvalidConfig)
		}
		cfg.dialTimeout = d
		return nil
	}
}

// WithAuthFetchTimeout overrides the dynamic AuthFetcher timeout (default 15s).
func WithAuthFetchTimeout(d time.Duration) Option {
	return func(cfg *clientConfig) error {
		if d <= 0 {
			return fmt.Errorf("%w: authFetchTimeout must be positive", ErrInvalidConfig)
		}
		cfg.authFetchTimeout = d
		return nil
	}
}

// WithInactivityCheck validates and records an inactivity check interval (default 5s).
// Inactivity expiration itself runs on an exact resettable timer firing at inactivityTimeout.
func WithInactivityCheck(d time.Duration) Option {
	return func(cfg *clientConfig) error {
		if d <= 0 {
			return fmt.Errorf("%w: inactivityCheckInterval must be positive", ErrInvalidConfig)
		}
		cfg.inactivityCheckInterval = d
		return nil
	}
}

// WithInactivityTimeout overrides the server inactivity timeout (default 30s).
func WithInactivityTimeout(d time.Duration) Option {
	return func(cfg *clientConfig) error {
		if d <= 0 {
			return fmt.Errorf("%w: inactivityTimeout must be positive", ErrInvalidConfig)
		}
		cfg.inactivityTimeout = d
		return nil
	}
}

// WithBackoff configures exponential reconnect backoff bounds (default 100ms to 15s).
func WithBackoff(initial, max time.Duration) Option {
	return func(cfg *clientConfig) error {
		if initial <= 0 || max <= 0 || max < initial {
			return fmt.Errorf("%w: invalid backoff durations", ErrInvalidConfig)
		}
		cfg.backoffInitial = initial
		cfg.backoffMax = max
		return nil
	}
}

// WithBackoffResetWindow configures the healthy connected window required before resetting backoff (default 1s).
func WithBackoffResetWindow(d time.Duration) Option {
	return func(cfg *clientConfig) error {
		if d <= 0 {
			return fmt.Errorf("%w: backoffResetWindow must be positive", ErrInvalidConfig)
		}
		cfg.backoffResetWindow = d
		return nil
	}
}

// WithHTTPClient configures the *http.Client used for WebSocket upgrades.
// Any custom Transport on hc must support HTTP/1.1 Upgrade requests.
func WithHTTPClient(hc *http.Client) Option {
	return func(cfg *clientConfig) error {
		if hc == nil {
			return fmt.Errorf("%w: httpClient cannot be nil", ErrInvalidConfig)
		}
		cfg.dialer = transport.WebSocketDialer{HTTPClient: hc}
		return nil
	}
}

func withDialer(d transport.Dialer) Option {
	return func(cfg *clientConfig) error {
		if d == nil {
			return fmt.Errorf("%w: dialer cannot be nil", ErrInvalidConfig)
		}
		cfg.dialer = d
		return nil
	}
}

func withRandFloat(fn func() float64) Option {
	return func(cfg *clientConfig) error {
		cfg.randFloat = fn
		return nil
	}
}
