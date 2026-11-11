package client

import (
	"io"
	"log/slog"
	"time"
)

// DefaultSessionTimeout is what Connect asks for unless WithSessionTimeout
// says otherwise. The server clamps it to its own range (2 s to 60 s).
const DefaultSessionTimeout = 5 * time.Second

// Option configures Connect.
type Option func(*options)

type options struct {
	sessionTimeout time.Duration
	fixedOrder     bool
	logger         *slog.Logger
}

func defaultOptions() options {
	return options{
		sessionTimeout: DefaultSessionTimeout,
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// WithSessionTimeout asks the server for this session timeout.
func WithSessionTimeout(d time.Duration) Option {
	return func(o *options) { o.sessionTimeout = d }
}

// WithFixedOrder tries the servers in the order given instead of shuffling
// them, which pins a client to the first server while it's up.
func WithFixedOrder() Option {
	return func(o *options) { o.fixedOrder = true }
}

// WithLogger sets where the client logs connection events.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		if l != nil {
			o.logger = l
		}
	}
}
