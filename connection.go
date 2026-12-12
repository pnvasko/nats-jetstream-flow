package nats_jetstream_flow

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ConnectionConfig describes how to connect to NATS. Zero values leave the nats.go
// defaults in place, so an empty config connects to nats.DefaultURL.
type ConnectionConfig struct {
	// URL is one server URL or a comma-separated list. Default: nats.DefaultURL.
	URL string
	// Name is sent to the server and shows up in its connection listings.
	Name string

	// CredentialsFile is a NATS .creds file (JWT and NKey seed).
	CredentialsFile string
	// TLSClientCert and TLSClientKey are a client certificate and its key, both or neither.
	TLSClientCert string
	TLSClientKey  string
	// TLSRootCA is a PEM file of CAs used to verify the server.
	TLSRootCA string

	// MaxReconnects is how often to try to reconnect after the connection is lost.
	// 0 keeps the nats.go default (60); -1 retries forever. To turn reconnects off,
	// pass nats.NoReconnect() in Options.
	MaxReconnects int
	// ReconnectWait is the pause between reconnect attempts. 0 keeps the default (2s).
	ReconnectWait time.Duration
	// PingInterval is how often the client pings the server. 0 keeps the default (2m).
	PingInterval time.Duration
	// MaxPingsOutstanding is how many unanswered pings close the connection.
	// 0 keeps the default (2).
	MaxPingsOutstanding int

	// Options are extra nats.go options, applied after the fields above, so they win.
	// Connect always makes the first connection attempt fail fast; see Connect.
	Options []nats.Option
}

// NatsOptions turns the config into nats.go options. It reports settings that cannot work,
// such as a client certificate without its key, instead of letting the connection fail
// later with a less obvious error.
func (cfg ConnectionConfig) NatsOptions() ([]nats.Option, error) {
	var errs []error
	if (cfg.TLSClientCert == "") != (cfg.TLSClientKey == "") {
		errs = append(errs, errors.New("TLSClientCert and TLSClientKey must be set together"))
	}
	if cfg.MaxReconnects < -1 {
		errs = append(errs, fmt.Errorf("MaxReconnects must be -1 (unlimited) or more, got %d", cfg.MaxReconnects))
	}
	if cfg.ReconnectWait < 0 {
		errs = append(errs, fmt.Errorf("ReconnectWait must not be negative, got %s", cfg.ReconnectWait))
	}
	if cfg.PingInterval < 0 {
		errs = append(errs, fmt.Errorf("PingInterval must not be negative, got %s", cfg.PingInterval))
	}
	if cfg.MaxPingsOutstanding < 0 {
		errs = append(errs, fmt.Errorf("MaxPingsOutstanding must not be negative, got %d", cfg.MaxPingsOutstanding))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("invalid connection config: %w", err)
	}

	var opts []nats.Option
	if cfg.Name != "" {
		opts = append(opts, nats.Name(cfg.Name))
	}
	if cfg.CredentialsFile != "" {
		opts = append(opts, nats.UserCredentials(cfg.CredentialsFile))
	}
	if cfg.TLSClientCert != "" {
		opts = append(opts, nats.ClientCert(cfg.TLSClientCert, cfg.TLSClientKey))
	}
	if cfg.TLSRootCA != "" {
		opts = append(opts, nats.RootCAs(cfg.TLSRootCA))
	}
	if cfg.MaxReconnects != 0 {
		opts = append(opts, nats.MaxReconnects(cfg.MaxReconnects))
	}
	if cfg.ReconnectWait > 0 {
		opts = append(opts, nats.ReconnectWait(cfg.ReconnectWait))
	}
	if cfg.PingInterval > 0 {
		opts = append(opts, nats.PingInterval(cfg.PingInterval))
	}
	if cfg.MaxPingsOutstanding > 0 {
		opts = append(opts, nats.MaxPingsOutstanding(cfg.MaxPingsOutstanding))
	}
	return append(opts, cfg.Options...), nil
}

// Connect connects to NATS and opens a JetStream context on the connection.
//
// The first connection attempt fails fast with its real cause (nats.RetryOnFailedConnect is
// turned off for it, whatever Options say), so a wrong address or bad credentials surface
// here instead of as a connection that silently keeps retrying. Once connected, a lost
// connection is re-established as configured. Server addresses in errors have credentials
// removed. If ctx ends before the connection is up, Connect returns the context error and
// closes the connection when it eventually completes.
func Connect(ctx context.Context, cfg ConnectionConfig, jsOpts ...jetstream.JetStreamOpt) (*nats.Conn, jetstream.JetStream, error) {
	opts, err := cfg.NatsOptions()
	if err != nil {
		return nil, nil, err
	}
	opts = append(opts, nats.RetryOnFailedConnect(false))

	servers := cfg.URL
	if strings.TrimSpace(servers) == "" {
		servers = nats.DefaultURL
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("connect to nats [%s]: %w", serverHosts(servers), err)
	}

	type dialResult struct {
		nc  *nats.Conn
		err error
	}
	dialed := make(chan dialResult, 1)
	go func() {
		nc, err := nats.Connect(servers, opts...)
		dialed <- dialResult{nc, err}
	}()

	var nc *nats.Conn
	select {
	case r := <-dialed:
		if r.err != nil {
			return nil, nil, redact(fmt.Errorf("connect to nats [%s]: %w", serverHosts(servers), r.err), servers)
		}
		nc = r.nc
	case <-ctx.Done():
		go func() {
			if r := <-dialed; r.nc != nil {
				r.nc.Close()
			}
		}()
		return nil, nil, fmt.Errorf("connect to nats [%s]: %w", serverHosts(servers), context.Cause(ctx))
	}

	js, err := jetstream.New(nc, jsOpts...)
	if err != nil {
		nc.Close()
		return nil, nil, redact(fmt.Errorf("open jetstream on [%s]: %w", serverHosts(servers), err), servers)
	}
	return nc, js, nil
}

// redactedError hides the credentials of the server URLs in an error's text. The wrapped
// error stays available to errors.Is and errors.As.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// redact removes the user-info part of every URL in urls from err's text. nats.go puts the
// raw URL into some errors, for example when it cannot parse it.
func redact(err error, urls string) error {
	msg := err.Error()
	changed := false
	for _, s := range strings.Split(urls, ",") {
		s = strings.TrimSpace(s)
		if i := strings.Index(s, "://"); i >= 0 {
			s = s[i+3:]
		}
		if i := strings.IndexAny(s, "/?#"); i >= 0 {
			s = s[:i]
		}
		at := strings.LastIndex(s, "@")
		if at <= 0 {
			continue
		}
		if userinfo := s[:at]; strings.Contains(msg, userinfo) {
			msg = strings.ReplaceAll(msg, userinfo, "redacted")
			changed = true
		}
	}
	if !changed {
		return err
	}
	return &redactedError{msg: msg, err: err}
}

// serverHosts lists the hosts of a comma-separated NATS URL for error messages, leaving
// out any credentials embedded in it.
func serverHosts(urls string) string {
	if strings.TrimSpace(urls) == "" {
		return serverHosts(nats.DefaultURL)
	}
	var hosts []string
	for _, s := range strings.Split(urls, ",") {
		s = strings.TrimSpace(s)
		if !strings.Contains(s, "://") {
			s = "nats://" + s
		}
		if u, err := url.Parse(s); err == nil && u.Host != "" {
			hosts = append(hosts, u.Host)
		} else {
			hosts = append(hosts, "<unparsable>")
		}
	}
	return strings.Join(hosts, ",")
}
