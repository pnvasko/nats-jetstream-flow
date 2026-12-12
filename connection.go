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
// removed; a URL whose user name or password holds an unencoded '/', '?' or '#' is rejected
// before dialing, because it cannot be parsed without splitting the password. If ctx ends before the connection is up, Connect returns the context error and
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
	for i, s := range splitServers(servers) {
		if _, err := parseServerURL(s); err != nil {
			return nil, nil, fmt.Errorf("connect to nats [%s]: server URL %d: %w", serverHosts(servers), i+1, err)
		}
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

// splitServers splits a comma-separated server list the way nats.go does.
func splitServers(urls string) []string {
	var out []string
	for _, s := range strings.Split(urls, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// userInfo returns the text before the last '@' of a server URL, scheme removed: everything
// that may be a user name, password or token.
func userInfo(s string) (string, bool) {
	if i := strings.Index(s, "://"); i >= 0 {
		s = s[i+3:]
	}
	at := strings.LastIndex(s, "@")
	if at <= 0 {
		return "", false
	}
	return s[:at], true
}

// parseServerURL parses one server URL as nats.go will, and returns an error whose text
// holds no part of the URL's credentials.
//
// net/url ends the host at the first '/', '?' or '#'. A password holding one of them unencoded
// would be split: part of it read as the host or port, and quoted in errors. Such a URL is
// rejected. A URL with credentials that fails to parse is reported without the URL itself.
func parseServerURL(s string) (*url.URL, error) {
	if !strings.Contains(s, "://") {
		s = "nats://" + s
	}
	userinfo, hasUser := userInfo(s)
	if hasUser && strings.ContainsAny(userinfo, "/?#") {
		return nil, errors.New("the text before its last '@' holds '/', '?' or '#': percent-encode them in the user name and password")
	}
	u, err := url.Parse(s)
	if err == nil || !hasUser {
		return u, err
	}
	reason := "cannot be parsed"
	var urlErr *url.Error
	var escErr url.EscapeError
	switch {
	case errors.As(err, &escErr):
		reason = "invalid percent-encoding" // the error quotes the bad escape, which may be part of a password
	case errors.As(err, &urlErr):
		reason = urlErr.Err.Error() // with '/', '?' and '#' ruled out above, this names only the host part
	}
	return nil, &redactedError{msg: "parse: " + reason, err: err}
}

// redact removes the credentials of every URL in urls from err's text. Connect checks the
// URLs before dialing, so nats.go should never echo credentials; this is a second guard.
// Only text followed by '@' is replaced, so a user name such as "nats" leaves the rest of the
// message alone.
func redact(err error, urls string) error {
	msg := err.Error()
	for _, s := range splitServers(urls) {
		userinfo, ok := userInfo(s)
		if !ok {
			continue
		}
		forms := []string{userinfo}
		if u, err := parseServerURL(s); err == nil && u.User != nil {
			forms = append(forms, u.User.String())
		}
		for _, f := range forms {
			msg = strings.ReplaceAll(msg, f+"@", "redacted@")
		}
	}
	if msg == err.Error() {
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
		if u, err := parseServerURL(strings.TrimSpace(s)); err == nil && u.Host != "" {
			hosts = append(hosts, u.Host)
		} else {
			hosts = append(hosts, "<unparsable>")
		}
	}
	return strings.Join(hosts, ",")
}
