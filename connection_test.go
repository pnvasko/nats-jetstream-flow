package nats_jetstream_flow

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

// applyOptions applies opts to nats.go's defaults, as nats.Connect does.
func applyOptions(t *testing.T, opts []nats.Option) nats.Options {
	t.Helper()
	o := nats.GetDefaultOptions()
	for _, opt := range opts {
		require.NoError(t, opt(&o))
	}
	return o
}

func TestConnectionConfigNatsOptions(t *testing.T) {
	t.Run("ZeroKeepsDefaults", func(t *testing.T) {
		opts, err := ConnectionConfig{}.NatsOptions()
		require.NoError(t, err)
		o := applyOptions(t, opts)
		require.Equal(t, nats.DefaultMaxReconnect, o.MaxReconnect)
		require.Equal(t, nats.DefaultReconnectWait, o.ReconnectWait)
		require.Equal(t, nats.DefaultPingInterval, o.PingInterval)
		require.Equal(t, nats.DefaultMaxPingOut, o.MaxPingsOut)
		require.True(t, o.AllowReconnect)
	})

	t.Run("FieldsApplied", func(t *testing.T) {
		opts, err := ConnectionConfig{
			Name:                "svc",
			MaxReconnects:       -1,
			ReconnectWait:       5 * time.Second,
			PingInterval:        10 * time.Second,
			MaxPingsOutstanding: 5,
		}.NatsOptions()
		require.NoError(t, err)
		o := applyOptions(t, opts)
		require.Equal(t, "svc", o.Name)
		require.Equal(t, -1, o.MaxReconnect)
		require.Equal(t, 5*time.Second, o.ReconnectWait)
		require.Equal(t, 10*time.Second, o.PingInterval)
		require.Equal(t, 5, o.MaxPingsOut)
	})

	t.Run("ExtraOptionsWin", func(t *testing.T) {
		opts, err := ConnectionConfig{MaxReconnects: 10, Options: []nats.Option{nats.NoReconnect()}}.NatsOptions()
		require.NoError(t, err)
		require.False(t, applyOptions(t, opts).AllowReconnect)
	})

	t.Run("Invalid", func(t *testing.T) {
		for name, cfg := range map[string]ConnectionConfig{
			"CertWithoutKey":      {TLSClientCert: "client.pem"},
			"KeyWithoutCert":      {TLSClientKey: "client.key"},
			"MaxReconnectsBelow":  {MaxReconnects: -2},
			"NegativeWait":        {ReconnectWait: -time.Second},
			"NegativePing":        {PingInterval: -time.Second},
			"NegativeOutstanding": {MaxPingsOutstanding: -1},
		} {
			_, err := cfg.NatsOptions()
			require.Error(t, err, name)
		}
	})
}

func TestServerHosts(t *testing.T) {
	cases := map[string]string{
		"":                                "127.0.0.1:4222",
		"nats://a:4222":                   "a:4222",
		"nats://u:p@a:4222, tls://b:4222": "a:4222,b:4222",
		"10.0.0.1:4222":                   "10.0.0.1:4222",
		"nats://token@nats.internal:4222": "nats.internal:4222",
	}
	for in, want := range cases {
		require.Equal(t, want, serverHosts(in), "serverHosts(%q)", in)
	}
}

// The first attempt must fail fast with the real cause even when the caller asked for
// RetryOnFailedConnect, and the error must name the server without its credentials.
func TestConnectReportsUnreachableServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	start := time.Now()
	nc, js, err := Connect(context.Background(), ConnectionConfig{
		URL:     "nats://user:secret@" + addr,
		Options: []nats.Option{nats.RetryOnFailedConnect(true), nats.ReconnectWait(time.Second)},
	})
	require.Error(t, err)
	require.Nil(t, nc)
	require.Nil(t, js)
	require.Less(t, time.Since(start), 5*time.Second, "the first connection attempt must not retry")
	require.Contains(t, err.Error(), addr)
	require.NotContains(t, err.Error(), "secret")
}

// nats.go quotes an unparsable URL, credentials included, in its error.
func TestConnectDoesNotLeakCredentialsFromBadURL(t *testing.T) {
	for _, u := range []string{
		"nats://user:secret@bad host:4222",
		"nats://ok:4222, nats://secret-token@bad host:4222",
		"nats://user:se%zzcret@host:4222",
	} {
		_, _, err := Connect(context.Background(), ConnectionConfig{URL: u})
		require.Error(t, err, u)
		require.NotContains(t, err.Error(), "secret", u)
		require.NotContains(t, err.Error(), "zz", u)
		var urlErr *url.Error
		require.ErrorAs(t, err, &urlErr, "the parse error stays reachable")
	}
}

// net/url ends the host at the first '/', '?' or '#', so an unencoded one in a password splits
// it: part of the password becomes the host or port and shows up in errors, or gets dialed.
// A quote is escaped in url.Error's text, so the raw password never matches it.
func TestConnectRejectsUnencodedDelimitersInCredentials(t *testing.T) {
	for _, u := range []string{
		"nats://user:s3cr?3t@bad host:4222",
		"nats://user:s3cr/3t@bad host:4222",
		"nats://user:s3cr#3t@host:4222",
		"nats://s3cr?3t@127.0.0.1:1", // parses, with host "s3cr"
		`nats://user:s3cr"3t@bad host:4222`,
	} {
		_, _, err := Connect(context.Background(), ConnectionConfig{URL: u})
		require.Error(t, err, u)
		require.NotContains(t, err.Error(), "s3cr", u)
		require.NotContains(t, err.Error(), "3t", u)
	}
}

// redact replaces credentials only where they precede '@', so a short user name does not
// garble the rest of the message.
func TestRedactLeavesTextOutsideTheURLAlone(t *testing.T) {
	err := redact(fmt.Errorf("connect to nats [h:4222]: dial %q", "nats://nats@h:4222"), "nats://nats@h:4222")
	require.Equal(t, `connect to nats [h:4222]: dial "nats://redacted@h:4222"`, err.Error())
}

func TestConnectRejectsInvalidConfig(t *testing.T) {
	_, _, err := Connect(context.Background(), ConnectionConfig{TLSClientCert: "client.pem"})
	require.ErrorContains(t, err, "TLSClientCert and TLSClientKey")
}

func TestConnectHonoursCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := Connect(ctx, ConnectionConfig{URL: "nats://127.0.0.1:1"})
	require.ErrorIs(t, err, context.Canceled)
}

func TestConnectToServer(t *testing.T) {
	url := os.Getenv("DSN")
	if url == "" {
		url = nats.DefaultURL
	}
	nc, js, err := Connect(context.Background(), ConnectionConfig{URL: url, Name: "connect-test", MaxReconnects: -1})
	require.NoError(t, err)
	defer nc.Close()

	require.True(t, nc.IsConnected())
	require.Equal(t, "connect-test", nc.Opts.Name)
	require.True(t, nc.Opts.AllowReconnect, "reconnects stay on after the first connection")
	require.Equal(t, -1, nc.Opts.MaxReconnect)

	_, err = js.AccountInfo(context.Background())
	require.NoError(t, err, "the JetStream context must be usable")
	require.False(t, strings.Contains(nc.ConnectedUrlRedacted(), "secret"))
}

// A server that accepts the TCP connection but never speaks NATS keeps the dial waiting;
// Connect must return when ctx ends rather than wait for the dial timeout.
func TestConnectReturnsWhenContextEndsDuringDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close() // hold the connection open and silent
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err = Connect(ctx, ConnectionConfig{URL: "nats://" + ln.Addr().String(), Options: []nats.Option{nats.Timeout(10 * time.Second)}})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 2*time.Second)
}
