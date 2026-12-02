package gateway

import (
	"crypto/tls"
	"net"
	"time"
)

// pipelineDialBackoff is how long a route fails requests that need a new
// connection after a dial failed, before it dials again. A route to an
// upstream that is down then dials about ten times a second instead of once
// per request.
const pipelineDialBackoff = 100 * time.Millisecond

// dialFailure is the last failed dial and when the next dial may happen
// (monoNow).
type dialFailure struct {
	err     error
	retryAt int64
}

// dialBackingOff returns the last dial error while its backoff lasts.
func (c *pipelineClient) dialBackingOff(now int64) error {
	if f := c.dialFailure.Load(); f != nil && now < f.retryAt {
		return f.err
	}
	return nil
}

// dialConn opens a new upstream connection and records the outcome: a
// failure starts a backoff, a success ends it. Callers hold c.mu.
func (c *pipelineClient) dialConn() (net.Conn, error) {
	dial := c.dial
	if c.dialFunc != nil {
		dial = c.dialFunc
	}
	conn, err := dial()
	if err != nil {
		c.dialFailure.Store(&dialFailure{err: err, retryAt: monoNow() + int64(c.dialBackoff)})
		return nil, err
	}
	c.dialFailure.Store(nil)
	return conn, nil
}

// orDialError keeps using best, the least loaded live connection, when it
// has room, and otherwise fails with the dial error.
func orDialError(best *pipeConn, limit int32, err error) (*pipeConn, int32, error) {
	if best != nil && best.inflight.Load() < limit {
		return best, limit, nil
	}
	return nil, 0, err
}

// dial opens a new upstream connection, over TLS for https:// upstreams.
// Callers hold c.mu.
func (c *pipelineClient) dial() (net.Conn, error) {
	return dialUpstream(c.addr, c.dialTimeout, c.tlsConfig)
}

// dialUnlocked is dial for callers that do not hold c.mu, such as the
// route's stream client.
func (c *pipelineClient) dialUnlocked() (net.Conn, error) {
	c.mu.Lock()
	cfg := c.tlsConfig
	c.mu.Unlock()
	return dialUpstream(c.addr, c.dialTimeout, cfg)
}

func dialUpstream(addr string, timeout time.Duration, cfg *tls.Config) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: timeout}
	if cfg == nil {
		return dialer.Dial("tcp", addr)
	}
	return tls.DialWithDialer(dialer, "tcp", addr, cfg)
}
