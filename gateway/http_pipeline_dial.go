package gateway

import (
	"crypto/tls"
	"errors"
	"net"
	"time"

	"github.com/valyala/fasthttp"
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
func (c *pipelineClient) dialConn(deadline time.Time) (net.Conn, error) {
	dial := c.dial
	if c.dialFunc != nil {
		dial = c.dialFunc
	}
	conn, err := dial(deadline)
	if err != nil {
		// A local queue timeout or a caller's own deadline is not an
		// upstream outage and must not poison other callers' dials.
		if errors.Is(err, fasthttp.ErrTimeout) || (!deadline.IsZero() && !time.Now().Before(deadline) && isTimeout(err)) {
			return nil, fasthttp.ErrTimeout
		}
		c.dialFailure.Store(&dialFailure{err: err, retryAt: monoNow() + int64(c.dialBackoff)})
		if isTimeout(err) {
			return nil, fasthttp.ErrTimeout
		}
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
	if isTimeout(err) {
		err = fasthttp.ErrTimeout
	}
	return nil, 0, err
}

type upstreamDialFunc func(deadline time.Time) (net.Conn, error)

// upstreamDialGate limits only new TCP connections and TLS handshakes.
// Idle keep-alive sockets and already-established requests do not acquire a
// slot. One gate is shared by every HTTP path that dials the same origin.
type upstreamDialGate chan struct{}

const upstreamMaxConcurrentDials = 24

func (g upstreamDialGate) acquire(deadline time.Time) (func(), error) {
	if !time.Now().Before(deadline) {
		return nil, fasthttp.ErrTimeout
	}
	select {
	case g <- struct{}{}:
	default:
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case g <- struct{}{}:
		case <-timer.C:
			return nil, fasthttp.ErrTimeout
		}
	}
	if !time.Now().Before(deadline) {
		<-g
		return nil, fasthttp.ErrTimeout
	}
	return func() { <-g }, nil
}

// dial uses one budget for queueing, TCP and TLS. TLS configuration is
// independent of the pipeline lock, so pooled dials never queue behind it.
func (c *pipelineClient) dial(requestDeadline time.Time) (net.Conn, error) {
	deadline := time.Now().Add(c.dialTimeout)
	if !requestDeadline.IsZero() && requestDeadline.Before(deadline) {
		deadline = requestDeadline
	}
	if c.dialGate != nil {
		release, err := c.dialGate.acquire(deadline)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	dialer := &net.Dialer{Deadline: deadline}
	if cfg := c.tlsConfig.Load(); cfg != nil {
		return tls.DialWithDialer(dialer, "tcp", c.addr, cfg)
	}
	return dialer.Dial("tcp", c.addr)
}
