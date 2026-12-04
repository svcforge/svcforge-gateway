package gateway

import (
	"bufio"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valyala/fasthttp"
)

// streamClient forwards requests on a route that recently returned a large
// response, and streams large response bodies to the client instead of
// holding them in memory.
//
// Pipelined connections cannot stream: one slow client would hold up every
// response queued behind it on the connection. The stream client therefore
// gives each request its own upstream connection, from a keep-alive pool.
// Responses with a known length up to streamBufferLimit, and chunked or
// close-delimited ones that end within it, are still read whole, so a body
// cut short still answers 503. Larger ones are streamed: the client gets the
// upstream status and headers at once, and a body cut short closes the
// client connection, the only way left to signal the error.
//
// The route timeout covers sending the request and receiving the response
// headers. While a body transfers, each read from the upstream must make
// progress within idleTimeout.
type streamClient struct {
	dial upstreamDialFunc
	// largeFor is how long a large response keeps the route in streaming
	// mode.
	largeFor    time.Duration
	idleTimeout time.Duration
	maxIdleAge  time.Duration
	largeUntil  atomic.Int64 // monoNow

	// The pool: at most maxConns open connections, idle ones in idle,
	// and requests waiting for one in waiters, oldest first.
	maxConns int
	mu       sync.Mutex
	open     int
	dialing  int // slots reserved for new connections, including origin-gate waits
	idle     []*streamConn
	waiters  []streamWaiter
	// A smaller starting pool reduces socket fanout. It grows if its
	// oldest waiter cannot get timely reuse. Zero disables soft sizing.
	initialConns int
	softConns    int
	growAfter    time.Duration
	growTimer    *time.Timer
	shut         bool
	done         chan struct{} // closed by Close
}

type streamConn struct {
	conn           net.Conn
	br             *bufio.Reader
	bw             *bufio.Writer
	idleSince      int64 // monoNow
	readDeadline   time.Time
	idleWriteUntil time.Time
	reused         bool
}

const (
	// streamBufferLimit is the largest response body read whole. A larger
	// response, or one of unknown length that grows past it, is streamed,
	// and puts its route in streaming mode.
	streamBufferLimit = 256 << 10
	streamLargeFor    = 10 * time.Second
	// streamIdleTimeout matches nginx's proxy_read_timeout: the longest an
	// upstream may pause in the middle of a response.
	streamIdleTimeout = 60 * time.Second
	// streamMaxIdleAge closes pooled connections idle for longer, before
	// the upstream's own idle timeout (often 60s or more) does.
	streamMaxIdleAge = 10 * time.Second
	streamBufferSize = 16 << 10
)

func newStreamClient(dial upstreamDialFunc) *streamClient {
	return &streamClient{
		dial:        dial,
		largeFor:    streamLargeFor,
		idleTimeout: streamIdleTimeout,
		maxIdleAge:  streamMaxIdleAge,
		maxConns:    pooledMaxConnsPerHost,
		done:        make(chan struct{}),
	}
}

// active reports whether the route is in streaming mode.
func (s *streamClient) active(now int64) bool { return now < s.largeUntil.Load() }

// noteBody puts the route in streaming mode when a response body of n bytes
// (-1 for a streamed one) is large.
func (s *streamClient) noteBody(n int) {
	if n < 0 || n > streamBufferLimit {
		s.largeUntil.Store(monoNow() + int64(s.largeFor))
	}
}

// The connection is owned by one request or response body at a time.
func (sc *streamConn) setReadDeadline(deadline time.Time) {
	if sc.readDeadline != deadline {
		_ = sc.conn.SetReadDeadline(deadline)
		sc.readDeadline = deadline
	}
}

// streamResult is a response from Do: either resp holds the whole body, or
// body streams it and length is its Content-Length (-1 when unknown).
type streamResult struct {
	body        *streamBody
	length      int
	eventStream bool
}

// Do sends req and reads the response headers into resp within timeout (no
// limit when zero), then reads the body or prepares to stream it. For a
// streamed request body, timeout starts once the body is sent; until then
// each read from the client and write to the upstream must progress within
// idleTimeout. A request whose reused connection turns out closed is resent
// once on a new connection when it is idempotent.
func (s *streamClient) Do(req *fasthttp.Request, resp *fasthttp.Response, timeout time.Duration) (streamResult, error) {
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	// Decided before sending: writing a streamed body consumes it, after
	// which the request would look bodiless.
	retryable := idempotentRequest(req)
	for attempt := 0; ; attempt++ {
		sc, err := s.acquire(deadline, attempt > 0)
		if err != nil {
			if isTimeout(err) {
				err = fasthttp.ErrTimeout
			}
			return streamResult{}, err
		}
		result, err := s.roundTrip(sc, req, resp, timeout, deadline)
		if err == nil {
			return result, nil
		}
		var stale *staleConnError
		if attempt == 0 && errors.As(err, &stale) && retryable {
			continue
		}
		if stale != nil {
			err = stale.cause
		}
		return streamResult{}, err
	}
}

// staleConnError is a reused connection that failed before any byte of the
// response arrived, most likely closed by the upstream while idle.
type staleConnError struct{ cause error }

func (e *staleConnError) Error() string { return e.cause.Error() }

// streamEarlyResponseWait is how long to look for a response when sending a
// request body failed: an upstream may answer (401, 413) and close without
// reading the body.
const streamEarlyResponseWait = time.Second

func (s *streamClient) roundTrip(sc *streamConn, req *fasthttp.Request, resp *fasthttp.Response, timeout time.Duration, deadline time.Time) (streamResult, error) {
	fail := func(err error, beforeResponse bool) (streamResult, error) {
		s.release(sc, false)
		if isTimeout(err) {
			return streamResult{}, fasthttp.ErrTimeout
		}
		if beforeResponse && sc.reused {
			return streamResult{}, &staleConnError{cause: err}
		}
		return streamResult{}, err
	}
	upload, _ := req.BodyStream().(*requestBody)
	headerDeadline := deadline
	if upload != nil {
		upload.upstream = sc.conn
		sc.idleWriteUntil = time.Time{}
		_ = sc.conn.SetWriteDeadline(time.Now().Add(s.idleTimeout))
	} else if headerDeadline.IsZero() {
		now := time.Now()
		// For unconstrained routes, amortize write deadline updates while
		// still bounding blocked writes roughly by the same idle limit.
		if !now.Before(sc.idleWriteUntil) {
			_ = sc.conn.SetWriteDeadline(now.Add(s.idleTimeout))
			sc.idleWriteUntil = now.Add(min(time.Second, s.idleTimeout/8))
		}
	} else {
		sc.idleWriteUntil = time.Time{}
		_ = sc.conn.SetWriteDeadline(headerDeadline)
	}
	err := req.Write(sc.bw)
	if err == nil {
		err = sc.bw.Flush()
	}
	if upload != nil {
		upload.upstream = nil // sc is released, maybe reused, after this
	}
	resp.Reset()
	if err != nil {
		if upload == nil || upload.err != nil {
			return fail(err, true)
		}
		// The upstream stopped taking the body; it may have answered.
		sc.setReadDeadline(time.Now().Add(streamEarlyResponseWait))
		if _, herr := readFinalHeader(&resp.Header, sc.br); herr != nil {
			return fail(err, false)
		}
		resp.Header.SetConnectionClose() // the request was not fully sent
	} else {
		if upload != nil && timeout > 0 {
			headerDeadline = time.Now().Add(timeout)
		}
		sc.setReadDeadline(headerDeadline)
		if interim, err := readFinalHeader(&resp.Header, sc.br); err != nil {
			return fail(err, !interim && sc.br.Buffered() == 0)
		}
	}
	if req.Header.IsHead() || !bodyAllowedForStatus(resp.StatusCode()) {
		resp.SkipBody = true
		s.release(sc, !resp.ConnectionClose())
		return streamResult{}, nil
	}
	length := resp.Header.ContentLength()
	if length != 0 && isHTTPEventStream(resp.Header.ContentType()) {
		// Do not wait for the size threshold or EOF. Use downstream chunked
		// framing (which fasthttp flushes per chunk), even if the upstream
		// declared a length. The upstream reader still validates its framing.
		return streamResult{
			body: newStreamBody(s, sc, length, resp.ConnectionClose()), length: -1, eventStream: true,
		}, nil
	}
	if length >= 0 && length <= streamBufferLimit {
		if sc.br.Buffered() < length {
			sc.setReadDeadline(time.Now().Add(s.idleTimeout))
		}
		if err := resp.ReadBody(sc.br, 0); err != nil {
			return fail(err, false)
		}
		s.release(sc, !resp.ConnectionClose())
		return streamResult{}, nil
	}
	body := newStreamBody(s, sc, length, resp.ConnectionClose())
	if length >= 0 {
		return streamResult{body: body, length: length}, nil
	}
	// Unknown length: read up to the limit, and stream only if more
	// follows. Like a buffered response, the beginning must arrive before
	// the route deadline.
	prefix, done, err := body.readPrefix(streamBufferLimit, deadline)
	if err != nil {
		body.Close() // releases sc
		if isTimeout(err) {
			return streamResult{}, fasthttp.ErrTimeout
		}
		return streamResult{}, err
	}
	if done {
		// SwapBody, not SetBodyRaw: the caller swaps the body out, which
		// would drop a raw body.
		resp.SwapBody(prefix)
		resp.Header.SetContentLength(len(prefix))
		body.Close()
		return streamResult{}, nil
	}
	return streamResult{body: body, length: -1}, nil
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

var _ io.Closer = (*streamBody)(nil)
