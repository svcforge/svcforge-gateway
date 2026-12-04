package gateway

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valyala/fasthttp"
)

// pipelineClient multiplexes HTTP/1.1 requests over a small set of upstream
// connections using request pipelining.
//
// The throughput gain comes from syscall amortization, the same mechanism that
// makes the gRPC (HTTP/2) path fast: concurrent callers append serialized
// requests to a shared per-connection buffer and whichever caller finds no
// flush in progress writes the whole batch with one write(2). A single reader
// goroutine per connection parses responses from a large buffered reader, so
// one read(2) usually yields several responses, and hands them back in FIFO
// order.
//
// HTTP/1.1 pipelining has head-of-line blocking, so the client bounds the
// number of in-flight requests per connection and closes a connection when one
// of its requests times out. When a connection fails, requests still waiting
// for a response fail with it; Do resends a request once on a fresh connection
// only when it is idempotent or was never written.
type pipelineClient struct {
	addr        string
	maxConns    int
	maxInflight int32
	headerGate  bool // admit at most one request whose response framing is unknown
	dialTimeout time.Duration
	// serverName is the TLS server name for https:// upstreams; empty for
	// plain http://.
	serverName string
	// stallAfter, bypassFor and rampEvery implement head-of-line
	// protection: once a connection has waited longer than stallAfter for a
	// response, every request for bypassFor goes to the keep-alive pool
	// instead. Pipelining then resumes with one in-flight request per
	// connection, doubling every rampEvery up to maxInflight, so requests
	// cannot pile up behind a slow response before the next stall shows.
	stallAfter  time.Duration
	bypassFor   time.Duration
	rampEvery   time.Duration
	bypassUntil atomic.Int64 // monoNow; pick bypasses the pipeline until then

	// freeCalls keeps finished calls, with their body buffers, for reuse.
	// Unlike a sync.Pool it is not emptied by GC: with large responses, a
	// pool emptied by frequent GCs meant a new body buffer per response,
	// which made GC more frequent still.
	freeCalls chan *pipeCall
	// keptBodyBytes is the body buffer capacity held by calls in freeCalls,
	// at most keptBodyBudget.
	keptBodyBytes  atomic.Int64
	keptBodyBudget int64

	// dialFunc replaces dial in tests. After a failed dial, requests that
	// need a new connection fail with that error for dialBackoff.
	dialFunc    upstreamDialFunc
	dialGate    upstreamDialGate
	dialBackoff time.Duration
	dialFailure atomic.Pointer[dialFailure]

	mu        sync.Mutex // serializes dials and conn list updates
	tlsConfig atomic.Pointer[tls.Config]
	conns     atomic.Pointer[[]*pipeConn]
	closed    bool
}

const (
	// Upstreams answer the requests on one connection one at a time, so
	// connections bound how many responses transfer in parallel: with 2,
	// 64 KiB downloads at 64 client connections got 103k RPS against
	// 118k with 4, while 15-byte responses stayed within 1%.
	defaultPipelineConns       = 4
	defaultPipelineMaxInflight = 64
	pipelineReadBufferSize     = 16 << 10
	pipelineWriteBufferSize    = 4 << 10
	pipelineDialTimeout        = 3 * time.Second
	// Upstreams answer pipelined requests on a connection one at a time, so
	// a slow response delays every request queued behind it. A connection
	// still waiting after pipelineStallAfter holds a slow request, and the
	// route stops pipelining for pipelineBypassFor. The threshold sits well
	// above the few milliseconds a reader can go unscheduled on a saturated
	// gateway: at 2ms such delays started bypasses under plain load and cost
	// 18% of throughput.
	pipelineStallAfter = 20 * time.Millisecond
	pipelineBypassFor  = 5 * time.Second
	pipelineRampEvery  = 100 * time.Millisecond // 64 in flight after 600ms
)

// pipelineEpoch anchors monoNow. It starts a nanosecond in the past so that
// monoNow is never 0, which marks "unset" in bypassUntil and waitingSince.
var pipelineEpoch = time.Now().Add(-time.Nanosecond)

// monoNow is monotonic time in nanoseconds: unlike UnixNano, a wall-clock
// step cannot make a connection look stalled or hold a route in bypass.
func monoNow() int64 { return int64(time.Since(pipelineEpoch)) }

var (
	// errPipelineSaturated means the pipeline should not take the request:
	// every connection is at its in-flight limit, or a stalled connection
	// put the route in bypass. The caller falls back to the keep-alive pool.
	errPipelineSaturated = errors.New("http pipeline saturated")
	errPipelineClosed    = errors.New("http pipeline client closed")
)

// pipelineRetryError marks a request that never received a response because
// its connection failed. unsent means the request was rejected before any of
// it was written, so even a non-idempotent request may be resent.
type pipelineRetryError struct {
	cause  error
	unsent bool
}

func (e *pipelineRetryError) Error() string {
	return fmt.Sprintf("http pipeline connection failed: %v", e.cause)
}

func (e *pipelineRetryError) Unwrap() error { return e.cause }

func newPipelineClient(addr string) *pipelineClient {
	c := &pipelineClient{
		addr:           addr,
		maxConns:       defaultPipelineConns,
		maxInflight:    defaultPipelineMaxInflight,
		dialTimeout:    pipelineDialTimeout,
		stallAfter:     pipelineStallAfter,
		bypassFor:      pipelineBypassFor,
		rampEvery:      pipelineRampEvery,
		dialBackoff:    pipelineDialBackoff,
		freeCalls:      make(chan *pipeCall, pipelineFreeCalls),
		keptBodyBudget: pipelineKeptBodyBytes,
	}
	c.conns.Store(&[]*pipeConn{})
	return c
}

// setTLSConfig enables TLS for an https:// client (serverName set) using a
// copy of cfg, or the system roots when cfg is nil. ALPN is pinned to
// HTTP/1.1 because pipelining is an HTTP/1.1 mechanism. Plain http://
// clients ignore it. Existing connections keep their configuration.
func (c *pipelineClient) setTLSConfig(cfg *tls.Config) {
	if c.serverName == "" {
		return
	}
	next := &tls.Config{}
	if cfg != nil {
		next = cfg.Clone()
	}
	if next.ServerName == "" {
		next.ServerName = c.serverName
	}
	next.NextProtos = []string{"http/1.1"}
	c.tlsConfig.Store(next)
}

// Do sends req and fills resp. A zero timeout waits indefinitely. A request
// whose connection fails before the response arrives is resent once on a new
// connection only if it is idempotent or provably was never written;
// otherwise the connection error is returned, because the upstream may
// already have processed it.
func (c *pipelineClient) Do(req *fasthttp.Request, resp *fasthttp.Response, timeout time.Duration) error {
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	for attempt := 0; ; attempt++ {
		pc, limit, err := c.pick(deadline)
		if err != nil {
			return err
		}
		err = pc.roundTrip(req, resp, deadline, limit)
		var retry *pipelineRetryError
		if err == nil || attempt > 0 || !errors.As(err, &retry) || !(retry.unsent || idempotentRequest(req)) {
			return err
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return fasthttp.ErrTimeout
		}
	}
}

// pick returns the live connection with the fewest in-flight requests,
// dialing a new one while below maxConns and every connection is busy, and
// the in-flight limit the request must respect. It returns
// errPipelineSaturated, sending the request to the keep-alive pool, while
// the route is in bypass or every connection is at the limit, and starts a
// bypass when a connection is stalled on a slow response.
func (c *pipelineClient) pick(deadline time.Time) (*pipeConn, int32, error) {
	now := monoNow()
	until := c.bypassUntil.Load()
	if now < until {
		return nil, 0, errPipelineSaturated
	}
	conns := *c.conns.Load()
	best, stalled := c.scan(conns, now)
	if stalled {
		c.bypassUntil.Store(now + int64(c.bypassFor))
		return nil, 0, errPipelineSaturated
	}
	limit := c.inflightLimit(now, until)
	n := len(conns)
	if best == nil && n >= c.maxConns {
		return nil, 0, errPipelineSaturated
	}
	if best != nil && (best.inflight.Load() == 0 || n >= c.maxConns) {
		if best.inflight.Load() >= limit {
			return nil, 0, errPipelineSaturated
		}
		return best, limit, nil
	}
	// A new connection is needed. While a recent dial failure backs off,
	// fail without taking the lock, which would queue every request behind
	// one dial at a time.
	if err := c.dialBackingOff(now); err != nil {
		return orDialError(best, limit, err)
	}

	// A route should not wait behind another pipeline dial (which may
	// itself be queued for the origin). The pool can reuse idle sockets
	// or wait for a dial slot against this request's own deadline.
	if c.dialGate != nil {
		if !c.mu.TryLock() {
			return nil, 0, errPipelineSaturated
		}
	} else {
		c.mu.Lock()
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, 0, errPipelineClosed
	}
	best, n = leastLoaded(*c.conns.Load())
	if best == nil && n >= c.maxConns {
		return nil, 0, errPipelineSaturated
	}
	if best != nil && (best.inflight.Load() == 0 || n >= c.maxConns) {
		if best.inflight.Load() >= limit {
			return nil, 0, errPipelineSaturated
		}
		return best, limit, nil
	}
	if err := c.dialBackingOff(monoNow()); err != nil {
		return orDialError(best, limit, err)
	}
	conn, err := c.dialConn(deadline)
	if err != nil {
		return orDialError(best, limit, err)
	}
	pc := newPipeConn(c, conn)
	current := *c.conns.Load()
	next := make([]*pipeConn, 0, len(current)+1)
	next = append(append(next, current...), pc)
	c.conns.Store(&next)
	go pc.readLoop()
	return pc, limit, nil
}

// inflightLimit is the per-connection in-flight limit at now, for a bypass
// that ends at until: 1 when it has just ended, doubling every rampEvery,
// and maxInflight once ramped up or if the route never stalled (until 0).
func (c *pipelineClient) inflightLimit(now, until int64) int32 {
	if until == 0 || now < until || c.rampEvery <= 0 {
		return c.maxInflight
	}
	steps := (now - until) / int64(c.rampEvery)
	if steps >= 31 {
		return c.maxInflight
	}
	return min(int32(1)<<steps, c.maxInflight)
}

// scan returns the connection with the fewest in-flight requests, in one
// pass with the check whether any connection has been waiting longer than
// stallAfter for its next response, so requests queued on it would wait
// behind a slow one.
func (c *pipelineClient) scan(conns []*pipeConn, now int64) (best *pipeConn, stalled bool) {
	var bestLoad int32
	for _, pc := range conns {
		if since := pc.waitingSince.Load(); since != 0 && now-since > int64(c.stallAfter) {
			return nil, true
		}
		if pc.headerPending.Load() {
			continue
		}
		if load := pc.inflight.Load(); best == nil || load < bestLoad {
			best, bestLoad = pc, load
		}
	}
	return best, false
}

func leastLoaded(conns []*pipeConn) (*pipeConn, int) {
	var best *pipeConn
	var bestLoad int32
	for _, pc := range conns {
		if pc.headerPending.Load() {
			continue
		}
		load := pc.inflight.Load()
		if best == nil || load < bestLoad {
			best, bestLoad = pc, load
		}
	}
	return best, len(conns)
}

func (c *pipelineClient) remove(pc *pipeConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := *c.conns.Load()
	next := make([]*pipeConn, 0, len(current))
	for _, existing := range current {
		if existing != pc {
			next = append(next, existing)
		}
	}
	c.conns.Store(&next)
}

// Close closes every connection; in-flight requests fail.
func (c *pipelineClient) Close() {
	c.mu.Lock()
	c.closed = true
	conns := *c.conns.Load()
	c.conns.Store(&[]*pipeConn{})
	c.mu.Unlock()
	for _, pc := range conns {
		pc.fail(errPipelineClosed)
	}
}

type pipeConn struct {
	client        *pipelineClient
	conn          net.Conn
	inflight      atomic.Int32
	headerPending atomic.Bool // closed to new requests until framing is known; stays closed during SSE
	// waitingSince is when the reader started waiting on the network for the
	// response it is reading (monoNow), or 0 while it is not waiting.
	waitingSince atomic.Int64
	calls        chan *pipeCall // FIFO of written requests awaiting a response
	readDone     chan struct{}

	mu       sync.Mutex // guards everything below
	bw       *bufio.Writer
	out      []byte // serialized requests not yet written to conn
	spare    []byte
	flushing bool
	dead     error
}

// appendWriter lets fasthttp serialize into pipeConn.out without a syscall.
type appendWriter struct{ pc *pipeConn }

func (w appendWriter) Write(p []byte) (int, error) {
	w.pc.out = append(w.pc.out, p...)
	return len(p), nil
}

func newPipeConn(client *pipelineClient, conn net.Conn) *pipeConn {
	pc := &pipeConn{
		client:   client,
		conn:     conn,
		calls:    make(chan *pipeCall, client.maxInflight+1),
		readDone: make(chan struct{}),
		out:      make([]byte, 0, pipelineWriteBufferSize),
		spare:    make([]byte, 0, pipelineWriteBufferSize),
	}
	pc.bw = bufio.NewWriterSize(appendWriter{pc: pc}, pipelineWriteBufferSize)
	return pc
}

func (pc *pipeConn) roundTrip(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time, limit int32) error {
	call := pc.client.acquireCall()
	call.resp.SkipBody = req.Header.IsHead()
	if err := pc.send(req, call, limit); err != nil {
		pc.client.releaseCall(call)
		return err
	}
	if err := pc.wait(call, deadline); err != nil {
		return err
	}
	err := call.err
	if err == nil {
		call.resp.Header.CopyTo(&resp.Header)
		if call.stream != nil {
			resp.SetBodyStream(call.stream, -1)
			call.stream = nil // the downstream response now owns the connection
		} else {
			copyBody(resp, call.resp.Body())
		}
	}
	pc.client.releaseCall(call)
	return err
}

// send serializes req onto the connection, unless it already has limit
// requests in flight, and, unless another caller is already flushing, writes
// every pending request with as few syscalls as possible.
func (pc *pipeConn) send(req *fasthttp.Request, call *pipeCall, limit int32) error {
	pc.mu.Lock()
	if pc.dead != nil {
		err := pc.dead
		pc.mu.Unlock()
		return &pipelineRetryError{cause: err, unsent: true}
	}
	if pc.inflight.Load() >= limit || pc.headerPending.Load() {
		pc.mu.Unlock()
		return errPipelineSaturated
	}
	mark := len(pc.out)
	if err := req.Write(pc.bw); err != nil {
		pc.bw.Reset(appendWriter{pc: pc})
		pc.out = pc.out[:mark]
		pc.mu.Unlock()
		return err
	}
	_ = pc.bw.Flush() // appendWriter never fails
	if pc.client.headerGate {
		pc.headerPending.Store(true)
	}
	pc.inflight.Add(1)
	pc.calls <- call // capacity exceeds maxInflight, never blocks
	if pc.flushing {
		pc.mu.Unlock()
		return nil
	}
	pc.flushing = true
	for len(pc.out) > 0 {
		batch := pc.out
		pc.out = pc.spare[:0]
		pc.mu.Unlock()
		_, err := pc.conn.Write(batch)
		pc.mu.Lock()
		pc.spare = batch[:0]
		if err != nil {
			pc.flushing = false
			pc.mu.Unlock()
			// The reader observes the closed conn and fails queued calls,
			// including this one, as retryable.
			pc.fail(err)
			return nil
		}
	}
	pc.flushing = false
	pc.mu.Unlock()
	return nil
}

func (pc *pipeConn) wait(call *pipeCall, deadline time.Time) error {
	if deadline.IsZero() {
		<-call.done
		return nil
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		remaining = time.Nanosecond
	}
	if call.timer == nil {
		call.timer = time.NewTimer(remaining)
	} else {
		call.timer.Reset(remaining)
	}
	select {
	case <-call.done:
		call.timer.Stop()
		return nil
	case <-call.timer.C:
	}
	if call.state.CompareAndSwap(pipeCallPending, pipeCallAbandoned) {
		// Responses are ordered, so everything queued behind this request is
		// stuck too; drop the connection and let those requests retry.
		pc.fail(fasthttp.ErrTimeout)
		return fasthttp.ErrTimeout
	}
	<-call.done
	return nil
}

func (pc *pipeConn) readLoop() {
	defer close(pc.readDone)
	br := bufio.NewReaderSize(pc.conn, pipelineReadBufferSize)
	var err error
	for err == nil {
		// A nil call is the wake-up sentinel that fail sends to an idle reader.
		call := <-pc.calls
		if call == nil {
			err = errPipelineClosed
			break
		}
		// A response already in the buffer cannot stall; timing only reads
		// that may block keeps pipelined bursts off the clock.
		timed := br.Buffered() == 0
		if timed {
			pc.waitingSince.Store(monoNow())
		}
		// Keep the buffered reader when handing off an event stream: its
		// first event may already be buffered with the response headers.
		readErr := readResponseHeader(&call.resp, br)
		openEarly := false
		if readErr == nil {
			h := &call.resp.Header
			hasBody := !call.resp.SkipBody && bodyAllowedForStatus(h.StatusCode())
			length := h.ContentLength()
			if pc.client.headerGate && hasBody && length != 0 && isHTTPEventStream(h.ContentType()) {
				pc.waitingSince.Store(0)
				// No later request can be queued: this header never opened
				// the gate. Transfer sole read ownership and keep the slot
				// counted until the downstream response releases it.
				call.stream = newPipelineStreamBody(pc, br, length)
				call.complete(nil)
				return
			}
			openEarly = pc.client.headerGate && !h.ConnectionClose() && (!hasBody || length >= 0)
			if openEarly {
				pc.headerPending.Store(false)
			}
			readErr = readResponseBody(&call.resp, br)
		}
		if timed {
			pc.waitingSince.Store(0)
		}
		if readErr == nil {
			readErr = checkBodyComplete(&call.resp, call.resp.SkipBody)
		}
		pc.inflight.Add(-1)
		if readErr != nil {
			err = readErr
			call.complete(&pipelineRetryError{cause: readErr})
			break
		}
		closeAfter := call.resp.ConnectionClose()
		// Unknown-length ordinary bodies keep their gate until EOF.
		// Do not reopen an early gate: it may now belong to the next call.
		if pc.client.headerGate && !openEarly && !closeAfter {
			pc.headerPending.Store(false)
		}
		call.complete(nil)
		if closeAfter {
			err = errors.New("upstream closed pipelined connection")
		}
	}
	pc.fail(err)
	// fail marked the conn dead under mu, so no further calls are queued.
	for {
		select {
		case call := <-pc.calls:
			if call == nil {
				continue
			}
			pc.inflight.Add(-1)
			call.complete(&pipelineRetryError{cause: err})
		default:
			return
		}
	}
}

// fail marks the connection dead and closes it; the reader drains the queue.
func (pc *pipeConn) fail(err error) {
	pc.mu.Lock()
	if pc.dead != nil {
		pc.mu.Unlock()
		return
	}
	pc.dead = err
	pc.mu.Unlock()
	pc.client.remove(pc)
	_ = pc.conn.Close()
	// Wake a reader parked on an empty queue.
	select {
	case pc.calls <- nil:
	default:
	}
}

// pipelineable reports whether a request can be pipelined. The server has
// already buffered the whole request body and hop headers such as Upgrade
// are stripped before forwarding. CONNECT tunnels and requests waiting for
// a 100 Continue interim response use the regular pool instead.
func pipelineable(req *fasthttp.Request) bool {
	h := &req.Header
	return !h.IsConnect() && len(h.Peek(fasthttp.HeaderExpect)) == 0
}

// idempotentRequest reports whether a request is safe to resend after its
// connection failed mid-flight. PUT and DELETE are idempotent by the HTTP
// spec but are treated as unsafe because many APIs do not implement them
// idempotently; a GET with a body is treated as unsafe for the same reason.
func idempotentRequest(req *fasthttp.Request) bool {
	h := &req.Header
	// Body would read a streamed body whole; one is never resent anyway.
	return !req.IsBodyStream() && (h.IsGet() || h.IsHead() || h.IsOptions()) && len(req.Body()) == 0
}
