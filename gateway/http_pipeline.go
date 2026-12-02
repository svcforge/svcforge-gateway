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
	dialTimeout time.Duration
	// serverName is the TLS server name for https:// upstreams; empty for
	// plain http://.
	serverName string

	mu        sync.Mutex // serializes dials and conn list updates
	tlsConfig *tls.Config
	conns     atomic.Pointer[[]*pipeConn]
	closed    bool
}

const (
	defaultPipelineConns       = 2
	defaultPipelineMaxInflight = 64
	pipelineReadBufferSize     = 16 << 10
	pipelineWriteBufferSize    = 4 << 10
	pipelineDialTimeout        = 3 * time.Second
)

var (
	// errPipelineSaturated means every connection is at its in-flight limit;
	// the caller should fall back to a non-pipelined client.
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
		addr:        addr,
		maxConns:    defaultPipelineConns,
		maxInflight: defaultPipelineMaxInflight,
		dialTimeout: pipelineDialTimeout,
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
	c.mu.Lock()
	c.tlsConfig = next
	c.mu.Unlock()
}

// dial opens a new upstream connection; callers hold c.mu.
func (c *pipelineClient) dial() (net.Conn, error) {
	dialer := &net.Dialer{Timeout: c.dialTimeout}
	if c.tlsConfig == nil {
		return dialer.Dial("tcp", c.addr)
	}
	return tls.DialWithDialer(dialer, "tcp", c.addr, c.tlsConfig)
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
		pc, err := c.pick()
		if err != nil {
			return err
		}
		err = pc.roundTrip(req, resp, deadline)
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
// dialing a new one while below maxConns and every connection is busy.
func (c *pipelineClient) pick() (*pipeConn, error) {
	best, n := leastLoaded(*c.conns.Load())
	if best != nil && (best.inflight.Load() == 0 || n >= c.maxConns) {
		if best.inflight.Load() >= c.maxInflight {
			return nil, errPipelineSaturated
		}
		return best, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errPipelineClosed
	}
	best, n = leastLoaded(*c.conns.Load())
	if best != nil && (best.inflight.Load() == 0 || n >= c.maxConns) {
		if best.inflight.Load() >= c.maxInflight {
			return nil, errPipelineSaturated
		}
		return best, nil
	}
	conn, err := c.dial()
	if err != nil {
		if best != nil && best.inflight.Load() < c.maxInflight {
			return best, nil
		}
		return nil, err
	}
	pc := newPipeConn(c, conn)
	current := *c.conns.Load()
	next := make([]*pipeConn, 0, len(current)+1)
	next = append(append(next, current...), pc)
	c.conns.Store(&next)
	go pc.readLoop()
	return pc, nil
}

func leastLoaded(conns []*pipeConn) (*pipeConn, int) {
	var best *pipeConn
	var bestLoad int32
	for _, pc := range conns {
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
	client   *pipelineClient
	conn     net.Conn
	inflight atomic.Int32
	calls    chan *pipeCall // FIFO of written requests awaiting a response
	readDone chan struct{}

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

func (pc *pipeConn) roundTrip(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	call := acquirePipeCall()
	call.resp.SkipBody = req.Header.IsHead()
	if err := pc.send(req, call); err != nil {
		releasePipeCall(call)
		return err
	}
	if err := pc.wait(call, deadline); err != nil {
		return err
	}
	err := call.err
	if err == nil {
		call.resp.Header.CopyTo(&resp.Header)
		body := call.resp.SwapBody(resp.SwapBody(nil))
		resp.SwapBody(body)
	}
	releasePipeCall(call)
	return err
}

// send serializes req onto the connection and, unless another caller is
// already flushing, writes every pending request with as few syscalls as
// possible.
func (pc *pipeConn) send(req *fasthttp.Request, call *pipeCall) error {
	pc.mu.Lock()
	if pc.dead != nil {
		err := pc.dead
		pc.mu.Unlock()
		return &pipelineRetryError{cause: err, unsent: true}
	}
	if pc.inflight.Load() >= pc.client.maxInflight {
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
		readErr := call.resp.Read(br)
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

const (
	pipeCallPending int32 = iota
	pipeCallDone
	pipeCallAbandoned
)

type pipeCall struct {
	resp  fasthttp.Response
	done  chan struct{}
	timer *time.Timer
	state atomic.Int32
	err   error
}

var pipeCallPool = sync.Pool{New: func() any {
	return &pipeCall{done: make(chan struct{}, 1)}
}}

func acquirePipeCall() *pipeCall {
	call := pipeCallPool.Get().(*pipeCall)
	call.state.Store(pipeCallPending)
	return call
}

func releasePipeCall(call *pipeCall) {
	call.resp.Reset()
	call.err = nil
	pipeCallPool.Put(call)
}

// complete hands the result to the waiting caller, or recycles the call when
// the caller already gave up on it.
func (call *pipeCall) complete(err error) {
	call.err = err
	if call.state.CompareAndSwap(pipeCallPending, pipeCallDone) {
		call.done <- struct{}{}
		return
	}
	releasePipeCall(call)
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
	return (h.IsGet() || h.IsHead() || h.IsOptions()) && len(req.Body()) == 0
}
