package gateway

import (
	"bufio"
	"errors"
	"io"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/valyala/fasthttp"
)

const (
	// pipelineFreeCalls bounds the finished calls a client keeps for reuse:
	// one per request it can have in flight (defaultPipelineConns times
	// defaultPipelineMaxInflight), so a busy route reuses every call.
	pipelineFreeCalls = defaultPipelineConns * defaultPipelineMaxInflight
	// pipelineMaxKeptBody is the largest body buffer a kept call holds on
	// to, and pipelineKeptBodyBytes the total an idle route keeps: enough
	// for 128 64 KiB buffers. Doubling it to cover all 256 calls removed
	// the remaining 4 KiB per request of allocation at 256 client
	// connections but did not raise throughput.
	pipelineMaxKeptBody   = 256 << 10
	pipelineKeptBodyBytes = 8 << 20
)

const (
	pipeCallPending int32 = iota
	pipeCallDone
	pipeCallAbandoned
)

// pipeCall is one pipelined request awaiting its response. resp keeps its
// body buffer between uses: readResponse reads into it and roundTrip copies
// the body out.
type pipeCall struct {
	client *pipelineClient
	resp   fasthttp.Response
	done   chan struct{}
	timer  *time.Timer
	state  atomic.Int32
	err    error
	stream *streamBody // only set when an HTTP response takes ownership of a pipeline connection
}

func (c *pipelineClient) acquireCall() *pipeCall {
	var call *pipeCall
	select {
	case call = <-c.freeCalls:
		c.keptBodyBytes.Add(-int64(cap(call.resp.Body())))
	default:
		call = &pipeCall{client: c, done: make(chan struct{}, 1)}
	}
	call.state.Store(pipeCallPending)
	return call
}

// releaseCall keeps call for reuse, or drops it when enough calls are kept.
// A kept call keeps its body buffer unless the buffer is larger than
// pipelineMaxKeptBody or would take the kept total past keptBodyBudget.
func (c *pipelineClient) releaseCall(call *pipeCall) {
	if call.stream != nil {
		_ = call.stream.Close() // the waiting caller timed out before handoff
		call.stream = nil
	}
	call.resp.Header.Reset()
	call.resp.SkipBody = false
	call.err = nil
	size := int64(cap(call.resp.Body()))
	if size > pipelineMaxKeptBody || c.keptBodyBytes.Add(size) > c.keptBodyBudget {
		if size <= pipelineMaxKeptBody {
			c.keptBodyBytes.Add(-size)
		}
		call.resp.SwapBody(nil)
		size = 0
	}
	select {
	case c.freeCalls <- call:
	default:
		c.keptBodyBytes.Add(-size)
	}
}

// complete hands the result to the waiting caller, or recycles the call when
// the caller already gave up on it.
func (call *pipeCall) complete(err error) {
	call.err = err
	if call.state.CompareAndSwap(pipeCallPending, pipeCallDone) {
		call.done <- struct{}{}
		return
	}
	call.client.releaseCall(call)
}

// readResponse reads one response from br into resp, reusing resp's body
// buffer. It does what fasthttp's Response.Read does, except that
// Response.Read first hands the body buffer back to fasthttp's pool, and
// that a connection reset fails a body with a length or chunked framing
// (Response.Read returns the partial body with no error). A reset still
// ends a body delimited by the connection closing.
func readResponse(resp *fasthttp.Response, br *bufio.Reader) error {
	if err := readResponseHeader(resp, br); err != nil {
		return err
	}
	return readResponseBody(resp, br)
}

func readResponseHeader(resp *fasthttp.Response, br *bufio.Reader) error {
	// Empty the body but keep its buffer: a response without a body must
	// not carry the previous response's bytes.
	resp.SwapBody(resp.SwapBody(nil)[:0])
	_, err := readFinalHeader(&resp.Header, br)
	return err
}

func readResponseBody(resp *fasthttp.Response, br *bufio.Reader) error {
	if resp.SkipBody || !bodyAllowedForStatus(resp.Header.StatusCode()) {
		// No body, so no trailer either, even if the header says chunked:
		// reading one would consume the next pipelined response.
		return nil
	}
	closeDelimited := resp.Header.ContentLength() == -2
	if err := resp.ReadBody(br, 0); err != nil {
		if closeDelimited && errors.Is(err, syscall.ECONNRESET) {
			return nil
		}
		return err
	}
	if resp.Header.ContentLength() == -1 {
		// A chunked body may end with trailer fields.
		if err := resp.Header.ReadTrailer(br); err != nil && err != io.EOF {
			return err
		}
	}
	return nil
}

// bodyAllowedForStatus reports whether a response with this status may have
// a body: not 1xx, 204 or 304. Like fasthttp, it reads a body for an invalid
// status below 100, so the body is not parsed as the next response.
func bodyAllowedForStatus(status int) bool {
	informational := status >= 100 && status < 200
	return !informational && status != fasthttp.StatusNoContent && status != fasthttp.StatusNotModified
}

// copyBody replaces resp's body with a copy of body, reusing resp's buffer.
// A server's response keeps its buffer from one request on a client
// connection to the next, so steady-state copies allocate nothing.
func copyBody(resp *fasthttp.Response, body []byte) {
	dst := resp.SwapBody(nil)
	resp.SwapBody(append(dst[:0], body...))
}

// errUnexpectedSwitch is a 101 Switching Protocols the gateway never asked
// for: it strips Upgrade from requests, so the connection is unusable.
var errUnexpectedSwitch = errors.New("http upstream switched protocols unasked")

// readFinalHeader reads response headers, skipping interim 1xx responses
// (100 Continue, 102 Processing, 103 Early Hints): treating one as final
// would leave the real response unread on the connection, to be taken as
// the answer to the next request. interim reports that one was skipped.
func readFinalHeader(h *fasthttp.ResponseHeader, br *bufio.Reader) (interim bool, err error) {
	for {
		if err := h.Read(br); err != nil {
			return interim, err
		}
		status := h.StatusCode()
		if status == fasthttp.StatusSwitchingProtocols {
			return interim, errUnexpectedSwitch
		}
		if status >= 200 || status < 100 {
			return interim, nil
		}
		interim = true
	}
}
