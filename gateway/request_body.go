package gateway

import (
	"bytes"
	"errors"
	"io"
	"net"
	"reflect"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

// The gateway reads request bodies as streams (fasthttp StreamRequestBody),
// so HTTP routes can forward large uploads without holding them in memory.
// serveRequestBody wraps the fasthttp handler, below Fiber, so it sees every
// request, including those Fiber answers without running any middleware. It
// reads each body whole, as fasthttp did without streaming, unless the
// route Fiber will run is an HTTP route and the body is large, and it makes
// sure no unread remainder of a body is ever parsed as the next request.

const (
	// An unread streamed body, up to the body limit, is read and
	// discarded, so the client can finish sending and read the response,
	// and the connection stays in step. Like nginx's lingering_timeout and
	// lingering_time, each read may wait requestBodyDrainWait and all of
	// them requestBodyDrainFor; then the connection is closed.
	requestBodyDrainWait = 5 * time.Second
	requestBodyDrainFor  = 30 * time.Second
	requestBodyKey       = "svcforge.requestBody"
)

var (
	errRequestBodyTooLarge = errors.New("request body larger than the body limit")
	// errClientBody is a request body the client stopped sending, or sent
	// malformed, while it was forwarded.
	errClientBody = errors.New("reading the request body from the client failed")
)

// requestBody is a request body streamed to an HTTP upstream. It enforces
// the body limit and its Content-Length, and the idle timeout on reads from
// the client and writes to the upstream, and records whether the body was
// read to its end.
type requestBody struct {
	stream     io.Reader
	clientConn net.Conn
	limit      int
	length     int // Content-Length, or -1 for chunked
	idle       time.Duration
	// upstream is the connection the body is written to, set by the
	// stream client while it writes.
	upstream net.Conn
	read     int
	eof      bool
	err      error // errRequestBodyTooLarge or errClientBody, once failed
	// drainUntil, when set, ends discarding an unread body.
	drainUntil time.Time
}

func (b *requestBody) Read(p []byte) (int, error) {
	if b.eof {
		return 0, io.EOF
	}
	if b.err != nil {
		return 0, b.err
	}
	if room := b.limit - b.read + 1; len(p) > room {
		p = p[:room]
	}
	now := time.Now()
	if !b.drainUntil.IsZero() && now.After(b.drainUntil) {
		b.err = errClientBody
		return 0, b.err
	}
	if b.idle > 0 {
		_ = b.clientConn.SetReadDeadline(now.Add(b.idle))
		if b.upstream != nil {
			// fasthttp writes what Read returned before reading again.
			_ = b.upstream.SetWriteDeadline(now.Add(b.idle))
		}
	}
	n, err := b.stream.Read(p)
	b.read += n
	switch {
	case b.read > b.limit:
		b.err = errRequestBodyTooLarge
		return n, b.err
	case err == io.EOF && b.length >= 0 && b.read < b.length:
		// fasthttp reports a client that closed mid-body as a clean end.
		b.err = errClientBody
		return n, b.err
	case err == io.EOF:
		b.eof = true
	case err != nil:
		b.err = errClientBody
		return n, errors.Join(errClientBody, err)
	}
	return n, err
}

var requestCopyBufs = sync.Pool{New: func() any {
	buf := make([]byte, 64<<10)
	return &buf
}}

// WriteTo copies the body to w through a large pooled buffer, instead of
// net.TCPConn.ReadFrom allocating 32 KiB per request.
func (b *requestBody) WriteTo(w io.Writer) (int64, error) {
	buf := requestCopyBufs.Get().(*[]byte)
	defer requestCopyBufs.Put(buf)
	var total int64
	for {
		n, err := b.Read(*buf)
		if n > 0 {
			written, werr := w.Write((*buf)[:n])
			total += int64(written)
			if werr != nil {
				return total, werr
			}
		}
		if err == io.EOF {
			return total, nil
		}
		if err != nil {
			return total, err
		}
	}
}

// requestBodyOf returns the streamed request body an HTTP route should
// forward, or nil when the body was read whole.
func requestBodyOf(c *fiber.Ctx) *requestBody {
	b, _ := c.Locals(requestBodyKey).(*requestBody)
	return b
}

// httpRouteEntry starts the handler chain of every HTTP route, which marks
// the route as one that streams request bodies; see bodyEndpoints.
func httpRouteEntry(c *fiber.Ctx) error { return c.Next() }

// bodyEndpoint is a route that ends Fiber's handler chain, in routing order.
type bodyEndpoint struct {
	path string
	http bool // starts with httpRouteEntry
}

// indexBodyEndpoints records, per method, the routes Fiber matches requests
// against, in the order it tries them. Routes registered later can only
// match requests no earlier route matches, which are read whole.
func (g *Gateway) indexBodyEndpoints() {
	entry := reflect.ValueOf(httpRouteEntry).Pointer()
	endpoints := map[string][]bodyEndpoint{}
	for _, route := range g.app.GetRoutes(true) {
		isHTTP := len(route.Handlers) > 0 && reflect.ValueOf(route.Handlers[0]).Pointer() == entry
		endpoints[route.Method] = append(endpoints[route.Method], bodyEndpoint{path: route.Path, http: isHTTP})
	}
	g.bodyEndpoints = endpoints
}

// streamsRequestBody reports whether the body is left as a stream for an
// HTTP route: it is larger than streamBufferLimit, or of unknown length,
// and the first route Fiber matches is an HTTP route.
func (g *Gateway) streamsRequestBody(ctx *fasthttp.RequestCtx) bool {
	if length := ctx.Request.Header.ContentLength(); length >= 0 && length <= streamBufferLimit {
		return false
	}
	cfg := g.app.Config()
	path := ctx.URI().PathOriginal()
	if cfg.UnescapePath {
		path = fasthttp.AppendUnquotedArg(nil, path)
	}
	if !cfg.CaseSensitive {
		path = bytes.ToLower(path)
	}
	if !cfg.StrictRouting && len(path) > 1 {
		if trimmed := bytes.TrimRight(path, "/"); len(trimmed) > 0 {
			path = trimmed
		} else {
			path = []byte("/")
		}
	}
	detection := string(path)
	for _, route := range g.bodyEndpoints[string(ctx.Method())] {
		if fiber.RoutePatternMatch(detection, route.path, cfg) {
			return route.http
		}
	}
	return false
}

// serveRequestBody wraps the server's handler; see the comment at the top.
func (g *Gateway) serveRequestBody(next fasthttp.RequestHandler) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		req := &ctx.Request
		if !req.IsBodyStream() {
			next(ctx)
			return
		}
		limit := g.app.Config().BodyLimit
		length := req.Header.ContentLength()
		if length > limit {
			rejectRequestBody(ctx, fasthttp.StatusRequestEntityTooLarge)
			return
		}
		if !g.streamsRequestBody(ctx) {
			if status := readRequestBody(req, limit); status != 0 {
				rejectRequestBody(ctx, status)
				return
			}
			next(ctx)
			return
		}
		body := &requestBody{stream: req.BodyStream(), clientConn: ctx.Conn(), limit: limit, length: length}
		ctx.SetUserValue(requestBodyKey, body)
		next(ctx)
		finishRequestBody(ctx, body)
	}
}

func rejectRequestBody(ctx *fasthttp.RequestCtx, status int) {
	ctx.Error(fasthttp.StatusMessage(status), status)
	ctx.SetConnectionClose()
}

// readRequestBody reads the body whole, as fasthttp does without streaming,
// and returns the status to reject it with, or 0.
func readRequestBody(req *fasthttp.Request, limit int) int {
	if length := req.Header.ContentLength(); length >= 0 {
		// Body returns what it read, short or replaced by the error text
		// when the client failed mid-body; only a body of exactly
		// Content-Length bytes is complete.
		if len(req.Body()) != length {
			return fasthttp.StatusBadRequest
		}
		return 0
	}
	body, err := io.ReadAll(io.LimitReader(req.BodyStream(), int64(limit)+1))
	if err != nil {
		return fasthttp.StatusBadRequest
	}
	if len(body) > limit {
		return fasthttp.StatusRequestEntityTooLarge
	}
	req.SetBodyRaw(body)
	req.Header.SetContentLength(len(body))
	return 0
}

// finishRequestBody discards what is left of a streamed body that was not
// read to its end, or closes the connection when it cannot: fasthttp would
// otherwise parse the remaining bytes as the next request.
func finishRequestBody(ctx *fasthttp.RequestCtx, body *requestBody) {
	defer func() { _ = body.clientConn.SetReadDeadline(time.Time{}) }()
	// The upstream connection may already serve another request.
	body.upstream = nil
	if body.eof {
		return
	}
	if ctx.Request.BodyStream() != body.stream {
		// Something else read or replaced the stream (fasthttp returns it
		// to a pool once read through Body); its state is unknown.
		ctx.SetConnectionClose()
		return
	}
	if body.err == nil {
		body.idle = requestBodyDrainWait
		body.drainUntil = time.Now().Add(requestBodyDrainFor)
		if _, err := io.Copy(io.Discard, body); err == nil && body.eof {
			return
		}
	}
	ctx.SetConnectionClose()
}
