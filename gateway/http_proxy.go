package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/svcforge/service-forge/core/config"
	sferrors "github.com/svcforge/service-forge/core/errors"
	"github.com/valyala/fasthttp"
)

// HTTP routes are configured with an http:// or https:// target and no RPC.
// They forward the original request and response without the gRPC JSON
// envelope. Idempotent bodyless requests are pipelined over a few shared
// upstream connections; other requests use the regular connection pool.
type httpRoute struct {
	cfg      config.GatewayRouteConfig
	target   *url.URL
	pipeline *pipelineClient
	// stream carries requests in streaming mode (large responses), and
	// uploads requests with streamed bodies, which can hold a connection
	// for as long as the client takes to send.
	stream   *streamClient
	uploads  *streamClient
	overflow *streamClient // shared by routes with the same upstream origin
	// uriPrefix is scheme://host/basePath, precomputed for the hot path.
	uriPrefix string
}

type httpProxy struct {
	fallbacks map[string]*streamClient // per-origin ordinary keep-alive pools
	dialGates map[string]upstreamDialGate
	pipelines []*pipelineClient
	// streams holds each route's stream client, for close and tests.
	streams []*streamClient
}

const (
	// pooledMaxConnsPerHost caps keep-alive pool connections per upstream
	// host. A slow upstream sends every request to the pool, so this caps
	// concurrency to it: at fasthttp's default of 512, 1024 clients against
	// a 50ms upstream got half the throughput of gateways that forward all
	// of them at once.
	pooledMaxConnsPerHost = 1024
	// pooledConnWaitTimeout bounds how long a request waits for a pooled
	// upstream connection once pooledMaxConnsPerHost is reached. A route
	// timeout shorter than this ends the wait first and answers 504. Without
	// a wait, fasthttp fails the request at once with ErrNoFreeConns, which
	// surfaced as 503s at 1024 client connections.
	pooledConnWaitTimeout = 30 * time.Second
)

// errTruncatedBody reports an upstream response whose body ended before its
// Content-Length.
var errTruncatedBody = errors.New("http upstream body shorter than Content-Length")

// checkBodyComplete rejects a response whose body is shorter than its
// Content-Length. fasthttp's response reader treats a connection reset while
// reading the body as the end of the body and returns no error, which would
// forward a cut-off body as a successful response. skipBody is true for
// responses to HEAD requests, which carry a Content-Length but no body.
func checkBodyComplete(resp *fasthttp.Response, skipBody bool) error {
	status := resp.StatusCode()
	if skipBody || status < 200 || status == fasthttp.StatusNoContent || status == fasthttp.StatusNotModified {
		return nil
	}
	if want := resp.Header.ContentLength(); want >= 0 && len(resp.Body()) < want {
		return errTruncatedBody
	}
	return nil
}

func newHTTPProxy() *httpProxy {
	return &httpProxy{fallbacks: make(map[string]*streamClient), dialGates: make(map[string]upstreamDialGate)}
}

// setTLSConfig sets the client TLS configuration for https:// upstreams on
// both the pipelined and pooled paths. It applies to connections dialed
// afterwards; nil uses the system roots.
func (p *httpProxy) setTLSConfig(cfg *tls.Config) {
	for _, pipeline := range p.pipelines {
		pipeline.setTLSConfig(cfg)
	}
}

func (p *httpProxy) close() {
	for _, pool := range p.fallbacks {
		pool.Close()
	}
	for _, pipeline := range p.pipelines {
		pipeline.Close()
	}
	for _, stream := range p.streams {
		stream.Close()
	}
}

func newHTTPRoute(cfg config.GatewayRouteConfig) (*httpRoute, error) {
	if strings.TrimSpace(cfg.Path) == "" {
		return nil, fmt.Errorf("gateway route path is required")
	}
	if cfg.Service != "" || cfg.PoolSize != 0 || cfg.LoadBalance != "" || cfg.Retry != nil || cfg.CircuitBreaker != nil || len(cfg.ForwardClaims) != 0 {
		return nil, fmt.Errorf("gateway HTTP route %s uses a gRPC-only option", routeLabel(cfg))
	}
	target, err := url.Parse(strings.TrimSpace(cfg.Target))
	if err != nil || target == nil || !isHTTPScheme(target.Scheme) || target.Host == "" || target.User != nil || target.Fragment != "" || target.RawQuery != "" {
		return nil, fmt.Errorf("gateway HTTP route %s requires an http:// or https:// target without credentials, query or fragment", routeLabel(cfg))
	}
	if cfg.Method == "" {
		cfg.Method = fiber.MethodGet
	}
	addr := target.Host
	if target.Port() == "" {
		port := "80"
		if target.Scheme == "https" {
			port = "443"
		}
		addr = net.JoinHostPort(target.Hostname(), port)
	}
	route := &httpRoute{cfg: cfg, target: target, pipeline: newPipelineClient(addr)}
	route.pipeline.headerGate = true
	if target.Scheme == "https" {
		route.pipeline.serverName = target.Hostname()
		route.pipeline.setTLSConfig(nil)
	}
	// The stream client dials through the pipeline client, so both share
	// its TLS configuration.
	route.stream = newStreamClient(route.pipeline.dial)
	route.uploads = newStreamClient(route.pipeline.dial)
	route.uriPrefix = target.Scheme + "://" + target.Host + strings.TrimSuffix(target.EscapedPath(), "/")
	return route, nil
}

func isHTTPScheme(scheme string) bool {
	return scheme == "http" || scheme == "https"
}

func (g *Gateway) mountHTTPRoute(cfg *config.Config, routeCfg config.GatewayRouteConfig, proxy *httpProxy) error {
	route, err := newHTTPRoute(routeCfg)
	if err != nil {
		return err
	}
	origin := route.target.Scheme + "://" + strings.ToLower(route.target.Host)
	dialOrigin := route.target.Scheme + "://" + strings.ToLower(route.pipeline.addr)
	gate := proxy.dialGates[dialOrigin]
	if gate == nil {
		gate = make(upstreamDialGate, upstreamMaxConcurrentDials)
		proxy.dialGates[dialOrigin] = gate
	}
	route.pipeline.dialGate = gate
	route.overflow = proxy.fallbacks[origin]
	if route.overflow == nil {
		route.overflow = newStreamClient(route.pipeline.dial)
		// Only the ordinary overflow pool starts small. Upload and
		// warmed download pools can carry long-lived bodies immediately.
		initial, wait := 64, 3*time.Millisecond
		if route.target.Scheme == "https" {
			initial, wait = 128, 12*time.Millisecond
		}
		route.overflow.initialConns = initial
		route.overflow.softConns = initial
		route.overflow.growAfter = wait
		proxy.fallbacks[origin] = route.overflow
	}
	proxy.pipelines = append(proxy.pipelines, route.pipeline)
	proxy.streams = append(proxy.streams, route.stream, route.uploads)
	g.registerPluginSkip(route.cfg)
	handlers, err := g.buildRoutePlugins(cfg, route.cfg)
	if err != nil {
		return err
	}
	// httpRouteEntry first: it marks the route as streaming request bodies.
	handlers = append([]fiber.Handler{httpRouteEntry}, handlers...)
	handlers = append(handlers, g.Handle(func(_ context.Context, c *fiber.Ctx) (any, error) {
		return proxy.Invoke(c, route)
	}))
	method := strings.ToUpper(route.cfg.Method)
	if method == "*" {
		g.app.All(route.cfg.Path, handlers...)
	} else {
		g.app.Add(method, route.cfg.Path, handlers...)
	}
	if g.logger != nil {
		g.logger.Info("mounted http proxy route", "method", method, "path", route.cfg.Path, "target", route.target.String())
	}
	return nil
}

func (p *httpProxy) Invoke(c *fiber.Ctx, route *httpRoute) (any, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	c.Request().CopyTo(req)
	uri := c.Context().URI()
	buf := uriBufPool.Get().(*[]byte)
	upstreamURI := append((*buf)[:0], route.uriPrefix...)
	if path := uri.PathOriginal(); len(path) > 0 {
		upstreamURI = append(upstreamURI, path...)
	} else {
		upstreamURI = append(upstreamURI, '/')
	}
	if query := uri.QueryString(); len(query) > 0 {
		upstreamURI = append(append(upstreamURI, '?'), query...)
	}
	req.SetRequestURIBytes(upstreamURI)
	// Forward the path byte-for-byte (e.g. keep %2F encoded).
	req.URI().DisablePathNormalizing = true
	*buf = upstreamURI
	uriBufPool.Put(buf)
	req.SetHost(route.target.Host)
	req.Header.Set("X-Forwarded-For", c.IP())
	req.Header.SetBytesV("X-Forwarded-Host", c.Context().Host())
	req.Header.SetBytesV("X-Forwarded-Proto", uri.Scheme())
	stripRequestHopHeaders(&req.Header)

	// Requests that wait for 100 Continue, and overflow when every pipelined
	// connection is full, use the keep-alive pool; everything else is
	// pipelined. The pipeline writes straight into the client response,
	// avoiding a second header copy; it only touches it on success.
	requestID := strings.Clone(c.GetRespHeader(fiber.HeaderXRequestID))
	if upload := requestBodyOf(c); upload != nil {
		// A large or chunked body: forward it as it arrives, on a
		// connection of its own.
		upload.idle = route.uploads.idleTimeout
		req.SetBodyStream(upload, c.Request().Header.ContentLength())
		return p.invokeStream(c, route, route.uploads, req, resp, requestID)
	}
	if pipelineable(req) && route.stream.active(monoNow()) {
		return p.invokeStream(c, route, route.stream, req, resp, requestID)
	}
	err := errPipelineSaturated
	if pipelineable(req) {
		if err = route.pipeline.Do(req, c.Response(), route.cfg.Timeout); err == nil {
			response := c.Response()
			stripResponseHopHeaders(&response.Header)
			if body, ok := response.BodyStream().(*streamBody); ok {
				if !c.Request().Header.IsHTTP11() {
					_ = response.CloseBodyStream()
					response.Header.Reset()
					return nil, httpEventStreamVersionError()
				}
				prepareHTTPEventStream(c, body)
			} else {
				route.stream.noteBody(len(response.Body()))
			}
			if requestID != "" {
				c.Set(fiber.HeaderXRequestID, requestID)
			}
			return handledResponse{}, nil
		}
	}
	if errors.Is(err, errPipelineSaturated) {
		return p.invokeStream(c, route, route.overflow, req, resp, requestID)
	}
	return nil, upstreamError(err)
}

// invokeStream forwards a request on a route in streaming mode. A large
// response body streams to the client after the handler returns; a small
// one is forwarded like a pooled response.
func (p *httpProxy) invokeStream(c *fiber.Ctx, route *httpRoute, client *streamClient, req *fasthttp.Request, resp *fasthttp.Response, requestID string) (any, error) {
	result, err := client.Do(req, resp, route.cfg.Timeout)
	if err != nil {
		return nil, uploadError(c, err)
	}
	if result.eventStream && !c.Request().Header.IsHTTP11() {
		_ = result.body.Close()
		return nil, httpEventStreamVersionError()
	}
	stripResponseHopHeaders(&resp.Header)
	resp.Header.CopyTo(&c.Response().Header)
	if result.body != nil && result.length < 0 && !c.Request().Header.IsHTTP11() {
		// HTTP/1.0 clients cannot take a chunked body, the only framing
		// for a stream of unknown length: read it whole instead.
		err = result.body.readAll(resp)
		result.body.Close()
		if err != nil {
			return nil, upstreamError(err)
		}
		result.body = nil
	}
	if result.body != nil {
		if result.eventStream {
			prepareHTTPEventStream(c, result.body)
		} else {
			route.stream.noteBody(-1)
		}
		result.body.clientConn = c.Context().Conn()
		// fasthttp closes the body once written, or when the response is
		// discarded, which releases the upstream connection.
		c.Context().SetBodyStream(result.body, result.length)
	} else {
		resp.SwapBody(c.Response().SwapBody(resp.SwapBody(nil))[:0])
	}
	if requestID != "" {
		c.Set(fiber.HeaderXRequestID, requestID)
	}
	return handledResponse{}, nil
}

const httpEventStream = "text/event-stream"

func isHTTPEventStream(contentType []byte) bool {
	mediaType, _, _ := bytes.Cut(contentType, []byte(";"))
	return bytes.EqualFold(bytes.TrimSpace(mediaType), []byte(httpEventStream))
}

func prepareHTTPEventStream(c *fiber.Ctx, body *streamBody) {
	body.clientConn = c.Context().Conn()
	body.peerWatch = watchSSEPeer(body.clientConn, body.sc.conn)
	c.Response().ImmediateHeaderFlush = true
	c.Set("X-Accel-Buffering", "no")
}

func httpEventStreamVersionError() error {
	return withHTTPStatus(sferrors.New(sferrors.CodeInvalidArgument, "SSE proxy requires HTTP/1.1"), fiber.StatusHTTPVersionNotSupported)
}

// uploadError maps a failed request whose body was streamed: an upload over
// the body limit answers 413, one the client stopped sending 408 (400 when
// malformed), both closing the connection. Other failures are upstream
// errors.
func uploadError(c *fiber.Ctx, err error) error {
	upload := requestBodyOf(c)
	if upload == nil || upload.err == nil {
		return upstreamError(err)
	}
	c.Context().SetConnectionClose()
	switch {
	case errors.Is(upload.err, errRequestBodyTooLarge):
		return withHTTPStatus(sferrors.New(sferrors.CodeInvalidArgument, "request body too large"), fiber.StatusRequestEntityTooLarge)
	case isTimeout(err):
		return withHTTPStatus(sferrors.New(sferrors.CodeDeadlineExceeded, "request body not received in time"), fiber.StatusRequestTimeout)
	default:
		return sferrors.New(sferrors.CodeInvalidArgument, "invalid request body").WithCause(err)
	}
}

func withHTTPStatus(err *sferrors.AppError, status int) *sferrors.AppError {
	err.HTTPStatus = status
	return err
}

// upstreamError maps a failed upstream request to 504 for a timeout and 503
// otherwise.
func upstreamError(err error) error {
	if errors.Is(err, fasthttp.ErrTimeout) {
		return sferrors.New(sferrors.CodeDeadlineExceeded, "http upstream timed out").WithCause(err)
	}
	return sferrors.New(sferrors.CodeUnavailable, "http upstream unavailable").WithCause(err)
}

var uriBufPool = sync.Pool{New: func() any {
	buf := make([]byte, 0, 256)
	return &buf
}}

func stripRequestHopHeaders(header *fasthttp.RequestHeader) {
	stripConnectionHeaders(string(header.Peek(fiber.HeaderConnection)), header.Del)
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
		header.Del(name)
	}
}

func stripResponseHopHeaders(header *fasthttp.ResponseHeader) {
	stripConnectionHeaders(string(header.Peek(fiber.HeaderConnection)), header.Del)
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
		header.Del(name)
	}
}

func stripConnectionHeaders(connection string, del func(string)) {
	for _, name := range strings.Split(connection, ",") {
		if name = strings.TrimSpace(name); name != "" {
			del(name)
		}
	}
}
