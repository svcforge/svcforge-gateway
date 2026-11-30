package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/gofiber/fiber/v2"
	"github.com/svcforge/service-forge/core/config"
	sferrors "github.com/svcforge/service-forge/core/errors"
	"github.com/valyala/fasthttp"
)

// HTTP routes are configured with an HTTP(S) target and no RPC. They forward
// the original request and response without the gRPC JSON envelope.
type httpRoute struct {
	cfg    config.GatewayRouteConfig
	target *url.URL
}

type httpProxy struct {
	client *fasthttp.Client
}

func newHTTPProxy() *httpProxy {
	return &httpProxy{client: &fasthttp.Client{
		NoDefaultUserAgentHeader: true,
		DisablePathNormalizing:   true,
	}}
}

func newHTTPRoute(cfg config.GatewayRouteConfig) (*httpRoute, error) {
	if strings.TrimSpace(cfg.Path) == "" {
		return nil, fmt.Errorf("gateway route path is required")
	}
	if cfg.Service != "" || cfg.Stream != "" || cfg.PoolSize != 0 || cfg.LoadBalance != "" || cfg.Retry != nil || cfg.CircuitBreaker != nil || len(cfg.ForwardClaims) != 0 {
		return nil, fmt.Errorf("gateway HTTP route %s uses a gRPC-only option", routeLabel(cfg))
	}
	target, err := url.Parse(strings.TrimSpace(cfg.Target))
	if err != nil || target == nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.User != nil || target.Fragment != "" || target.RawQuery != "" {
		return nil, fmt.Errorf("gateway HTTP route %s requires an http:// or https:// target without credentials, query or fragment", routeLabel(cfg))
	}
	if cfg.Method == "" {
		cfg.Method = fiber.MethodGet
	}
	return &httpRoute{cfg: cfg, target: target}, nil
}

func (g *Gateway) mountHTTPRoute(cfg *config.Config, routeCfg config.GatewayRouteConfig, proxy *httpProxy) error {
	route, err := newHTTPRoute(routeCfg)
	if err != nil {
		return err
	}
	g.registerPluginSkip(route.cfg)
	handlers, err := g.buildRoutePlugins(cfg, route.cfg)
	if err != nil {
		return err
	}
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
	path := string(c.Context().URI().PathOriginal())
	if path == "" {
		path = "/"
	}
	basePath := strings.TrimSuffix(route.target.EscapedPath(), "/")
	upstreamURI := route.target.Scheme + "://" + route.target.Host + basePath + path
	if query := c.Context().URI().QueryString(); len(query) > 0 {
		upstreamURI += "?" + string(query)
	}
	req.SetRequestURI(upstreamURI)
	req.SetHost(route.target.Host)
	req.Header.Set("X-Forwarded-For", c.IP())
	req.Header.Set("X-Forwarded-Host", string(c.Context().Host()))
	req.Header.Set("X-Forwarded-Proto", string(c.Context().URI().Scheme()))
	stripRequestHopHeaders(&req.Header)

	var err error
	if route.cfg.Timeout > 0 {
		err = p.client.DoTimeout(req, resp, route.cfg.Timeout)
	} else {
		err = p.client.Do(req, resp)
	}
	if err != nil {
		if errors.Is(err, fasthttp.ErrTimeout) {
			return nil, sferrors.New(sferrors.CodeDeadlineExceeded, "http upstream timed out").WithCause(err)
		}
		return nil, sferrors.New(sferrors.CodeUnavailable, "http upstream unavailable").WithCause(err)
	}
	stripResponseHopHeaders(&resp.Header)
	requestID := strings.Clone(c.GetRespHeader(fiber.HeaderXRequestID))
	resp.Header.CopyTo(&c.Response().Header)
	c.Response().SetStatusCode(resp.StatusCode())
	c.Response().SetBodyRaw(resp.SwapBody(nil))
	if requestID != "" {
		c.Set(fiber.HeaderXRequestID, requestID)
	}
	return handledResponse{}, nil
}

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
