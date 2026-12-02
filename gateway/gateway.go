package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/requestid"
	"github.com/svcforge/service-forge/core/config"
	sferrors "github.com/svcforge/service-forge/core/errors"
	"github.com/svcforge/service-forge/core/module"
	"github.com/svcforge/service-forge/ports/registry"
	"github.com/svcforge/service-forge/transport/grpcclient"
	"github.com/svcforge/svcforge-gateway/gateway/plugin"
	"github.com/svcforge/svcforge-gateway/gateway/plugins"
	"google.golang.org/grpc"
)

func init() {
	plugins.RegisterBuiltins(plugin.Default())
}

type HandlerFunc func(ctx context.Context, c *fiber.Ctx) (any, error)
type RouteFunc func(app *fiber.App, gateway *Gateway)

type Gateway struct {
	app                 *fiber.App
	logger              module.Logger
	routes              []RouteFunc
	configuredRoutes    []*proxyRoute
	globalSkips         []routePluginSkip
	address             string
	listener            net.Listener
	dialer              *grpcclient.Dialer
	httpProxy           *httpProxy
	dynamic             *dynamicRoutes
	globalJWT           bool
	staticRoutes        []fiber.Route
	hasStaticMiddleware bool
	// bodyEndpoints indexes routes by method in routing order, to tell
	// which requests an HTTP route will stream; see serveRequestBody.
	bodyEndpoints map[string][]bodyEndpoint
}

func New(routes ...RouteFunc) *Gateway {
	return &Gateway{routes: routes}
}

func (g *Gateway) Name() string { return "transport.gateway" }

func (g *Gateway) Init(ctx context.Context, runtime module.Runtime) error {
	cfg := runtime.Config()
	g.logger = runtime.Logger().With("source", "transport", "component", "gateway")
	g.address = config.Address(cfg.Gateway.ListenIP, cfg.Gateway.Port)
	g.app = fiber.New(fiber.Config{
		AppName:               cfg.App.Name + "-gateway",
		DisableStartupMessage: cfg.Gateway.DisableStartupMessage,
		// Keep multipart bodies as sent: pre-parsing moves them into a
		// form and leaves the raw body empty, so HTTP routes forwarded
		// multipart uploads without their body. c.MultipartForm still
		// parses on demand.
		DisablePreParseMultipartForm: true,
		// HTTP routes forward large request bodies as they arrive;
		// serveRequestBody reads every other body whole, as before.
		StreamRequestBody: true,
	})
	g.app.Server().Handler = g.serveRequestBody(g.app.Server().Handler)
	g.app.Use(requestid.New())
	// Routes registered before the global plugin chain (health, plugin
	// endpoints such as /metrics) are exempt from it.
	g.app.Get("/health", func(c *fiber.Ctx) error {
		return c.JSON(sferrors.Success(map[string]string{"status": "ok"}))
	})
	if err := g.mountGlobalPlugins(cfg); err != nil {
		return err
	}
	rawCatalog, _ := runtime.Get(registry.RouteCatalogKey)
	_, discovery := rawCatalog.(registry.RouteCatalogLister)
	allowAnonymous := discovery && !cfg.Gateway.DynamicRoutes.Disabled && len(cfg.Gateway.DynamicRoutes.Services) == 0
	middlewareCount := 0
	if allowAnonymous {
		g.app.Use(g.guardAnonymousRoute)
		middlewareCount = len(g.app.GetRoutes()) - len(g.app.GetRoutes(true))
	}
	if err := g.mountConfiguredRoutes(ctx, cfg, runtime); err != nil {
		return errors.Join(err, g.closeProxyConnections())
	}
	for _, route := range g.routes {
		route(g.app, g)
	}
	g.staticRoutes = g.app.GetRoutes(true)
	g.hasStaticMiddleware = len(g.app.GetRoutes())-len(g.staticRoutes) > middlewareCount
	if err := g.mountDynamicRoutes(runtime, cfg.Gateway.DynamicRoutes); err != nil {
		return errors.Join(err, g.closeProxyConnections())
	}
	g.indexBodyEndpoints()
	runtime.Set("gateway", g)
	runtime.Set("fiber", g.app)
	return nil
}

func (g *Gateway) mountConfiguredRoutes(ctx context.Context, cfg *config.Config, runtime module.Runtime) error {
	if len(cfg.Gateway.Routes) == 0 {
		return nil
	}
	var resolver registry.Resolver
	if raw, ok := runtime.Get("resolver"); ok {
		if candidate, ok := raw.(registry.Resolver); ok {
			resolver = candidate
		}
	}
	g.dialer = grpcclient.NewDialer(resolver)
	proxy := newGRPCProxy(g.dialer)
	for _, routeCfg := range cfg.Gateway.Routes {
		if strings.TrimSpace(routeCfg.RPC) == "" {
			if g.httpProxy == nil {
				g.httpProxy = newHTTPProxy()
			}
			if err := g.mountHTTPRoute(cfg, routeCfg, g.httpProxy); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(routeCfg.Target, "http://") || strings.HasPrefix(routeCfg.Target, "https://") {
			return fmt.Errorf("gateway route %s cannot set rpc with an HTTP target", routeLabel(routeCfg))
		}
		route, err := newProxyRoute(routeCfg)
		if err != nil {
			return err
		}
		g.registerPluginSkip(route.cfg)
		isStream := strings.TrimSpace(routeCfg.Stream) != ""
		if isStream {
			codec, ok := lookupStreamProxy(route.fullRPC)
			if !ok {
				return sferrors.New(sferrors.CodeFailedPrecondition, "grpc stream proxy is not registered").
					WithDetails("rpc", route.fullRPC)
			}
			kind := strings.ToLower(strings.TrimSpace(routeCfg.Stream))
			if kind != codec.kind {
				return sferrors.New(sferrors.CodeFailedPrecondition, "gateway stream kind mismatch").
					WithDetails("rpc", route.fullRPC).
					WithDetails("configured", kind).
					WithDetails("registered", codec.kind)
			}
			route.streamCodec = codec
		} else {
			invoker, ok := lookupProxyInvoker(route.fullRPC)
			if !ok {
				return sferrors.New(sferrors.CodeFailedPrecondition, "grpc proxy invoker is not registered").
					WithDetails("rpc", route.fullRPC)
			}
			route.invoker = invoker
		}
		g.configuredRoutes = append(g.configuredRoutes, route)
		if strings.TrimSpace(route.cfg.Target) != "" {
			poolSize := route.cfg.PoolSize
			if poolSize <= 0 {
				poolSize = 1
			}
			route.conns = make([]*grpc.ClientConn, 0, poolSize)
			for i := 0; i < poolSize; i++ {
				conn, err := proxy.dialer.DialTargetFresh(ctx, route.cfg.Target)
				if err != nil {
					return sferrors.New(sferrors.CodeUnavailable, "grpc target unavailable").WithCause(err)
				}
				route.conns = append(route.conns, conn)
			}
		}
		routeHandlers, err := g.buildRoutePlugins(cfg, routeCfg)
		if err != nil {
			return err
		}
		if isStream {
			switch route.streamCodec.kind {
			case streamKindSSE:
				g.mountSSERoute(route, routeHandlers, proxy)
			default:
				g.mountStreamRoute(route, routeHandlers, proxy)
			}
			if g.logger != nil {
				g.logger.Info("mounted grpc stream proxy route", "kind", route.streamCodec.kind, "path", route.cfg.Path, "rpc", route.fullRPC)
			}
			continue
		}
		method := strings.ToUpper(route.cfg.Method)
		handlers := append(routeHandlers, g.Handle(func(ctx context.Context, c *fiber.Ctx) (any, error) {
			return proxy.Invoke(ctx, c, route)
		}))
		g.app.Add(method, route.cfg.Path, handlers...)
		if g.logger != nil {
			g.logger.Info("mounted grpc proxy route", "method", method, "path", route.cfg.Path, "rpc", route.fullRPC)
		}
	}
	return nil
}

// mountStreamRoute wires a WebSocket endpoint that bridges to a gRPC stream. An
// upgrade guard runs first so non-WebSocket requests get 426; route-level
// plugins (auth, etc.) then run during the HTTP handshake before the connection
// is upgraded and handed to the stream proxy.
func (g *Gateway) mountStreamRoute(route *proxyRoute, routeHandlers []fiber.Handler, proxy *grpcProxy) {
	guard := func(c *fiber.Ctx) error {
		if websocket.IsWebSocketUpgrade(c) {
			return c.Next()
		}
		return fiber.ErrUpgradeRequired
	}
	wsHandler := websocket.New(func(ws *websocket.Conn) {
		if err := proxy.InvokeStream(context.Background(), ws, route); err != nil && g.logger != nil {
			g.logger.Warn("grpc stream proxy ended with error", "path", route.cfg.Path, "rpc", route.fullRPC, "error", err)
		}
	})
	handlers := make([]fiber.Handler, 0, len(routeHandlers)+2)
	handlers = append(handlers, guard)
	handlers = append(handlers, routeHandlers...)
	handlers = append(handlers, wsHandler)
	g.app.Get(route.cfg.Path, handlers...)
}

// mountSSERoute wires a plain HTTP endpoint that bridges a single request to a
// server-streaming gRPC call, delivered as Server-Sent Events. Route-level
// plugins run before the stream starts.
func (g *Gateway) mountSSERoute(route *proxyRoute, routeHandlers []fiber.Handler, proxy *grpcProxy) {
	handler := func(c *fiber.Ctx) error {
		return proxy.InvokeServerStream(c, route)
	}
	handlers := make([]fiber.Handler, 0, len(routeHandlers)+1)
	handlers = append(handlers, routeHandlers...)
	handlers = append(handlers, handler)
	g.app.Add(strings.ToUpper(route.cfg.Method), route.cfg.Path, handlers...)
}

func (g *Gateway) Start(ctx context.Context) error {
	listener, err := net.Listen("tcp", g.address)
	if err != nil {
		return err
	}
	g.listener = listener
	if g.logger != nil {
		g.logger.Info("gateway listening", "address", listener.Addr().String())
	}
	go func() {
		if err := g.app.Listener(listener); err != nil && !errors.Is(err, net.ErrClosed) && g.logger != nil {
			g.logger.Error("gateway stopped serving", "error", err)
		}
	}()
	if g.dynamic != nil {
		g.dynamic.start(func(err error) {
			if g.logger != nil {
				g.logger.Warn("dynamic route refresh failed", "error", err)
			}
		})
	}
	return nil
}

func (g *Gateway) Stop(ctx context.Context) error {
	var err error
	if g.listener != nil {
		err = g.app.ShutdownWithContext(ctx)
		// Shutdown can run before Fiber has registered the listener.
		if closeErr := g.listener.Close(); !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
		g.listener = nil
	}
	if g.dynamic != nil {
		err = errors.Join(err, g.dynamic.stop(ctx))
	}
	if g.httpProxy != nil {
		g.httpProxy.close()
		g.httpProxy = nil
	}
	return errors.Join(err, g.closeProxyConnections())
}

func (g *Gateway) closeProxyConnections() error {
	var err error
	for _, route := range g.configuredRoutes {
		for _, conn := range route.conns {
			err = errors.Join(err, conn.Close())
		}
	}
	g.configuredRoutes = nil
	if g.dialer != nil {
		err = errors.Join(err, g.dialer.Close())
		g.dialer = nil
	}
	return err
}

func (g *Gateway) Health(ctx context.Context) error {
	if g.app == nil {
		return fmt.Errorf("gateway is not initialized")
	}
	return nil
}

func (g *Gateway) Handle(handler HandlerFunc) fiber.Handler {
	return func(c *fiber.Ctx) error {
		ctx := c.UserContext()
		if deadline, ok := c.Locals("deadline").(time.Duration); ok && deadline > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, deadline)
			defer cancel()
		}
		data, err := handler(ctx, c)
		if err != nil {
			appErr := sferrors.FromGRPCError(err)
			if _, ok := err.(*sferrors.AppError); ok {
				appErr = err.(*sferrors.AppError)
			}
			return c.Status(appErr.HTTPStatus).JSON(sferrors.Failure(appErr))
		}
		if _, ok := data.(handledResponse); ok {
			return nil
		}
		return c.Status(fiber.StatusOK).JSON(sferrors.Success(data))
	}
}

func BindBody[T any](c *fiber.Ctx) (*T, error) {
	var req T
	if err := c.BodyParser(&req); err != nil {
		return nil, sferrors.New(sferrors.CodeInvalidArgument, "invalid request body").WithCause(err)
	}
	return &req, nil
}

func BindQuery[T any](c *fiber.Ctx) (*T, error) {
	var req T
	if err := c.QueryParser(&req); err != nil {
		return nil, sferrors.New(sferrors.CodeInvalidArgument, "invalid query").WithCause(err)
	}
	return &req, nil
}
