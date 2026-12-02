// Bench gateway: svcforge REST/JSON -> gRPC gateway wired exactly like a
// generated project (static codec proxy invoker, configured route).
//
// Usage:
//
//	go run ./bench/svcforgegw [-port 8080] [-target 127.0.0.1:9100] [-http-target http://127.0.0.1:9101]
//	  [-plugins core] [-plugin-count N] [-down-target URL] [-https-target URL] [-streams]
//
// -plugins core enables recovery, access_log, rate_limit, api_key and
// metrics; requests must then send X-API-Key: bench-key. -plugin-count adds N
// synthetic pass-through plugins to measure plugin chain overhead.
//
// With -http-target, /api/http/* proxies with no timeout and /api/fault/*
// proxies to the same backend with a 1s timeout. -down-target mounts
// /api/down/* on an address nothing listens on. -https-target mounts
// /api/https/* on an https:// URL; the gateway trusts the system roots, so a
// private CA goes in SSL_CERT_FILE. -streams mounts /ws/echo
// (WebSocket <-> bidi gRPC echo) and /sse/feed (server stream as SSE) on
// -target.
package main

import (
	"context"
	_ "expvar" // /debug/vars memstats: bench/compare derives allocs per request
	"flag"
	"log"
	"net/http"
	_ "net/http/pprof"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/svcforge/service-forge/core/app"
	"github.com/svcforge/service-forge/core/config"
	"github.com/svcforge/svcforge-gateway/gateway"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

var healthServingJSON = []byte(`{"status":"SERVING"}`)

// faultTimeout is the /api/fault/* route timeout; bench/compare configures
// the same upstream timeout on every gateway.
const faultTimeout = time.Second

func main() {
	port := flag.Int("port", 8080, "gateway port")
	target := flag.String("target", "127.0.0.1:9100", "grpc backend target")
	httpTarget := flag.String("http-target", "", "optional HTTP backend URL")
	downTarget := flag.String("down-target", "", "optional HTTP URL with no listener, mounted at /api/down/*")
	httpsTarget := flag.String("https-target", "", "optional HTTPS backend URL, mounted at /api/https/*")
	plugins := flag.String("plugins", "", `plugin profile: "" or "core"`)
	pluginCount := flag.Int("plugin-count", 0, "synthetic pass-through plugins to add")
	streams := flag.Bool("streams", false, "mount /ws/echo and /sse/feed stream routes")
	profileAddr := flag.String("pprof-addr", "", "optional pprof and expvar listen address")
	flag.Parse()
	if *profileAddr != "" {
		go func() { log.Print(http.ListenAndServe(*profileAddr, nil)) }()
	}

	registerHealthInvoker()
	registerSyntheticPlugin()

	cfg := config.Default()
	cfg.App.Name = "bench"
	cfg.Gateway.Port = *port
	cfg.Gateway.DisableStartupMessage = true
	cfg.Gateway.Routes = []config.GatewayRouteConfig{{
		Name:   "health",
		Method: "GET",
		Path:   "/api/health",
		Target: *target,
		RPC:    "/grpc.health.v1.Health/Check",
	}}
	if *httpTarget != "" {
		cfg.Gateway.Routes = append(cfg.Gateway.Routes,
			config.GatewayRouteConfig{Name: "http-bench", Method: "*", Path: "/api/http/*", Target: *httpTarget},
			config.GatewayRouteConfig{Name: "http-fault", Method: "*", Path: "/api/fault/*", Target: *httpTarget, Timeout: faultTimeout},
		)
	}
	if *downTarget != "" {
		cfg.Gateway.Routes = append(cfg.Gateway.Routes, config.GatewayRouteConfig{
			Name: "http-down", Method: "*", Path: "/api/down/*", Target: *downTarget, Timeout: faultTimeout,
		})
	}
	if *httpsTarget != "" {
		cfg.Gateway.Routes = append(cfg.Gateway.Routes, config.GatewayRouteConfig{
			Name: "https-bench", Method: "*", Path: "/api/https/*", Target: *httpsTarget,
		})
	}
	if *streams {
		registerStreamProxies()
		cfg.Gateway.Routes = append(cfg.Gateway.Routes, streamRoutes(*target)...)
	}
	if *plugins == "core" {
		cfg.Gateway.Plugins = corePlugins()
	}
	cfg.Gateway.Plugins = append(cfg.Gateway.Plugins, syntheticPlugins(*pluginCount)...)

	application := app.New(cfg, app.WithModules(gateway.New()))
	if err := application.Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func registerHealthInvoker() {
	gateway.MustRegisterProxyInvoker("/grpc.health.v1.Health/Check", gateway.NewUnaryCodecProxy(
		func() *healthpb.HealthCheckRequest { return &healthpb.HealthCheckRequest{} },
		func() *healthpb.HealthCheckResponse { return &healthpb.HealthCheckResponse{} },
		nil,
		func(ctx context.Context, conn *grpc.ClientConn, req *healthpb.HealthCheckRequest, resp *healthpb.HealthCheckResponse) error {
			return conn.Invoke(ctx, "/grpc.health.v1.Health/Check", req, resp)
		},
		func(c *fiber.Ctx, resp *healthpb.HealthCheckResponse) error {
			if resp.Status == healthpb.HealthCheckResponse_SERVING {
				return gateway.WriteSuccessJSON(c, healthServingJSON)
			}
			return gateway.WriteSuccessJSON(c, []byte(`{"status":"`+resp.Status.String()+`"}`))
		},
	))
}
