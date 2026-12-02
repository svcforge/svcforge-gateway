package gateway

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"

	"github.com/svcforge/service-forge/core/app"
	"github.com/svcforge/service-forge/core/config"
	"github.com/valyala/fasthttp"
)

var benchPostBody = []byte(`{"id":12345,"name":"benchmark-item","tags":["a","b"],"qty":3}  `)

// BenchmarkHTTPProxyParallel measures B/op and allocs/op of the HTTP upstream
// proxy path (pipelined client, header rewriting, response copy) for the
// payloads and methods used by bench/run.sh. Each goroutine reuses one
// RequestCtx so the numbers count the gateway's allocations, not the
// benchmark's. The upstream runs in the same process; fasthttp's server
// path is allocation-free in steady state, so it adds little to allocs/op.
func BenchmarkHTTPProxyParallel(b *testing.B) {
	upstreamURL := startBenchHTTPUpstream(b)
	for _, size := range []int{15, 1024, 10240} {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			b.Run(fmt.Sprintf("method=%s/bytes=%d", method, size), func(b *testing.B) {
				gw := newBenchHTTPGateway(b, upstreamURL)
				handler := gw.app.Handler()
				path := fmt.Sprintf("/api/http/bytes/%d", size)
				var warm fasthttp.RequestCtx
				benchHTTPProxyRequest(b, handler, &warm, method, path, size)

				b.ReportAllocs()
				b.SetBytes(int64(size))
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					var ctx fasthttp.RequestCtx
					for pb.Next() {
						benchHTTPProxyRequest(b, handler, &ctx, method, path, size)
					}
				})
			})
		}
	}
}

func benchHTTPProxyRequest(b *testing.B, handler fasthttp.RequestHandler, ctx *fasthttp.RequestCtx, method, path string, size int) {
	ctx.Request.Reset()
	ctx.Response.Reset()
	ctx.Request.Header.SetMethod(method)
	ctx.Request.SetRequestURI(path)
	if method == http.MethodPost {
		ctx.Request.Header.SetContentType("application/json")
		ctx.Request.SetBodyRaw(benchPostBody)
	}
	handler(ctx)
	if ctx.Response.StatusCode() != http.StatusOK || len(ctx.Response.Body()) != size {
		b.Fatalf("%s %s = %d with %d bytes", method, path, ctx.Response.StatusCode(), len(ctx.Response.Body()))
	}
}

// startBenchHTTPUpstream serves /api/http/bytes/{15,1024,10240} on a loopback
// socket; pipelining needs a real connection, not an in-memory handler.
func startBenchHTTPUpstream(b *testing.B) string {
	b.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	bodies := map[string][]byte{}
	for _, size := range []int{15, 1024, 10240} {
		bodies[fmt.Sprintf("/api/http/bytes/%d", size)] = make([]byte, size)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		body, ok := bodies[string(ctx.Path())]
		if !ok {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			return
		}
		ctx.Response.SetBodyRaw(body)
	}}
	go func() { _ = server.Serve(listener) }()
	b.Cleanup(func() { _ = server.Shutdown() })
	return "http://" + listener.Addr().String()
}

func newBenchHTTPGateway(b *testing.B, upstreamURL string) *Gateway {
	b.Helper()
	cfg := config.Default()
	cfg.Gateway.Routes = []config.GatewayRouteConfig{{
		Name: "http-bench", Method: "*", Path: "/api/http/*", Target: upstreamURL,
	}}
	gw := New()
	if err := gw.Init(b.Context(), app.New(cfg, app.WithLogger(noopLogger{}))); err != nil {
		b.Fatalf("init gateway: %v", err)
	}
	b.Cleanup(func() { _ = gw.Stop(context.Background()) })
	return gw
}
