package gateway

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svcforge/service-forge/core/app"
	"github.com/svcforge/service-forge/core/config"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

func TestHTTPSRoutePipelinesOverHTTP1TLS(t *testing.T) {
	// Pipelining needs HTTP/1.1, so the client pins ALPN even when the
	// upstream also offers HTTP/2.
	for _, offerHTTP2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("offerHTTP2=%v", offerHTTP2), func(t *testing.T) {
			upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if r.ProtoMajor != 1 || r.TLS == nil || !strings.HasPrefix(r.URL.EscapedPath(), "/prefix/secure/") {
					t.Errorf("upstream request proto=%s tls=%v path=%q", r.Proto, r.TLS != nil, r.URL.EscapedPath())
				}
				_, _ = fmt.Fprintf(w, "%s %s %s", r.Method, r.URL.EscapedPath(), body)
			}))
			upstream.EnableHTTP2 = offerHTTP2
			upstream.StartTLS()
			defer upstream.Close()
			gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/secure/*", Target: upstream.URL + "/prefix"})
			roots := x509.NewCertPool()
			roots.AddCert(upstream.Certificate())
			gw.httpProxy.setTLSConfig(&tls.Config{RootCAs: roots})

			for _, tc := range []struct{ method, path, body, want string }{
				{http.MethodGet, "/secure/42%2Fpart", "", "GET /prefix/secure/42%2Fpart "},
				{http.MethodGet, "/secure/again", "", "GET /prefix/secure/again "},
				{http.MethodPost, "/secure/items", "payload", "POST /prefix/secure/items payload"},
			} {
				resp, err := gw.app.Test(httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
				if err != nil {
					t.Fatal(err)
				}
				got, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK || string(got) != tc.want {
					t.Fatalf("%s %s = %d %q, want %q", tc.method, tc.path, resp.StatusCode, got, tc.want)
				}
			}
			if n := len(*gw.httpProxy.pipelines[0].conns.Load()); n == 0 {
				t.Fatal("GET requests did not use a pipelined TLS connection")
			}
		})
	}
}

func TestHTTPRoutePipelinesByDefault(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 || r.URL.EscapedPath() != "/prefix/items/42%2Fpart" || r.URL.RawQuery != "tag=a%2Bb" {
			t.Errorf("upstream request protocol=%s path=%q query=%q", r.Proto, r.URL.EscapedPath(), r.URL.RawQuery)
		}
		w.Header().Set("X-Pipeline", "yes")
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/items/*", Target: upstream.URL + "/prefix"})
	resp, err := gw.app.Test(httptest.NewRequest(http.MethodGet, "/items/42%2Fpart?tag=a%2Bb", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || string(body) != "ok" || resp.Header.Get("X-Pipeline") != "yes" {
		t.Fatalf("pipeline response status=%d body=%q headers=%v", resp.StatusCode, body, resp.Header)
	}
	if n := len(*gw.httpProxy.pipelines[0].conns.Load()); n == 0 {
		t.Fatal("GET did not use a pipelined connection")
	}
}

func newTestHTTPGateway(t *testing.T, route config.GatewayRouteConfig) *Gateway {
	t.Helper()
	cfg := config.Default()
	cfg.Gateway.Routes = []config.GatewayRouteConfig{route}
	gw := New()
	if err := gw.Init(t.Context(), app.New(cfg, app.WithLogger(noopLogger{}))); err != nil {
		t.Fatalf("init gateway: %v", err)
	}
	return gw
}

func TestHTTPRouteForwardsRequestAndResponse(t *testing.T) {
	var upstream *httptest.Server
	upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.EscapedPath() != "/prefix/api/items/42%2Fpart" || r.URL.RawQuery != "tag=a%2Bb" {
			t.Errorf("upstream request = %s %s?%s", r.Method, r.URL.EscapedPath(), r.URL.RawQuery)
		}
		if r.Host != strings.TrimPrefix(upstream.URL, "http://") {
			t.Errorf("upstream host = %q", r.Host)
		}
		if r.Header.Get("X-Custom") != "hello" || r.Header.Get("X-Forwarded-Proto") != "http" {
			t.Errorf("upstream headers = %#v", r.Header)
		}
		if r.Header.Get("X-Hop") != "" {
			t.Errorf("hop-by-hop header reached upstream")
		}
		body, _ := io.ReadAll(r.Body)
		if string(body) != "payload" {
			t.Errorf("upstream body = %q", body)
		}
		w.Header().Set("X-Upstream", "yes")
		w.Header().Set("Connection", "X-Upstream-Hop")
		w.Header().Set("X-Upstream-Hop", "hidden")
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("upstream response"))
	}))
	defer upstream.Close()

	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
		Method: http.MethodPost,
		Path:   "/api/*",
		Target: upstream.URL + "/prefix",
	})
	req := httptest.NewRequest(http.MethodPost, "/api/items/42%2Fpart?tag=a%2Bb", strings.NewReader("payload"))
	req.Header.Set("X-Custom", "hello")
	req.Header.Set("Connection", "X-Hop")
	req.Header.Set("X-Hop", "hidden")
	resp, err := gw.app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated || string(body) != "upstream response" || resp.Header.Get("X-Upstream") != "yes" || resp.Header.Get("X-Request-Id") == "" {
		t.Fatalf("response = %d %q, headers = %#v", resp.StatusCode, body, resp.Header)
	}
	if resp.Header.Get("X-Upstream-Hop") != "" {
		t.Fatal("hop-by-hop response header leaked")
	}
}

func TestHTTPRouteRejectsInvalidTargetAndGRPCOptions(t *testing.T) {
	for _, route := range []config.GatewayRouteConfig{
		{Path: "/api", Target: "127.0.0.1:9000"},
		{Path: "/api", Target: "http://localhost:9000?token=secret"},
		{Path: "/api", Target: "h2c://localhost:9000"},
		{Path: "/api", Target: "http+pipeline://localhost:9000"},
		{Path: "/api", Target: "http://localhost:9000", Stream: "websocket"},
		{Path: "/api", Target: "http://localhost:9000", RPC: "/svc.Service/Call"},
	} {
		cfg := config.Default()
		cfg.Gateway.Routes = []config.GatewayRouteConfig{route}
		if err := New().Init(t.Context(), app.New(cfg, app.WithLogger(noopLogger{}))); err == nil {
			t.Fatalf("expected invalid HTTP route error for %+v", route)
		}
	}
}

func TestHTTPRoutePreservesUpstreamErrorStatus(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("upstream error"))
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/tea", Target: upstream.URL})
	resp, err := gw.app.Test(httptest.NewRequest(http.MethodGet, "/tea", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusTeapot || string(body) != "upstream error" {
		t.Fatalf("response = %d %q", resp.StatusCode, body)
	}
}

func TestHTTPRouteTimeout(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		_, _ = w.Write([]byte("late"))
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
		Path: "/slow", Target: upstream.URL, Timeout: 10 * time.Millisecond,
	})
	resp, err := gw.app.Test(httptest.NewRequest(http.MethodGet, "/slow", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestHTTPRouteRunsRoutePlugins(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
		Path:   "/private",
		Target: upstream.URL,
		Plugins: []config.GatewayPluginConfig{{
			Name: "api_key", Config: map[string]any{"keys": []any{"accepted"}},
		}},
	})
	denied, err := gw.app.Test(httptest.NewRequest(http.MethodGet, "/private", nil))
	if err != nil {
		t.Fatal(err)
	}
	denied.Body.Close()
	if denied.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing key status = %d", denied.StatusCode)
	}
	req := httptest.NewRequest(http.MethodGet, "/private", nil)
	req.Header.Set("X-API-Key", "accepted")
	allowed, err := gw.app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	allowed.Body.Close()
	if allowed.StatusCode != http.StatusNoContent {
		t.Fatalf("valid key status = %d", allowed.StatusCode)
	}
}

func TestHTTPRouteAllMethods(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Method", r.Method)
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
		Method: "*", Path: "/all", Target: upstream.URL,
	})
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete} {
		resp, err := gw.app.Test(httptest.NewRequest(method, "/all", nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Method") != method {
			t.Fatalf("%s response = %d, upstream method = %q", method, resp.StatusCode, resp.Header.Get("X-Method"))
		}
	}
}

// startBlockingUpstream answers each request only after release is closed,
// counting requests that have arrived.
func startBlockingUpstream(t *testing.T) (url string, arrived *atomic.Int32, release chan struct{}) {
	t.Helper()
	arrived = new(atomic.Int32)
	release = make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Add(1)
		<-release
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL, arrived, release
}

// getStatuses sends n concurrent GETs and returns their status codes.
func getStatuses(t *testing.T, gw *Gateway, path string, n int) <-chan int {
	t.Helper()
	statuses := make(chan int, n)
	for range n {
		go func() {
			resp, err := gw.app.Test(httptest.NewRequest(http.MethodGet, path, nil), 5000)
			if err != nil {
				t.Error(err)
				statuses <- 0
				return
			}
			resp.Body.Close()
			statuses <- resp.StatusCode
		}()
	}
	return statuses
}

// limitPipeline shrinks route i's pipelined capacity to one in-flight
// request, so further requests overflow to the keep-alive pool.
func limitPipeline(gw *Gateway, i int) {
	gw.httpProxy.pipelines[i].maxConns = 1
	gw.httpProxy.pipelines[i].maxInflight = 1
}

func waitArrived(t *testing.T, arrived *atomic.Int32, want int32) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for arrived.Load() < want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond) // let any further requests get through
	if got := arrived.Load(); got != want {
		t.Fatalf("upstream saw %d concurrent requests, want %d", got, want)
	}
}

func TestHTTPRouteQueuesWhenUpstreamPoolIsFull(t *testing.T) {
	// Overflow beyond the pipelined slots and the pooled connection limit
	// waits for a free connection instead of failing with 503. Under load
	// this showed up at 1024 client connections, past 128 pipelined slots
	// plus fasthttp's default of 512 pooled connections.
	target, arrived, release := startBlockingUpstream(t)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/items", Target: target})
	limitPipeline(gw, 0)
	gw.httpProxy.client.MaxConnsPerHost = 2

	const requests = 6
	statuses := getStatuses(t, gw, "/items", requests)
	waitArrived(t, arrived, 3) // one pipelined, two pooled
	select {
	case status := <-statuses:
		t.Fatalf("request finished with %d while every connection was busy, want it to wait", status)
	default:
	}
	close(release)
	for range requests {
		if status := <-statuses; status != http.StatusOK {
			t.Fatalf("status = %d, want 200 after waiting for a pooled connection", status)
		}
	}
}

func TestHTTPRouteTimeoutBoundsWaitForPooledConnection(t *testing.T) {
	// /slow has no timeout; its two requests hold its pipelined slot and the
	// only pooled connection. /items shares the upstream host and pool: its
	// first request takes its own pipelined slot, and the second must wait
	// for the pool until the route timeout, then answer 504 without reaching
	// the upstream.
	target, arrived, release := startBlockingUpstream(t)
	defer close(release)
	cfg := config.Default()
	cfg.Gateway.Routes = []config.GatewayRouteConfig{
		{Path: "/slow", Target: target},
		{Path: "/items", Target: target, Timeout: 200 * time.Millisecond},
	}
	gw := New()
	if err := gw.Init(t.Context(), app.New(cfg, app.WithLogger(noopLogger{}))); err != nil {
		t.Fatalf("init gateway: %v", err)
	}
	t.Cleanup(func() { _ = gw.Stop(context.Background()) })
	limitPipeline(gw, 0)
	limitPipeline(gw, 1)
	gw.httpProxy.client.MaxConnsPerHost = 1

	getStatuses(t, gw, "/slow", 2)
	waitArrived(t, arrived, 2)
	first := getStatuses(t, gw, "/items", 1)
	waitArrived(t, arrived, 3)
	start := time.Now()
	if status := <-getStatuses(t, gw, "/items", 1); status != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504 when the route timeout expires while waiting", status)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Fatalf("waited %v, want about the 200ms route timeout", waited)
	}
	if status := <-first; status != http.StatusGatewayTimeout {
		t.Fatalf("pipelined /items status = %d, want 504", status)
	}
	if got := arrived.Load(); got != 3 {
		t.Fatalf("upstream saw %d requests, want 3", got)
	}
}

// startTruncatingUpstream answers every request with headers promising 1000
// body bytes, sends 7, then resets the connection (SO_LINGER 0). A reset,
// unlike a clean close, makes fasthttp's response reader report success for
// the partial body.
func startTruncatingUpstream(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				buf := make([]byte, 4096)
				_, _ = conn.Read(buf)
				_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\npartial"))
				time.Sleep(10 * time.Millisecond) // let the partial body arrive first
				_ = conn.(*net.TCPConn).SetLinger(0)
				_ = conn.Close()
			}(conn)
		}
	}()
	return "http://" + listener.Addr().String()
}

func TestHTTPRouteRejectsTruncatedUpstreamBody(t *testing.T) {
	target := startTruncatingUpstream(t)
	for _, tc := range []struct {
		name    string
		expect  string
		timeout time.Duration
	}{
		{name: "pipelined"},
		{name: "pipelined with timeout", timeout: time.Second},
		// Expect: 100-continue skips the pipeline and uses the pooled client.
		{name: "pooled", expect: "100-continue"},
		{name: "pooled with timeout", expect: "100-continue", timeout: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/items", Target: target, Timeout: tc.timeout})
			handler := gw.app.Handler()
			var ctx fasthttp.RequestCtx
			ctx.Request.Header.SetMethod(http.MethodPost)
			ctx.Request.SetRequestURI("/items")
			ctx.Request.SetBodyString("x")
			if tc.expect != "" {
				ctx.Request.Header.Set("Expect", tc.expect)
			}
			handler(&ctx)
			if status := ctx.Response.StatusCode(); status != http.StatusServiceUnavailable {
				t.Fatalf("status = %d body = %q, want 503 for a body cut short by the upstream", status, ctx.Response.Body())
			}
		})
	}
}

func TestHTTPRouteKeepsBodylessResponsesWithContentLength(t *testing.T) {
	// HEAD and 304 responses may carry a Content-Length without a body;
	// they are complete and must not be mistaken for truncated bodies.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "5")
		if r.URL.Path == "/items/unchanged" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("hello"))
		}
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/items/*", Target: upstream.URL})
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodHead, "/items/a", http.StatusOK},
		{http.MethodGet, "/items/unchanged", http.StatusNotModified},
		{http.MethodGet, "/items/a", http.StatusOK},
	} {
		resp, err := gw.app.Test(httptest.NewRequest(tc.method, tc.path, nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s %s = %d, want %d", tc.method, tc.path, resp.StatusCode, tc.want)
		}
	}
}

func TestHTTPRoutePoolOpensUpTo1024ConnectionsPerHost(t *testing.T) {
	// A slow upstream sends every request to the keep-alive pool, so its
	// per-host limit caps concurrency: at fasthttp's default of 512,
	// 1024 clients against a 50ms upstream reached only half the
	// throughput of gateways that forward all of them at once.
	arrived := new(atomic.Int32)
	release := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrived.Add(1)
		<-release
		_, _ = w.Write([]byte("ok"))
	})
	upstream := httptest.NewServer(handler)
	// Pooled connections dial an in-memory listener: a burst of 1024 TCP
	// dials overflows the loopback listen backlog (128 on macOS) and
	// trickles in on SYN retries, slower than the requests time out.
	pooled := fasthttputil.NewInmemoryListener()
	go func() { _ = http.Serve(pooled, handler) }()
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		_ = pooled.Close()
		upstream.Close()
	})
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/items", Target: upstream.URL})
	limitPipeline(gw, 0)
	gw.httpProxy.client.Dial = func(string) (net.Conn, error) { return pooled.Dial() }

	const maxPooled = 1024
	const requests = maxPooled + 1 + 50 // one pipelined, 50 waiting for a connection
	statuses := getStatuses(t, gw, "/items", requests)
	waitArrived(t, arrived, maxPooled+1)
	close(release)
	for range requests {
		if status := <-statuses; status != http.StatusOK {
			t.Fatalf("status = %d, want 200", status)
		}
	}
}
