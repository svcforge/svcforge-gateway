package gateway

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/svcforge/service-forge/core/config"
	"github.com/valyala/fasthttp"
)

// smuggleTarget registers GET /smuggled on gw, before it serves, and
// returns whether it was ever served.
func smuggleTarget(gw *Gateway) *atomic.Bool {
	var served atomic.Bool
	gw.app.Get("/smuggled", func(c *fiber.Ctx) error {
		served.Store(true)
		return c.SendString("smuggled")
	})
	return &served
}

// smuggle sends a request whose body hides a GET /smuggled request right
// after fasthttp's 8 KiB prefetch and reads whatever comes back.
func smuggle(t *testing.T, base, method, path string) {
	t.Helper()
	const total = 300 << 10
	hidden := "GET /smuggled HTTP/1.1\r\nHost: gw\r\nContent-Length: "
	pad := 8 << 10
	restLen := total - pad - len(hidden)
	tail := strconv.Itoa(restLen) + "\r\n\r\n"
	tail = strconv.Itoa(restLen-len(tail)) + "\r\n\r\n"
	body := strings.Repeat("p", pad) + hidden + tail
	body += strings.Repeat("q", total-len(body))

	conn, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		_, _ = fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: gw\r\nContent-Length: %d\r\n\r\n%s", method, path, total, body)
	}()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	br := bufio.NewReader(conn)
	for {
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			break
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func TestUnknownMethodBodyIsNotParsedAsRequest(t *testing.T) {
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: "http://127.0.0.1:1"})
	served := smuggleTarget(gw)
	base := serveGateway(t, gw)
	smuggle(t, base, "FOO", "/files/x")
	if served.Load() {
		t.Fatal("the body of a request with an unknown method was parsed as a request")
	}
}

func TestStreamsRequestBodyFollowsFiberRouteOrder(t *testing.T) {
	g := &Gateway{app: fiber.New()}
	local := func(c *fiber.Ctx) error { return nil }
	g.app.Post("/api/users", local)
	g.app.All("/api/*", httpRouteEntry, local)
	g.app.Post("/late/*", local)
	g.indexBodyEndpoints()

	for _, tc := range []struct {
		method, path string
		length       int
		want         bool
	}{
		{"POST", "/api/other", -1, true},
		{"POST", "/api/other", streamBufferLimit + 1, true},
		{"POST", "/api/other", streamBufferLimit, false}, // small: read whole
		{"POST", "/api/users", -1, false},                // an earlier route wins
		{"POST", "/API/Users/", -1, false},               // as Fiber routes it
		{"PUT", "/api/users", -1, true},
		{"POST", "/late/x", -1, false},
		{"POST", "/nowhere", -1, false},
	} {
		var ctx fasthttp.RequestCtx
		ctx.Request.Header.SetMethod(tc.method)
		ctx.Request.SetRequestURI(tc.path)
		ctx.Request.Header.SetContentLength(tc.length)
		if got := g.streamsRequestBody(&ctx); got != tc.want {
			t.Errorf("%s %s (length %d) streams = %v, want %v", tc.method, tc.path, tc.length, got, tc.want)
		}
	}
}

func TestBufferedUploadCutShortIsNotForwarded(t *testing.T) {
	var requests atomic.Int32
	upstream := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
	})
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: upstream.URL})
	gw.app.Put("/local", func(c *fiber.Ctx) error {
		requests.Add(1)
		return nil
	})
	base := serveGateway(t, gw)
	for _, path := range []string{"/files/doc", "/local"} {
		conn, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		// 200 KiB promised, 100 KiB sent: small enough to be read whole.
		_, _ = fmt.Fprintf(conn, "PUT %s HTTP/1.1\r\nHost: gw\r\nContent-Length: %d\r\n\r\n%s", path, 200<<10, strings.Repeat("d", 100<<10))
		time.Sleep(50 * time.Millisecond)
		_ = conn.Close()
	}
	time.Sleep(200 * time.Millisecond)
	if n := requests.Load(); n != 0 {
		t.Fatalf("%d handlers or upstreams received a body the client cut short", n)
	}
}

func TestRequestBodyReportsClientCutAsError(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	body := &requestBody{stream: strings.NewReader("short"), clientConn: server, limit: 1 << 20, length: 100}
	_, err := io.ReadAll(body)
	if !errors.Is(err, errClientBody) {
		t.Fatalf("ReadAll = %v, want errClientBody for a body shorter than its Content-Length", err)
	}
}

func TestStreamClientNeverResendsStreamedBody(t *testing.T) {
	// The upstream answers the first request, then closes the idle
	// connection; the second request, a GET with a streamed body, finds
	// it closed.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	var dials atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				br := bufio.NewReader(conn)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, req.Body)
				_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"))
				time.Sleep(20 * time.Millisecond)
			}()
		}
	}()
	addr := listener.Addr().String()
	s := newStreamClient(func(time.Time) (net.Conn, error) {
		dials.Add(1)
		return net.Dial("tcp", addr)
	})
	t.Cleanup(s.Close)
	do := func(body io.Reader) error {
		req := fasthttp.AcquireRequest()
		defer fasthttp.ReleaseRequest(req)
		req.Header.SetMethod(http.MethodGet)
		req.SetRequestURI("http://" + addr + "/search")
		if body != nil {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			req.SetBodyStream(&requestBody{stream: body, clientConn: server, limit: 1 << 20, length: -1}, -1)
		}
		_, err := s.Do(req, &fasthttp.Response{}, time.Second)
		return err
	}
	if err := do(nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // the upstream closes the idle connection
	start := time.Now()
	if err := do(bytes.NewReader([]byte(`{"query":1}`))); err == nil {
		t.Fatal("request on a closed connection succeeded")
	}
	if n := dials.Load(); n != 1 {
		t.Fatalf("dials = %d: a request whose body was already sent was resent", n)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatal("the failed request waited instead of failing at once")
	}
}
