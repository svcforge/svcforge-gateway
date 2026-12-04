package gateway

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svcforge/service-forge/core/config"
	"github.com/valyala/fasthttp"
)

func newPipelineTestServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *pipelineClient) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := newPipelineClient(strings.TrimPrefix(server.URL, "http://"))
	// These tests call the client directly, with no pool to fall back to, so
	// a slow read on a loaded machine must not start a bypass. Stall tests
	// lower it again.
	client.stallAfter = time.Hour
	t.Cleanup(client.Close)
	return server, client
}

func pipelineGet(t *testing.T, client *pipelineClient, server *httptest.Server, method, path string, timeout time.Duration) (*fasthttp.Response, error) {
	t.Helper()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(method)
	req.SetRequestURI(server.URL + path)
	resp := &fasthttp.Response{}
	return resp, client.Do(req, resp, timeout)
}

func TestPipelineClientConcurrentResponsesMatchRequests(t *testing.T) {
	server, client := newPipelineTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Path", r.URL.Path)
		_, _ = io.WriteString(w, r.URL.Path)
	})
	const workers, perWorker = 64, 50
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := range workers {
		wg.Go(func() {
			for i := range perWorker {
				path := fmt.Sprintf("/w%d/r%d", worker, i)
				resp, err := pipelineGet(t, client, server, http.MethodGet, path, time.Second)
				if err != nil {
					errs <- err
					return
				}
				if string(resp.Body()) != path || string(resp.Header.Peek("X-Path")) != path {
					errs <- fmt.Errorf("request %s got body %q header %q", path, resp.Body(), resp.Header.Peek("X-Path"))
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if n := len(*client.conns.Load()); n == 0 || n > defaultPipelineConns {
		t.Fatalf("pipeline used %d connections, want 1..%d", n, defaultPipelineConns)
	}
}

func TestPipelineClientHeadDoesNotDesyncConnection(t *testing.T) {
	server, client := newPipelineTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "5")
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, "hello")
		}
	})
	if _, err := pipelineGet(t, client, server, http.MethodHead, "/head", time.Second); err != nil {
		t.Fatalf("HEAD: %v", err)
	}
	resp, err := pipelineGet(t, client, server, http.MethodGet, "/get", time.Second)
	if err != nil || string(resp.Body()) != "hello" {
		t.Fatalf("GET after HEAD body=%q err=%v", resp.Body(), err)
	}
}

func TestPipelineClientRetriesAfterUpstreamClose(t *testing.T) {
	var requests atomic.Int32
	server, client := newPipelineTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1)%2 == 1 {
			w.Header().Set("Connection", "close")
		}
		_, _ = io.WriteString(w, "ok")
	})
	for i := range 10 {
		resp, err := pipelineGet(t, client, server, http.MethodGet, "/close", time.Second)
		if err != nil || string(resp.Body()) != "ok" {
			t.Fatalf("request %d body=%q err=%v", i, resp.Body(), err)
		}
	}
}

func TestPipelineClientTimeoutRecovers(t *testing.T) {
	server, client := newPipelineTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(200 * time.Millisecond)
		}
		_, _ = io.WriteString(w, "ok")
	})
	if _, err := pipelineGet(t, client, server, http.MethodGet, "/slow", 20*time.Millisecond); !errors.Is(err, fasthttp.ErrTimeout) {
		t.Fatalf("slow request err = %v, want timeout", err)
	}
	resp, err := pipelineGet(t, client, server, http.MethodGet, "/fast", time.Second)
	if err != nil || string(resp.Body()) != "ok" {
		t.Fatalf("request after timeout body=%q err=%v", resp.Body(), err)
	}
}

func TestPipelineClientReportsSaturation(t *testing.T) {
	release := make(chan struct{})
	server, client := newPipelineTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		<-release
		_, _ = io.WriteString(w, "ok")
	})
	client.maxConns, client.maxInflight = 1, 1
	done := make(chan error, 1)
	go func() {
		_, err := pipelineGet(t, client, server, http.MethodGet, "/blocked", 2*time.Second)
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		conns := *client.conns.Load()
		if len(conns) == 1 && conns[0].inflight.Load() == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first request never became in-flight")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := pipelineGet(t, client, server, http.MethodGet, "/overflow", time.Second); !errors.Is(err, errPipelineSaturated) {
		t.Fatalf("overflow err = %v, want saturation", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("blocked request: %v", err)
	}
}

func TestPipelineClientClosedRejectsRequests(t *testing.T) {
	server, client := newPipelineTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	if _, err := pipelineGet(t, client, server, http.MethodGet, "/", time.Second); err != nil {
		t.Fatal(err)
	}
	client.Close()
	if _, err := pipelineGet(t, client, server, http.MethodGet, "/", time.Second); !errors.Is(err, errPipelineClosed) {
		t.Fatalf("closed client err = %v", err)
	}
}

func TestPipelinedRouteSendsBodies(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, _ = fmt.Fprintf(w, "%s %s", r.Method, body)
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/items", Target: upstream.URL})
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		resp, err := gw.app.Test(httptest.NewRequest(method, "/items", strings.NewReader("payload")))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if want := method + " payload"; string(body) != want {
			t.Fatalf("%s through pipelined route = %q, want %q", method, body, want)
		}
	}
	if n := len(*gw.httpProxy.pipelines[0].conns.Load()); n == 0 {
		t.Fatal("requests with bodies did not use a pipelined connection")
	}
}

// dropFirstRequestServer reads one request per connection and closes the
// first connection without responding; later connections answer normally.
func dropFirstRequestServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		if requests.Add(1) == 1 {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

func TestPipelineClientDoesNotResendNonIdempotentRequest(t *testing.T) {
	server, requests := dropFirstRequestServer(t)
	client := newPipelineClient(strings.TrimPrefix(server.URL, "http://"))
	t.Cleanup(client.Close)
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(http.MethodPost)
	req.SetRequestURI(server.URL + "/order")
	req.SetBodyString("buy")
	err := client.Do(req, &fasthttp.Response{}, time.Second)
	var retry *pipelineRetryError
	if !errors.As(err, &retry) {
		t.Fatalf("POST on dropped connection err = %v, want connection failure", err)
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("upstream saw %d POST requests, want exactly 1", n)
	}
}

func TestPipelineClientResendsIdempotentRequest(t *testing.T) {
	server, requests := dropFirstRequestServer(t)
	client := newPipelineClient(strings.TrimPrefix(server.URL, "http://"))
	t.Cleanup(client.Close)
	resp, err := pipelineGet(t, client, server, http.MethodGet, "/item", time.Second)
	if err != nil || string(resp.Body()) != "ok" {
		t.Fatalf("GET after dropped connection body=%q err=%v", resp.Body(), err)
	}
	if n := requests.Load(); n != 2 {
		t.Fatalf("upstream saw %d GET requests, want 2", n)
	}
}

func TestPipelineable(t *testing.T) {
	for _, tc := range []struct {
		method, body, expect string
		want                 bool
	}{
		{http.MethodGet, "", "", true},
		{http.MethodHead, "", "", true},
		{http.MethodGet, "x", "", true},
		{http.MethodPost, "x", "", true},
		{http.MethodPut, "", "", true},
		{http.MethodDelete, "", "", true},
		{http.MethodPost, "x", "100-continue", false},
		{http.MethodConnect, "", "", false},
	} {
		req := &fasthttp.Request{}
		req.Header.SetMethod(tc.method)
		req.SetBodyString(tc.body)
		if tc.expect != "" {
			req.Header.Set("Expect", tc.expect)
		}
		if got := pipelineable(req); got != tc.want {
			t.Errorf("pipelineable(%s, %q, expect=%q) = %v, want %v", tc.method, tc.body, tc.expect, got, tc.want)
		}
	}
}

func TestIdempotentRequest(t *testing.T) {
	for method, want := range map[string]bool{
		http.MethodGet: true, http.MethodHead: true, http.MethodOptions: true,
		http.MethodPost: false, http.MethodPut: false, http.MethodPatch: false, http.MethodDelete: false,
	} {
		req := &fasthttp.Request{}
		req.Header.SetMethod(method)
		if got := idempotentRequest(req); got != want {
			t.Errorf("idempotentRequest(%s) = %v, want %v", method, got, want)
		}
	}
	req := &fasthttp.Request{}
	req.SetBodyString("x")
	if idempotentRequest(req) {
		t.Error("GET with a body must not be resent")
	}
}

// startSlowFastUpstream answers /slow after release is closed and anything
// else at once. Go's HTTP server, like most, handles pipelined requests on
// one connection one at a time, in order.
func startSlowFastUpstream(t *testing.T) (url string, slowArrived *atomic.Int32, release chan struct{}) {
	t.Helper()
	slowArrived = new(atomic.Int32)
	release = make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/slow") {
			slowArrived.Add(1)
			<-release
		}
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		upstream.Close()
	})
	return upstream.URL, slowArrived, release
}

func TestHTTPRouteFastRequestsDoNotWaitBehindSlowPipelinedRequests(t *testing.T) {
	// The route's only pipelined connection is stuck on a slow response.
	// Fast requests on the same route must not queue behind it (head-of-line
	// blocking): the route has to notice the stall and use the pool.
	target, slowArrived, release := startSlowFastUpstream(t)
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/r/*", Target: target})
	gw.httpProxy.pipelines[0].maxConns = 1

	slow := getStatuses(t, gw, "/r/slow", 1)
	for deadline := time.Now().Add(2 * time.Second); slowArrived.Load() < 1 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if slowArrived.Load() != 1 {
		t.Fatal("slow request did not reach the upstream")
	}
	time.Sleep(gw.httpProxy.pipelines[0].stallAfter + 10*time.Millisecond) // visibly stalled

	start := time.Now()
	fast := getStatuses(t, gw, "/r/fast", 20)
	for range 20 {
		if status := <-fast; status != http.StatusOK {
			t.Fatalf("fast status = %d", status)
		}
	}
	if waited := time.Since(start); waited > 500*time.Millisecond {
		t.Fatalf("fast requests took %v behind a stalled slow request, want well under the slow response time", waited)
	}
	close(release)
	if status := <-slow; status != http.StatusOK {
		t.Fatalf("slow status = %d", status)
	}
}

func TestHTTPRouteResumesPipeliningAfterStallBypass(t *testing.T) {
	target, slowArrived, release := startSlowFastUpstream(t)
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/r/*", Target: target})
	pipeline := gw.httpProxy.pipelines[0]
	pipeline.maxConns = 1
	pipeline.bypassFor = time.Hour

	slow := getStatuses(t, gw, "/r/slow", 1)
	for deadline := time.Now().Add(2 * time.Second); slowArrived.Load() < 1 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(pipeline.stallAfter + 10*time.Millisecond)
	if status := <-getStatuses(t, gw, "/r/fast", 1); status != http.StatusOK {
		t.Fatalf("fast status during stall = %d", status)
	}
	if _, _, err := pipeline.pick(time.Time{}); !errors.Is(err, errPipelineSaturated) {
		t.Fatalf("pick during bypass = %v, want errPipelineSaturated", err)
	}

	close(release)
	if status := <-slow; status != http.StatusOK {
		t.Fatalf("slow status = %d", status)
	}
	pipeline.bypassUntil.Store(0) // end the bypass; the ramp has its own test
	if _, _, err := pipeline.pick(time.Time{}); err != nil {
		t.Fatalf("pick after bypass = %v, want a pipelined connection", err)
	}
	if status := <-getStatuses(t, gw, "/r/fast", 1); status != http.StatusOK {
		t.Fatalf("fast status after bypass = %d", status)
	}
}

// stallAndRecover puts client into bypass with a request that blocks until
// it is released, then waits until that request is done and the bypass is
// over. stallAfter must be short enough for the blocked request to stall.
func stallAndRecover(t *testing.T, client *pipelineClient, server *httptest.Server, release chan<- struct{}) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := pipelineGet(t, client, server, http.MethodGet, "/blocked", 2*time.Second)
		done <- err
	}()
	waitInflight(t, client, 1)
	time.Sleep(client.stallAfter + 5*time.Millisecond)
	if _, _, err := client.pick(time.Time{}); !errors.Is(err, errPipelineSaturated) {
		t.Fatalf("pick on a stalled connection = %v, want errPipelineSaturated", err)
	}
	release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatalf("blocked request: %v", err)
	}
	time.Sleep(client.bypassFor + 10*time.Millisecond)
}

func waitInflight(t *testing.T, client *pipelineClient, want int32) {
	t.Helper()
	for deadline := time.Now().Add(time.Second); ; {
		conns := *client.conns.Load()
		if len(conns) == 1 && conns[0].inflight.Load() == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("connection never had %d in-flight requests", want)
		}
		time.Sleep(time.Millisecond)
	}
}

func newBlockingPipeline(t *testing.T) (*httptest.Server, *pipelineClient, chan struct{}) {
	t.Helper()
	release, stop := make(chan struct{}), make(chan struct{})
	server, client := newPipelineTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/blocked" {
			select {
			case <-release:
			case <-stop:
			}
		}
		_, _ = io.WriteString(w, "ok")
	})
	t.Cleanup(func() { close(stop) }) // runs before server.Close
	client.maxConns = 1
	client.stallAfter = 5 * time.Millisecond
	client.bypassFor = 30 * time.Millisecond
	return server, client, release
}

func TestPipelineClientProbesOneRequestPerConnAfterBypass(t *testing.T) {
	// Right after a bypass the upstream may still answer slowly, so a
	// connection takes one request at a time: nothing can queue behind a
	// slow response before the stall is noticed again.
	server, client, release := newBlockingPipeline(t)
	client.rampEvery = time.Hour
	stallAndRecover(t, client, server, release)

	client.stallAfter = time.Hour // isolate the probe limit from stall detection
	done := make(chan error, 1)
	go func() {
		_, err := pipelineGet(t, client, server, http.MethodGet, "/blocked", 2*time.Second)
		done <- err
	}()
	waitInflight(t, client, 1)
	if _, err := pipelineGet(t, client, server, http.MethodGet, "/fast", time.Second); !errors.Is(err, errPipelineSaturated) {
		t.Fatalf("second request during probe = %v, want errPipelineSaturated", err)
	}
	release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatalf("blocked request: %v", err)
	}
}

func TestPipelineClientRampsInflightLimitAfterBypass(t *testing.T) {
	// Pipelining restarts after a bypass the way stallAndRecover shows; the
	// ramp itself is checked against fixed times.
	server, client, release := newBlockingPipeline(t)
	client.rampEvery = time.Hour
	stallAndRecover(t, client, server, release)
	if got := client.inflightLimit(monoNow(), client.bypassUntil.Load()); got != 1 {
		t.Fatalf("limit right after a real bypass = %d, want 1", got)
	}

	client.rampEvery = 100 * time.Millisecond
	step := int64(client.rampEvery)
	const until = int64(10 * time.Second)
	for _, tc := range []struct {
		now  int64
		want int32
	}{
		{until - 1, client.maxInflight}, // still in bypass; pick rejects first
		{until, 1},
		{until + step - 1, 1},
		{until + step, 2},
		{until + 2*step, 4},
		{until + 6*step, client.maxInflight},
		{until + 40*step, client.maxInflight},
	} {
		if got := client.inflightLimit(tc.now, until); got != tc.want {
			t.Errorf("inflightLimit(until%+d) = %d, want %d", tc.now-until, got, tc.want)
		}
	}
	if got := client.inflightLimit(until, 0); got != client.maxInflight {
		t.Errorf("limit without a bypass = %d, want %d", got, client.maxInflight)
	}
	client.rampEvery = 0
	if got := client.inflightLimit(until, until); got != client.maxInflight {
		t.Errorf("limit with ramping off = %d, want %d", got, client.maxInflight)
	}
}

func TestPipelineClientReusesBodyBuffersAcrossGC(t *testing.T) {
	// Every proxied response used to get a freshly allocated body buffer:
	// buffers went back to sync.Pools, which each GC empties, and 64 KiB
	// responses allocated fast enough to run GC hundreds of times a second,
	// so the pools were nearly always empty. Bodies must be read into
	// buffers the client keeps, and copied into the caller's response, which
	// keeps its own buffer.
	const size = 64 << 10
	body := make([]byte, size)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) { ctx.Response.SetBodyRaw(body) }}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Shutdown() })
	client := newPipelineClient(listener.Addr().String())
	client.stallAfter = time.Hour
	t.Cleanup(client.Close)

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("http://" + listener.Addr().String() + "/bytes")
	var resp fasthttp.Response // like a server's per-connection response
	get := func() {
		if err := client.Do(req, &resp, time.Second); err != nil {
			t.Fatal(err)
		}
		if len(resp.Body()) != size {
			t.Fatalf("body = %d bytes, want %d", len(resp.Body()), size)
		}
	}
	for range 5 {
		get()
	}

	const rounds = 20
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range rounds {
		runtime.GC() // twice: sync.Pool keeps one GC's worth in its victim cache
		runtime.GC()
		get()
	}
	runtime.ReadMemStats(&after)
	if perRequest := (after.TotalAlloc - before.TotalAlloc) / rounds; perRequest > 16<<10 {
		t.Fatalf("allocated %d bytes per 64 KiB response after GC, want body buffers reused", perRequest)
	}
}

// Only a finite reusable response may open a pipeline slot before its body
// finishes. Use a raw loopback fixture to observe request bytes on one socket.
func TestPipelineWaitsForFramingBeforeSendingNextRequest(t *testing.T) {
	clientNet, upstream := net.Pipe()
	t.Cleanup(func() { _ = upstream.Close() })
	client := newPipelineClient("unused")
	client.headerGate, client.maxConns, client.stallAfter = true, 1, time.Hour
	client.dialFunc = func(time.Time) (net.Conn, error) { return clientNet, nil }
	t.Cleanup(client.Close)
	t.Cleanup(func() { _ = clientNet.Close() })
	_ = upstream.SetDeadline(time.Now().Add(3 * time.Second))
	arrived := make(chan struct{})
	sendHeader := make(chan struct{})
	serve := make(chan error, 1)
	go func() {
		read := bufio.NewReader(upstream)
		if _, err := http.ReadRequest(read); err != nil {
			serve <- err
			return
		}
		close(arrived)
		select {
		case <-sendHeader:
		case <-t.Context().Done():
			serve <- t.Context().Err()
			return
		}
		if _, err := io.WriteString(upstream, "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n"); err != nil {
			serve <- err
			return
		}
		// Read the next request before giving the first one its body.
		if _, err := http.ReadRequest(read); err != nil {
			serve <- err
			return
		}
		_, err := io.WriteString(upstream, "one!HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntwo!")
		serve <- err
	}()
	do := func(path string) (string, error) {
		req := fasthttp.AcquireRequest()
		defer fasthttp.ReleaseRequest(req)
		req.SetRequestURI("http://upstream.test" + path)
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseResponse(resp)
		err := client.Do(req, resp, 2*time.Second)
		return string(resp.Body()), err
	}
	type outcome struct {
		body string
		err  error
	}
	first := make(chan outcome, 1)
	go func() {
		body, err := do("/first")
		first <- outcome{body, err}
	}()
	select {
	case <-arrived:
	case <-time.After(time.Second):
		t.Fatal("upstream did not receive first request")
	}
	if _, err := do("/too-early"); !errors.Is(err, errPipelineSaturated) {
		t.Fatalf("request before first response headers: got %v, want saturated", err)
	}
	close(sendHeader)
	waitFor(t, "gate reopening after finite response header", func() bool {
		peers := *client.conns.Load()
		return len(peers) == 1 && !peers[0].headerPending.Load()
	})
	if got, err := do("/second"); err != nil || got != "two!" {
		t.Fatalf("second response=%q err=%v", got, err)
	}
	if got := <-first; got.err != nil || got.body != "one!" {
		t.Fatalf("first response=%q err=%v", got.body, got.err)
	}
	if err := <-serve; err != nil {
		t.Fatal(err)
	}
}
