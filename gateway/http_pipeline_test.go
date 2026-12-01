package gateway

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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
