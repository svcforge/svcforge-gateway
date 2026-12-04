package gateway

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svcforge/service-forge/core/app"
	"github.com/svcforge/service-forge/core/config"
	"github.com/valyala/fasthttp"
)

func pipelineDo(t *testing.T, client *pipelineClient, url string) error {
	t.Helper()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(http.MethodGet)
	req.SetRequestURI(url)
	var resp fasthttp.Response
	return client.Do(req, &resp, time.Second)
}

func TestPipelineClientBacksOffAfterDialFailure(t *testing.T) {
	// With the upstream down, every request used to dial, one at a time
	// under the client lock: 8.5k requests/s against 78k-160k for other
	// gateways. After a failed dial, requests fail at once with that error
	// until the backoff ends, and only then does one dial again.
	client := newPipelineClient("127.0.0.1:1")
	client.dialBackoff = time.Hour
	refused := errors.New("connection refused")
	var dials atomic.Int32
	client.dialFunc = func(time.Time) (net.Conn, error) {
		dials.Add(1)
		return nil, refused
	}

	var wg sync.WaitGroup
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pipelineDo(t, client, "http://upstream/"); !errors.Is(err, refused) {
				t.Errorf("err = %v, want the dial error", err)
			}
		}()
	}
	wg.Wait()
	if got := dials.Load(); got != 1 {
		t.Fatalf("%d dials for 200 requests during the backoff, want 1", got)
	}
}

func TestPipelineClientDialsAgainAfterBackoff(t *testing.T) {
	upstream := startScriptedUpstream(t)
	client := newPipelineClient(upstream)
	client.dialBackoff = 30 * time.Millisecond
	client.stallAfter = time.Hour
	t.Cleanup(client.Close)
	var down atomic.Bool
	down.Store(true)
	var dials atomic.Int32
	client.dialFunc = func(time.Time) (net.Conn, error) {
		dials.Add(1)
		if down.Load() {
			return nil, errors.New("connection refused")
		}
		return net.Dial("tcp", upstream)
	}
	url := "http://" + upstream + "/"

	if err := pipelineDo(t, client, url); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("err while down = %v, want connection refused", err)
	}
	down.Store(false)
	if err := pipelineDo(t, client, url); err == nil {
		t.Fatal("request inside the backoff succeeded, want the cached dial error")
	}
	time.Sleep(client.dialBackoff + 10*time.Millisecond)
	if err := pipelineDo(t, client, url); err != nil {
		t.Fatalf("after the backoff: %v", err)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("%d dials, want 2 (one failed, one after the backoff)", got)
	}
	// A successful dial clears the failure: losing the connection later
	// dials again at once.
	for _, pc := range *client.conns.Load() {
		pc.fail(errors.New("test closes the connection"))
	}
	if err := pipelineDo(t, client, url); err != nil {
		t.Fatalf("redial after a successful dial: %v", err)
	}
}

func TestHTTPOriginSharesDialLimitAndRecoversAfterQueueTimeout(t *testing.T) {
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		io.WriteString(w, "ok")
	}))
	t.Cleanup(up.Close)
	cfg := config.Default()
	const budget = 120 * time.Millisecond
	cfg.Gateway.Routes = []config.GatewayRouteConfig{
		{Method: "*", Path: "/first", Target: up.URL, Timeout: budget},
		{Method: "*", Path: "/second", Target: up.URL, Timeout: budget},
	}
	gw := New()
	if err := gw.Init(t.Context(), app.New(cfg, app.WithLogger(noopLogger{}))); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gw.httpProxy.close)
	first, second := gw.httpProxy.pipelines[0], gw.httpProxy.pipelines[1]
	gate := first.dialGate
	if gate != second.dialGate || cap(gate) != upstreamMaxConcurrentDials {
		t.Fatalf("routes do not share the expected origin dial limit")
	}
	second.maxConns = 0 // exercise fallback from a different route
	base := serveGateway(t, gw)
	for range cap(gate) {
		gate <- struct{}{}
	}
	client := &http.Client{Timeout: time.Second}
	check := func(method, path string, body io.Reader, status int) {
		t.Helper()
		req, err := http.NewRequest(method, base+path, body)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != status {
			t.Fatalf("%s %s: status %d, want %d", method, path, resp.StatusCode, status)
		}
	}
	check(http.MethodGet, "/first", nil, http.StatusGatewayTimeout)
	check(http.MethodGet, "/second", nil, http.StatusGatewayTimeout)
	// Hiding the length makes this a streamed upload on the first route.
	check(http.MethodPost, "/first", io.MultiReader(strings.NewReader("body")), http.StatusGatewayTimeout)
	if n := calls.Load(); n != 0 {
		t.Fatalf("upstream saw %d requests while dial slots were blocked", n)
	}
	if first.dialFailure.Load() != nil {
		t.Fatal("a local queue timeout was cached as an upstream outage")
	}
	for range cap(gate) {
		<-gate
	}
	check(http.MethodGet, "/first", nil, http.StatusOK)
	check(http.MethodGet, "/second", nil, http.StatusOK)
	check(http.MethodPost, "/first", io.MultiReader(strings.NewReader("body")), http.StatusOK)
	if n := calls.Load(); n != 3 {
		t.Fatalf("upstream saw %d requests after recovery, want 3", n)
	}
}
