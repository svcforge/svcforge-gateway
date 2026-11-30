package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/svcforge/service-forge/core/app"
	"github.com/svcforge/service-forge/core/config"
)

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
		{Path: "/api", Target: "http://localhost:9000", Stream: "sse"},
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
