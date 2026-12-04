package gateway

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/svcforge/service-forge/core/config"
)

func TestHTTPEventStreamClosesIdleUpstreamWhenClientDisconnects(t *testing.T) {
	if !supportsSSEPeerWatch {
		t.Skip("this platform does not monitor downstream TCP shutdown")
	}
	const first = "data: first\n\n"
	for _, mode := range []string{"pipeline", "overflow", "warm", "upload"} {
		for _, reset := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reset=%t", mode, reset), func(t *testing.T) {
				ended := make(chan struct{})
				release := make(chan struct{})
				defer close(release)
				up := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/files/health" {
						io.WriteString(w, "ok")
						return
					}
					if r.Method == http.MethodPost {
						if _, err := io.Copy(io.Discard, r.Body); err != nil {
							t.Errorf("upstream upload: %v", err)
							return
						}
					}
					defer close(ended)
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, first)
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
					case <-release: // avoids stranding httptest on a failure
					}
				})
				gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
					Method: "*", Path: "/files/*", Target: up.URL, Timeout: 2 * time.Second,
				})
				pipeline := gw.httpProxy.pipelines[0]
				pipeline.maxConns = 1
				if mode == "overflow" {
					pipeline.maxConns = 0
				}
				t.Cleanup(gw.httpProxy.close)
				base := serveGateway(t, gw)
				if mode == "warm" {
					warmStreaming(t, base)
				}
				conn, err := net.DialTimeout("tcp", strings.TrimPrefix(base, "http://"), time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
				if mode == "upload" {
					fmt.Fprint(conn, "POST /files/events HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
				} else {
					fmt.Fprint(conn, "GET /files/events HTTP/1.1\r\nHost: localhost\r\n\r\n")
				}
				resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
				if err != nil {
					t.Fatal(err)
				}
				b := make([]byte, len(first))
				if _, err := io.ReadFull(resp.Body, b); err != nil || string(b) != first || resp.StatusCode != 200 {
					t.Fatalf("first SSE event: status %d, body %q, %v", resp.StatusCode, b, err)
				}
				if reset {
					if err := conn.(*net.TCPConn).SetLinger(0); err != nil {
						t.Fatal(err)
					}
				}
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}
				select {
				case <-ended:
				case <-time.After(time.Second):
					t.Fatal("upstream remained open after the idle SSE client disconnected")
				}
				if mode == "pipeline" {
					waitFor(t, "the SSE pipeline slot to be returned", func() bool {
						return len(*pipeline.conns.Load()) == 0
					})
				}
				check, err := http.Get(base + "/files/health")
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(check.Body)
				check.Body.Close()
				if err != nil || check.StatusCode != 200 || string(body) != "ok" {
					t.Fatalf("health after disconnect: %d %q %v", check.StatusCode, body, err)
				}
			})
		}
	}
}

func TestHTTPEventStreamStopsPeerWatchBeforeReturningUpstreamToPool(t *testing.T) {
	if !supportsSSEPeerWatch {
		t.Skip("this platform does not monitor downstream TCP shutdown")
	}
	up := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Conn", r.RemoteAddr)
		if r.URL.Path == "/files/events" {
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: done\n\n")
			w.(http.Flusher).Flush()
			return
		}
		io.WriteString(w, "ok")
	})
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/files/*", Target: up.URL})
	t.Cleanup(gw.httpProxy.close)
	base := serveGateway(t, gw)
	warmStreaming(t, base)

	// Close the downstream TCP socket after the SSE completes. A watcher
	// left running would then close the idle upstream before the next GET.
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	exchange := func(path, want string) string {
		t.Helper()
		resp, err := client.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != 200 || string(body) != want {
			t.Fatalf("%s: HTTP %d, body %q, %v", path, resp.StatusCode, body, err)
		}
		return resp.Header.Get("X-Upstream-Conn")
	}
	original := exchange("/files/events", "data: done\n\n")
	time.Sleep(2 * ssePeerCheckInterval)
	if reused := exchange("/files/health", "ok"); original == "" || reused != original {
		t.Fatalf("upstream socket %q was not reused: next socket %q", original, reused)
	}
}
