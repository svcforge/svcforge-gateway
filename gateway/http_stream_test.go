package gateway

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/svcforge/service-forge/core/config"
)

const streamTestHalf = 512 << 10

// serveGateway serves gw on a loopback listener and returns its base URL.
// Unlike app.Test, a real listener lets the client see a streamed body
// arrive in parts and a connection close mid-body.
func serveGateway(t *testing.T, gw *Gateway) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = gw.app.Listener(listener) }()
	t.Cleanup(func() {
		// Shutdown waits for every client connection to close, including
		// the idle keep-alive ones http.Get leaves open.
		http.DefaultClient.CloseIdleConnections()
		_ = gw.app.ShutdownWithTimeout(5 * time.Second)
	})
	return "http://" + listener.Addr().String()
}

// largeUpstream serves 1 MiB on /files/warm, which puts a route into
// streaming mode, and hands every other path to handle.
func largeUpstream(t *testing.T, handle http.HandlerFunc, configure ...func(*http.Server)) *httptest.Server {
	t.Helper()
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/files/warm" {
			w.Header().Set("Content-Length", strconv.Itoa(2*streamTestHalf))
			_, _ = w.Write(bytes.Repeat([]byte("w"), 2*streamTestHalf))
			return
		}
		handle(w, r)
	}))
	for _, f := range configure {
		f(upstream.Config)
	}
	upstream.Start()
	t.Cleanup(upstream.Close)
	return upstream
}

// writeHalf writes half of a 1 MiB body, with a Content-Length unless
// chunked, and flushes it to the gateway.
func writeHalf(w http.ResponseWriter, chunked bool) {
	if !chunked {
		w.Header().Set("Content-Length", strconv.Itoa(2*streamTestHalf))
	}
	_, _ = w.Write(bytes.Repeat([]byte("a"), streamTestHalf))
	w.(http.Flusher).Flush()
}

func warmStreaming(t *testing.T, base string) {
	t.Helper()
	resp, err := http.Get(base + "/files/warm")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || len(body) != 2*streamTestHalf {
		t.Fatalf("warm-up GET = %d, %d bytes, %v", resp.StatusCode, len(body), err)
	}
}

func TestHTTPRouteStreamsLargeResponses(t *testing.T) {
	for _, tc := range []struct {
		name      string
		chunked   bool
		firstSize int
	}{
		{"chunked=false", false, streamTestHalf},
		{"chunked=true", true, streamTestHalf},
		// Smaller than the downstream write buffer: without a flush it
		// cannot reach the client while the upstream waits on the gate.
		{"fixed-small-first-write", false, 37},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := make(chan struct{})
			upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
				if !tc.chunked {
					w.Header().Set("Content-Length", strconv.Itoa(2*streamTestHalf))
				}
				_, _ = w.Write(bytes.Repeat([]byte("a"), tc.firstSize))
				w.(http.Flusher).Flush()
				select {
				case <-gate:
				case <-time.After(5 * time.Second):
					panic(http.ErrAbortHandler)
				}
				_, _ = w.Write(bytes.Repeat([]byte("b"), 2*streamTestHalf-tc.firstSize))
			})
			gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/files/*", Target: upstream.URL})
			base := serveGateway(t, gw)
			warmStreaming(t, base)
			if !gw.httpProxy.streams[0].active(monoNow()) {
				t.Fatal("a 1 MiB response did not put the route into streaming mode")
			}

			start := time.Now()
			resp, err := http.Get(base + "/files/gated")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			first := make([]byte, tc.firstSize)
			if n, err := io.ReadFull(resp.Body, first); err != nil {
				t.Fatalf("first segment: got %d of %d bytes: %v", n, len(first), err)
			}
			if !bytes.Equal(first, bytes.Repeat([]byte("a"), tc.firstSize)) {
				t.Fatal("first segment was corrupted")
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("first segment arrived after %v: the gateway buffered the body", elapsed)
			}
			close(gate)
			rest, err := io.ReadAll(resp.Body)
			if err != nil || !bytes.Equal(rest, bytes.Repeat([]byte("b"), 2*streamTestHalf-tc.firstSize)) {
				t.Fatalf("remaining body = %d bytes, %v", len(rest), err)
			}
			if want := int64(-1); tc.chunked && resp.ContentLength != want || !tc.chunked && resp.ContentLength != 2*streamTestHalf {
				t.Fatalf("Content-Length = %d", resp.ContentLength)
			}
		})
	}
}

func TestHTTPRouteStreamedTruncationClosesClientConnection(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		t.Run("chunked="+strconv.FormatBool(chunked), func(t *testing.T) {
			upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
				writeHalf(w, chunked)
				panic(http.ErrAbortHandler) // drop the connection mid-body
			})
			gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/files/*", Target: upstream.URL})
			base := serveGateway(t, gw)
			warmStreaming(t, base)

			resp, err := http.Get(base + "/files/cut")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want the upstream's 200 sent before the cut", resp.StatusCode)
			}
			body, err := io.ReadAll(resp.Body)
			if err == nil {
				t.Fatalf("read %d bytes without error: a cut-off body looked complete", len(body))
			}
		})
	}
}

func TestHTTPRouteStreamTimeoutCoversHeadersOnly(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/late": // headers after the route timeout
			time.Sleep(300 * time.Millisecond)
			writeHalf(w, false)
		case "/files/slow": // body takes longer than the route timeout, with short pauses
			writeHalf(w, false)
			for range 4 {
				time.Sleep(80 * time.Millisecond)
				_, _ = w.Write(bytes.Repeat([]byte("b"), streamTestHalf/4))
				w.(http.Flusher).Flush()
			}
		case "/files/stall": // body stops for longer than the idle timeout
			writeHalf(w, false)
			time.Sleep(time.Second)
			_, _ = w.Write(bytes.Repeat([]byte("b"), streamTestHalf))
		}
	})
	gw, base := streamingGateway(t, upstream.URL, 100*time.Millisecond)
	gw.httpProxy.streams[0].idleTimeout = 200 * time.Millisecond

	resp, err := http.Get(base + "/files/late")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("late headers: status = %d, want 504", resp.StatusCode)
	}

	resp, err = http.Get(base + "/files/slow")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || len(body) != 2*streamTestHalf {
		t.Fatalf("slow body: status = %d, %d bytes, %v; the route timeout must not cover the body", resp.StatusCode, len(body), err)
	}

	resp, err = http.Get(base + "/files/stall")
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if err == nil {
		t.Fatalf("stalled body: read %d bytes without error, want the idle timeout to cut it", len(body))
	}
}

func TestHTTPRouteStreamingModeKeepsSmallResponsesBuffered(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/files/small-cut" {
			w.Header().Set("Content-Length", "1000")
			_, _ = w.Write([]byte("partial"))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		_, _ = w.Write([]byte("small"))
	})
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: upstream.URL})
	stream := gw.httpProxy.streams[0]
	stream.largeFor = 500 * time.Millisecond
	base := serveGateway(t, gw)
	warmStreaming(t, base)
	requireStreaming := func() {
		t.Helper()
		if !stream.active(monoNow()) {
			t.Fatal("route left streaming mode before the request; the test would not exercise it")
		}
	}

	requireStreaming()
	resp, err := http.Get(base + "/files/small-cut")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("small truncated body: status = %d, want 503", resp.StatusCode)
	}
	requireStreaming()
	resp, err = http.Head(base + "/files/warm")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ContentLength != 2*streamTestHalf {
		t.Fatalf("HEAD = %d, Content-Length %d", resp.StatusCode, resp.ContentLength)
	}
	requireStreaming()
	resp, err = http.Get(base + "/files/small")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "small" {
		t.Fatalf("small body = %q", body)
	}

	time.Sleep(600 * time.Millisecond)
	if stream.active(monoNow()) {
		t.Fatal("route still streaming after largeFor without large responses")
	}
}

func TestHTTPRouteStreamingReusesUpstreamConnections(t *testing.T) {
	var opened atomic.Int32
	upstream := largeUpstream(t, func(http.ResponseWriter, *http.Request) {}, func(s *http.Server) {
		s.ConnState = func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				opened.Add(1)
			}
		}
	})
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/files/*", Target: upstream.URL})
	base := serveGateway(t, gw)
	for range 6 {
		warmStreaming(t, base)
	}
	// One pipelined connection for the first request, one streaming
	// connection for the rest.
	if got := opened.Load(); got > 2 {
		t.Fatalf("upstream saw %d connections for 6 sequential requests, want at most 2", got)
	}
}

func TestHTTPRouteStreamClosesUpstreamWhenClientLeaves(t *testing.T) {
	writeFailed := make(chan struct{})
	upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(1<<30))
		chunk := bytes.Repeat([]byte("a"), 64<<10)
		for {
			if _, err := w.Write(chunk); err != nil {
				close(writeFailed)
				return
			}
		}
	})
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/files/*", Target: upstream.URL})
	base := serveGateway(t, gw)
	warmStreaming(t, base)

	resp, err := http.Get(base + "/files/endless")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(resp.Body, make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close() // closes the connection: the body was not read to its end
	select {
	case <-writeFailed:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream kept sending after the client left")
	}
}

func TestHTTPRouteStreamRetriesIdempotentRequestOnStaleConnection(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("fresh"))
	}, func(s *http.Server) { s.IdleTimeout = 20 * time.Millisecond })
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/files/*", Target: upstream.URL})
	base := serveGateway(t, gw)
	warmStreaming(t, base)
	warmStreaming(t, base) // leaves an idle streaming connection
	time.Sleep(100 * time.Millisecond)

	resp, err := http.Get(base + "/files/again")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "fresh" {
		t.Fatalf("GET after the upstream closed the idle connection = %d %q", resp.StatusCode, body)
	}
}
