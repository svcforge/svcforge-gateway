package gateway

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/svcforge/service-forge/core/config"
	"github.com/valyala/fasthttp"
)

// newScriptedStreamClient returns a one-connection stream client for a
// startScriptedUpstream address.
func newScriptedStreamClient(t *testing.T, addr string) *streamClient {
	t.Helper()
	s := newStreamClient(func() (net.Conn, error) { return net.Dial("tcp", addr) })
	s.maxConns = 1
	t.Cleanup(s.Close)
	return s
}

func TestStreamClientReadsResponsesWithoutDesync(t *testing.T) {
	for _, tc := range []struct {
		name, first, method string
		status              int
		body                string
	}{
		{
			name:   "small chunked body with trailer",
			first:  "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n3\r\n!!!\r\n0\r\nX-Sum: 5\r\n\r\n",
			method: http.MethodGet, status: 200, body: "hi!!!",
		},
		{
			name:   "204 that claims a chunked body",
			first:  "HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n",
			method: http.MethodGet, status: 204,
		},
		{
			name:   "HEAD with a chunked header",
			first:  "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
			method: http.MethodHead, status: 200,
		},
		{
			name:   "100, 102 and 103 before the response",
			first:  "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: </a.css>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfinal",
			method: http.MethodGet, status: 200, body: "final",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := startScriptedUpstream(t, tc.first)
			s := newScriptedStreamClient(t, addr)
			do := func(method string) *fasthttp.Response {
				t.Helper()
				req := fasthttp.AcquireRequest()
				defer fasthttp.ReleaseRequest(req)
				req.Header.SetMethod(method)
				req.SetRequestURI("http://" + addr + "/")
				resp := &fasthttp.Response{}
				result, err := s.Do(req, resp, time.Now().Add(time.Second))
				if err != nil || result.body != nil {
					t.Fatalf("%s: streamed=%v err=%v", method, result.body != nil, err)
				}
				return resp
			}
			first := do(tc.method)
			if first.StatusCode() != tc.status || string(first.Body()) != tc.body {
				t.Fatalf("first = %d %q, want %d %q", first.StatusCode(), first.Body(), tc.status, tc.body)
			}
			if second := do(http.MethodGet); second.StatusCode() != 200 || string(second.Body()) != "ok" {
				t.Fatalf("second = %d %q, want 200 \"ok\": the connection desynchronized", second.StatusCode(), second.Body())
			}
		})
	}
}

func TestStreamClientRejectsUnaskedSwitchingProtocols(t *testing.T) {
	addr := startScriptedUpstream(t, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n")
	s := newScriptedStreamClient(t, addr)
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("http://" + addr + "/")
	if _, err := s.Do(req, &fasthttp.Response{}, time.Now().Add(time.Second)); !errors.Is(err, errUnexpectedSwitch) {
		t.Fatalf("Do = %v, want errUnexpectedSwitch", err)
	}
	if s.open != 0 {
		t.Fatalf("%d connections open, want the switched one closed", s.open)
	}
}

// streamingGateway returns a gateway for upstream with its route already in
// streaming mode.
func streamingGateway(t *testing.T, upstream string, timeout time.Duration) (*Gateway, string) {
	t.Helper()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Path: "/files/*", Target: upstream, Timeout: timeout})
	gw.httpProxy.streams[0].largeFor = time.Hour
	gw.httpProxy.streams[0].noteBody(-1)
	return gw, serveGateway(t, gw)
}

func TestHTTPRouteStreamingForwardsSmallChunkedBodies(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("j", 10<<10)))
		w.(http.Flusher).Flush() // forces chunked framing
	})
	_, base := streamingGateway(t, upstream.URL, 0)
	resp, err := http.Get(base + "/files/json")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || len(body) != 10<<10 || resp.ContentLength != 10<<10 {
		t.Fatalf("small chunked body: %d bytes, Content-Length %d, %v", len(body), resp.ContentLength, err)
	}
}

func TestHTTPRouteStreamingFailedPrefixFreesConnection(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("c"), 10<<10))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	gw, base := streamingGateway(t, upstream.URL, 0)
	for range 3 {
		resp, err := http.Get(base + "/files/cut")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 for a small chunked body cut short", resp.StatusCode)
		}
	}
	stream := gw.httpProxy.streams[0]
	stream.mu.Lock()
	open := stream.open
	stream.mu.Unlock()
	if open != 0 {
		t.Fatalf("open = %d after failed requests, want 0", open)
	}
}

func TestHTTPRouteStreamingTimesOutTricklingSmallBody(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		for {
			if _, err := w.Write([]byte("tick")); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	})
	_, base := streamingGateway(t, upstream.URL, 200*time.Millisecond)
	resp, err := http.Get(base + "/files/trickle")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504 when a small body of unknown length outlasts the route timeout", resp.StatusCode)
	}
}

func TestHTTPRouteStreamsToHTTP10ClientsWithLength(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		writeHalf(w, true)
		_, _ = w.Write(bytes.Repeat([]byte("b"), streamTestHalf))
	})
	_, base := streamingGateway(t, upstream.URL, 0)
	conn, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("GET /files/big HTTP/1.0\r\nHost: gw\r\n\r\n"))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || len(resp.TransferEncoding) != 0 || resp.ContentLength != 2*streamTestHalf || len(body) != 2*streamTestHalf {
		t.Fatalf("HTTP/1.0: transfer-encoding %v, Content-Length %d, %d bytes, %v", resp.TransferEncoding, resp.ContentLength, len(body), err)
	}
}

func TestHTTPRouteStreamReleasesUpstreamWhenClientStopsReading(t *testing.T) {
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
	gw, base := streamingGateway(t, upstream.URL, 0)
	gw.httpProxy.streams[0].idleTimeout = 200 * time.Millisecond
	conn, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("GET /files/endless HTTP/1.1\r\nHost: gw\r\n\r\n"))
	// Never read: the gateway's writes to this client stall.
	select {
	case <-writeFailed:
	case <-time.After(10 * time.Second):
		t.Fatal("upstream connection still held by a client that stopped reading")
	}
}

// startResettingUpstream answers with a close-delimited body larger than
// the stream buffer limit, then resets the connection.
func startResettingUpstream(t *testing.T) string {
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
			go func() {
				_, _ = bufio.NewReader(conn).ReadString('\n')
				_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"))
				_, _ = conn.Write(bytes.Repeat([]byte("r"), streamBufferLimit+(64<<10)))
				time.Sleep(50 * time.Millisecond)
				_ = conn.(*net.TCPConn).SetLinger(0)
				_ = conn.Close()
			}()
		}
	}()
	return "http://" + listener.Addr().String()
}

func TestHTTPRouteStreamedCloseDelimitedResetIsNotComplete(t *testing.T) {
	_, base := streamingGateway(t, startResettingUpstream(t), 0)
	resp, err := http.Get(base + "/files/reset")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err == nil {
		t.Fatalf("read %d bytes without error after the upstream reset the connection", len(body))
	}
}
