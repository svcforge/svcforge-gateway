package gateway

import (
	"bufio"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

// startScriptedUpstream answers the requests on each connection, in order,
// with the raw responses in script, then with "ok".
func startScriptedUpstream(t *testing.T, script ...string) string {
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
				defer conn.Close()
				br := bufio.NewReader(conn)
				for i := 0; ; i++ {
					for { // request line and headers; these requests have no body
						line, err := br.ReadString('\n')
						if err != nil {
							return
						}
						if line == "\r\n" {
							break
						}
					}
					resp := "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
					if i < len(script) {
						resp = script[i]
					}
					if _, err := conn.Write([]byte(resp)); err != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String()
}

func TestPipelineClientReadsResponsesWithoutDesync(t *testing.T) {
	for _, tc := range []struct {
		name, first, method string
		status              int
		body, trailer       string
	}{
		{
			name:   "chunked body with trailer",
			first:  "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-Sum\r\n\r\n2\r\nhi\r\n3\r\n!!!\r\n0\r\nX-Sum: 5\r\n\r\n",
			method: http.MethodGet, status: 200, body: "hi!!!", trailer: "5",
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
			name:   "status below 100 with a body",
			first:  "HTTP/1.1 099 Odd\r\nContent-Length: 3\r\n\r\nodd",
			method: http.MethodGet, status: 99, body: "odd",
		},
		{
			name:   "100 Continue before the response",
			first:  "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 201 Created\r\nContent-Length: 3\r\n\r\nnew",
			method: http.MethodGet, status: 201, body: "new",
		},
		{
			name:   "102 and 103 before the response",
			first:  "HTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: </a.css>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfinal",
			method: http.MethodGet, status: 200, body: "final",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := startScriptedUpstream(t, tc.first)
			client := newPipelineClient(addr)
			client.maxConns = 1
			client.stallAfter = time.Hour
			t.Cleanup(client.Close)
			do := func(method string) *fasthttp.Response {
				t.Helper()
				req := fasthttp.AcquireRequest()
				defer fasthttp.ReleaseRequest(req)
				req.Header.SetMethod(method)
				req.SetRequestURI("http://" + addr + "/")
				resp := &fasthttp.Response{}
				if err := client.Do(req, resp, time.Second); err != nil {
					t.Fatalf("%s: %v", method, err)
				}
				return resp
			}

			first := do(tc.method)
			if first.StatusCode() != tc.status || string(first.Body()) != tc.body {
				t.Fatalf("first = %d %q, want %d %q", first.StatusCode(), first.Body(), tc.status, tc.body)
			}
			if got := string(first.Header.Peek("X-Sum")); got != tc.trailer {
				t.Fatalf("trailer X-Sum = %q, want %q", got, tc.trailer)
			}
			// The next response on the same connection must still parse.
			if second := do(http.MethodGet); second.StatusCode() != 200 || string(second.Body()) != "ok" {
				t.Fatalf("second = %d %q, want 200 \"ok\"", second.StatusCode(), second.Body())
			}
			if n := len(*client.conns.Load()); n != 1 {
				t.Fatalf("%d connections, want the first one reused", n)
			}
		})
	}
}

// resetAfter serves one connection: it writes raw, waits for the reader to
// consume it, then resets the connection (RST, not FIN).
func resetAfter(t *testing.T, raw string) net.Conn {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		_, _ = conn.Write([]byte(raw))
		time.Sleep(50 * time.Millisecond)
		_ = conn.(*net.TCPConn).SetLinger(0)
		_ = conn.Close()
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestReadResponseConnectionReset(t *testing.T) {
	t.Run("short body with Content-Length is an error", func(t *testing.T) {
		conn := resetAfter(t, "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc")
		var resp fasthttp.Response
		if err := readResponse(&resp, bufio.NewReader(conn)); err == nil {
			t.Fatalf("short body %q read without an error", resp.Body())
		}
	})
	t.Run("reset ends a close-delimited body", func(t *testing.T) {
		// With no Content-Length the body ends when the connection does; a
		// reset after the last byte is how many servers close a connection
		// that still has unread pipelined requests. fasthttp accepts it too.
		conn := resetAfter(t, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nwhole body")
		var resp fasthttp.Response
		if err := readResponse(&resp, bufio.NewReader(conn)); err != nil {
			t.Fatalf("close-delimited body: %v", err)
		}
		if string(resp.Body()) != "whole body" {
			t.Fatalf("body = %q, want %q", resp.Body(), "whole body")
		}
	})
}

func TestPipelineClientBoundsKeptBodyBytes(t *testing.T) {
	// Kept calls hold their body buffers, so an idle route keeps memory;
	// the total is capped, and buffers past the cap or the per-buffer
	// limit are dropped while the calls themselves are kept.
	client := newPipelineClient("127.0.0.1:1")
	calls := make([]*pipeCall, 0, 4)
	for range 4 {
		call := client.acquireCall()
		call.resp.SwapBody(make([]byte, 100))
		calls = append(calls, call)
	}
	client.keptBodyBudget = 250
	for _, call := range calls {
		client.releaseCall(call)
	}
	kept := 0
	for range 4 {
		call := client.acquireCall()
		if cap(call.resp.Body()) > 0 {
			kept++
		}
	}
	if kept != 2 {
		t.Fatalf("%d calls kept their 100-byte buffers under a 250-byte budget, want 2", kept)
	}
	if got := client.keptBodyBytes.Load(); got != 0 {
		t.Fatalf("kept body bytes after reacquiring every call = %d, want 0", got)
	}

	big := client.acquireCall()
	big.resp.SwapBody(make([]byte, pipelineMaxKeptBody+1))
	client.keptBodyBudget = 1 << 30
	client.releaseCall(big)
	if call := client.acquireCall(); cap(call.resp.Body()) != 0 {
		t.Fatalf("kept a %d-byte buffer, want buffers over %d dropped", cap(call.resp.Body()), pipelineMaxKeptBody)
	}
}

func TestPipelineClientBodilessResponsesDoNotReuseEarlierBodies(t *testing.T) {
	// Calls keep their body buffers between requests. A response with no
	// body (HEAD, 204, 304) must not hand on the bytes of whatever the call
	// carried before, which may belong to another client.
	big := strings.Repeat("s", 64<<10)
	first := "HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\n" + big
	for _, tc := range []struct {
		name, method, next string
		status, length     int
	}{
		{"HEAD", http.MethodHead, "HTTP/1.1 200 OK\r\nContent-Length: 42\r\n\r\n", 200, 42},
		// fasthttp reports -2 (unknown) for a 204 without Content-Length.
		{"204", http.MethodGet, "HTTP/1.1 204 No Content\r\n\r\n", 204, -2},
		{"304", http.MethodGet, "HTTP/1.1 304 Not Modified\r\nContent-Length: 42\r\n\r\n", 304, 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := startScriptedUpstream(t, first, tc.next)
			client := newPipelineClient(addr)
			client.maxConns = 1
			client.stallAfter = time.Hour
			t.Cleanup(client.Close)
			do := func(method string) *fasthttp.Response {
				t.Helper()
				req := fasthttp.AcquireRequest()
				defer fasthttp.ReleaseRequest(req)
				req.Header.SetMethod(method)
				req.SetRequestURI("http://" + addr + "/")
				resp := &fasthttp.Response{}
				if err := client.Do(req, resp, time.Second); err != nil {
					t.Fatalf("%s: %v", method, err)
				}
				return resp
			}
			if got := len(do(http.MethodGet).Body()); got != len(big) {
				t.Fatalf("first body = %d bytes, want %d", got, len(big))
			}
			resp := do(tc.method)
			if resp.StatusCode() != tc.status || len(resp.Body()) != 0 {
				t.Fatalf("%s = %d with %d body bytes, want %d with none", tc.name, resp.StatusCode(), len(resp.Body()), tc.status)
			}
			if got := resp.Header.ContentLength(); got != tc.length {
				t.Fatalf("Content-Length = %d, want the upstream's %d", got, tc.length)
			}
		})
	}
}
