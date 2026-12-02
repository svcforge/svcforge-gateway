package gateway

import (
	"bufio"
	"bytes"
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
)

const uploadHalf = 512 << 10

// countingUpstream counts the request body bytes it has received in got,
// and answers with the total.
func countingUpstream(t *testing.T, got *atomic.Int64) string {
	t.Helper()
	upstream := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 32<<10)
		for {
			n, err := r.Body.Read(buf)
			got.Add(int64(n))
			if err != nil {
				break
			}
		}
		_, _ = fmt.Fprintf(w, "%d", got.Load())
	})
	return upstream.URL
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestHTTPRouteStreamsLargeUploads(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		t.Run("chunked="+strconv.FormatBool(chunked), func(t *testing.T) {
			var got atomic.Int64
			gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: countingUpstream(t, &got)})
			base := serveGateway(t, gw)

			pr, pw := io.Pipe()
			req, _ := http.NewRequest(http.MethodPost, base+"/files/up", pr)
			if !chunked {
				req.ContentLength = 2 * uploadHalf
			}
			done := make(chan *http.Response, 1)
			go func() {
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Error(err)
				}
				done <- resp
			}()
			_, _ = pw.Write(bytes.Repeat([]byte("a"), uploadHalf))
			// The upstream must see the first half before the client
			// sends the second: a gateway that buffers whole bodies would
			// wait here forever.
			waitFor(t, "the first half upstream", func() bool { return got.Load() >= uploadHalf-64<<10 })
			_, _ = pw.Write(bytes.Repeat([]byte("b"), uploadHalf))
			_ = pw.Close()
			resp := <-done
			if resp == nil {
				return
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || string(body) != strconv.Itoa(2*uploadHalf) {
				t.Fatalf("upload = %d %q, want 200 and %d bytes upstream", resp.StatusCode, body, 2*uploadHalf)
			}
		})
	}
}

// postRaw sends a POST of n bytes, with a Content-Length unless chunked, and
// returns the status.
func postRaw(t *testing.T, url string, n int, chunked bool) int {
	t.Helper()
	var body io.Reader = bytes.NewReader(bytes.Repeat([]byte("x"), n))
	if chunked {
		body = io.MultiReader(body) // hides the length from net/http
	}
	req, _ := http.NewRequest(http.MethodPost, url, body)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		// The gateway may close the connection while the client is
		// still sending; that is fine as long as it answered first.
		t.Logf("POST %d bytes: %v", n, err)
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestHTTPRouteRejectsUploadsOverBodyLimit(t *testing.T) {
	var got atomic.Int64
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: countingUpstream(t, &got)})
	base := serveGateway(t, gw)
	over := fiber.DefaultBodyLimit + 1<<20
	for _, chunked := range []bool{false, true} {
		if status := postRaw(t, base+"/files/big", over, chunked); status != http.StatusRequestEntityTooLarge && status != 0 {
			t.Fatalf("chunked=%v: status = %d, want 413", chunked, status)
		}
	}
	if status := postRaw(t, base+"/files/ok", fiber.DefaultBodyLimit, true); status != http.StatusOK {
		t.Fatalf("upload at the limit: status = %d", status)
	}
}

func TestNonHTTPRouteBoundsLargeChunkedBodies(t *testing.T) {
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: "http://127.0.0.1:1"})
	gw.app.Post("/local", func(c *fiber.Ctx) error {
		return c.SendString(strconv.Itoa(len(c.Body())))
	})
	base := serveGateway(t, gw)
	if status := postRaw(t, base+"/local", fiber.DefaultBodyLimit+1<<20, true); status != http.StatusRequestEntityTooLarge && status != 0 {
		t.Fatalf("over the limit: status = %d, want 413", status)
	}
	req, _ := http.NewRequest(http.MethodPost, base+"/local", io.MultiReader(bytes.NewReader(make([]byte, 300<<10))))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != strconv.Itoa(300<<10) {
		t.Fatalf("handler saw a %s-byte body, want %d", body, 300<<10)
	}
}

func TestHTTPRouteUnreadUploadDoesNotDesyncConnection(t *testing.T) {
	// Nothing listens upstream, so the request fails before its body is
	// read. The body hides a second request where fasthttp's 8 KiB
	// prefetch ends; it must never be parsed as one.
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: "http://127.0.0.1:1"})
	var smuggled atomic.Bool
	gw.app.Get("/smuggled", func(c *fiber.Ctx) error {
		smuggled.Store(true)
		return c.SendString("smuggled")
	})
	base := serveGateway(t, gw)

	const total = 300 << 10
	hidden := "GET /smuggled HTTP/1.1\r\nHost: gw\r\nContent-Length: "
	pad := 8 << 10
	restLen := total - pad - len(hidden)
	// Make the hidden request's own body swallow the rest exactly.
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
		_, _ = fmt.Fprintf(conn, "POST /files/x HTTP/1.1\r\nHost: gw\r\nContent-Length: %d\r\n\r\n%s", total, body)
	}()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(conn)
	for {
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			break // connection closed: fine
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if smuggled.Load() {
		t.Fatal("bytes of an unread request body were parsed as a request")
	}
}

func TestHTTPRouteForwardsEarlyResponseToUpload(t *testing.T) {
	upstream := largeUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized) // without reading the body
	})
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: upstream.URL})
	base := serveGateway(t, gw)
	if status := postRaw(t, base+"/files/secret", 2<<20, false); status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want the upstream's 401", status)
	}
}

func TestHTTPRouteUploadTimeouts(t *testing.T) {
	var got atomic.Int64
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/files/*", Target: countingUpstream(t, &got), Timeout: 200 * time.Millisecond})
	gw.httpProxy.streams[1].idleTimeout = 300 * time.Millisecond // the uploads pool
	base := serveGateway(t, gw)

	send := func(pause time.Duration) (int, error) {
		pr, pw := io.Pipe()
		go func() {
			for i := range 4 {
				if i > 0 {
					time.Sleep(pause)
				}
				if _, err := pw.Write(bytes.Repeat([]byte("u"), 128<<10)); err != nil {
					return
				}
			}
			_ = pw.Close()
		}()
		req, _ := http.NewRequest(http.MethodPost, base+"/files/slow", pr)
		req.ContentLength = 4 * 128 << 10
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err
		}
		resp.Body.Close()
		return resp.StatusCode, nil
	}
	// 450ms in total, longer than the route timeout, with short pauses.
	if status, err := send(150 * time.Millisecond); err != nil || status != http.StatusOK {
		t.Fatalf("slow upload: status = %d, %v; the route timeout must not cover the upload", status, err)
	}
	// A pause longer than the idle timeout fails the request.
	got.Store(0)
	if status, _ := send(time.Second); status == http.StatusOK {
		t.Fatal("upload stalled past the idle timeout succeeded")
	}
	if got.Load() >= 4*128<<10 {
		t.Fatal("upstream received the whole stalled upload")
	}
}
