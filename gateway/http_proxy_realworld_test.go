package gateway

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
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
)

// Test ordinary HTTP routes on actual loopback sockets, both before and
// after the route switches pools in response to a large download.
func TestHTTPProxyRealWorld(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), 64<<10)
	const etag = "\"object-v1\""
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, _ = zw.Write([]byte("compressible service response"))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	for _, useTLS := range []bool{false, true} {
		for _, warm := range []bool{false, true} {
			t.Run(fmt.Sprintf("TLS=%v/streamPool=%v", useTLS, warm), func(t *testing.T) {
				upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/proxy/file", "/proxy/warm":
						w.Header().Set("ETag", etag)
						http.ServeContent(w, r, "object.bin", time.Time{}, bytes.NewReader(data))
					case "/proxy/gzip":
						w.Header().Set("Content-Encoding", "gzip")
						w.Header().Set("Vary", "Accept-Encoding")
						_, _ = w.Write(zipped.Bytes())
					case "/proxy/upload":
						h := sha256.New()
						if _, err := io.Copy(h, r.Body); err != nil {
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						_, _ = fmt.Fprintf(w, "%x", h.Sum(nil))
					case "/proxy/login":
						http.SetCookie(w, &http.Cookie{Name: "session", Value: "one", Path: "/", HttpOnly: true})
						http.SetCookie(w, &http.Cookie{Name: "prefs", Value: "two", Path: "/"})
						http.Redirect(w, r, "/proxy/file", http.StatusTemporaryRedirect)
					default:
						_, _ = fmt.Fprint(w, r.URL.RawQuery)
					}
				}))
				if useTLS {
					upstream.StartTLS()
				} else {
					upstream.Start()
				}
				t.Cleanup(upstream.Close)
				gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
					Method: "*", Path: "/proxy/*", Target: upstream.URL, Timeout: 3 * time.Second,
				})
				t.Cleanup(gw.httpProxy.close)
				if useTLS {
					roots := x509.NewCertPool()
					roots.AddCert(upstream.Certificate())
					gw.httpProxy.setTLSConfig(&tls.Config{RootCAs: roots})
				}
				base := serveGateway(t, gw)
				transport := &http.Transport{DisableCompression: true, ExpectContinueTimeout: time.Second}
				t.Cleanup(transport.CloseIdleConnections)
				client := &http.Client{Transport: transport, Timeout: 4 * time.Second,
					CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
				}
				exchange := func(method, path string, headers http.Header) (*http.Response, []byte, error) {
					req, err := http.NewRequest(method, base+path, nil)
					if err != nil {
						return nil, nil, err
					}
					if headers != nil {
						req.Header = headers
					}
					resp, err := client.Do(req)
					if err != nil {
						return nil, nil, err
					}
					defer resp.Body.Close()
					body, err := io.ReadAll(resp.Body)
					return resp, body, err
				}
				check := func(method, path string, headers http.Header, status int, want []byte) *http.Response {
					t.Helper()
					resp, got, err := exchange(method, path, headers)
					if err != nil {
						t.Fatalf("%s %s: %v", method, path, err)
					}
					if resp.StatusCode != status || !bytes.Equal(got, want) {
						t.Fatalf("%s %s: status=%d want=%d; body bytes=%d want=%d", method, path, resp.StatusCode, status, len(got), len(want))
					}
					return resp
				}
				if warm {
					check("GET", "/proxy/warm", nil, 200, data)
				}
				if got := gw.httpProxy.streams[0].active(monoNow()); got != warm {
					t.Fatalf("stream pool active=%v, want %v", got, warm)
				}
				part := check("GET", "/proxy/file", http.Header{"Range": {"bytes=100-299"}}, 206, data[100:300])
				if got, want := part.Header.Get("Content-Range"), fmt.Sprintf("bytes 100-299/%d", len(data)); got != want {
					t.Errorf("Content-Range = %q, want %q", got, want)
				}
				check("GET", "/proxy/file", http.Header{"If-None-Match": {etag}}, 304, nil)
				head := check("HEAD", "/proxy/file", nil, 200, nil)
				if head.ContentLength != int64(len(data)) {
					t.Errorf("HEAD Content-Length = %d, want %d", head.ContentLength, len(data))
				}
				gz := check("GET", "/proxy/gzip", http.Header{"Accept-Encoding": {"gzip"}}, 200, zipped.Bytes())
				if gz.Header.Get("Content-Encoding") != "gzip" || gz.Header.Get("Vary") != "Accept-Encoding" {
					t.Errorf("unexpected compressed-response headers: %v", gz.Header)
				}
				redirect, err := client.Get(base + "/proxy/login")
				if err != nil {
					t.Fatal(err)
				}
				_, err = io.Copy(io.Discard, redirect.Body)
				redirect.Body.Close()
				cookies := redirect.Cookies()
				if err != nil || redirect.StatusCode != 307 || redirect.Header.Get("Location") != "/proxy/file" ||
					len(cookies) != 2 || cookies[0].Name != "session" || !cookies[0].HttpOnly || cookies[1].Name != "prefs" {
					t.Errorf("redirect: status=%d location=%q cookies=%v err=%v", redirect.StatusCode, redirect.Header.Get("Location"), cookies, err)
				}

				for _, n := range []int{4096, 512 << 10} {
					payload := data[:n]
					req, err := http.NewRequest("POST", base+"/proxy/upload", bytes.NewReader(payload))
					if err != nil {
						t.Fatal(err)
					}
					req.Header.Set("Expect", "100-continue")
					resp, err := client.Do(req)
					if err != nil {
						t.Fatalf("Expect upload %d bytes: %v", n, err)
					}
					got, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					if err != nil || resp.StatusCode != 200 || string(got) != fmt.Sprintf("%x", sha256.Sum256(payload)) {
						t.Errorf("Expect upload %d bytes: status=%d digest=%q err=%v", n, resp.StatusCode, got, err)
					}
				}

				// A mix of small requests and downloads on the same route:
				// each downstream response must still match its own request.
				var wg sync.WaitGroup
				for i := 0; i < 20; i++ {
					wg.Add(1)
					go func(id int) {
						defer wg.Done()
						path, want := fmt.Sprintf("/proxy/echo?request=%d", id), []byte(fmt.Sprintf("request=%d", id))
						if id%5 == 0 {
							path, want = "/proxy/file", data
						}
						resp, got, err := exchange("GET", path, nil)
						if err != nil || resp.StatusCode != 200 || !bytes.Equal(got, want) {
							t.Errorf("mixed request %d: response=%v, body bytes=%d, err=%v", id, resp != nil, len(got), err)
						}
					}(i)
				}
				wg.Wait()
			})
		}
	}
}

// An upstream may flush several small events before ending, or never end.
// The client must see each event without waiting for the route timeout.
func TestHTTPProxyRealWorldSSEFirstEvent(t *testing.T) {
	cases := []struct {
		name, method, accept string
		warm, fixed          bool
	}{
		{name: "default/cold", method: "GET"},
		{name: "default/warm", method: "GET", warm: true},
		{name: "default/post-disagrees-with-accept", method: "POST", accept: "application/json"},
		{name: "default/fixed-length", method: "GET", fixed: true},
	}
	const first, second = "data: first\n\n", "event: done\ndata: second\n\n"
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			next := make(chan struct{})
			var hits atomic.Int32
			upstream := largeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/files/health":
					_, _ = io.WriteString(w, "ready")
					return
				case "/files/error":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = io.WriteString(w, "{\"error\":\"busy\"}")
					return
				}
				hits.Add(1)
				body, err := io.ReadAll(r.Body)
				if err != nil || r.Method != tc.method || (tc.method == "POST" && string(body) != "{\"stream\":true}") {
					t.Errorf("upstream saw method=%s, body=%q, err=%v", r.Method, body, err)
				}
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.Header().Set("Cache-Control", "no-cache")
				if tc.fixed {
					w.Header().Set("Content-Length", fmt.Sprint(len(first)+len(second)))
				}
				_, _ = io.WriteString(w, first)
				w.(http.Flusher).Flush()
				select {
				case <-next:
					_, _ = io.WriteString(w, second)
					w.(http.Flusher).Flush()
				case <-r.Context().Done():
				case <-time.After(4 * time.Second):
					panic(http.ErrAbortHandler)
				}
			})
			gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
				Method: "*", Path: "/files/*", Target: upstream.URL,
				Timeout: 400 * time.Millisecond,
			})
			t.Cleanup(gw.httpProxy.close)
			base := serveGateway(t, gw)
			if tc.warm {
				warmStreaming(t, base)
			}

			client := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second}
			t.Cleanup(client.CloseIdleConnections)
			var body io.Reader
			if tc.method == "POST" {
				body = strings.NewReader("{\"stream\":true}")
			}
			req, err := http.NewRequest(tc.method, base+"/files/events", body)
			if err != nil {
				t.Fatal(err)
			}
			if tc.accept != "" {
				req.Header.Set("Accept", tc.accept)
			}
			if tc.method == "POST" {
				req.Header.Set("Content-Type", "application/json")
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" ||
				resp.Header.Get("X-Accel-Buffering") != "no" {
				t.Fatalf("SSE status=%d headers=%v", resp.StatusCode, resp.Header)
			}
			reader := bufio.NewReader(resp.Body)
			got := make([]byte, len(first))
			if _, err := io.ReadFull(reader, got); err != nil || string(got) != first {
				t.Fatalf("first SSE event=%q, err=%v", got, err)
			}
			for _, check := range []struct {
				path, body string
				status     int
			}{
				{"health", "ready", http.StatusOK},
				{"error", "{\"error\":\"busy\"}", http.StatusTooManyRequests},
			} {
				testReq, err := http.NewRequest("GET", base+"/files/"+check.path, nil)
				if err != nil {
					t.Fatal(err)
				}
				if tc.accept != "" {
					testReq.Header.Set("Accept", tc.accept)
				}
				r, err := client.Do(testReq)
				if err != nil {
					t.Fatal(err)
				}
				actual, err := io.ReadAll(r.Body)
				r.Body.Close()
				if r.StatusCode != check.status || err != nil || string(actual) != check.body {
					t.Fatalf("%s during SSE: status=%d body=%q err=%v", check.path, r.StatusCode, actual, err)
				}
			}
			// The response's route timeout is for upstream headers,
			// not the complete SSE exchange.
			time.Sleep(450 * time.Millisecond)
			close(next)
			got, err = io.ReadAll(reader)
			if err != nil || string(got) != second {
				t.Fatalf("second SSE event=%q, err=%v", got, err)
			}
			if got := hits.Load(); got != 1 {
				t.Fatalf("upstream received %d SSE requests, want one", got)
			}
		})
	}
}

// A mixed POST endpoint must not choose its downstream framing from Accept.
func TestHTTPProxyDefaultUsesUpstreamContentType(t *testing.T) {
	const path = "/v1/chat/completions"
	const event = "data: first\n\n"
	const tail = "data: [DONE]\n\n"
	const jsonReply = "{\"ok\":true}"
	next := make(chan struct{})
	var requests atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		body, err := io.ReadAll(r.Body)
		if r.Method != http.MethodPost || r.URL.Path != path || err != nil {
			t.Errorf("unexpected upstream request: %s %s: %v", r.Method, r.URL.Path, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch string(body) {
		case "{\"stream\":true}":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			_, _ = io.WriteString(w, event)
			w.(http.Flusher).Flush()
			select {
			case <-next:
				_, _ = io.WriteString(w, tail)
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				panic(http.ErrAbortHandler)
			}
		case "{\"stream\":false}":
			w.Header().Set("Content-Type", "application/json")
			// Force upstream chunked framing. Chunked JSON is not SSE.
			_, _ = io.WriteString(w, jsonReply[:5])
			w.(http.Flusher).Flush()
			_, _ = io.WriteString(w, jsonReply[5:])
		default:
			t.Errorf("unexpected upstream body: %q", body)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(up.Close)
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
		Method: http.MethodPost, Path: path, Target: up.URL, Timeout: 600 * time.Millisecond,
	})
	pipeline := gw.httpProxy.pipelines[0]
	pipeline.maxConns = 1 // the live SSE occupies the only pipeline slot
	t.Cleanup(gw.httpProxy.close)
	base := serveGateway(t, gw)
	client := &http.Client{Transport: &http.Transport{}, Timeout: 2 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	send := func(accept, requestBody string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, base+path, strings.NewReader(requestBody))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept", accept)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}

	sse := send("application/json", "{\"stream\":true}")
	if sse.StatusCode != 200 || sse.Header.Get("X-Accel-Buffering") != "no" ||
		sse.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" {
		t.Fatalf("SSE: status=%d headers=%v", sse.StatusCode, sse.Header)
	}
	first := make([]byte, len(event))
	if _, err := io.ReadFull(sse.Body, first); err != nil || string(first) != event {
		t.Fatalf("first SSE event=%q err=%v", first, err)
	}

	conns := *pipeline.conns.Load()
	if len(conns) != 1 || !conns[0].headerPending.Load() || conns[0].inflight.Load() != 1 {
		t.Fatal("the SSE connection did not retain its exclusive pipeline slot")
	}

	// Send conflicting Accept while the first request still has a live SSE
	// response. It must complete independently as ordinary JSON.
	js := send("text/event-stream", "{\"stream\":false}")
	data, err := io.ReadAll(js.Body)
	if err != nil || string(data) != jsonReply || js.StatusCode != 200 ||
		js.Header.Get("Content-Type") != "application/json" || js.Header.Get("X-Accel-Buffering") != "" ||
		js.ContentLength != int64(len(jsonReply)) {
		t.Fatalf("JSON: status=%d headers=%v length=%d body=%q err=%v", js.StatusCode, js.Header, js.ContentLength, data, err)
	}
	close(next)
	last, err := io.ReadAll(sse.Body)
	if err != nil || string(last) != tail {
		t.Fatalf("end of SSE=%q err=%v", last, err)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("upstream received %d requests, want 2", got)
	}
}
