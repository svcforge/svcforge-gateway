package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wsclient "github.com/fasthttp/websocket"
	"github.com/svcforge/service-forge/core/app"
	"github.com/svcforge/service-forge/core/config"
)

// Hold SSE streams open while exercising other traffic on the same route.
// Each request carries a unique ID to detect response crossover or a POST replay.
func TestHTTPProxyMixedConcurrency(t *testing.T) {
	n := 128
	if value := os.Getenv("SVCFORGE_MIXED_CONCURRENCY"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 32 || parsed > 1024 {
			t.Fatal("SVCFORGE_MIXED_CONCURRENCY must be between 32 and 1024")
		}
		n = parsed
	}
	for _, useTLS := range []bool{false, true} {
		for _, warm := range []bool{false, true} {
			t.Run(fmt.Sprintf("TLS=%v/warm=%v", useTLS, warm), func(t *testing.T) {
				testHTTPProxyMixedConcurrency(t, n, useTLS, warm)
			})
		}
	}
}

func testHTTPProxyMixedConcurrency(t *testing.T, n int, useTLS, warm bool) {
	const heldN = 8
	const timeout = 1500 * time.Millisecond
	const chat = "/v1/chat/completions"
	data := bytes.Repeat([]byte("abcdefghijklmnop"), 64<<10)
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	hits := make([]atomic.Int32, n+heldN)
	release := make(chan struct{})
	const tail = "data: [DONE]\n\n"
	up := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		kind := q.Get("kind")
		id := q.Get("id")
		if id != "" {
			i, err := strconv.Atoi(id)
			if err != nil || i < 0 || i >= len(hits) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			hits[i].Add(1)
		}
		switch kind {
		case "sse", "held", "json":
			body, err := io.ReadAll(r.Body)
			stream := kind != "json"
			if r.URL.Path != chat || r.Method != http.MethodPost || err != nil ||
				string(body) != fmt.Sprintf("{\"stream\":%t}", stream) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if !stream {
				w.Header().Set("Content-Type", "application/json")
				// Some JSON replies use HTTP/1.1 chunks, but they are not SSE.
				if i, _ := strconv.Atoi(id); i%2 == 0 {
					w.(http.Flusher).Flush()
				}
				fmt.Fprintf(w, "{\"id\":%q}", id)
				return
			}
			first := "data: " + id + "\n\n"
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			if i, _ := strconv.Atoi(id); i%2 == 0 {
				w.Header().Set("Content-Length", strconv.Itoa(len(first)+len(tail)))
			}
			io.WriteString(w, first)
			w.(http.Flusher).Flush()
			if kind == "held" {
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			io.WriteString(w, tail)
		case "fixed", "warm", "range":
			http.ServeContent(w, r, "object", time.Time{}, bytes.NewReader(data))
		case "chunked":
			w.Header().Set("Content-Type", "application/octet-stream")
			w.(http.Flusher).Flush()
			w.Write(data)
		case "upload", "upload-chunked":
			h := sha256.New()
			if r.Method != http.MethodPost || (kind == "upload" && r.ContentLength != int64(len(data))) ||
				(kind == "upload-chunked" && (r.ContentLength != -1 || !slices.Contains(r.TransferEncoding, "chunked"))) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if count, err := io.Copy(h, r.Body); err != nil || count != int64(len(data)) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			fmt.Fprintf(w, "%s:%x", id, h.Sum(nil))
		case "429":
			http.Error(w, id, http.StatusTooManyRequests)
		case "late":
			select {
			case <-r.Context().Done():
			case <-time.After(3 * timeout):
				http.Error(w, "unexpected late response", http.StatusInternalServerError)
			}
		case "cut":
			w.Header().Set("Content-Length", "1000")
			io.WriteString(w, "partial")
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		default:
			io.WriteString(w, id)
		}
	}))
	if useTLS {
		up.StartTLS()
	} else {
		up.Start()
	}
	t.Cleanup(up.Close)
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{
		Method: "*", Path: "/v1/*", Target: up.URL, Timeout: timeout,
	})
	t.Cleanup(gw.httpProxy.close)
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	if useTLS {
		roots := x509.NewCertPool()
		roots.AddCert(up.Certificate())
		gw.httpProxy.setTLSConfig(&tls.Config{RootCAs: roots})
	}
	base := serveGateway(t, gw)
	// Optionally establish the downstream sockets before releasing the
	// request burst, to separate accept/backlog pressure from proxy load.
	preconnect := os.Getenv("SVCFORGE_MIXED_PRECONNECT") == "1"
	readyConns := make(chan net.Conn, n)
	defer func() {
		for {
			select {
			case c := <-readyConns:
				c.Close()
			default:
				return
			}
		}
	}()
	dialer := net.Dialer{Timeout: 4 * time.Second}
	client := &http.Client{Transport: &http.Transport{
		MaxIdleConns: n + heldN, MaxIdleConnsPerHost: n + heldN,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			select {
			case c := <-readyConns:
				return c, nil
			default:
				return dialer.DialContext(ctx, network, addr)
			}
		},
	}, Timeout: 10 * time.Second}
	var failedUpstreamDials atomic.Int64
	var firstDialError atomic.Pointer[string]
	observeDial := func(dial upstreamDialFunc) upstreamDialFunc {
		return func(deadline time.Time) (net.Conn, error) {
			c, err := dial(deadline)
			if err != nil {
				failedUpstreamDials.Add(1)
				msg := err.Error()
				firstDialError.CompareAndSwap(nil, &msg)
			}
			return c, err
		}
	}
	for _, pipe := range gw.httpProxy.pipelines {
		pipe.dialFunc = observeDial(pipe.dial)
	}
	for _, pool := range gw.httpProxy.streams {
		pool.dial = observeDial(pool.dial)
	}
	for _, pool := range gw.httpProxy.fallbacks {
		pool.dial = observeDial(pool.dial)
	}
	defer func() {
		if first := firstDialError.Load(); first != nil {
			t.Logf("failed upstream dials=%d, first error: %s", failedUpstreamDials.Load(), *first)
		}
	}()
	t.Cleanup(client.CloseIdleConnections)

	request := func(ctx context.Context, kind, id string) (*http.Response, error) {
		path, method := "/v1/object", http.MethodGet
		var body io.Reader
		switch kind {
		case "json", "sse", "held":
			path, method = chat, http.MethodPost
			body = strings.NewReader(fmt.Sprintf("{\"stream\":%t}", kind != "json"))
		case "upload":
			method, body = http.MethodPost, bytes.NewReader(data)
		case "upload-chunked":
			method, body = http.MethodPost, io.MultiReader(bytes.NewReader(data))
		}
		u := base + path + "?kind=" + kind
		if id != "" {
			u += "&id=" + id
		}
		req, err := http.NewRequestWithContext(ctx, method, u, body)
		if err != nil {
			return nil, err
		}
		switch kind {
		case "json":
			req.Header.Set("Accept", "text/event-stream")
		case "sse", "held":
			req.Header.Set("Accept", "application/json")
		case "range":
			req.Header.Set("Range", "bytes=37-260")
		}
		return client.Do(req)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if warm {
		resp, err := request(ctx, "warm", "")
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || !bytes.Equal(got, data) || !gw.httpProxy.streams[0].active(monoNow()) {
			t.Fatalf("warmup: HTTP %d, %d bytes, %v", resp.StatusCode, len(got), err)
		}
	}

	type result struct {
		kind     string
		duration time.Duration
		err      error
	}
	readEvent := func(resp *http.Response, id string) error {
		first := "data: " + id + "\n\n"
		got := make([]byte, len(first))
		if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") ||
			resp.Header.Get("X-Accel-Buffering") != "no" {
			return fmt.Errorf("SSE HTTP %d, headers %v", resp.StatusCode, resp.Header)
		}
		if _, err := io.ReadFull(resp.Body, got); err != nil || string(got) != first {
			return fmt.Errorf("SSE first event = %q: %v", got, err)
		}
		return nil
	}
	open := make([]*http.Response, heldN)
	defer func() {
		for _, resp := range open {
			if resp != nil {
				resp.Body.Close()
			}
		}
	}()
	var group sync.WaitGroup
	firstBytes := make([]result, heldN)
	for i := range heldN {
		group.Go(func() {
			start := time.Now()
			id := strconv.Itoa(i)
			resp, err := request(ctx, "held", id)
			if err == nil {
				open[i] = resp
				err = readEvent(resp, id)
			}
			firstBytes[i] = result{"held", time.Since(start), err}
		})
	}
	group.Wait()
	for i, r := range firstBytes {
		if r.err != nil {
			t.Fatalf("held SSE %d: %v", i, r.err)
		}
	}

	run := func(kind, id string) (time.Duration, error) {
		start := time.Now()
		resp, err := request(ctx, kind, id)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		wantStatus := 200
		var want []byte
		switch kind {
		case "json":
			want = fmt.Appendf(nil, "{\"id\":%q}", id)
			if resp.Header.Get("Content-Type") != "application/json" {
				return 0, fmt.Errorf("wrong JSON Content-Type: %q", resp.Header.Get("Content-Type"))
			}
		case "sse":
			if err := readEvent(resp, id); err != nil {
				return 0, err
			}
			want = []byte(tail)
		case "fixed", "chunked":
			want = data
			if kind == "fixed" && resp.ContentLength != int64(len(data)) {
				return 0, fmt.Errorf("fixed Content-Length=%d", resp.ContentLength)
			}
		case "range":
			wantStatus, want = 206, data[37:261]
			if resp.Header.Get("Content-Range") != fmt.Sprintf("bytes 37-260/%d", len(data)) {
				return 0, fmt.Errorf("unexpected Content-Range: %q", resp.Header.Get("Content-Range"))
			}
		case "upload", "upload-chunked":
			want = []byte(id + ":" + digest)
		case "429":
			wantStatus, want = 429, []byte(id+"\n")
		case "late":
			wantStatus = 504
		case "cut":
			wantStatus = 503
		default:
			want = []byte(id)
		}
		got, err := io.ReadAll(resp.Body)
		if resp.StatusCode != wantStatus || err != nil || (want != nil && !bytes.Equal(got, want)) {
			return 0, fmt.Errorf("HTTP %d want %d, body %d bytes want %d, read: %v, snippet=%q", resp.StatusCode, wantStatus, len(got), len(want), err, got[:min(len(got), 120)])
		}
		return time.Since(start), nil
	}

	if preconnect {
		t.Logf("establishing %d downstream sockets before releasing requests", n)
		addr := strings.TrimPrefix(base, "http://")
		for range n {
			c, err := dialer.DialContext(ctx, "tcp", addr)
			if err != nil {
				t.Fatalf("preconnect at %d: %v", len(readyConns), err)
			}
			readyConns <- c
		}
	}
	results := make([]result, n)
	begin := make(chan struct{})
	for i := range n {
		group.Go(func() {
			<-begin
			kind := [...]string{"json", "json", "json", "sse", "fixed", "chunked", "upload", "upload-chunked", "range", "429"}[i%10]
			if i == 0 {
				kind = "late"
			} else if i == 1 {
				kind = "cut"
			}
			d, err := run(kind, strconv.Itoa(i+heldN))
			results[i] = result{kind, d, err}
		})
	}
	close(begin)
	group.Wait()

	latencies := map[string][]time.Duration{}
	for i, r := range append(firstBytes, results...) {
		if r.err != nil {
			t.Errorf("%s id=%d: %v", r.kind, i, r.err)
			continue
		}
		latencies[r.kind] = append(latencies[r.kind], r.duration)
		// A failed upstream may be retried if GET, but never replay a POST.
		switch r.kind {
		case "held", "sse", "json", "upload", "upload-chunked":
			if count := hits[i].Load(); count != 1 {
				t.Errorf("%s id=%d reached upstream %d times", r.kind, i, count)
			}
		}
	}
	for _, kind := range []string{"held", "json", "sse", "fixed", "chunked", "upload", "upload-chunked", "range", "429", "late", "cut"} {
		d := latencies[kind]
		if len(d) == 0 {
			continue
		}
		slices.Sort(d)
		t.Logf("concurrent=%d held=%d kind=%s successful=%d p50=%v p99=%v", n, heldN, kind, len(d), d[(len(d)-1)/2], d[(99*len(d)+99)/100-1])
	}
	// Every mixed request above completed before any of the eight held
	// streams were released. Verify each stream still has its own tail.
	finish()
	for i, resp := range open {
		got, err := io.ReadAll(resp.Body)
		if err != nil || string(got) != tail {
			t.Errorf("held SSE %d tail = %q: %v", i, got, err)
		}
	}
	if _, err := run("health", ""); err != nil {
		t.Errorf("post-load health probe: %v", err)
	}
}

// Run all three gRPC proxy modes together on the same gateway.
func TestGRPCProxyMixedConcurrency(t *testing.T) {
	registerHealthProxyInvoker(t)
	registerEchoStreamProxy(t)
	registerFeedStreamProxy(t)

	health, target := startHealthServer(t)
	t.Cleanup(health.Stop)
	cfg := config.Default()
	cfg.Gateway.Routes = []config.GatewayRouteConfig{
		healthRoute(target),
		{Path: "/ws/echo", Target: startEchoStreamServer(t), RPC: "/test.Echo/Stream"},
		{Path: "/sse/feed", Target: startStreamServer(t, &feedStreamServiceDesc), RPC: "/test.Feed/Stream"},
	}
	gw := New()
	if err := gw.Init(t.Context(), app.New(cfg, app.WithLogger(noopLogger{}))); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = gw.Stop(ctx)
	})
	base := serveGateway(t, gw)

	client := &http.Client{Transport: &http.Transport{}, Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	var group sync.WaitGroup
	start := make(chan struct{})
	for i := range 128 {
		group.Go(func() {
			<-start
			switch {
			case i < 32:
				dialer := wsclient.Dialer{HandshakeTimeout: 5 * time.Second}
				conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(base, "http")+"/ws/echo", nil)
				if err != nil {
					t.Errorf("ws %d: %v", i, err)
					return
				}
				defer conn.Close()
				_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				for frame := range 32 {
					want := strconv.Quote(fmt.Sprintf("%d:%d", i, frame))
					if err := conn.WriteMessage(wsclient.TextMessage, []byte(want)); err != nil {
						t.Errorf("ws %d frame %d: %v", i, frame, err)
						return
					}
					typ, got, err := conn.ReadMessage()
					if err != nil || typ != wsclient.TextMessage || string(got) != want {
						t.Errorf("ws %d frame %d: got %q, error %v", i, frame, got, err)
						return
					}
				}
			case i < 80:
				resp, err := client.Get(base + "/sse/feed?service=tick")
				if err != nil {
					t.Errorf("SSE %d: %v", i, err)
					return
				}
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" ||
					strings.Count(string(body), "data: ") != 3 {
					t.Errorf("SSE %d: HTTP %d body %q, error %v", i, resp.StatusCode, body, err)
				}
			default:
				resp, err := client.Get(base + "/api/health")
				if err != nil {
					t.Errorf("unary %d: %v", i, err)
					return
				}
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != 200 || !bytes.Contains(body, healthServingJSON) {
					t.Errorf("unary %d: HTTP %d body %q, error %v", i, resp.StatusCode, body, err)
				}
			}
		})
	}
	close(start)
	group.Wait()
}
