// HTTP backend with fixed response bodies for direct and proxied benchmarks,
// plus fault endpoints for bench/compare/faults.sh. Every endpoint is served
// under both /api/http/ and /api/fault/ (gateways give the latter a 1s
// timeout):
//
//	health      15-byte JSON
//	bytes/N     N zero bytes (N up to 8 MiB)
//	sleep/MS    responds after MS milliseconds
//	drop        closes the connection without a response
//	truncate    sends headers for 1000 bytes, 7 bytes, then closes
//
// Any path also accepts a request body (POST uploads), which is read and
// discarded.
package main

import (
	"flag"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/valyala/fasthttp"
)

const maxBytes = 8 << 20

var (
	healthBody = []byte(`{"status":"ok"}`)
	bodies     sync.Map // size -> []byte
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9101", "listen address")
	flag.Parse()
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	server := &fasthttp.Server{Handler: handle, MaxRequestBodySize: maxBytes + 1<<20}
	log.Printf("HTTP benchmark backend listening on %s", *addr)
	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}

func handle(ctx *fasthttp.RequestCtx) {
	path := string(ctx.Path())
	rest, ok := strings.CutPrefix(path, "/api/http/")
	if !ok {
		rest, ok = strings.CutPrefix(path, "/api/fault/")
	}
	if !ok {
		ctx.SetStatusCode(fasthttp.StatusNotFound)
		return
	}
	switch {
	case rest == "health":
		ctx.SetContentType("application/octet-stream")
		ctx.Response.SetBodyRaw(healthBody)
	case strings.HasPrefix(rest, "bytes/"):
		size, err := strconv.Atoi(strings.TrimPrefix(rest, "bytes/"))
		if err != nil || size < 0 || size > maxBytes {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			return
		}
		ctx.SetContentType("application/octet-stream")
		ctx.Response.SetBodyRaw(body(size))
	case strings.HasPrefix(rest, "sleep/"):
		ms, err := strconv.Atoi(strings.TrimPrefix(rest, "sleep/"))
		if err != nil || ms < 0 {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			return
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
		ctx.Response.SetBodyRaw(healthBody)
	case rest == "drop":
		ctx.HijackSetNoResponse(true)
		ctx.Hijack(func(conn net.Conn) { _ = conn.Close() })
	case rest == "truncate":
		ctx.HijackSetNoResponse(true)
		ctx.Hijack(func(conn net.Conn) {
			_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\npartial"))
			_ = conn.Close()
		})
	default:
		ctx.SetStatusCode(fasthttp.StatusNotFound)
	}
}

func body(size int) []byte {
	if cached, ok := bodies.Load(size); ok {
		return cached.([]byte)
	}
	cached, _ := bodies.LoadOrStore(size, make([]byte, size))
	return cached.([]byte)
}
