// HTTP backend with fixed response bodies for direct and proxied benchmarks,
// plus fault endpoints for bench/compare/faults.sh. Every endpoint is served
// under /api/http/, /api/fault/ (gateways give it a 1s timeout) and
// /api/https/ (the routes gateways send to -tls-addr):
//
//	health      15-byte JSON
//	bytes/N     N zero bytes (N up to 8 MiB)
//	sleep/MS    responds after MS milliseconds
//	drop        closes the connection without a response
//	truncate    sends headers for 1000 bytes, 7 bytes, then closes
//
// Any path also accepts a request body (POST uploads), which is read and
// discarded. With -tls-addr, -cert and -key the same handler also serves
// HTTPS (HTTP/1.1 only) on a second port.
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
	tlsAddr := flag.String("tls-addr", "", "optional HTTPS listen address")
	certFile := flag.String("cert", "", "PEM certificate for -tls-addr")
	keyFile := flag.String("key", "", "PEM private key for -tls-addr")
	flag.Parse()
	if *tlsAddr != "" && (*certFile == "" || *keyFile == "") {
		log.Fatal("-tls-addr needs -cert and -key")
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	if *tlsAddr != "" {
		tlsListener, err := net.Listen("tcp", *tlsAddr)
		if err != nil {
			log.Fatal(err)
		}
		defer tlsListener.Close()
		go func() {
			log.Printf("HTTPS benchmark backend listening on %s", *tlsAddr)
			log.Fatal(newServer().ServeTLS(tlsListener, *certFile, *keyFile))
		}()
	}
	log.Printf("HTTP benchmark backend listening on %s", *addr)
	if err := newServer().Serve(listener); err != nil {
		log.Fatal(err)
	}
}

func newServer() *fasthttp.Server {
	return &fasthttp.Server{Handler: handle, MaxRequestBodySize: maxBytes + 1<<20}
}

func handle(ctx *fasthttp.RequestCtx) {
	path := string(ctx.Path())
	var rest string
	ok := false
	for _, prefix := range []string{"/api/http/", "/api/fault/", "/api/https/"} {
		if rest, ok = strings.CutPrefix(path, prefix); ok {
			break
		}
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
