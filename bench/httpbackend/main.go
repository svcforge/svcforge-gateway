// HTTP backend with fixed response bodies for direct and proxied benchmarks.
package main

import (
	"flag"
	"log"
	"net"

	"github.com/valyala/fasthttp"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9101", "listen address")
	flag.Parse()
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	bodies := map[string][]byte{
		"/api/http/health":      []byte(`{"status":"ok"}`),
		"/api/http/bytes/1024":  make([]byte, 1024),
		"/api/http/bytes/10240": make([]byte, 10240),
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		body, ok := bodies[string(ctx.Path())]
		if !ok {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			return
		}
		ctx.SetContentType("application/octet-stream")
		ctx.Response.SetBodyRaw(body)
	}}
	log.Printf("HTTP benchmark backend listening on %s", *addr)
	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}
