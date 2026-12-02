package main

import (
	"github.com/svcforge/service-forge/core/config"
	"github.com/svcforge/svcforge-gateway/bench/internal/streamsvc"
	"github.com/svcforge/svcforge-gateway/gateway"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func registerStreamProxies() {
	gateway.MustRegisterBidiStreamProxy(streamsvc.EchoRPC,
		func() proto.Message { return &wrapperspb.StringValue{} },
		func() proto.Message { return &wrapperspb.StringValue{} },
	)
	gateway.MustRegisterServerStreamProxy(streamsvc.FeedRPC,
		func() proto.Message { return &healthpb.HealthCheckRequest{} },
		func() proto.Message { return &wrapperspb.StringValue{} },
	)
}

func streamRoutes(target string) []config.GatewayRouteConfig {
	return []config.GatewayRouteConfig{
		{Name: "ws-echo", Path: "/ws/echo", Target: target, RPC: streamsvc.EchoRPC, Stream: "bidi"},
		{Name: "sse-feed", Path: "/sse/feed", Target: target, RPC: streamsvc.FeedRPC, Stream: "sse"},
	}
}
