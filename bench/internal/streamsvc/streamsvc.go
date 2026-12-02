// Package streamsvc defines the hand-written streaming gRPC services shared
// by the bench backend and bench gateway, so no generated code is needed.
package streamsvc

import (
	"strconv"
	"strings"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	// EchoRPC is bidirectional: every StringValue frame is sent back.
	EchoRPC = "/bench.Echo/Stream"
	// FeedRPC is server-streaming: the request's service field is the number
	// of StringValue messages to send (default 100, at most 100000), each
	// carrying FeedPayload.
	FeedRPC = "/bench.Feed/Stream"
)

// FeedPayload is the body of every feed message (64 bytes).
var FeedPayload = strings.Repeat("x", 64)

// Register adds both services to a gRPC server.
func Register(server *grpc.Server) {
	server.RegisterService(&echoDesc, nil)
	server.RegisterService(&feedDesc, nil)
}

var echoDesc = grpc.ServiceDesc{
	ServiceName: "bench.Echo",
	HandlerType: (*any)(nil),
	Streams: []grpc.StreamDesc{{
		StreamName: "Stream", ServerStreams: true, ClientStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			for {
				msg := &wrapperspb.StringValue{}
				if err := stream.RecvMsg(msg); err != nil {
					return err // io.EOF once the client half-closes
				}
				if err := stream.SendMsg(msg); err != nil {
					return err
				}
			}
		},
	}},
}

var feedDesc = grpc.ServiceDesc{
	ServiceName: "bench.Feed",
	HandlerType: (*any)(nil),
	Streams: []grpc.StreamDesc{{
		StreamName: "Stream", ServerStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			req := &healthpb.HealthCheckRequest{}
			if err := stream.RecvMsg(req); err != nil {
				return err
			}
			count, err := strconv.Atoi(req.Service)
			if err != nil || count <= 0 {
				count = 100
			}
			msg := &wrapperspb.StringValue{Value: FeedPayload}
			for range min(count, 100000) {
				if err := stream.SendMsg(msg); err != nil {
					return err
				}
			}
			return nil
		},
	}},
}
