package grpc

import (
	"context"

	"google.golang.org/grpc"

	"github.com/eidon-go/core/logscope"
)

// unaryChain combines interceptors into one, the first outermost, and lets
// the RPCs of the built-in health service (bypassHealth) skip it. Every other
// RPC runs in a logscope scope opened before the first interceptor, so what an
// inner interceptor adds with logscope.Add reaches the lines the outer ones
// log after the call.
func unaryChain(interceptors []grpc.UnaryServerInterceptor, bypassHealth bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if bypassHealth && isHealthMethod(info.FullMethod) {
			return handler(ctx, req)
		}

		return callUnary(interceptors, logscope.New(ctx), req, info, handler)
	}
}

func callUnary(
	interceptors []grpc.UnaryServerInterceptor,
	ctx context.Context, //nolint:revive // ctx follows the interceptor list it belongs to
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	if len(interceptors) == 0 {
		return handler(ctx, req)
	}

	return interceptors[0](ctx, req, info, func(ctx context.Context, req any) (any, error) {
		return callUnary(interceptors[1:], ctx, req, info, handler)
	})
}

// streamChain combines interceptors into one, the first outermost, and lets
// the RPCs of the built-in health service (bypassHealth) skip it. Every other
// stream runs in a logscope scope, like a unary RPC.
func streamChain(interceptors []grpc.StreamServerInterceptor, bypassHealth bool) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if bypassHealth && isHealthMethod(info.FullMethod) {
			return handler(srv, ss)
		}

		scoped := scopedStream{ServerStream: ss, ctx: logscope.New(ss.Context())}

		return callStream(interceptors, srv, scoped, info, handler)
	}
}

// scopedStream is a ServerStream whose context carries the log scope.
type scopedStream struct {
	grpc.ServerStream

	ctx context.Context //nolint:containedctx // the stream's context, as grpc.ServerStream exposes it
}

func (s scopedStream) Context() context.Context {
	return s.ctx
}

func callStream(
	interceptors []grpc.StreamServerInterceptor,
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	if len(interceptors) == 0 {
		return handler(srv, ss)
	}

	return interceptors[0](srv, ss, info, func(srv any, ss grpc.ServerStream) error {
		return callStream(interceptors[1:], srv, ss, info, handler)
	})
}
