package etcd

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// validateMetadata applies gRPC's rules for an outgoing pair. gRPC checks
// them on every call and fails the call with codes.Internal, so a bad pair
// would break every read and watch instead of failing New. Reserved headers
// are rejected too: the transport drops them without an error.
func validateMetadata(key, value string) error {
	if err := validateMetadataKey(key); err != nil {
		return err
	}

	// Values of -bin keys are base64-encoded by gRPC and may hold any bytes.
	if strings.HasSuffix(key, "-bin") || isPrintableASCII(value) {
		return nil
	}

	return fmt.Errorf("%w: key %q: the value must be printable ASCII (or use a -bin key)", ErrInvalidMetadata, key)
}

func validateMetadataKey(key string) error {
	switch {
	case key == "":
		return fmt.Errorf("%w: empty key", ErrInvalidMetadata)
	case strings.HasPrefix(key, "grpc-"), isReservedKey(key):
		return fmt.Errorf("%w: key %q is reserved by gRPC", ErrInvalidMetadata, key)
	case strings.ContainsFunc(key, notKeyChar):
		return fmt.Errorf("%w: key %q: only [0-9a-z-_.] are allowed", ErrInvalidMetadata, key)
	default:
		return nil
	}
}

// isReservedKey reports a header the gRPC transport sets itself and drops
// from the metadata; every grpc-* key is reserved as well.
func isReservedKey(key string) bool {
	switch key {
	case "content-type", "user-agent", "te":
		return true
	default:
		return false
	}
}

func notKeyChar(r rune) bool {
	return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '_' && r != '.'
}

func isPrintableASCII(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}

	return true
}

// metadataInterceptors add md to the outgoing metadata of every unary call
// and stream (watches are streams).
func metadataInterceptors(md map[string]string) []grpc.DialOption {
	pairs := make([]string, 0, 2*len(md)) //nolint:mnd // a key and a value per entry
	for k, v := range md {
		pairs = append(pairs, k, v)
	}

	unary := func(
		ctx context.Context, method string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		return invoker(metadata.AppendToOutgoingContext(ctx, pairs...), method, req, reply, cc, opts...)
	}

	stream := func(
		ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
		method string, streamer grpc.Streamer, opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		return streamer(metadata.AppendToOutgoingContext(ctx, pairs...), desc, cc, method, opts...)
	}

	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(unary),
		grpc.WithChainStreamInterceptor(stream),
	}
}
