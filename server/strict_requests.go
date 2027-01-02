package server

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Protobuf ignores what it does not know. A client that is newer than the server
// would then believe that the server did something it never heard of. Requests to
// Orisun's own services are refused instead, as unknown names in definitions are.
// Other services, such as health and reflection, keep the rules of their protocols.
const strictServices = "/orisun."

func strictUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := checkRequest(info.FullMethod, req); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func strictStreamInterceptor(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return handler(srv, strictStream{stream, info.FullMethod})
}

type strictStream struct {
	grpc.ServerStream
	method string
}

func (s strictStream) RecvMsg(message any) error {
	if err := s.ServerStream.RecvMsg(message); err != nil {
		return err
	}
	return checkRequest(s.method, message)
}

func checkRequest(method string, request any) error {
	message, ok := request.(proto.Message)
	if !ok || !strings.HasPrefix(method, strictServices) {
		return nil
	}
	if what := unknownIn(message.ProtoReflect()); what != "" {
		return status.Errorf(codes.InvalidArgument, "the request has %s, which this server does not know: the client may need a newer server", what)
	}
	return nil
}

// unknownIn names something in a message that this server would ignore. Fields
// that Orisun itself removed are fine: old clients still send them, and ignoring
// them is what removing them meant.
func unknownIn(message protoreflect.Message) (what string) {
	described := message.Descriptor()
	for raw := message.GetUnknown(); len(raw) > 0; {
		number, _, length := protowire.ConsumeField(raw)
		if length < 0 {
			return fmt.Sprintf("malformed fields in %s", described.Name())
		}
		if !described.ReservedRanges().Has(number) {
			return fmt.Sprintf("field %d of %s", number, described.Name())
		}
		raw = raw[length:]
	}
	inValue := func(field protoreflect.FieldDescriptor, value protoreflect.Value) string {
		switch {
		case field.Message() != nil:
			return unknownIn(value.Message())
		case field.Enum() != nil && field.Enum().Values().ByNumber(value.Enum()) == nil:
			return fmt.Sprintf("value %d of %s", value.Enum(), field.Enum().Name())
		}
		return ""
	}
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsList():
			for i := 0; i < value.List().Len() && what == ""; i++ {
				what = inValue(field, value.List().Get(i))
			}
		case field.IsMap():
			value.Map().Range(func(_ protoreflect.MapKey, value protoreflect.Value) bool {
				what = inValue(field.MapValue(), value)
				return what == ""
			})
		default:
			what = inValue(field, value)
		}
		return what == ""
	})
	return what
}
