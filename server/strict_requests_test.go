package server

import (
	"context"
	"testing"

	"github.com/OrisunLabs/Orisun/orisun/grpcapi"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// later adds a field to a message as a newer client would send it.
func later(message proto.Message, number protowire.Number) {
	raw := protowire.AppendTag(nil, number, protowire.VarintType)
	message.ProtoReflect().SetUnknown(protowire.AppendVarint(raw, 1))
}

func TestRequestsWithUnknownPartsAreRefused(t *testing.T) {
	event := func() *grpcapi.EventToSave { return &grpcapi.EventToSave{EventType: "A", Data: "{}"} }
	known, top, nested, removed := event(), &grpcapi.SaveEventsV2Request{Boundary: "b"}, event(), event()
	later(top, 1000)
	later(nested, 1000)
	later(removed, 1) // event_id, which v0.16.0 removed
	for name, tc := range map[string]struct {
		request proto.Message
		refuses string
	}{
		"known":         {&grpcapi.SaveEventsV2Request{Boundary: "b", Events: []*grpcapi.EventToSave{known}}, ""},
		"removed field": {&grpcapi.SaveEventsV2Request{Boundary: "b", Events: []*grpcapi.EventToSave{removed}}, ""},
		"at the top":    {top, "field 1000 of SaveEventsV2Request"},
		"in a list":     {&grpcapi.SaveEventsV2Request{Boundary: "b", Events: []*grpcapi.EventToSave{known, nested}}, "field 1000 of EventToSave"},
		"enum value":    {&grpcapi.GetEventsRequest{Boundary: "b", Direction: 99}, "value 99 of Direction"},
	} {
		t.Run(name, func(t *testing.T) {
			check := func(err error, handled bool) {
				t.Helper()
				require.Equal(t, tc.refuses == "", handled)
				if tc.refuses == "" {
					require.NoError(t, err)
					return
				}
				require.Equal(t, codes.InvalidArgument, status.Code(err))
				require.ErrorContains(t, err, tc.refuses)
			}
			handled := false
			_, err := strictUnaryInterceptor(t.Context(), tc.request, &grpc.UnaryServerInfo{FullMethod: "/orisun.EventStore/SaveEventsV2"},
				func(context.Context, any) (any, error) { handled = true; return nil, nil })
			check(err, handled)

			handled = false
			err = strictStreamInterceptor(nil, sentRequest{request: tc.request}, &grpc.StreamServerInfo{FullMethod: "/orisun.EventStore/Query"},
				func(_ any, stream grpc.ServerStream) error {
					if err := stream.RecvMsg(tc.request.ProtoReflect().New().Interface()); err != nil {
						return err
					}
					handled = true
					return nil
				})
			check(err, handled)
		})
	}
	// Other protocols allow clients that are newer.
	_, err := strictUnaryInterceptor(t.Context(), top, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"},
		func(context.Context, any) (any, error) { return nil, nil })
	require.NoError(t, err)
}

type sentRequest struct {
	grpc.ServerStream
	request proto.Message
}

func (s sentRequest) RecvMsg(into any) error {
	proto.Merge(into.(proto.Message), s.request)
	return nil
}
