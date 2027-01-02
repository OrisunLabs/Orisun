package main

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	pb "github.com/OrisunLabs/Orisun/orisun/grpcapi"
)

func TestE2E_SQLite_Definitions(t *testing.T) {
	suite := setupSQLiteE2ETest(t)
	defer suite.teardown(t)
	runDefinitions(t, suite)
}

func TestE2E_Postgres_Definitions(t *testing.T) {
	suite := setupE2ETest(t)
	defer suite.teardown(t)
	runDefinitions(t, suite)
}

// runDefinitions uses a whole application over gRPC: everything that a Go
// application can do with definitions, queries, and views, a client can too.
func runDefinitions(t *testing.T, suite *E2ETestSuite) {
	const boundary = "orisun_test_1"
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client := suite.eventStoreClient

	save := func(observed *pb.ConsistencyObservation, events ...*pb.EventToSave) (*pb.Position, error) {
		request := &pb.SaveEventsV2Request{Boundary: boundary, Events: events}
		if observed != nil {
			request.Consistency = []*pb.ConsistencyObservation{observed}
		}
		result, err := client.SaveEventsV2(ctx, request)
		return result.GetLogPosition(), err
	}
	event := func(eventType, data string) *pb.EventToSave { return &pb.EventToSave{EventType: eventType, Data: data} }
	must := func(events ...*pb.EventToSave) *pb.Position {
		t.Helper()
		position, err := save(nil, events...)
		require.NoError(t, err)
		return position
	}
	query := func(request *pb.QueryRequest) (responses []*pb.QueryResponse, err error) {
		request.Boundary = boundary
		stream, err := client.Query(ctx, request)
		if err != nil {
			return nil, err
		}
		for {
			response, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return responses, nil
			}
			if err != nil {
				return responses, err
			}
			responses = append(responses, response)
		}
	}
	// A server must not ignore what only a newer client knows, on either kind of call.
	newer := protowire.AppendVarint(protowire.AppendTag(nil, 1000, protowire.VarintType), 1)
	later := event("Later", `{}`)
	later.ProtoReflect().SetUnknown(newer)
	_, err := save(nil, later)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	asked := &pb.QueryRequest{}
	asked.ProtoReflect().SetUnknown(newer)
	_, err = query(asked)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)

	ofType := func(eventTypes ...string) *pb.Query {
		result := &pb.Query{}
		for _, eventType := range eventTypes {
			result.Criteria = append(result.Criteria, &pb.Criterion{Tags: []*pb.Tag{{Key: "__eventType", Value: eventType}}})
		}
		return result
	}
	types := func(responses []*pb.QueryResponse) (eventTypes []string) {
		for _, response := range responses {
			if response.GetEvent() != nil {
				eventTypes = append(eventTypes, response.GetEvent().EventType)
			}
		}
		return eventTypes
	}

	info, err := client.GetServerInfo(ctx, &pb.GetServerInfoRequest{})
	require.NoError(t, err)
	require.Contains(t, info.Capabilities, pb.ServerCapability_SERVER_CAPABILITY_QUERY)
	require.Contains(t, info.Capabilities, pb.ServerCapability_SERVER_CAPABILITY_DEFINITIONS)

	// A request that needs a rule is refused until there is one.
	open := event("OpenAccount", `{"account":"a","day":"2026-01-01"}`)
	open.NeedsRule = true
	_, err = save(nil, event("Other", `{}`), open)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Equal(t, "RULE_MISSING", errorReason(err))

	// Try a rule on a history that breaks it, then adopt another one.
	must(event("Registered", `{"name":"ada"}`))
	second := must(event("Registered", `{"name":"ada"}`))
	const once = `{"rule":"once","on":"Registered","find":{"earlier":[{"__eventType":"Registered","name":{"$":"event.name"}}]},
	  "require":[{"the name is free":{"$not":{"$equal":[{"$":"earlier.name"},{"$":"event.name"}]}}},{"no typo":{"$not":{"$equal":[{"$":"event.nmae"},"x"]}}}]}`
	tried, err := client.DryRunRule(ctx, &pb.DryRunRuleRequest{Boundary: boundary, Definition: once, Limit: 5})
	require.NoError(t, err)
	require.Equal(t, [2]int64{2, 1}, [2]int64{tried.Evaluated, tried.Rejected})
	require.Len(t, tried.Violations, 1)
	require.Equal(t, second.CommitPosition, tried.Violations[0].Position.CommitPosition)
	require.Contains(t, tried.Violations[0].Reason, "the name is free")
	require.Equal(t, []string{"event.nmae"}, tried.UnseenFields)
	require.Len(t, tried.MissingIndexes, 1)
	require.Contains(t, tried.MissingIndexes[0].String(), `"name"`)
	_, err = client.DryRunRule(ctx, &pb.DryRunRuleRequest{Boundary: boundary, Definition: `{"rule":"x"}`})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	_, err = client.DryRunRule(ctx, &pb.DryRunRuleRequest{Boundary: "nowhere", Definition: once})
	require.Error(t, err)
	require.NotEqual(t, codes.Internal, status.Code(err), "%v", err)

	must(event("$RuleDefined", `{"rule":"open","on":"OpenAccount","id":"account","record":[{"__eventType":"AccountOpened","account":{"$":"event.account"},"day":{"$":"event.day"},"balance":"1.50"}]}`),
		event("$RuleDefined", `{"rule":"charge","on":"Charge","id":"account","record":[{"__eventType":"Charged","account":{"$":"event.account"}}]}`))
	openB := event("OpenAccount", `{"account":"b","day":"9999-01-01"}`)
	openB.NeedsRule = true
	opened := must(open, openB)

	t.Run("events", func(t *testing.T) {
		both := ofType("OpenAccount", "AccountOpened")
		all, err := query(&pb.QueryRequest{Query: both})
		require.NoError(t, err)
		require.Equal(t, []string{"OpenAccount", "AccountOpened", "OpenAccount", "AccountOpened"}, types(all))
		require.Equal(t, opened.PreparePosition, all[4].GetContextPosition().GetPreparePosition())

		page, err := query(&pb.QueryRequest{Query: both, Direction: pb.Direction_DESC, Limit: 1, AfterPosition: all[3].GetEvent().Position})
		require.NoError(t, err)
		require.Len(t, page, 1, "a read that a limit ends has no context position")
		require.Equal(t, all[2].GetEvent().Position.PreparePosition, page[0].GetEvent().Position.PreparePosition)

		latest, err := query(&pb.QueryRequest{Query: ofType("AccountOpened", "Nothing"), LatestPerCriterion: true})
		require.NoError(t, err)
		require.Len(t, latest, 3)
		require.Contains(t, latest[0].GetLatest().GetEvent().GetData(), `"b"`)
		require.NotNil(t, latest[1].GetLatest())
		require.Nil(t, latest[1].GetLatest().GetEvent())
		require.Equal(t, opened.PreparePosition, latest[2].GetContextPosition().GetPreparePosition())

		for _, invalid := range []*pb.QueryRequest{{Follow: true, Limit: 1}, {Direction: 7}, {LatestPerCriterion: true}} {
			_, err = query(invalid)
			require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		}
	})

	t.Run("follow", func(t *testing.T) {
		following, stop := context.WithCancel(ctx)
		defer stop()
		stream, err := client.Query(following, &pb.QueryRequest{Boundary: boundary, Query: ofType("Ping"), Follow: true, SubscriberName: "pings"})
		require.NoError(t, err)
		first, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, int64(-1), first.GetContextPosition().GetCommitPosition())
		must(event("Ping", `{"n":1}`))
		next, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, "Ping", next.GetEvent().GetEventType())
		_, err = query(&pb.QueryRequest{Query: ofType("Ping"), Follow: true, SubscriberName: "pings"})
		require.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)
		stop()
		_, err = stream.Recv()
		require.Equal(t, codes.Canceled, status.Code(err), "%v", err)
	})

	const accounts = `{"view":"accounts","key":["account"],"indexes":[["day"]],"on":{
	  "AccountOpened":{"rows":{"account":{"$":"event.account"}},"set":{"day":{"$":"event.day"},"balance":{"$":"event.balance"}}},
	  "Charged":{"rows":{"account":{"$":"event.account"}},"remove":true}}}`
	t.Run("views", func(t *testing.T) {
		preview, err := client.PreviewView(ctx, &pb.PreviewViewRequest{Boundary: boundary, Definition: accounts, Limit: 1})
		require.NoError(t, err)
		require.Equal(t, int64(2), preview.Count)
		require.Len(t, preview.Rows, 1)
		require.Empty(t, preview.Failure)
		_, err = query(&pb.QueryRequest{View: &pb.ViewRead{Name: "accounts"}})
		require.Equal(t, codes.NotFound, status.Code(err), "%v", err)

		// The observation of the preview refuses the view once a definition changes.
		changed := must(event("$FunctionDefined", `{"function":"one","of":[],"is":1}`))
		_, err = save(preview.Definitions, event("$ViewDefined", accounts))
		require.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)
		preview, err = client.PreviewView(ctx, &pb.PreviewViewRequest{Boundary: boundary, Definition: accounts})
		require.NoError(t, err)
		require.Equal(t, changed.PreparePosition, preview.Definitions.Position.PreparePosition)
		defined, err := save(preview.Definitions, event("$ViewDefined", accounts))
		require.NoError(t, err)

		rows, err := query(&pb.QueryRequest{Limit: 1, View: &pb.ViewRead{
			Name: "accounts", OrderBy: []*pb.ViewOrder{{Field: "day", Descending: true}}, Reached: defined,
			Totals: []*pb.ViewTotal{{Sum: "balance"}, {By: "account"}},
		}})
		require.NoError(t, err)
		require.Len(t, rows, 5)
		var row map[string]string
		require.NoError(t, json.Unmarshal([]byte(rows[0].GetRow().GetData()), &row))
		require.Equal(t, map[string]string{"account": "b", "day": "9999-01-01", "balance": "1.50"}, row)
		require.Equal(t, int64(2), rows[1].GetTotal().GetCount())
		require.Equal(t, "3.00", rows[1].GetTotal().GetSum())
		require.Equal(t, uint32(1), rows[2].GetTotal().GetTotal())
		require.Equal(t, "a", rows[2].GetTotal().GetBy())
		require.NotNil(t, rows[4].GetContextPosition())
		next, err := query(&pb.QueryRequest{View: &pb.ViewRead{
			Name: "accounts", OrderBy: []*pb.ViewOrder{{Field: "day", Descending: true}}, AfterRow: rows[0].GetRow().Cursor,
		}})
		require.NoError(t, err)
		require.Len(t, next, 2)
		require.Contains(t, next[0].GetRow().GetData(), `"a"`)
		_, err = query(&pb.QueryRequest{Follow: true, View: &pb.ViewRead{Name: "accounts"}})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	})

	t.Run("reactions", func(t *testing.T) {
		const charge = `{"reaction":"charge","for":"accounts","due":"day","save":{"__eventType":"Charge","account":{"$":"row.account"}}}`
		preview, err := client.PreviewReaction(ctx, &pb.PreviewReactionRequest{Boundary: boundary, Definition: charge, Limit: 5})
		require.NoError(t, err)
		require.Equal(t, [2]int64{1, 1}, [2]int64{preview.Due, preview.Later})
		require.Len(t, preview.Requests, 1)
		require.Equal(t, "Charge", preview.Requests[0].EventType)
		require.JSONEq(t, `{"account":"a"}`, preview.Requests[0].Data)
		require.Contains(t, preview.Requests[0].Row, "2026-01-01")
		require.Empty(t, preview.Requests[0].Problem)

		following, stop := context.WithCancel(ctx)
		defer stop()
		stream, err := client.Query(following, &pb.QueryRequest{Boundary: boundary, Query: ofType("Charged"), Follow: true})
		require.NoError(t, err)
		_, err = save(preview.Definitions, event("$ReactionDefined", charge))
		require.NoError(t, err)
		for {
			response, err := stream.Recv()
			require.NoError(t, err)
			if response.GetEvent() != nil {
				require.JSONEq(t, `{"account":"a"}`, response.GetEvent().Data)
				return
			}
		}
	})
}
