//go:build !orisun_embedded

package grpcapi

import (
	"context"
	"fmt"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/grpcstatus"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
)

func (a *EventStoreAdapter) Query(req *QueryRequest, stream EventStore_QueryServer) error {
	request, err := queryRequestFromProto(req)
	if err != nil {
		return grpcstatus.FromError(err)
	}
	return grpcstatus.FromError(a.eventStore.Query(stream.Context(), request, func(_ context.Context, response coreeventstore.QueryResponse) error {
		if err := stream.Send(queryResponseToProto(response)); err != nil {
			return fmt.Errorf("send query response: %w", err)
		}
		return nil
	}))
}

func queryRequestFromProto(req *QueryRequest) (coreeventstore.QueryRequest, error) {
	request := coreeventstore.QueryRequest{
		Boundary:           req.GetBoundary(),
		Query:              coreQueryFromProto(req.GetQuery()),
		AfterPosition:      corePositionFromProto(req.GetAfterPosition()),
		Limit:              req.GetLimit(),
		LatestPerCriterion: req.GetLatestPerCriterion(),
		Follow:             req.GetFollow(),
		SubscriberName:     req.GetSubscriberName(),
	}
	switch req.GetDirection() {
	case Direction_ASC:
	case Direction_DESC:
		request.Direction = coreeventstore.DirectionDescending
	default:
		return request, statuscode.New(statuscode.InvalidArgument, "unknown direction")
	}
	if view := req.GetView(); view != nil {
		request.View = &coreeventstore.ViewRead{Name: view.Name, AfterRow: view.AfterRow, Reached: corePositionFromProto(view.Reached)}
		for _, order := range view.OrderBy {
			request.View.OrderBy = append(request.View.OrderBy, coreeventstore.ViewOrder{Field: order.GetField(), Descending: order.GetDescending()})
		}
		for _, total := range view.Totals {
			request.View.Totals = append(request.View.Totals, coreeventstore.ViewTotal{
				Query: coreQueryFromProto(total.GetQuery()), Sum: total.GetSum(), By: total.GetBy(),
			})
		}
	}
	return request, nil
}

func queryResponseToProto(response coreeventstore.QueryResponse) *QueryResponse {
	switch {
	case response.Event != nil:
		return &QueryResponse{Response: &QueryResponse_Event{Event: readEventToProto(*response.Event)}}
	case response.Latest != nil:
		latest := &LatestMatch{}
		if response.Latest.Found {
			latest.Event = readEventToProto(response.Latest.Event)
		}
		return &QueryResponse{Response: &QueryResponse_Latest{Latest: latest}}
	case response.ContextPosition != nil:
		position := orisun.Position(*response.ContextPosition)
		return &QueryResponse{Response: &QueryResponse_ContextPosition{ContextPosition: positionToProto(&position)}}
	case response.Row != nil:
		return &QueryResponse{Response: &QueryResponse_Row{Row: &ViewRow{Data: response.Row.Data, Cursor: response.Row.Cursor}}}
	case response.Total != nil:
		return &QueryResponse{Response: &QueryResponse_Total{Total: &ViewTotalResult{
			Total: uint32(response.Total.Total), By: response.Total.By, Count: response.Total.Count, Sum: response.Total.Sum,
		}}}
	}
	return &QueryResponse{}
}
