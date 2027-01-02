//go:build !orisun_embedded

package grpcapi

import (
	"context"

	"github.com/OrisunLabs/Orisun/internal/grpcstatus"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/OrisunLabs/Orisun/views"
)

// Proposals says what definitions would do without saving them. The adapter
// checks the boundary first.
type Proposals struct {
	DryRunRule      rules.DryRunner
	PreviewView     func(ctx context.Context, boundary, definition string, limit int) (views.ViewPreview, error)
	PreviewReaction func(ctx context.Context, boundary, definition string, limit int) (views.ReactionPreview, error)
}

// proposalRequest is what the three requests have in common.
type proposalRequest interface {
	GetBoundary() string
	GetDefinition() string
	GetLimit() uint32
}

func propose[Result any](
	ctx context.Context,
	a *EventStoreAdapter,
	req proposalRequest,
	run func(ctx context.Context, boundary, definition string, limit int) (Result, error),
) (result Result, err error) {
	if run == nil {
		err = statuscode.New(statuscode.Unimplemented, "this server cannot try definitions")
	} else if err = a.eventStore.RequireBoundaryActive(req.GetBoundary()); err == nil {
		result, err = run(ctx, req.GetBoundary(), req.GetDefinition(), int(req.GetLimit()))
	}
	return result, grpcstatus.FromError(err)
}

func (a *EventStoreAdapter) DryRunRule(ctx context.Context, req *DryRunRuleRequest) (*DryRunRuleResponse, error) {
	result, err := propose(ctx, a, req, a.proposals.DryRunRule)
	if err != nil {
		return nil, err
	}
	response := &DryRunRuleResponse{
		Evaluated: int64(result.Evaluated), Rejected: int64(result.Rejected),
		UnseenFields: result.UnseenFields, MissingIndexes: missingIndexesToProto(result.MissingIndexes),
	}
	for _, violation := range result.Violations {
		response.Violations = append(response.Violations, &RuleViolation{Position: positionToProto(&violation.Position), Reason: violation.Reason})
	}
	return response, nil
}

func (a *EventStoreAdapter) PreviewView(ctx context.Context, req *PreviewViewRequest) (*PreviewViewResponse, error) {
	preview, err := propose(ctx, a, req, a.proposals.PreviewView)
	if err != nil {
		return nil, err
	}
	return &PreviewViewResponse{
		Rows: preview.Rows, Count: preview.Count, Failure: preview.Failure,
		MissingIndexes: missingIndexesToProto(preview.MissingIndexes), Definitions: observationToProto(preview.Definitions),
	}, nil
}

func (a *EventStoreAdapter) PreviewReaction(ctx context.Context, req *PreviewReactionRequest) (*PreviewReactionResponse, error) {
	preview, err := propose(ctx, a, req, a.proposals.PreviewReaction)
	if err != nil {
		return nil, err
	}
	response := &PreviewReactionResponse{Due: preview.Due, Later: preview.Later, Definitions: observationToProto(preview.Definitions)}
	for _, request := range preview.Requests {
		response.Requests = append(response.Requests, &PreviewedRequest{
			Row: request.Row, EventType: request.EventType, Data: request.Data, Problem: request.Problem,
		})
	}
	return response, nil
}

func missingIndexesToProto(indexes [][]orisun.BoundaryIndexField) []*MissingIndex {
	var result []*MissingIndex
	for _, fields := range indexes {
		result = append(result, &MissingIndex{Fields: indexFieldsToProto(fields)})
	}
	return result
}
