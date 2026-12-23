package main

import (
	"context"
	"math"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticoperations"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/call"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/operation"
)

// hostSemanticOperationRouter sends one semantic operation through the host
// tree to the executor that a hosted driver registered for the setting. The
// host owns admission and dispatch. A request is called at most once here.
type hostSemanticOperationRouter struct {
	tree func() *tree.Tree
}

var _ graphql.SemanticOperationRouter = (*hostSemanticOperationRouter)(nil)

// Route returns an error only while nothing was sent. A refusal by the host and
// the evidence of an execution are both a Result.
func (r *hostSemanticOperationRouter) Route(ctx context.Context, request semanticoperations.Request) (semanticoperations.Result, error) {
	if err := request.Validate(); err != nil {
		return semanticoperations.Result{}, err
	}
	hostTree := r.tree()
	if hostTree == nil {
		return semanticoperations.Result{}, hostOperationUnavailable("no driver host is open")
	}
	// The request states how long the caller waits. Executors honor ctx.
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	cut, err := hostTree.Capture(ctx, tree.CutOptions{Filter: driver.Filter{Assets: []semreg.AssetID{request.AssetID}}})
	if err != nil {
		return semanticoperations.Result{}, hostOperationUnavailable("host capture unavailable")
	}
	defer func() { _ = cut.Close() }()
	refusal, err := hostAssetRefusal(ctx, cut, request.AssetID)
	if err != nil {
		return semanticoperations.Result{}, hostOperationUnavailable("host capture unavailable")
	}
	if refusal != "" {
		return hostOperationRefused(refusal), nil
	}
	method, found, err := hostOperationMethod(ctx, cut, request.Operation)
	if err != nil {
		return semanticoperations.Result{}, hostOperationUnavailable("host operations unavailable")
	}
	if !found {
		return hostOperationRefused(string(semreg.DefinitionOwnerMissing)), nil
	}
	prepared, err := hostTree.Prepare(ctx, cut.ID(), method, tree.Input{Request: &driver.OperationRequest{
		AssetID: request.AssetID, BindingID: request.BindingID, CapabilityInstanceID: request.CapabilityInstanceID,
		Operation: request.Operation, Arguments: request.Arguments,
		ExpectedSemanticRevision: request.ExpectedSemanticRevision, ExpectedCapabilityRevision: request.ExpectedCapabilityRevision,
		ExpectedCapabilityInstanceRevision: request.ExpectedCapabilityInstanceRevision,
		ExpectedDriverGeneration:           request.ExpectedDriverGeneration, ExpectedSourceEpochID: request.ExpectedSourceEpochID,
		Preconditions: request.Preconditions, Timeout: request.Timeout,
	}})
	if err != nil {
		return semanticoperations.Result{}, hostOperationUnavailable("host cannot prepare the operation")
	}
	receipt, err := hostTree.Call(ctx, prepared, tree.CallOptions{})
	if err != nil {
		return hostOperationUnknown(), nil
	}
	if receipt.Result != nil {
		return hostOperationResult(*receipt.Result), nil
	}
	outcome, err := hostTree.Outcome(ctx, receipt.ID)
	if err != nil || outcome.Operation == nil {
		return hostOperationUnknown(), nil
	}
	return hostOperationResult(*outcome.Operation), nil
}

// hostAssetRefusal names why the cut holds no publication of the asset. An
// asset outside the host, such as one of the publication hub, has no executor.
func hostAssetRefusal(ctx context.Context, cut *tree.TreeCut, asset semreg.AssetID) (string, error) {
	listed, err := cut.ListResources(ctx, graph.ListRequest{PageSize: 1})
	if err != nil {
		return "", err
	}
	for _, row := range listed.NotIncluded {
		if row.AssetID == asset {
			return hostOmissionReason(row.Reason), nil
		}
	}
	for _, member := range listed.Page.Members {
		if member.AssetID == asset {
			return "", nil
		}
	}
	return semanticoperations.ReasonExecutorMissing, nil
}

// hostOperationMethod finds the method of the installation root that names the
// complete operation definition.
func hostOperationMethod(ctx context.Context, cut *tree.TreeCut, wanted semreg.DefinitionRef) (tree.MethodRef, bool, error) {
	page, err := cut.List(ctx, cut.InstallationRoot(), tree.Page{Size: math.MaxInt, Filter: tree.Filter{Kind: tree.EntryMethod}})
	if err != nil {
		return "", false, err
	}
	for _, entry := range page.Entries {
		if entry.Domain != tree.KeywordSem || entry.Local != string(wanted.ID) {
			continue
		}
		key, err := tree.ParseKey(string(entry.Ref))
		if err != nil {
			return "", false, err
		}
		definition, err := tree.ParseDefinitionSegment(key.Segment)
		if err != nil {
			return "", false, err
		}
		if definition == wanted {
			return tree.MethodRef(entry.Ref), true, nil
		}
	}
	return "", false, nil
}

func hostOperationResult(result driver.OperationResult) semanticoperations.Result {
	status := semanticoperations.Status(result.Status)
	if result.Status == call.StatusUnavailable {
		// The host refuses here before any dispatch, and the public status set
		// has no such member. The reason stays.
		status = semanticoperations.StatusFailed
	}
	return semanticoperations.Result{
		Status: status, KernelOutcome: hostEvidenced(result.KernelOutcome), Delivery: hostEvidenced(result.Delivery),
		Acknowledgement: hostEvidenced(result.Acknowledgement), ReadbackRelation: hostEvidenced(result.ReadbackRelation),
		Reason: hostEvidenced(result.Reason), CompoundExecution: result.CompoundExecution,
	}
}

// hostEvidenced keeps a member without evidence absent.
func hostEvidenced[T ~string](value T) *T {
	if value == "" {
		return nil
	}
	return &value
}

func hostOperationRefused(reason string) semanticoperations.Result {
	return semanticoperations.Result{
		Status: semanticoperations.StatusFailed, KernelOutcome: hostEvidenced(operation.OutcomeRejected),
		Delivery: hostEvidenced(operation.DeliveryNotSent), Reason: &reason,
	}
}

// hostOperationUnknown follows a call whose result the host did not return. The
// executor may have been reached, so nothing is stated about delivery.
func hostOperationUnknown() semanticoperations.Result {
	reason := semanticoperations.ReasonExecutionEvidenceMissing
	return semanticoperations.Result{Status: semanticoperations.StatusUnknown, Reason: &reason}
}

func hostOperationUnavailable(detail string) error {
	return &semanticoperations.Error{Code: semanticoperations.CodeUnavailable, Detail: detail}
}
