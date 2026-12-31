package goalstate

import (
	"context"
	"encoding/json"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
)

type HandoffReceipt struct {
	Key    jobdb.JobKey
	Intent HandoffIntent
	Status jobdb.SupersedeStatus
}

type HandoffIntent struct {
	PreviousJobID string
	Principal     string
}

func HandoffFromDescriptor(descriptor string) (HandoffIntent, error) {
	var header struct{ Kind string }
	if err := json.Unmarshal([]byte(descriptor), &header); err != nil || (header.Kind != "submit" && header.Kind != "restart") {
		return HandoffIntent{}, nil
	}
	var value struct {
		Principal string
		Job       struct{ Supersede string }
	}
	if err := json.Unmarshal([]byte(descriptor), &value); err != nil {
		return HandoffIntent{}, err
	}
	return HandoffIntent{PreviousJobID: value.Job.Supersede, Principal: value.Principal}, nil
}

func handoffPrincipal(ctx context.Context, previous string) string {
	if previous == "" {
		return ""
	}
	authority, _ := jobdb.CellAuthorityFromContext(ctx)
	return authority.Principal
}

type HandoffStore interface {
	LoadHandoff(ctx context.Context, key jobdb.JobKey, requestID string) (HandoffReceipt, error)
	VisibleJob(ctx context.Context, key jobdb.JobKey) error
	CancelHandoff(ctx context.Context, receipt HandoffReceipt) (jobdb.SupersedeStatus, error)
}

func ValidateHandoffTarget(key jobdb.JobKey, targetID string) (jobdb.JobKey, error) {
	target := jobdb.JobKey{TenantId: key.TenantId, JobId: targetID}
	if targetID == key.JobId || target.Validate() != nil {
		return jobdb.JobKey{}, jobdb.ErrInvalidDependency
	}
	return target, nil
}

func AuthorizeLinkedCancellation(ctx context.Context, req jobdb.CancelJobRequest, visible func(context.Context, jobdb.JobKey) error) error {
	replacement, err := ValidateHandoffTarget(req.JobKey, req.Superseded)
	if err != nil {
		return err
	}
	if err = jobdb.AuthorizeJobCancellation(ctx, req.JobKey); err != nil {
		return err
	}
	if err = jobdb.AuthorizeJobRead(ctx, replacement); err != nil {
		return jobdb.ErrJobNotFound
	}
	if err = visible(ctx, req.JobKey); err != nil {
		return err
	}
	return visible(ctx, replacement)
}

func ProjectSuperseded(ctx context.Context, key jobdb.JobKey, id string, visible func(context.Context, jobdb.JobKey) error) string {
	if id == "" {
		return ""
	}
	replacement, err := ValidateHandoffTarget(key, id)
	if err != nil || jobdb.AuthorizeJobRead(ctx, key) != nil || jobdb.AuthorizeJobRead(ctx, replacement) != nil || visible(ctx, replacement) != nil {
		return ""
	}
	return id
}

// CheckHandoff runs before preparation can reserve a destination. Existing
// receipts are authenticated first; the ordinary publisher still compares the
// original submission descriptor and enforces its normal admission rules.
func CheckHandoff(ctx context.Context, store HandoffStore, prep Preparation, targetID string) error {
	if targetID != "" {
		if _, leased := cellstate.Lease(ctx); leased || prep.ParentJobID != "" {
			return jobdb.ErrLeasePermissionDenied
		}
		if store == nil {
			return jobdb.ErrJobSupersessionUnsupported
		}
	}
	if store == nil {
		return nil
	}
	if prep.Key.JobId != "" || prep.RequestID != "" {
		receipt, err := store.LoadHandoff(ctx, prep.Key, prep.RequestID)
		if err != nil {
			return err
		}
		if receipt.Key.JobId != "" {
			return authorizeHandoffReceipt(ctx, store, receipt)
		}
	}
	if targetID == "" {
		return nil
	}
	target, err := ValidateHandoffTarget(prep.Key, targetID)
	if err != nil {
		return err
	}
	if handoffPrincipal(ctx, targetID) == "" {
		return jobdb.ErrCellForbidden
	}
	if err = jobdb.AuthorizeJobCancellation(ctx, target); err != nil {
		return err
	}
	return store.VisibleJob(ctx, target)
}

func authorizeHandoffReceipt(ctx context.Context, store HandoffStore, receipt HandoffReceipt) error {
	if receipt.Intent.Principal != handoffPrincipal(ctx, receipt.Intent.PreviousJobID) || receipt.Intent.Principal == "" {
		return jobdb.ErrCellForbidden
	}
	if jobdb.AuthorizeJobRead(ctx, receipt.Key) != nil || store.VisibleJob(ctx, receipt.Key) != nil {
		return jobdb.ErrJobNotFound
	}
	return nil
}

func FinishHandoff(ctx context.Context, store HandoffStore, prep Preparation, replay bool, handle jobdb.JobHandle, submitErr error) (jobdb.JobHandle, error) {
	if submitErr != nil {
		return handle, submitErr
	}
	intent, err := HandoffFromDescriptor(prep.Descriptor)
	if err != nil || intent.PreviousJobID == "" {
		return handle, err
	}
	if handle.JobKey.JobId == "" || handle.JobKey.TenantId != prep.Key.TenantId {
		return jobdb.JobHandle{}, jobdb.ErrSubmissionReceiptUnavailable
	}
	if prep.Key.JobId != "" && handle.JobKey != prep.Key {
		return jobdb.JobHandle{}, jobdb.ErrSubmissionReceiptUnavailable
	}
	receipt, err := store.LoadHandoff(context.WithoutCancel(ctx), handle.JobKey, "")
	if err != nil && !replay {
		handle.SupersedeOutcome = &jobdb.SupersedeOutcome{PreviousJobID: intent.PreviousJobID, Status: jobdb.SupersedeCancelFailed}
		return handle, nil
	}
	if err != nil || receipt.Key != handle.JobKey || receipt.Intent != intent {
		return jobdb.JobHandle{}, jobdb.ErrSubmissionReceiptUnavailable
	}
	if replay {
		if err = authorizeHandoffReceipt(ctx, store, receipt); err != nil {
			return jobdb.JobHandle{}, err
		}
	}
	status := jobdb.SupersedeCancelFailed
	switch receipt.Status {
	case jobdb.SupersedeCancelled, jobdb.SupersedeAlreadyFinished:
		status = receipt.Status
	case "":
		previous, err := ValidateHandoffTarget(receipt.Key, intent.PreviousJobID)
		if err == nil && jobdb.AuthorizeJobCancellation(ctx, previous) == nil {
			if outcome, err := store.CancelHandoff(ctx, receipt); err == nil && (outcome == jobdb.SupersedeCancelled || outcome == jobdb.SupersedeAlreadyFinished) {
				status = outcome
			}
		}
	}
	handle.SupersedeOutcome = &jobdb.SupersedeOutcome{PreviousJobID: intent.PreviousJobID, Status: status}
	return handle, nil
}
