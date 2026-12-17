package jobdb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

var (
	ErrCellSecretAdminDenied        = errors.New("cell secret administration denied")
	ErrCellSecretAdminUnsupported   = errors.New("cell secret administration not supported")
	ErrCellSecretPreconditionFailed = errors.New("cell secret precondition failed")
)

// CellSecretAdmin is an optional, metadata-only administrative capability.
type CellSecretAdmin interface {
	ListCellSecretOverrides(context.Context, CellKey) ([]CellSecretOverride, error)
	SetCellSecretOverride(context.Context, SetCellSecretOverrideRequest) (CellSecretOverride, error)
	RemoveCellSecretOverride(context.Context, RemoveCellSecretOverrideRequest) error
}

type CellSecretOverride struct {
	ProjectID string `json:"projectId"`
	CellID    string `json:"cellId"`
	Name      string `json:"name"`
	Revision  string `json:"revision"`
}

type SetCellSecretOverrideRequest struct {
	CellKey
	Name             string
	Value            string
	IfAbsent         bool
	ExpectedRevision string
}

func (SetCellSecretOverrideRequest) String() string       { return "cell secret override write (redacted)" }
func (req SetCellSecretOverrideRequest) GoString() string { return req.String() }
func (req SetCellSecretOverrideRequest) MarshalJSON() ([]byte, error) {
	return json.Marshal(req.String())
}

type RemoveCellSecretOverrideRequest struct {
	CellKey
	Name             string
	ExpectedRevision string
}

type CellSecretAdminOperation string

const (
	CellSecretInventory CellSecretAdminOperation = "inventory"
	CellSecretEdit      CellSecretAdminOperation = "edit"
)

type cellSecretPermit struct {
	subject, projectID string
	operation          CellSecretAdminOperation
}

type cellSecretPermitKey struct{}
type cellSecretAdminCallerKey struct{}

// WithCellSecretAdminCaller records the current caller's verified subject for
// cell secret administration. Trusted authentication middleware or embedding
// code must supply it after authenticating the caller. This grants no access
// by itself. Do not derive it from a permit or unverified request input.
func WithCellSecretAdminCaller(ctx context.Context, subject string) context.Context {
	return context.WithValue(ctx, cellSecretAdminCallerKey{}, subject)
}

// WithCellSecretAdministration records a positive decision by trusted embedding
// code or server middleware. Only call it after authenticating subject and
// authorizing that subject for the exact project and operation on this request.
// The current caller must be recorded independently with WithCellSecretAdminCaller.
// Do not forward the context across requests or populate it from client claims.
func WithCellSecretAdministration(ctx context.Context, subject, projectID string, operation CellSecretAdminOperation) context.Context {
	return context.WithValue(ctx, cellSecretPermitKey{}, cellSecretPermit{subject, projectID, operation})
}

// CheckCellSecretAdministration verifies the decision against the current
// verified caller and the requested project and operation.
func CheckCellSecretAdministration(ctx context.Context, projectID string, operation CellSecretAdminOperation) error {
	if ctx != nil && ctx.Err() == nil {
		caller, _ := ctx.Value(cellSecretAdminCallerKey{}).(string)
		permit, ok := ctx.Value(cellSecretPermitKey{}).(cellSecretPermit)
		if ok && strings.TrimSpace(caller) != "" && permit.subject == caller && projectID != "" && projectID == permit.projectID && operation == permit.operation &&
			(operation == CellSecretInventory || operation == CellSecretEdit) {
			return nil
		}
	}
	return ErrCellSecretAdminDenied
}
