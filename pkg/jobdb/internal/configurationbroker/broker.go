// Package configurationbroker enforces live lease authority around configuration reads.
package configurationbroker

import (
	"context"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
)

type Access struct {
	JobKey            jobdb.JobKey
	LeaseID, WorkerID string
	// TokenExpiry also bounds embedded requests to the issued handle's expiry.
	TokenExpiry time.Time
}

func FromRequest(ctx context.Context, req jobdb.GetConfigurationRequest) (Access, error) {
	authorized, err := leaseauth.Authorize(ctx, req.JobKey, req.LeaseID)
	claims, _ := leaseauth.ClaimsFromContext(ctx)
	if !authorized || err != nil || claims.WorkerID == "" {
		return Access{}, jobdb.ErrExecutionLeaseLost
	}
	return Access{req.JobKey, req.LeaseID, claims.WorkerID, claims.ExpiresAt}, nil
}

func (access Access) ReadContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.Now().Add(timeout)
	if !access.TokenExpiry.IsZero() && access.TokenExpiry.Before(deadline) {
		deadline = access.TokenExpiry
	}
	return context.WithDeadline(ctx, deadline)
}
